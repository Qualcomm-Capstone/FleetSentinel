package io.fleetsentinel.api.clip;

import static org.assertj.core.api.Assertions.*;
import static org.awaitility.Awaitility.await;

import io.fleetsentinel.api.ApiApplication;
import io.fleetsentinel.api.clip.application.ClipUploadService;
import io.fleetsentinel.api.clip.application.ClipWorkService;
import io.fleetsentinel.api.clip.application.ClipWorker;
import io.fleetsentinel.api.clip.dto.ClipApi;
import io.fleetsentinel.api.clip.dto.ClipJson;
import io.fleetsentinel.api.clip.messaging.producer.ClipReferenceProducer;
import io.fleetsentinel.api.clip.model.ClipConflict;
import io.fleetsentinel.api.clip.model.ClipJob;
import io.fleetsentinel.api.clip.model.ClipOutbox;
import io.fleetsentinel.api.clip.model.ClipState;
import io.fleetsentinel.api.clip.repository.ClipJobRepository;
import io.fleetsentinel.api.clip.storage.ClipObjectStore;
import io.fleetsentinel.gateway.proto.SegmentRef;
import java.net.URI;
import java.net.http.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.security.*;
import java.security.cert.CertificateFactory;
import java.security.spec.PKCS8EncodedKeySpec;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import javax.net.ssl.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.eclipse.paho.client.mqttv3.*;
import org.eclipse.paho.client.mqttv3.persist.MemoryPersistence;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.*;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.jdbc.core.JdbcTemplate;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.lifecycle.Startables;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.MountableFile;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3Client;

/** Real PostgreSQL, MinIO, Kafka and mTLS MQTT control and two application instances. No mocked external service. */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class ClipUploadIT {
    private final PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:17.11-alpine");
    private final KafkaContainer kafka = new KafkaContainer("apache/kafka:4.0.0");
    private final GenericContainer<?> minio = new GenericContainer<>(System.getenv()
            .getOrDefault("FLEET_TEST_MINIO_IMAGE", "minio/minio:RELEASE.2025-04-08T15-41-24Z"))
            .withEnv("MINIO_ROOT_USER", "testaccess").withEnv("MINIO_ROOT_PASSWORD", "testsecret123")
            .withCommand("server", "/data").withExposedPorts(9000)
            .waitingFor(Wait.forHttp("/minio/health/ready").forPort(9000));
    private ConfigurableApplicationContext first, second;
    private Path mqttPki;
    private GenericContainer<?> broker;
    private final Map<MqttClient, BlockingQueue<byte[]>> replies = new ConcurrentHashMap<>();
    private MqttClient vehicle1, vehicle2;
    private ClipUploadService uploads, other;
    private ClipWorkService work, otherWork;
    private ClipJobRepository jobs;
    private S3Client s3;
    private final ClipJson json = new ClipJson();
    private static final String VEHICLE = "vehicle-0001";
    private static final String LONG_VEHICLE = "vehicle-" + "2".repeat(56);

    @BeforeAll
    void start() throws Exception {
        Startables.deepStart(postgres, kafka, minio).join();
        // Exercise the upgrade from an existing clip database on first API startup.
        var legacy = Flyway.configure().dataSource(postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword())
                .target("1").load();
        legacy.migrate();
        var database = new JdbcTemplate(legacy.getConfiguration().getDataSource());
        database.update("""
                INSERT INTO clip_upload_jobs
                (id, vehicle_id, request_id, fingerprint, metadata, bucket, object_key, state, attempts,
                 next_attempt, created_at, updated_at, lease_token, lease_until)
                VALUES ('legacy', 'v', 'r', 'f', '{}', 'b', 'k', 'STORED', 7,
                        now() + interval '1 hour', now(), now(), 'owner', now() + interval '1 minute')
                """);
        mqttPki = Files.createTempDirectory("clip-mqtt-pki-").resolve("mqtt");
        var generate = new ProcessBuilder("bash", Path.of("..", "..", "scripts", "gen-mqtt-certs.sh").toAbsolutePath().toString(),
                mqttPki.toString(), VEHICLE, LONG_VEHICLE).redirectErrorStream(true).start();
        String mqttOutput = new String(generate.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertThat(generate.waitFor()).as(mqttOutput).isZero();
        broker = new GenericContainer<>("emqx:5.8.8")
                .withEnv("EMQX_NODE__NAME", "emqx@127.0.0.1")
                .withEnv("ERL_AFLAGS", "-kernel inet_dist_use_interface {127,0,0,1}")
                .withCopyFileToContainer(MountableFile.forHostPath(Path.of("..", "..", "infra", "mqtt", "emqx.conf")), "/opt/emqx/etc/emqx.conf")
                .withCopyFileToContainer(MountableFile.forHostPath(Path.of("..", "..", "infra", "mqtt", "acl.conf")), "/opt/emqx/policy/acl.conf")
                .withCopyFileToContainer(MountableFile.forHostPath(mqttPki.resolve("ca.crt"), 0644), "/opt/emqx/tls/ca.crt")
                .withCopyFileToContainer(MountableFile.forHostPath(mqttPki.resolve("server.crt"), 0644), "/opt/emqx/tls/server.crt")
                .withCopyFileToContainer(MountableFile.forHostPath(mqttPki.resolve("server.key"), 0644), "/opt/emqx/tls/server.key")
                .withExposedPorts(8883);
        // Docker-assigned ports can change on restart; recovery assumes a stable broker endpoint.
        try (var port = new java.net.ServerSocket(0)) {
            broker.setPortBindings(List.of("127.0.0.1:" + port.getLocalPort() + ":8883"));
        }
        broker.start();
        awaitBrokerListener();
        startInstances();
        var migrated = jobs.find("legacy");
        assertThat(migrated.getAttempts()).isZero();
        assertThat(migrated.getLeaseToken()).isEqualTo("owner");
        assertThat(migrated.getNextAttempt()).isAfter(migrated.getLeaseUntil());
        s3.createBucket(b -> b.bucket("clip-test"));
        vehicle1 = mqttClient(VEHICLE);
        vehicle2 = mqttClient(LONG_VEHICLE);
    }

    private void startInstances() {
        first = application();
        second = application();
        bindFirstInstance();
        other = second.getBean(ClipUploadService.class);
        otherWork = second.getBean(ClipWorkService.class);
    }

    private void bindFirstInstance() {
        s3 = first.getBean(S3Client.class);
        uploads = first.getBean(ClipUploadService.class);
        work = first.getBean(ClipWorkService.class);
        jobs = first.getBean(ClipJobRepository.class);
    }

    @AfterAll
    void stop() {
        if (second != null) second.close();
        if (first != null) first.close();
        for (var client : replies.keySet()) {
            try { client.disconnect(); client.close(); } catch (MqttException ignored) { }
        }
        if (broker != null) broker.stop();
        minio.stop(); kafka.stop(); postgres.stop();
    }

    private JdbcTemplate clipJdbc() {
        return new JdbcTemplate(first.getBean("postgresDataSource", javax.sql.DataSource.class));
    }

    @BeforeEach
    void clearDatabase() {
        if (first != null) clipJdbc().execute("TRUNCATE clip_upload_outbox, clip_upload_jobs");
    }

    @Test
    void clipMigrationsAndTransactionsNeverUseTheDefaultQueryPool() {
        assertThat(first.getBeansOfType(javax.sql.DataSource.class))
                .containsOnlyKeys("dataSource", "postgresDataSource");
        var queryPool = first.getBean(JdbcTemplate.class).getDataSource();
        assertThat(queryPool).isNotSameAs(clipJdbc().getDataSource());
        assertThat(((com.zaxxer.hikari.HikariDataSource) queryPool).getDriverClassName())
                .isEqualTo("com.clickhouse.jdbc.ClickHouseDriver");
        assertThat(clipJdbc().queryForObject("SELECT current_database()", String.class))
                .isEqualTo(postgres.getDatabaseName());
        assertThat(clipJdbc().queryForObject("SELECT count(*) FROM live_viewers", Long.class)).isZero();
    }

    @Test
    void longestVehicleCommonNameFitsTheBrokerDatabaseAndObjectKey() throws Exception {
        var created = call(vehicle2, "POST", "", request("max-cn", "data"));
        assertThat(created.statusCode()).isEqualTo(200);
        var job = jobs.find(tree(created).get("id").asString());
        assertThat(job.getVehicleId()).isEqualTo(LONG_VEHICLE);
        assertThat(job.getObjectKey()).contains("vehicle_id=" + LONG_VEHICLE + "/");
    }

    @Test
    void mqttScopesEveryOperationToCertificateBoundTopic() throws Exception {
        assertThatThrownBy(() -> mqttClient(null)).isInstanceOf(MqttException.class);
        var created = call(vehicle1, "POST", "", request("tls", "data"));
        String id = tree(created).get("id").asString();
        assertThat(call(vehicle2, "GET", "/" + id, null).statusCode()).isEqualTo(404);
        assertThat(call(vehicle2, "DELETE", "/" + id, null).statusCode()).isEqualTo(404);
        assertThat(call(vehicle2, "POST", "/" + id + "/part-urls", new ClipApi.UrlRequest(List.of(1))).statusCode()).isEqualTo(404);
        // A vehicle cannot write another vehicle's request topic or forge a server receipt.
        replies.get(vehicle2).clear();
        byte[] forged = json.write(Map.of("version", 1, "correlation_id", "forged", "operation", "create",
                "body", request("spoof", "data"))).getBytes(StandardCharsets.UTF_8);
        vehicle1.publish("fleet/v1/" + LONG_VEHICLE + "/clip/request", forged, 1, false);
        vehicle1.publish("fleet/v1/" + LONG_VEHICLE + "/clip/response", forged, 1, false);
        assertThat(replies.get(vehicle2).poll(500, TimeUnit.MILLISECONDS)).isNull();
        assertThat(clipJdbc().queryForObject(
                "SELECT count(*) FROM clip_upload_jobs WHERE request_id='spoof'", Integer.class)).isZero();
    }

    @Test
    void lostCreateReplyAndServerReconnectKeepOneJob() throws Exception {
        var request = request("lost-reply", "abc");
        String original = tree(call(vehicle1, "POST", "", request)).get("id").asString();
        // The edge persisted its manifest but lost the reply/job ID before local commit.
        first.close(); first = application(); bindFirstInstance();
        String replay = tree(call(vehicle1, "POST", "", request)).get("id").asString();
        assertThat(replay).isEqualTo(original);
        assertThat(clipJdbc().queryForObject("SELECT count(*) FROM clip_upload_jobs", Integer.class)).isEqualTo(1);
    }

    @Test
    void brokerRestartAfterCompleteAcceptanceRecoversSameJobAndReference() throws Exception {
        var request = request("broker-restart", "abc");
        String id = tree(call(vehicle1, "POST", "", request)).get("id").asString();
        processNext(first);
        ClipJob ready = jobs.find(id);
        String etag = s3.uploadPart(b -> b.bucket(ready.getBucket()).key(ready.getObjectKey())
                .uploadId(ready.getUploadId()).partNumber(1), RequestBody.fromString("abc")).eTag();
        var complete = new ClipApi.Complete(ready.getUploadId(), List.of(new ClipApi.Part(1, etag)));
        assertThat(tree(call(vehicle1, "POST", "/" + id + "/complete", complete))
                .get("state").asString()).isEqualTo("VERIFYING");
        // Discard the application reply at the edge and restart the actual broker.
        int originalPort = broker.getMappedPort(8883);
        broker.getDockerClient().restartContainerCmd(broker.getContainerId()).withTimeout(2).exec();
        String restartedPort = broker.getCurrentContainerInfo().getNetworkSettings().getPorts()
                .getBindings().get(com.github.dockerjava.api.model.ExposedPort.tcp(8883))[0].getHostPortSpec();
        assertThat(Integer.parseInt(restartedPort)).as("broker endpoint must survive restart").isEqualTo(originalPort);
        for (MqttClient client : List.of(vehicle1, vehicle2)) {
            await().atMost(Duration.ofSeconds(15)).until(() -> !client.isConnected());
            client.close();
            replies.remove(client);
        }
        awaitBrokerListener();
        vehicle1 = mqttClient(VEHICLE);
        vehicle2 = mqttClient(LONG_VEHICLE);
        // Gateway endpoints must reconnect and restore their shared subscription themselves.
        assertThat(tree(call(vehicle1, "POST", "", request)).get("id").asString()).isEqualTo(id);
        assertThat(tree(call(vehicle1, "POST", "/" + id + "/complete", complete))
                .get("state").asString()).isEqualTo("VERIFYING");
        processNext(second);
        processNext(first);
        assertThat(tree(call(vehicle1, "GET", "/" + id, null))
                .get("state").asString()).isEqualTo("COMPLETED");
        assertThat(recordsFor(id, 1)).hasSize(1);
        assertThat(clipJdbc().queryForObject(
                "SELECT count(*) FROM clip_upload_jobs", Integer.class)).isEqualTo(1);
    }

    @Test
    void twoInstancesShareUniqueIdempotencyAndLeaseFencing() throws Exception {
        var request = request("racing-create", "abc");
        try (var executor = Executors.newFixedThreadPool(2)) {
            var a = executor.submit(() -> uploads.create(VEHICLE, request));
            var b = executor.submit(() -> other.create(VEHICLE, request));
            assertThat(a.get().id()).isEqualTo(b.get().id());
        }
        assertThatThrownBy(() -> other.create(VEHICLE, request("racing-create", "different")))
                .isInstanceOf(ClipConflict.class);
        ClipJob stale = work.claim().orElseThrow();
        assertThat(otherWork.claim()).isEmpty();
        expire(stale);
        ClipJob current = otherWork.claim().orElseThrow();
        assertThat(work.uploading(stale, "stale-upload")).isFalse();
        assertThat(otherWork.uploading(current, "current-upload")).isTrue();
        assertThat(jobs.find(current.getId()).getUploadId()).isEqualTo("current-upload");
    }

    @Test
    void realMultipartUploadVerifiesThenPublishesProtobufBeforeCompleted() throws Exception {
        byte[] data = "real clip bytes".getBytes(StandardCharsets.UTF_8);
        var response = call(vehicle1, "POST", "", request("happy", "real clip bytes"));
        String id = tree(response).get("id").asString();
        processNext(first);
        var urls = call(vehicle1, "POST", "/" + id + "/part-urls", new ClipApi.UrlRequest(List.of(1)));
        String url = tree(urls).get("part_urls").get(0).get("url").asString();
        var uploaded = HttpClient.newHttpClient().send(HttpRequest.newBuilder(URI.create(url))
                .PUT(HttpRequest.BodyPublishers.ofByteArray(data)).build(), HttpResponse.BodyHandlers.ofString());
        assertThat(uploaded.statusCode()).isEqualTo(200);
        String etag = uploaded.headers().firstValue("etag").orElseThrow();
        var manifest = new ClipApi.Complete(tree(urls).get("upload_id").asString(), List.of(new ClipApi.Part(1, etag)));
        assertThat(call(vehicle1, "POST", "/" + id + "/complete", manifest).statusCode()).isEqualTo(200);
        assertThat(jobs.find(id).getState()).isEqualTo(ClipState.VERIFYING);
        assertThat(call(vehicle1, "DELETE", "/" + id, null).statusCode()).isEqualTo(409);
        processNext(second);
        var verified = jobs.find(id);
        assertThat(verified.getState()).isEqualTo(ClipState.STORED);
        assertThat(verified.getActualSha256()).isEqualTo(request("unused", "real clip bytes").sha256());
        assertThat(work.outbox(id).getPublishedAt()).isNull();
        processNext(first);
        assertThat(jobs.find(id).getState()).isEqualTo(ClipState.COMPLETED);
        assertThat(work.outbox(id).getPublishedAt()).isNotNull();
        assertThat(call(vehicle1, "POST", "/" + id + "/complete", manifest).statusCode()).isEqualTo(200);
        var records = recordsFor(id, 1);
        assertThat(records).hasSize(1);
        assertThat(header(records.getFirst(), "producer_origin")).isEqualTo("clip-upload");
        assertThat(header(records.getFirst(), "boot_id")).isEqualTo("clip-" + id);
        assertThat(header(records.getFirst(), "seq")).isEqualTo("0");
        assertThat(header(records.getFirst(), "payload_format")).isEqualTo("protobuf-v1");
        var reference = SegmentRef.parseFrom(records.getFirst().value());
        assertThat(reference.getSegmentId()).isEqualTo(id);
        assertThat(reference.getChecksum()).isEqualTo(verified.getActualSha256());
        assertThat(reference.getState()).isEqualTo(SegmentRef.State.UPLOADED);
    }

    @Test
    void ambiguousCreateRecoversExactKeyAndAbortsDuplicatesWithoutTouchingNeighbor() {
        ClipJob job = createJob(request("create-crash", "abc"));
        ClipJob crashed = work.claim().orElseThrow();
        var objects = first.getBean(ClipObjectStore.class);
        String firstId = objects.createOrRecover(crashed); // S3 accepted, process died before DB commit.
        String duplicate = s3.createMultipartUpload(b -> b.bucket(job.getBucket()).key(job.getObjectKey())).uploadId();
        String neighborKey = job.getObjectKey() + ".neighbor";
        String neighbor = s3.createMultipartUpload(b -> b.bucket(job.getBucket()).key(neighborKey)).uploadId();
        expire(crashed);
        processNext(second);
        String adopted = jobs.find(job.getId()).getUploadId();
        assertThat(adopted).isIn(firstId, duplicate);
        var active = s3.listMultipartUploads(b -> b.bucket(job.getBucket())).uploads();
        assertThat(active).extracting(u -> u.uploadId()).contains(adopted, neighbor);
        assertThat(active.stream().filter(u -> u.key().equals(job.getObjectKey()))).hasSize(1);
        uploads.cancel(VEHICLE, job.getId());
        processNext(second);
        assertThat(jobs.find(job.getId()).getState()).isEqualTo(ClipState.ABORTED);
        var remaining = s3.listMultipartUploads(b -> b.bucket(job.getBucket())).uploads();
        assertThat(remaining).extracting(u -> u.uploadId()).contains(neighbor).doesNotContain(firstId, duplicate);
    }

    @Test
    void completeAndKafkaAckCrashBoundariesReplayWithImmutableIdentity() throws Exception {
        ClipJob job = uploaded("complete-crash", "abc", "abc");
        ClipJob crashedVerification = work.claim().orElseThrow();
        var actual = first.getBean(ClipObjectStore.class).verify(crashedVerification, () -> true);
        assertThat(actual.failure()).isNull(); // Object committed and hashed, DB commit lost.
        expire(crashedVerification);
        processNext(second);
        assertThat(jobs.find(job.getId()).getState()).isEqualTo(ClipState.STORED);
        ClipJob crashedPublish = work.claim().orElseThrow();
        ClipOutbox outbox = work.outbox(job.getId());
        byte[] immutablePayload = outbox.getPayload();
        first.getBean(ClipReferenceProducer.class).send(outbox); // Broker ACK was received; DB update lost.
        assertThat(jobs.find(job.getId()).getState()).isEqualTo(ClipState.STORED);
        expire(crashedPublish);
        processNext(second);
        assertThat(jobs.find(job.getId()).getState()).isEqualTo(ClipState.COMPLETED);
        var duplicates = recordsFor(job.getId(), 2);
        assertThat(duplicates).hasSize(2);
        for (var record : duplicates) {
            assertThat(record.value()).isEqualTo(immutablePayload);
            assertThat(header(record, "boot_id")).isEqualTo("clip-" + job.getId());
            assertThat(header(record, "producer_origin")).isEqualTo("clip-upload");
        }
    }

    @Test
    void invalidS3ManifestFailsPermanentlyWithoutPublishing() {
        var job = createJob(request("invalid-manifest", "abc"));
        processNext(first);
        var ready = jobs.find(job.getId());
        uploads.complete(VEHICLE, job.getId(), new ClipApi.Complete(ready.getUploadId(),
                List.of(new ClipApi.Part(1, "0123456789abcdef0123456789abcdef"))));
        processNext(second);
        var failed = jobs.find(job.getId());
        assertThat(failed.getState()).isEqualTo(ClipState.FAILED);
        assertThat(failed.getError()).isEqualTo("object_store_InvalidPart");
        assertThat(work.outbox(job.getId())).isNull();
    }

    @Test
    void mismatchRetainsActualDigestAndNeverEmitsReference() {
        ClipJob job = uploaded("mismatch", "abc", "xyz");
        processNext(second);
        ClipJob failed = jobs.find(job.getId());
        assertThat(failed.getState()).isEqualTo(ClipState.FAILED);
        assertThat(failed.getActualSha256()).isEqualTo(request("actual", "xyz").sha256());
        assertThat(failed.getError()).isEqualTo("sha256_mismatch");
        assertThat(work.outbox(job.getId())).isNull();
    }

    @Test
    void cancellationAndCompletionRaceHasExactlyOneWinner() throws Exception {
        ClipJob job = createJob(request("cancel-race", "abc"));
        processNext(first);
        ClipJob ready = jobs.find(job.getId());
        var etag = s3.uploadPart(b -> b.bucket(ready.getBucket()).key(ready.getObjectKey()).uploadId(ready.getUploadId()).partNumber(1),
                RequestBody.fromString("abc")).eTag();
        var gate = new CountDownLatch(1);
        try (var executor = Executors.newFixedThreadPool(2)) {
            var cancel = executor.submit(() -> race(gate, () -> uploads.cancel(VEHICLE, job.getId())));
            var complete = executor.submit(() -> race(gate,
                    () -> other.complete(VEHICLE, job.getId(), new ClipApi.Complete(ready.getUploadId(), List.of(new ClipApi.Part(1, etag))))));
            gate.countDown();
            assertThat(List.of(cancel.get(), complete.get())).containsExactlyInAnyOrder(true, false);
        }
        assertThat(jobs.find(job.getId()).getState()).isIn(ClipState.ABORTING, ClipState.VERIFYING);
        processNext(first);
        assertThat(jobs.find(job.getId()).getState()).isIn(ClipState.ABORTED, ClipState.STORED);
    }

    @Test
    void cancelDuringCreatePreservesLeaseUntilOutstandingCreateCanBeReconciled() {
        ClipJob job = createJob(request("cancel-create", "abc"));
        ClipJob inFlight = work.claim().orElseThrow();
        uploads.cancel(VEHICLE, job.getId());
        assertThat(otherWork.claim()).isEmpty();
        String late = first.getBean(ClipObjectStore.class).createOrRecover(inFlight);
        assertThat(work.uploading(inFlight, late)).isFalse();
        expire(inFlight);
        processNext(second);
        assertThat(jobs.find(job.getId()).getState()).isEqualTo(ClipState.ABORTED);
        assertThat(s3.listMultipartUploads(b -> b.bucket(job.getBucket()).prefix(job.getObjectKey())).uploads()).isEmpty();
    }

    @Test
    void autonomousWorkersAdvanceDurableQueueWithoutRequestThreadProcessing() throws Exception {
        // Leave only the worker's own MQTT subscriber on the shared topic.
        second.close();
        first.close();
        try (var automatic = application(true)) {
            var jobs = automatic.getBean(ClipJobRepository.class);
            var s3 = automatic.getBean(S3Client.class);
            var accepted = call(vehicle1, "POST", "", request("automatic", "background"));
            assertThat(accepted.statusCode()).isEqualTo(200);
            String id = tree(accepted).get("id").asString();
            await().atMost(Duration.ofSeconds(10)).until(() -> jobs.find(id).getState() == ClipState.UPLOADING);
            ClipJob ready = jobs.find(id);
            var etag = s3.uploadPart(b -> b.bucket(ready.getBucket()).key(ready.getObjectKey())
                    .uploadId(ready.getUploadId()).partNumber(1), RequestBody.fromString("background")).eTag();
            assertThat(call(vehicle1, "POST", "/" + id + "/complete",
                    new ClipApi.Complete(ready.getUploadId(), List.of(new ClipApi.Part(1, etag)))).statusCode()).isEqualTo(200);
            await().atMost(Duration.ofSeconds(15)).until(() -> jobs.find(id).getState() == ClipState.COMPLETED);
            assertThat(jobs.outbox(id).getPublishedAt()).isNotNull();
        } finally {
            startInstances();
        }
    }

    @Test
    void multipartManifestCannotSkipDuplicateOrChangeAlreadyAcceptedParts() {
        byte[] bytes = new byte[5 * 1024 * 1024 + 3];
        new Random(1).nextBytes(bytes);
        var request = new ClipApi.Create("multipart", 1, 2, bytes.length,
                HexFormat.of().formatHex(ClipJson.digest().digest(bytes)), 5 * 1024 * 1024,
                null, List.of("lidar"), 1, Map.of());
        ClipJob job = createJob(request);
        processNext(first);
        ClipJob ready = jobs.find(job.getId());
        var parts = new ArrayList<ClipApi.Part>();
        for (int number = 1; number <= 2; number++) {
            int n = number;
            byte[] part = Arrays.copyOfRange(bytes, (number - 1) * 5 * 1024 * 1024,
                    Math.min(number * 5 * 1024 * 1024, bytes.length));
            var etag = s3.uploadPart(b -> b.bucket(ready.getBucket()).key(ready.getObjectKey()).uploadId(ready.getUploadId()).partNumber(n),
                    RequestBody.fromBytes(part)).eTag();
            parts.add(new ClipApi.Part(number, etag));
        }
        assertThatThrownBy(() -> uploads.complete(VEHICLE, job.getId(), new ClipApi.Complete(ready.getUploadId(), List.of(parts.getFirst()))))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> uploads.complete(VEHICLE, job.getId(),
                new ClipApi.Complete(ready.getUploadId(), List.of(parts.getFirst(), parts.getFirst())))).isInstanceOf(IllegalArgumentException.class);
        uploads.complete(VEHICLE, job.getId(), new ClipApi.Complete(ready.getUploadId(), parts.reversed()));
        other.complete(VEHICLE, job.getId(), new ClipApi.Complete(ready.getUploadId(), parts));
        assertThatThrownBy(() -> other.complete(VEHICLE, job.getId(),
                new ClipApi.Complete(ready.getUploadId(), List.of(new ClipApi.Part(1, "different"), parts.getLast()))))
                .isInstanceOf(ClipConflict.class);
        processNext(second);
        assertThat(jobs.find(job.getId()).getState()).isEqualTo(ClipState.STORED);
        assertThat(jobs.find(job.getId()).getActualSizeBytes()).isEqualTo(bytes.length);
    }

    @Test
    void expiredMultipartRestartsUploadingGenerationAndRejectsOldCompletion() {
        ClipJob job = createJob(request("expired-uploading", "abc"));
        processNext(first);
        ClipJob old = jobs.find(job.getId());
        s3.abortMultipartUpload(b -> b.bucket(old.getBucket()).key(old.getObjectKey()).uploadId(old.getUploadId()));
        clipJdbc().update("UPDATE clip_upload_jobs SET next_attempt=clock_timestamp() WHERE id=?", job.getId());
        processNext(second);
        ClipJob restarted = jobs.find(job.getId());
        assertThat(restarted.getState()).isEqualTo(ClipState.UPLOADING);
        assertThat(restarted.getUploadId()).isNotEqualTo(old.getUploadId());
        assertThatThrownBy(() -> uploads.complete(VEHICLE, job.getId(),
                new ClipApi.Complete(old.getUploadId(), List.of(new ClipApi.Part(1, "stale")))))
                .isInstanceOf(ClipConflict.class);
        finishRestarted(restarted);
    }

    @Test
    void expiredMultipartDuringVerificationReturnsToUploadingWithFreshGeneration() {
        ClipJob old = uploaded("expired-verifying", "abc", "abc");
        s3.abortMultipartUpload(b -> b.bucket(old.getBucket()).key(old.getObjectKey()).uploadId(old.getUploadId()));
        processNext(second);
        ClipJob restarted = jobs.find(old.getId());
        assertThat(restarted.getState()).isEqualTo(ClipState.UPLOADING);
        assertThat(restarted.getUploadId()).isNotEqualTo(old.getUploadId());
        assertThat(restarted.getCompleteParts()).isNull();
        assertThat(work.outbox(old.getId())).isNull();
        finishRestarted(restarted);
    }

    private void finishRestarted(ClipJob restarted) {
        var etag = s3.uploadPart(b -> b.bucket(restarted.getBucket()).key(restarted.getObjectKey())
                .uploadId(restarted.getUploadId()).partNumber(1), RequestBody.fromString("abc")).eTag();
        uploads.complete(VEHICLE, restarted.getId(), new ClipApi.Complete(restarted.getUploadId(), List.of(new ClipApi.Part(1, etag))));
        processNext(first);
        processNext(second);
        assertThat(jobs.find(restarted.getId()).getState()).isEqualTo(ClipState.COMPLETED);
        assertThat(ClipJson.MAPPER.readTree(work.outbox(restarted.getId()).getHeaders()).get("boot_id").asString())
                .isEqualTo("clip-" + restarted.getId());
    }

    private boolean race(CountDownLatch gate, Callable<ClipApi.View> action) throws Exception {
        gate.await();
        try { action.call(); return true; }
        catch (ClipConflict conflict) { return false; }
    }

    private ClipJob createJob(ClipApi.Create request) {
        return jobs.find(uploads.create(VEHICLE, request).id());
    }

    private ClipJob uploaded(String requestId, String expected, String content) {
        ClipJob job = createJob(request(requestId, expected));
        processNext(first);
        ClipJob ready = jobs.find(job.getId());
        String etag = s3.uploadPart(b -> b.bucket(ready.getBucket()).key(ready.getObjectKey()).uploadId(ready.getUploadId()).partNumber(1),
                RequestBody.fromString(content)).eTag();
        uploads.complete(VEHICLE, job.getId(), new ClipApi.Complete(ready.getUploadId(), List.of(new ClipApi.Part(1, etag))));
        return jobs.find(job.getId());
    }

    private void processNext(ConfigurableApplicationContext context) {
        context.getBean(ClipWorker.class).process(context.getBean(ClipWorkService.class).claim().orElseThrow());
    }

    private void expire(ClipJob job) {
        clipJdbc().update("UPDATE clip_upload_jobs SET lease_until=clock_timestamp()-interval '1 second' WHERE id=?", job.getId());
    }

    private List<ConsumerRecord<byte[], byte[]>> recordsFor(String id, int expected) {
        var config = new HashMap<String, Object>();
        config.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        config.put(ConsumerConfig.GROUP_ID_CONFIG, "clip-test-" + UUID.randomUUID());
        config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        config.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        try (var consumer = new KafkaConsumer<byte[], byte[]>(config)) {
            consumer.assign(List.of(new TopicPartition("telemetry.records", 0)));
            consumer.seekToBeginning(consumer.assignment());
            var found = new ArrayList<ConsumerRecord<byte[], byte[]>>();
            await().atMost(Duration.ofSeconds(30)).until(() -> {
                consumer.poll(Duration.ofMillis(250)).forEach(record -> {
                    if (("clip-" + id).equals(header(record, "boot_id"))) found.add(record);
                });
                return found.size() >= expected;
            });
            return found;
        }
    }

    private static String header(ConsumerRecord<byte[], byte[]> record, String key) {
        var header = record.headers().lastHeader(key);
        return header == null ? null : new String(header.value(), StandardCharsets.UTF_8);
    }

    private ClipApi.Create request(String id, String content) {
        byte[] data = content.getBytes(StandardCharsets.UTF_8);
        return new ClipApi.Create(id, 1_800_000_000_000_000L, 1_800_000_001_000_000L, data.length,
                HexFormat.of().formatHex(ClipJson.digest().digest(data)), 16L * 1024 * 1024,
                null, List.of("lidar"), 1, Map.of("lidar", "{\"sensor\":true}"));
    }

    private Result call(MqttClient client, String method, String path, Object body)
            throws Exception {
        String[] parts = path.replaceFirst("^/", "").split("/");
        String operation = path.isEmpty() ? "create" : method.equals("GET") ? "status" : method.equals("DELETE") ? "cancel"
                : parts[1].replace('-', '_');
        String correlation = UUID.randomUUID().toString();
        var envelope = new HashMap<String, Object>();
        envelope.put("version", 1); envelope.put("correlation_id", correlation); envelope.put("operation", operation);
        envelope.put("job_id", path.isEmpty() ? null : parts[0]); envelope.put("body", body == null ? Map.of() : body);
        byte[] wire = json.write(envelope).getBytes(StandardCharsets.UTF_8);
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (System.nanoTime() < deadline) {
            client.publish("fleet/v1/" + client.getClientId() + "/clip/request", wire, 1, false);
            byte[] response = replies.get(client).poll(1, TimeUnit.SECONDS);
            if (response == null) continue;
            var value = ClipJson.MAPPER.readTree(response);
            if (correlation.equals(value.path("correlation_id").asString()))
                return new Result(value.get("status").asInt(), value.get("data").toString());
        }
        throw new AssertionError("MQTT application reply timed out");
    }

    private record Result(int statusCode, String body) { }
    private tools.jackson.databind.JsonNode tree(Result response) { return ClipJson.MAPPER.readTree(response.body()); }

    private ConfigurableApplicationContext application() {
        return application(false);
    }

    private ConfigurableApplicationContext application(boolean workers) {
        String service = first == null || !first.isActive() ? "clip-service" : "clip-service-2";
        return new SpringApplicationBuilder(ApiApplication.class).run(
                "--fleetsentinel.postgres.url=" + postgres.getJdbcUrl(), "--fleetsentinel.postgres.username=" + postgres.getUsername(),
                "--fleetsentinel.postgres.password=" + postgres.getPassword(), "--spring.kafka.bootstrap-servers=" + kafka.getBootstrapServers(),
                "--server.port=0", "--management.server.port=0", "--fleetsentinel.clips.enabled=true",
                "--spring.kafka.listener.auto-startup=false",
                "--management.endpoint.health.group.readiness.include=readinessState,postgres",
                "--fleetsentinel.clips.mqtt.enabled=true",
                "--fleetsentinel.clips.mqtt.uri=ssl://localhost:" + broker.getMappedPort(8883),
                "--fleetsentinel.clips.mqtt.client-id=" + service,
                "--fleetsentinel.clips.mqtt.pki-directory=" + mqttPki,
                "--fleetsentinel.clips.worker-enabled=" + workers, "--fleetsentinel.object-store.bucket=clip-test",
                "--fleetsentinel.object-store.endpoint=http://" + minio.getHost() + ":" + minio.getMappedPort(9000),
                "--fleetsentinel.object-store.path-style-access=true", "--fleetsentinel.object-store.credentials-mode=static",
                "--fleetsentinel.object-store.access-key=testaccess", "--fleetsentinel.object-store.secret-key=testsecret123",
                "--spring.main.banner-mode=off", "--logging.level.root=WARN");
    }

    private SSLContext mqttTls(String vehicle) throws Exception {
        var certificates = CertificateFactory.getInstance("X.509");
        var ca = certificates.generateCertificate(Files.newInputStream(mqttPki.resolve("ca.crt")));
        KeyStore trust = KeyStore.getInstance(KeyStore.getDefaultType()); trust.load(null);
        trust.setCertificateEntry("ca", ca);
        var tm = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm()); tm.init(trust);
        KeyManager[] keyManagers = null;
        if (vehicle != null) {
            var directory = mqttPki;
            String pem = Files.readString(directory.resolve(vehicle + ".key"))
                    .replace("-----BEGIN PRIVATE KEY-----", "").replace("-----END PRIVATE KEY-----", "").replaceAll("\\s", "");
            var key = KeyFactory.getInstance("RSA").generatePrivate(new PKCS8EncodedKeySpec(Base64.getDecoder().decode(pem)));
            var certificate = certificates.generateCertificate(Files.newInputStream(directory.resolve(vehicle + ".crt")));
            KeyStore keys = KeyStore.getInstance(KeyStore.getDefaultType()); keys.load(null);
            keys.setKeyEntry("vehicle", key, new char[0], new java.security.cert.Certificate[]{certificate, ca});
            var km = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm()); km.init(keys, new char[0]);
            keyManagers = km.getKeyManagers();
        }
        var ssl = SSLContext.getInstance("TLS"); ssl.init(keyManagers, tm.getTrustManagers(), null);
        return ssl;
    }
    private void awaitBrokerListener() {
        await().atMost(Duration.ofSeconds(30)).ignoreExceptions().until(() -> {
            var listeners = broker.execInContainer("/opt/emqx/bin/emqx", "ctl", "listeners");
            return listeners.getExitCode() == 0 && listeners.getStdout().lines()
                    .anyMatch(line -> line.contains("running") && line.endsWith(": true"));
        });
    }

    private MqttClient mqttClient(String vehicle) throws Exception {
        String id = vehicle == null ? "anonymous" : vehicle;
        var client = new MqttClient("ssl://localhost:" + broker.getMappedPort(8883), id, new MemoryPersistence());
        var queue = new LinkedBlockingQueue<byte[]>();
        client.setCallback(new MqttCallback() {
            public void connectionLost(Throwable cause) { }
            public void deliveryComplete(IMqttDeliveryToken token) { }
            public void messageArrived(String topic, MqttMessage message) { queue.offer(message.getPayload()); }
        });
        var options = new MqttConnectOptions();
        options.setSocketFactory(mqttTls(vehicle).getSocketFactory()); options.setConnectionTimeout(3);
        try { client.connect(options); } catch (MqttException e) { client.close(); throw e; }
        client.subscribe("fleet/v1/" + id + "/clip/response", 1);
        replies.put(client, queue);
        return client;
    }

}
