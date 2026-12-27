package io.fleetsentinel.api.clip.application;

import io.fleetsentinel.api.clip.config.ClipProperties;
import io.fleetsentinel.api.clip.messaging.producer.ClipReferenceProducer;
import io.fleetsentinel.api.clip.model.ClipJob;
import io.fleetsentinel.api.clip.model.ClipOutbox;
import io.fleetsentinel.api.clip.model.ClipState;
import io.fleetsentinel.api.clip.storage.ClipObjectStore;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

/** Two workers per instance, no in-memory backlog; the database is the durable queue. */
@Component
@RequiredArgsConstructor
@Slf4j
@ConditionalOnProperty(name = "fleetsentinel.clips.enabled", havingValue = "true")
public class ClipWorker {
    private final ClipWorkService work;
    private final ClipObjectStore objects;
    private final ClipReferenceProducer references;
    private final ClipProperties properties;
    private final MeterRegistry meters;
    private final Semaphore slots = new Semaphore(2);
    private final ExecutorService workers = Executors.newFixedThreadPool(2,
            Thread.ofPlatform().name("clip-worker-", 0).factory());
    private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(2,
            Thread.ofPlatform().name("clip-control-", 0).factory());

    @PostConstruct
    void start() {
        Gauge.builder("clip.worker.active", slots, permits -> 2 - permits.availablePermits()).register(meters);
        for (ClipState state : ClipState.values()) meters.timer("clip.worker.duration", "state", state.name());
        if (properties.isWorkerEnabled()) scheduler.scheduleWithFixedDelay(
                this::poll, 0, properties.getWorkerPollIntervalMs(), TimeUnit.MILLISECONDS);
    }

    private void poll() {
        try {
            while (slots.tryAcquire()) {
                var claim = work.claim();
                if (claim.isEmpty()) { slots.release(); return; }
                try { workers.submit(() -> { try { process(claim.get()); } finally { slots.release(); } }); }
                catch (RejectedExecutionException e) { slots.release(); return; }
            }
        } catch (RuntimeException e) {
            // A failed claim must not permanently consume capacity or stop the scheduled task.
            if (slots.availablePermits() < 2 && !workers.isShutdown()) slots.release();
            log.warn("Clip queue polling failed: {}", e.getClass().getSimpleName());
        }
    }

    public void process(ClipJob claim) {
        var measurement = Timer.start(meters);
        String initialState = claim.getState().name();
        var alive = new AtomicBoolean(true);
        var heartbeat = scheduler.scheduleAtFixedRate(() -> {
            try { if (!work.renew(claim)) alive.set(false); }
            catch (RuntimeException e) { alive.set(false); }
        }, 10, 10, TimeUnit.SECONDS);
        try {
            switch (claim.getState()) {
                case CREATING -> work.uploading(claim, objects.createOrRecover(claim));
                case UPLOADING -> {
                    String uploadId = objects.reconcile(claim);
                    if (uploadId.equals(claim.getUploadId())) work.reconciled(claim);
                    else work.restarted(claim, uploadId);
                }
                case ABORTING -> { objects.abort(claim); work.aborted(claim); }
                case VERIFYING -> {
                    try {
                        var result = objects.verify(claim, alive::get);
                        work.verified(claim, result.digest(), result.size(), result.failure());
                    } catch (ClipObjectStore.MissingMultipartUpload expired) {
                        work.restarted(claim, objects.createOrRecover(claim));
                    }
                }
                case STORED -> {
                    ClipOutbox outbox = work.outbox(claim.getId());
                    if (outbox == null) throw new IllegalStateException("missing clip outbox");
                    references.send(outbox);
                    work.published(claim);
                }
                default -> throw new IllegalStateException("unexpected leased clip state");
            }
        } catch (Exception e) {
            if (e instanceof InterruptedException) Thread.currentThread().interrupt();
            boolean terminal = e instanceof ClipObjectStore.InvalidManifest;
            String reason = terminal ? e.getMessage() : "retryable_" + e.getClass().getSimpleName();
            log.warn("Clip work failed: id={} state={} reason={}", claim.getId(), claim.getState(), reason);
            try { work.retry(claim, reason, terminal); }
            catch (RuntimeException dbFailure) { log.warn("Clip retry persistence failed: id={}", claim.getId()); }
        } finally {
            heartbeat.cancel(false);
            measurement.stop(meters.timer("clip.worker.duration", "state", initialState));
        }
    }

    @PreDestroy
    void stop() {
        scheduler.shutdownNow();
        workers.shutdownNow();
        try { workers.awaitTermination(10, TimeUnit.SECONDS); }
        catch (InterruptedException e) { Thread.currentThread().interrupt(); }
    }
}
