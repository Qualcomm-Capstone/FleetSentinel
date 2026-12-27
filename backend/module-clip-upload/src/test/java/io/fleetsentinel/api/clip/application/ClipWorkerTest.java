package io.fleetsentinel.api.clip.application;

import static org.mockito.Mockito.*;

import io.fleetsentinel.api.clip.config.ClipProperties;
import io.fleetsentinel.api.clip.messaging.producer.ClipReferenceProducer;
import io.fleetsentinel.api.clip.model.ClipJob;
import io.fleetsentinel.api.clip.model.ClipOutbox;
import io.fleetsentinel.api.clip.storage.ClipObjectStore;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Instant;
import java.util.concurrent.TimeoutException;
import org.junit.jupiter.api.Test;

class ClipWorkerTest {
    @Test void aKafkaTimeoutLeavesTheOutboxAvailableForRetry() throws Exception {
        var job = new ClipJob("job", "vehicle", "request", "fingerprint", "{}", "bucket", "key");
        job.uploading("upload", Instant.EPOCH);
        job.complete("parts", Instant.EPOCH);
        job.verified("sha256", 10, null, Instant.EPOCH);
        var work = mock(ClipWorkService.class);
        var storage = mock(ClipObjectStore.class);
        var producer = mock(ClipReferenceProducer.class);
        var outbox = mock(ClipOutbox.class);
        when(work.outbox(job.getId())).thenReturn(outbox);
        doThrow(new TimeoutException()).when(producer).send(outbox);

        var worker = new ClipWorker(work, storage, producer, new ClipProperties(), new SimpleMeterRegistry());
        try {
            worker.process(job);
        } finally {
            worker.stop();
        }
        verify(work).retry(job, "retryable_TimeoutException", false);
        verify(work, never()).published(job);
        verifyNoInteractions(storage);
    }
}
