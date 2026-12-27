package io.fleetsentinel.api.clip.model;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;
import org.junit.jupiter.api.Test;

class ClipJobTest {
    private final ClipJob job = new ClipJob("job", "vehicle", "request", "fingerprint", "{}", "bucket", "key");

    @Test
    void healthyUploadAndReconciliationDoNotDelayTheFirstPublishRetry() {
        var now = Instant.EPOCH;
        job.claim(now, 60);
        job.uploading("upload", now);
        job.release(now);
        for (int i = 0; i < 4; i++) {
            now = job.getNextAttempt();
            job.claim(now, 60);
            job.reconciled(now);
            job.release(now);
        }
        job.complete("parts", now);
        job.claim(now, 60);
        job.verified("sha256", 10, null, now);
        job.release(now);
        job.claim(now, 60);
        assertThat(job.getAttempts()).isZero();

        job.retry("publish_failed", false, now);
        assertThat(job.getAttempts()).isOne();
        assertThat(job.getNextAttempt()).isEqualTo(now.plusSeconds(2));
        job.retry("publish_failed", false, now);
        assertThat(job.getNextAttempt()).isEqualTo(now.plusSeconds(4));
        job.published();
        assertThat(job.getAttempts()).isZero();
        assertThat(job.getError()).isNull();
    }

    @Test
    void aSuccessfulReconciliationResetsBackoffEvenWithinTheSameUpload() {
        job.uploading("upload", Instant.EPOCH);
        for (int i = 0; i < 12; i++) job.retry("network", false, Instant.EPOCH);
        assertThat(job.getNextAttempt()).isEqualTo(Instant.EPOCH.plusSeconds(300));
        job.reconciled(Instant.EPOCH);
        assertThat(job.getError()).isNull();
        assertThat(job.getAttempts()).isZero();
        job.retry("network", false, Instant.EPOCH);
        assertThat(job.getNextAttempt()).isEqualTo(Instant.EPOCH.plusSeconds(2));
    }
}
