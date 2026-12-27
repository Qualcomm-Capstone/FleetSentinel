package io.fleetsentinel.api.clip.application;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.*;

import io.fleetsentinel.api.clip.config.ClipProperties;
import io.fleetsentinel.api.clip.messaging.producer.ClipReferenceEncoder;
import io.fleetsentinel.api.clip.model.ClipJob;
import io.fleetsentinel.api.clip.model.ClipState;
import io.fleetsentinel.api.clip.repository.ClipJobRepository;
import java.time.Instant;
import org.junit.jupiter.api.Test;

class ClipWorkServiceTest {
    private final ClipJobRepository jobs = mock(ClipJobRepository.class);
    private final ClipReferenceEncoder encoder = mock(ClipReferenceEncoder.class);
    private final ClipWorkService work = new ClipWorkService(jobs, new ClipProperties(), encoder);

    @Test void expiredVerificationCannotCreateAnOutboxOrRenewTheLease() {
        var job = new ClipJob("job", "vehicle", "request", "fingerprint", "{}", "bucket", "key");
        job.uploading("upload", Instant.EPOCH);
        job.complete("parts", Instant.EPOCH);
        job.claim(Instant.EPOCH, 60);
        when(jobs.lock(job.getId())).thenReturn(job);
        when(jobs.now()).thenReturn(Instant.EPOCH.plusSeconds(60));
        assertThat(work.renew(job)).isFalse();
        assertThat(work.verified(job, "a".repeat(64), 100, null)).isFalse();
        assertThat(job.getState()).isEqualTo(ClipState.VERIFYING);
        assertThat(job.getActualSha256()).isNull();
        verifyNoInteractions(encoder);
        verify(jobs, never()).addOutbox(any());
    }
}
