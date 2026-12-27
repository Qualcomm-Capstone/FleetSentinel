package io.fleetsentinel.api.clip.application;

import io.fleetsentinel.api.clip.config.ClipProperties;
import io.fleetsentinel.api.clip.messaging.producer.ClipReferenceEncoder;
import io.fleetsentinel.api.clip.model.ClipJob;
import io.fleetsentinel.api.clip.model.ClipOutbox;
import io.fleetsentinel.api.clip.repository.ClipJobRepository;
import java.time.Instant;
import java.util.Optional;
import java.util.function.BiConsumer;
import lombok.RequiredArgsConstructor;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/** Short transactions fence stale workers and commit verification with the immutable outbox entry. */
@Service
@RequiredArgsConstructor
@Transactional("clipTransactionManager")
@ConditionalOnProperty(name = "fleetsentinel.clips.enabled", havingValue = "true")
public class ClipWorkService {
    private final ClipJobRepository jobs;
    private final ClipProperties properties;
    private final ClipReferenceEncoder encoder;

    public Optional<ClipJob> claim() {
        var claim = jobs.lockNextDue();
        claim.ifPresent(job -> job.claim(jobs.now(), properties.getLeaseSeconds()));
        return claim;
    }

    public boolean renew(ClipJob claim) {
        ClipJob job = jobs.lock(claim.getId());
        Instant now = jobs.now();
        if (job == null || !job.ownedBy(claim, now)) return false;
        job.renew(now, properties.getLeaseSeconds());
        return true;
    }

    public boolean uploading(ClipJob claim, String uploadId) {
        return finish(claim, (job, now) -> job.uploading(uploadId, now));
    }

    public boolean reconciled(ClipJob claim) {
        return finish(claim, ClipJob::reconciled);
    }

    public boolean restarted(ClipJob claim, String uploadId) {
        return finish(claim, (job, now) -> job.restart(uploadId, now));
    }

    public boolean verified(ClipJob claim, String digest, long size, String failure) {
        return finish(claim, (job, now) -> {
            job.verified(digest, size, failure, now);
            if (failure == null) jobs.addOutbox(encoder.encode(job, now));
        });
    }

    public ClipOutbox outbox(String id) {
        return jobs.outbox(id);
    }

    public boolean published(ClipJob claim) {
        return finish(claim, (job, now) -> {
            ClipOutbox outbox = jobs.outbox(job.getId());
            if (outbox == null) throw new IllegalStateException("missing durable clip outbox");
            outbox.published(now);
            job.published();
        });
    }

    public boolean aborted(ClipJob claim) {
        return finish(claim, (job, now) -> job.aborted());
    }

    public boolean retry(ClipJob claim, String reason, boolean terminal) {
        return finish(claim, (job, now) -> job.retry(reason, terminal, now));
    }

    private boolean finish(ClipJob claim, BiConsumer<ClipJob, Instant> transition) {
        ClipJob job = jobs.lock(claim.getId());
        Instant now = jobs.now();
        if (job == null || !job.ownedBy(claim, now)) return false;
        transition.accept(job, now);
        job.release(now);
        return true;
    }
}
