package io.fleetsentinel.api.clip.model;

import jakarta.persistence.*;
import java.time.Instant;
import java.util.UUID;
import lombok.AccessLevel;
import lombok.Getter;
import lombok.NoArgsConstructor;

@Entity
@Table(name = "clip_upload_jobs", uniqueConstraints = @UniqueConstraint(columnNames = {"vehicle_id", "request_id"}))
@Getter
@NoArgsConstructor(access = AccessLevel.PROTECTED)
public class ClipJob {
    @Id @Column(length = 26) private String id;
    @Version private long version;
    @Column(name = "vehicle_id", nullable = false, length = 64) private String vehicleId;
    @Column(name = "request_id", nullable = false, length = 160) private String requestId;
    @Column(nullable = false, length = 64) private String fingerprint;
    @Column(nullable = false, columnDefinition = "text") private String metadata;
    @Column(nullable = false) private String bucket;
    @Column(name = "object_key", nullable = false, columnDefinition = "text") private String objectKey;
    @Enumerated(EnumType.STRING) @Column(nullable = false, length = 24) private ClipState state;
    @Column(name = "upload_id", columnDefinition = "text") private String uploadId;
    @Column(name = "complete_parts", columnDefinition = "text") private String completeParts;
    @Column(name = "actual_sha256", length = 64) private String actualSha256;
    @Column(name = "actual_size_bytes") private Long actualSizeBytes;
    @Column(name = "lease_token", length = 36) private String leaseToken;
    @Column(name = "lease_until") private Instant leaseUntil;
    @Column(name = "next_attempt", nullable = false) private Instant nextAttempt;
    @Column(name = "created_at", nullable = false) private Instant createdAt;
    @Column(name = "updated_at", nullable = false) private Instant updatedAt;
    @Column(nullable = false) private int attempts;
    @Column(columnDefinition = "text") private String error;

    public ClipJob(String id, String vehicleId, String requestId, String fingerprint, String metadata,
                   String bucket, String objectKey) {
        this.id = id;
        this.vehicleId = vehicleId;
        this.requestId = requestId;
        this.fingerprint = fingerprint;
        this.metadata = metadata;
        this.bucket = bucket;
        this.objectKey = objectKey;
        this.state = ClipState.CREATING;
    }

    public String blobUri() { return "s3://" + bucket + "/" + objectKey; }

    public void requireGeneration(String generation) {
        if (!generation.equals(uploadId)) throw new ClipConflict("upload_id changed. Refresh job and re-upload all parts");
    }

    public void complete(String manifest, Instant now) {
        if (completeParts != null) {
            if (!completeParts.equals(manifest)) throw new ClipConflict("complete parts differ from the accepted manifest");
            return;
        }
        if (state != ClipState.UPLOADING) throw new ClipConflict("upload is not ready to complete");
        completeParts = manifest;
        transition(ClipState.VERIFYING);
        nextAttempt = updatedAt = now;
    }

    public void cancel(Instant now) {
        if (state == ClipState.ABORTING || state == ClipState.ABORTED) return;
        if (state != ClipState.CREATING && state != ClipState.UPLOADING)
            throw new ClipConflict("verification has started. Cancellation is no longer allowed");
        // An outstanding S3 create must finish before cleanup, so keep the old lease.
        transition(ClipState.ABORTING);
        nextAttempt = updatedAt = now;
    }

    public void claim(Instant now, long leaseSeconds) {
        leaseToken = UUID.randomUUID().toString();
        renew(now, leaseSeconds);
    }

    public boolean ownedBy(ClipJob claim, Instant now) {
        return leaseToken != null && leaseToken.equals(claim.leaseToken) && state == claim.state
                && leaseUntil != null && leaseUntil.isAfter(now);
    }

    public void renew(Instant now, long leaseSeconds) {
        leaseUntil = now.plusSeconds(leaseSeconds);
        updatedAt = now;
    }

    public void release(Instant now) {
        leaseUntil = null;
        leaseToken = null;
        updatedAt = now;
    }

    public void uploading(String generation, Instant now) {
        requireState(ClipState.CREATING);
        continueUpload(generation, now);
    }

    public void reconciled(Instant now) {
        requireState(ClipState.UPLOADING);
        continueUpload(uploadId, now);
    }

    private void continueUpload(String generation, Instant now) {
        transition(ClipState.UPLOADING);
        uploadId = generation;
        nextAttempt = now.plusSeconds(60);
    }

    /** An expired multipart transfer can restart without changing the accepted clip identity. */
    public void restart(String generation, Instant now) {
        if (state != ClipState.UPLOADING && state != ClipState.VERIFYING)
            throw new IllegalStateException("only an unverified transfer can restart");
        continueUpload(generation, now);
        completeParts = null;
        error = "multipart_expired_restarted";
    }

    public void verified(String digest, long bytes, String failure, Instant now) {
        requireState(ClipState.VERIFYING);
        actualSha256 = digest;
        actualSizeBytes = bytes;
        transition(failure == null ? ClipState.STORED : ClipState.FAILED);
        error = failure;
        nextAttempt = now;
    }

    public void published() {
        requireState(ClipState.STORED);
        transition(ClipState.COMPLETED);
    }

    public void aborted() {
        requireState(ClipState.ABORTING);
        transition(ClipState.ABORTED);
    }

    public void retry(String reason, boolean terminal, Instant now) {
        error = reason;
        if (terminal) state = ClipState.FAILED;
        else {
            nextAttempt = now.plusSeconds(Math.min(300, 2L << Math.min(attempts, 8)));
            attempts++;
        }
    }

    private void transition(ClipState next) {
        state = next;
        attempts = 0;
        error = null;
    }

    private void requireState(ClipState expected) {
        if (state != expected) throw new IllegalStateException("expected " + expected + ", got " + state);
    }
}
