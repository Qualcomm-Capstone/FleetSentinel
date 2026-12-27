package io.fleetsentinel.api.clip.model;

import jakarta.persistence.*;
import java.time.Instant;
import lombok.AccessLevel;
import lombok.Getter;
import lombok.NoArgsConstructor;

@Entity
@Table(name = "clip_upload_outbox")
@Getter
@NoArgsConstructor(access = AccessLevel.PROTECTED)
public class ClipOutbox {
    @Id @Column(name = "job_id", length = 26) private String jobId;
    @Column(nullable = false, updatable = false) private String topic;
    @Column(name = "record_key", nullable = false, updatable = false) private String recordKey;
    @Column(nullable = false, updatable = false, columnDefinition = "text") private String headers;
    @Column(nullable = false, updatable = false, columnDefinition = "bytea") private byte[] payload;
    @Column(name = "created_at", nullable = false, updatable = false) private Instant createdAt;
    @Column(name = "published_at") private Instant publishedAt;

    public ClipOutbox(String jobId, String topic, String recordKey, String headers, byte[] payload, Instant createdAt) {
        this.jobId = jobId;
        this.topic = topic;
        this.recordKey = recordKey;
        this.headers = headers;
        this.payload = payload.clone();
        this.createdAt = createdAt;
    }

    public byte[] getPayload() { return payload.clone(); }

    public void published(Instant now) { publishedAt = now; }
}
