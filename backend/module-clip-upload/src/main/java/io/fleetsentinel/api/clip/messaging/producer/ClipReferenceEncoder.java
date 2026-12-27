package io.fleetsentinel.api.clip.messaging.producer;

import io.fleetsentinel.api.clip.config.ClipProperties;
import io.fleetsentinel.api.clip.dto.ClipJson;
import io.fleetsentinel.api.clip.model.ClipJob;
import io.fleetsentinel.api.clip.model.ClipOutbox;
import io.fleetsentinel.gateway.proto.SegmentRef;
import java.time.Instant;
import java.util.Map;
import lombok.RequiredArgsConstructor;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
@ConditionalOnProperty(name = "fleetsentinel.clips.enabled", havingValue = "true")
public class ClipReferenceEncoder {
    private final ClipProperties properties;
    private final ClipJson json = new ClipJson();

    public ClipOutbox encode(ClipJob job, Instant now) {
        var request = json.read(job.getMetadata());
        var ref = SegmentRef.newBuilder()
                .setSegmentId(job.getId())
                .setBlobUri(job.blobUri())
                .setTStart(request.tStartUs())
                .setTEnd(request.tEndUs())
                .addAllSensorChannels(request.sensorChannels())
                .setSizeBytes(request.sizeBytes())
                .setChecksum(job.getActualSha256())
                .setSampleCount(request.sampleCount())
                .setState(SegmentRef.State.UPLOADED)
                .putAllCalibration(request.calibration());
        if (request.sceneId() != null) ref.setSceneId(request.sceneId());
        String headers = json.write(Map.of("vehicle_id", job.getVehicleId(), "boot_id", "clip-" + job.getId(),
                "seq", "0", "kind", "RECORD_KIND_SEGMENT_REF", "producer_origin", "clip-upload",
                "payload_format", "protobuf-v1"));
        return new ClipOutbox(job.getId(), properties.getTopic(), job.getVehicleId(), headers, ref.build().toByteArray(), now);
    }
}
