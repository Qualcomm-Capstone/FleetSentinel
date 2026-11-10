package io.fleetsentinel.gateway.clip;

import io.fleetsentinel.gateway.proto.SegmentRef;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(name = "fleetsentinel.clips.enabled", havingValue = "true", matchIfMissing = true)
public class ClipReferenceEncoder {
    byte[] encode(ClipJob job, ClipApi.Create request, String digest) {
        var ref = SegmentRef.newBuilder()
                .setSegmentId(job.id)
                .setBlobUri("s3://" + job.bucket + "/" + job.objectKey)
                .setTStart(request.tStartUs())
                .setTEnd(request.tEndUs())
                .addAllSensorChannels(request.sensorChannels())
                .setSizeBytes(request.sizeBytes())
                .setChecksum(digest)
                .setSampleCount(request.sampleCount())
                .setState(SegmentRef.State.UPLOADED)
                .putAllCalibration(request.calibration());
        if (request.sceneId() != null) ref.setSceneId(request.sceneId());
        return ref.build().toByteArray();
    }
}
