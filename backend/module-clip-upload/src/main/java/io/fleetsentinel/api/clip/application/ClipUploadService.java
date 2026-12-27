package io.fleetsentinel.api.clip.application;

import io.fleetsentinel.api.clip.config.ObjectStoreProperties;
import io.fleetsentinel.api.clip.dto.ClipApi;
import io.fleetsentinel.api.clip.dto.ClipJson;
import io.fleetsentinel.api.clip.model.ClipConflict;
import io.fleetsentinel.api.clip.model.ClipJob;
import io.fleetsentinel.api.clip.model.ClipState;
import io.fleetsentinel.api.clip.repository.ClipJobRepository;
import io.fleetsentinel.api.clip.storage.ClipObjectStore;
import io.fleetsentinel.api.clip.storage.SegmentKey;
import java.util.Comparator;
import java.util.HashSet;
import lombok.RequiredArgsConstructor;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/** Vehicle-scoped commands. Part signing runs outside a database transaction. */
@Service
@RequiredArgsConstructor
@ConditionalOnProperty(name = "fleetsentinel.clips.enabled", havingValue = "true")
public class ClipUploadService {
    private final ClipJobRepository jobs;
    private final ObjectStoreProperties properties;
    private final ClipObjectStore objects;
    private final ClipJson json = new ClipJson();

    public ClipApi.View create(String vehicle, ClipApi.Create request) {
        request.validate(properties.getMinPartSizeBytes(), properties.getMaxParts());
        String metadata = json.write(request);
        String fingerprint = json.fingerprint(metadata);
        String id = ClipUlid.next();
        String key = SegmentKey.of(properties.getKeyPrefix(), vehicle, id, request.tStartUs());
        ClipJob job = jobs.insertOrGet(new ClipJob(id, vehicle, request.requestId(), fingerprint,
                metadata, properties.getBucket(), key));
        if (!job.getFingerprint().equals(fingerprint))
            throw new ClipConflict("request_id metadata differs from the accepted request");
        return view(job, request);
    }

    public ClipApi.View status(String vehicle, String id) {
        return view(owned(vehicle, jobs.find(id)));
    }

    public ClipApi.Urls partUrls(String vehicle, String id, ClipApi.UrlRequest request) {
        var numbers = request.partNumbers();
        ClipApi.require(numbers != null && numbers.size() <= 32, "request at most 32 part URLs at a time");
        ClipJob job = owned(vehicle, jobs.find(id));
        if (job.getState() != ClipState.UPLOADING) throw new ClipConflict("upload is not accepting parts");
        int count = json.read(job.getMetadata()).partCount();
        ClipApi.require(!numbers.isEmpty() && numbers.size() <= count && new HashSet<>(numbers).size() == numbers.size()
                        && numbers.stream().allMatch(n -> n != null && n >= 1 && n <= count),
                "part_numbers must be unique and within the clip's part count");
        return objects.urls(job, numbers);
    }

    @Transactional("clipTransactionManager")
    public ClipApi.View complete(String vehicle, String id, ClipApi.Complete request) {
        ClipJob job = owned(vehicle, jobs.lock(id));
        ClipApi.require(request.uploadId() != null && !request.uploadId().isBlank(), "upload_id is required");
        job.requireGeneration(request.uploadId());
        var metadata = json.read(job.getMetadata());
        ClipApi.validateParts(request.parts(), metadata.partCount());
        var manifest = new ClipApi.Complete(request.uploadId(), request.parts().stream()
                .sorted(Comparator.comparingInt(ClipApi.Part::partNumber)).toList());
        job.complete(json.write(manifest), jobs.now());
        return view(job, metadata);
    }

    @Transactional("clipTransactionManager")
    public ClipApi.View cancel(String vehicle, String id) {
        ClipJob job = owned(vehicle, jobs.lock(id));
        job.cancel(jobs.now());
        return view(job);
    }

    private ClipJob owned(String vehicle, ClipJob job) {
        if (job == null || !job.getVehicleId().equals(vehicle)) throw new NotFound();
        return job;
    }

    private ClipApi.View view(ClipJob job) {
        return view(job, json.read(job.getMetadata()));
    }

    private ClipApi.View view(ClipJob job, ClipApi.Create request) {
        return new ClipApi.View(job.getId(), job.getState(), job.getUploadId(), job.blobUri(),
                request.sizeBytes(), request.sha256(), request.partSizeBytes(), job.getError());
    }

    public static final class NotFound extends RuntimeException { }
}
