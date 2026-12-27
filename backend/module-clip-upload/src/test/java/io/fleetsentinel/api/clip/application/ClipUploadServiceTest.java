package io.fleetsentinel.api.clip.application;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

import io.fleetsentinel.api.clip.config.ObjectStoreProperties;
import io.fleetsentinel.api.clip.dto.ClipApi;
import io.fleetsentinel.api.clip.dto.ClipJson;
import io.fleetsentinel.api.clip.model.ClipConflict;
import io.fleetsentinel.api.clip.model.ClipJob;
import io.fleetsentinel.api.clip.repository.ClipJobRepository;
import io.fleetsentinel.api.clip.storage.ClipObjectStore;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

class ClipUploadServiceTest {
    private final ClipJobRepository jobs = mock(ClipJobRepository.class);
    private final ClipObjectStore objects = mock(ClipObjectStore.class);
    private final ClipUploadService service = new ClipUploadService(jobs, new ObjectStoreProperties(), objects);

    @Test void creationRejectsMalformedMetadataBeforeAnyDatabaseCall() {
        var request = new ClipApi.Create("request", 1, 2, 100, "0".repeat(64), 100,
                null, List.of(), 1, Map.of("camera", "not JSON"));
        assertThatIllegalArgumentException().isThrownBy(() -> service.create("vehicle", request));
        verifyNoInteractions(jobs, objects);
    }

    @Test void signingRequiresOwnershipAnOpenUploadAndValidPartNumbers() {
        var request = new ClipApi.Create("request", 1, 2, 40 * 5_242_880L, "a".repeat(64),
                5_242_880L, null, List.of(), 1, Map.of());
        var job = new ClipJob("job", "vehicle", request.requestId(), "fingerprint",
                new ClipJson().write(request), "bucket", "key");
        when(jobs.find("job")).thenReturn(job);
        var valid = new ClipApi.UrlRequest(List.of(1, 40));
        assertThatThrownBy(() -> service.partUrls("other", "job", valid))
                .isInstanceOf(ClipUploadService.NotFound.class);
        assertThatThrownBy(() -> service.partUrls("vehicle", "job", valid)).isInstanceOf(ClipConflict.class);

        job.uploading("upload", Instant.EPOCH);
        for (var numbers : List.of(List.of(0), List.of(41), List.of(1, 1), IntStream.rangeClosed(1, 33).boxed().toList())) {
            assertThatIllegalArgumentException().isThrownBy(() ->
                    service.partUrls("vehicle", "job", new ClipApi.UrlRequest(numbers)));
        }
        verifyNoInteractions(objects);
        service.partUrls("vehicle", "job", valid);
        verify(objects).urls(job, valid.partNumbers());
    }
}
