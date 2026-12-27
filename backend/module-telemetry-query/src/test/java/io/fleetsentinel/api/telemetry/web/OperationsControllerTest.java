package io.fleetsentinel.api.telemetry.web;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import io.fleetsentinel.api.telemetry.application.OperationsService;
import io.fleetsentinel.api.telemetry.model.OperationsPeriod;
import java.time.Instant;
import org.junit.jupiter.api.Test;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

class OperationsControllerTest {
    private final OperationsService operations = mock(OperationsService.class);
    private final MockMvc mvc = MockMvcBuilders.standaloneSetup(new OperationsController(operations))
            .setControllerAdvice(new ApiExceptionHandler()).build();

    @Test
    void invalidBucketReturnsBadRequest() throws Exception {
        String reason = "Invalid incident bucket or page";
        when(operations.incidents(OperationsPeriod.DAYS_7, Instant.EPOCH, null, null, -1))
                .thenThrow(new OperationsService.InvalidIncidentQuery(reason));

        mvc.perform(get("/api/operations/incidents").param("period", "DAYS_7")
                        .param("start", Instant.EPOCH.toString()).param("page", "-1"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.detail").value(reason));
    }

    @Test
    void missingIncidentReturnsNotFound() throws Exception {
        when(operations.incident("missing")).thenThrow(new OperationsService.IncidentNotFound());
        mvc.perform(get("/api/operations/incidents/detail").param("eventId", "missing"))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.detail").value("Incident not found"));
    }
}
