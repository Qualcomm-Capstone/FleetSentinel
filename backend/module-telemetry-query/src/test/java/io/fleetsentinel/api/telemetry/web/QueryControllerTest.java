package io.fleetsentinel.api.telemetry.web;

import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import io.fleetsentinel.api.telemetry.application.TelemetryQueryService;
import java.util.stream.Stream;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.InvalidDataAccessResourceUsageException;
import org.springframework.test.context.ContextConfiguration;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

@WebMvcTest(QueryController.class)
@ContextConfiguration(classes = {QueryController.class, ApiExceptionHandler.class})
class QueryControllerTest {
    @Autowired MockMvc mvc;
    @MockitoBean TelemetryQueryService queries;

    @ParameterizedTest(name = "limit={0} → HTTP 400, no query")
    @ValueSource(strings = {"-1", "0", "not-a-number", "2147483648"})
    void rejectsInvalidLimit(String limit) throws Exception {
        // Given
        var request = get("/api/clips").param("limit", limit);
        // When / Then
        mvc.perform(request).andExpect(status().isBadRequest());
        verifyNoInteractions(queries);
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 1000, 1001, Integer.MAX_VALUE})
    void forwardsPositiveLimitToService(int requested) throws Exception {
        mvc.perform(get("/api/clips").param("limit", String.valueOf(requested)))
                .andExpect(status().isOk());
        verify(queries).clips(requested);
    }

    static Stream<Arguments> queryFailures() {
        return Stream.of(
                Arguments.of(new DataAccessResourceFailureException("private connection details"), 503,
                        "Telemetry storage is temporarily unavailable."),
                Arguments.of(new InvalidDataAccessResourceUsageException("private SQL details"), 500,
                        "Telemetry query failed."));
    }

    @ParameterizedTest
    @MethodSource("queryFailures")
    void returnsSafeErrorContract(DataAccessException error, int code, String detail) throws Exception {
        // Given
        when(queries.clips(100)).thenThrow(error);
        // When / Then
        mvc.perform(get("/api/clips"))
                .andExpect(status().is(code))
                .andExpect(jsonPath("$.status").value(code))
                .andExpect(jsonPath("$.detail").value(detail));
    }
}
