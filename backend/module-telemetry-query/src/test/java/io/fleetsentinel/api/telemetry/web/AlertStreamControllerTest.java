package io.fleetsentinel.api.telemetry.web;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.request;

import io.fleetsentinel.api.telemetry.application.AlertStreamService;
import io.fleetsentinel.api.telemetry.model.AlertMessage.Severity;
import io.fleetsentinel.api.telemetry.model.AlertMessage.Type;
import io.fleetsentinel.api.telemetry.model.AlertMessage;
import org.junit.jupiter.api.Test;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

class AlertStreamControllerTest {
    @Test
    void lastEventIdTakesPrecedenceOverFromAndKeepsVehicleFilter() throws Exception {
        var alerts = new AlertStreamService(5, 100);
        var mvc = MockMvcBuilders.standaloneSetup(new AlertStreamController(alerts)).build();
        alerts.publish(alert("e1", "v1"));
        alerts.publish(alert("e2", "v1"));
        alerts.publish(alert("e3", "v2"));
        alerts.publish(alert("e4", "v1"));

        var stream = mvc.perform(get("/api/alerts").param("vehicle", "v1").param("from", "e1")
                        .header("Last-Event-ID", "e2"))
                .andExpect(request().asyncStarted()).andReturn();
        alerts.publish(alert("e5", "v1"));
        await().untilAsserted(() -> assertThat(stream.getResponse().getContentAsString())
                .containsSubsequence("event:alert", "id:e5", ":keepalive").contains("id:e4")
                .doesNotContain("id:e1", "id:e2", "id:e3"));
        stream.getRequest().getAsyncContext().complete();
    }

    @Test
    void usesFromWhenTheBrowserHasNoCursor() throws Exception {
        var alerts = new AlertStreamService(5, 15000);
        var mvc = MockMvcBuilders.standaloneSetup(new AlertStreamController(alerts)).build();
        alerts.publish(alert("e1", "v1"));
        alerts.publish(alert("e2", "v1"));
        var stream = mvc.perform(get("/api/alerts").param("from", "e1"))
                .andExpect(request().asyncStarted()).andReturn();
        await().untilAsserted(() -> assertThat(stream.getResponse().getContentAsString())
                .contains("id:e2").doesNotContain("id:e1"));
        stream.getRequest().getAsyncContext().complete();
    }

    private static AlertMessage alert(String id, String vehicle) {
        return new AlertMessage(id, Type.SENSOR_FAULT, Severity.WARNING, vehicle, "boot", 1, 1000, 1100,
                null, null, null, "fault");
    }
}
