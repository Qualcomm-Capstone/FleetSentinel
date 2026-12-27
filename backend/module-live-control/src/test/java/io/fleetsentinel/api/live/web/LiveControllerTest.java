package io.fleetsentinel.api.live.web;

import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

import io.fleetsentinel.api.live.application.LiveControl;
import io.fleetsentinel.api.live.application.LiveSignalingService;
import io.fleetsentinel.api.live.application.MediaSessions;
import io.fleetsentinel.api.live.dto.ExportResult;
import io.fleetsentinel.api.live.dto.LiveRequests.Change;
import io.fleetsentinel.api.live.dto.LiveRequests.Export;
import io.fleetsentinel.api.live.dto.ViewerSession;
import io.fleetsentinel.api.live.model.LiveFailure;
import io.fleetsentinel.api.live.signaling.ExchangeController;
import io.fleetsentinel.api.live.signaling.OfferExchange;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.http.MediaType;
import org.springframework.test.context.ContextConfiguration;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

@WebMvcTest(properties = {"fleetsentinel.live.enabled=true", "fleetsentinel.live.direct=true"})
@ContextConfiguration(classes = {LiveController.class, ExchangeController.class, OfferExchange.class, LiveRequestPolicy.class})
class LiveControllerTest {
    @Autowired MockMvc mvc;
    @MockitoBean LiveControl control;
    @MockitoBean LiveSignalingService signaling;
    @MockitoBean MediaSessions media;

    private static ViewerSession.Details view(String id) {
        var session = new ViewerSession(id, "v1", "CAM_FRONT", 100, 200, 150, null, null, 160, 1, 100,
                "peer", "stream");
        return new ViewerSession.Details(session, List.of("CAM_FRONT"), List.of(), false, null, null);
    }

    @Test void onlyLocalBrowserOriginsMayMintViewerCapabilities() throws Exception {
        var body = "{\"vehicle\":\"v1\"}";
        for (String origin : new String[]{"https://external.test", "http://localhost.attacker.test", "null"}) {
            mvc.perform(post("/api/live/views").contentType(MediaType.APPLICATION_JSON).content(body)
                    .header("Origin", origin)).andExpect(status().isForbidden());
        }
        verifyNoInteractions(control);
        when(control.open("v1", null)).thenReturn(view("test-id"));
        mvc.perform(post("/api/live/views").contentType(MediaType.APPLICATION_JSON).content(body)
                        .header("Origin", "http://127.0.0.1:5173"))
                .andExpect(status().isCreated()).andExpect(header().string("Cache-Control", "no-store"))
                .andExpect(jsonPath("$.id").value("test-id"))
                .andExpect(jsonPath("$.first_frame_ms").hasJsonPath())
                .andExpect(jsonPath("$.mutation_version").value(1))
                .andExpect(jsonPath("$.shared_camera").value(false))
                .andExpect(jsonPath("$.whep_url").doesNotHaveJsonPath())
                .andExpect(jsonPath("$.session").doesNotHaveJsonPath());
    }

    @Test void rejectsOversizedRequestsAndUntrustedOfferRegistration() throws Exception {
        mvc.perform(post("/api/live/views").contentType(MediaType.APPLICATION_JSON)
                .content("{\"vehicle\":\"" + "a".repeat(49152) + "\"}")).andExpect(status().is(413));
        mvc.perform(post("/offers").contentType(MediaType.APPLICATION_JSON).content("{}"))
                .andExpect(status().isMethodNotAllowed());
        mvc.perform(post("/answers").header("Authorization", "Bearer test")
                        .contentType("application/sdp").content("v=0" + "a".repeat(49152)))
                .andExpect(status().is(413));
        mvc.perform(patch("/api/live/views/example").contentType(MediaType.APPLICATION_JSON)
                .content("{\"renew\":\"false\"}")).andExpect(status().isBadRequest());
        verifyNoInteractions(control);
    }

    @Test void mapsTypedRequestsAndPreservesPendingResponse() throws Exception {
        var change = new Change(null, true, 9L, true, "stream", "peer");
        when(control.change("s1", change)).thenReturn(view("s1"));
        mvc.perform(patch("/api/live/views/s1").contentType(MediaType.APPLICATION_JSON).content("""
                {"renew":true,"mutation_version":9,"frame_received":true,"frame_stream":"stream","frame_route":"peer"}
                """)).andExpect(status().isOk()).andExpect(jsonPath("$.id").value("s1"));

        var export = new Export("save", 10L, 20L, "video", null, null);
        when(control.requestExport("s1", export)).thenReturn(ExportResult.awaiting(Map.of("state", "REQUESTED")));
        mvc.perform(post("/api/live/views/s1/exports").contentType(MediaType.APPLICATION_JSON).content("""
                {"request_id":"save","start_us":10,"end_us":20,"mode":"video"}
                """)).andExpect(status().isAccepted()).andExpect(jsonPath("$.state").value("REQUESTED"));
    }

    @Test void rejectsTypeCoercionBeforeCallingTheService() throws Exception {
        mvc.perform(post("/api/live/views").contentType(MediaType.APPLICATION_JSON)
                .content("{\"vehicle\":123}")).andExpect(status().isBadRequest());
        mvc.perform(patch("/api/live/views/s1").contentType(MediaType.APPLICATION_JSON)
                .content("{\"mutation_version\":1.5}")).andExpect(status().isBadRequest());
        mvc.perform(post("/api/live/views/s1/exports").contentType(MediaType.APPLICATION_JSON).content("""
                {"request_id":"save","start_us":"10","end_us":20,"mode":"video"}
                """)).andExpect(status().isBadRequest());
        verifyNoInteractions(control);
    }

    @Test void aRevokedOfferCompletesThePendingHttpRequestWithConflict() throws Exception {
        var answer = new CompletableFuture<String>();
        when(signaling.offer("s1", "camera", "v=0")).thenReturn(answer);
        var pending = mvc.perform(post("/api/live/views/s1/offer").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"stream\":\"camera\",\"sdp\":\"v=0\"}"))
                .andExpect(request().asyncStarted()).andReturn();
        answer.completeExceptionally(new LiveFailure(LiveFailure.Reason.EXCHANGE_CONFLICT));
        mvc.perform(asyncDispatch(pending)).andExpect(status().isConflict());
    }
}
