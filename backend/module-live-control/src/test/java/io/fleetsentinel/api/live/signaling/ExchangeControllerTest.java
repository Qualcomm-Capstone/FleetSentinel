package io.fleetsentinel.api.live.signaling;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

import io.fleetsentinel.api.live.web.LiveRequestPolicy;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

class ExchangeControllerTest {
    @Test void edgeRetrievesJsonAndSubmitsOneSdpAnswer() throws Exception {
        var exchange = new OfferExchange();
        var mvc = MockMvcBuilders.standaloneSetup(new ExchangeController(exchange))
                .setControllerAdvice(new LiveRequestPolicy()).build();
        String id = "1".repeat(48);
        String auth = "Bearer " + id;
        var answer = exchange.register(id, Map.of("sdp", "v=0"), () -> true);
        mvc.perform(get("/offers").header("Authorization", id)).andExpect(status().isForbidden());
        mvc.perform(post("/answers").header("Authorization", auth).contentType("application/sdp").content("bad"))
                .andExpect(status().isBadRequest());
        mvc.perform(get("/offers").header("Authorization", auth))
                .andExpect(status().isOk()).andExpect(header().string("Cache-Control", "no-store"))
                .andExpect(content().contentTypeCompatibleWith("application/json"))
                .andExpect(jsonPath("$.sdp").value("v=0"));
        mvc.perform(post("/answers").header("Authorization", auth).contentType("application/sdp").content("v=0\r\n"))
                .andExpect(status().isOk());
        assertThat(answer).isCompletedWithValue("v=0\r\n");
        mvc.perform(get("/offers").header("Authorization", auth)).andExpect(status().isNotFound());
    }
}
