package io.fleetsentinel.signaling;

import org.junit.jupiter.api.Test;
import org.springframework.web.server.ResponseStatusException;
import static org.assertj.core.api.Assertions.*;

class ExchangeControllerTest {
    @Test void isolatesOffersAndConsumesAnswerExactlyOnce() {
        var service = new ExchangeController("a".repeat(32));
        var id = "1".repeat(48);
        var auth = "Bearer " + id;
        var owner = "Bearer " + "a".repeat(32);
        assertThatThrownBy(() -> service.offer(auth, id, "{}")).isInstanceOf(ResponseStatusException.class);
        var answer = service.offer(owner, id, "{}");
        assertThatThrownBy(() -> service.offer(owner, id, "{}")).isInstanceOf(ResponseStatusException.class);
        assertThatThrownBy(() -> service.fetch("Bearer other")).isInstanceOf(ResponseStatusException.class);
        assertThat(service.fetch(auth).getBody()).isEqualTo("{}");
        service.answer(auth, "v=0\r\n");
        assertThat(answer.getResult()).isEqualTo("v=0\r\n");
        assertThatThrownBy(() -> service.answer(auth, "v=0")).isInstanceOf(ResponseStatusException.class);
    }
}
