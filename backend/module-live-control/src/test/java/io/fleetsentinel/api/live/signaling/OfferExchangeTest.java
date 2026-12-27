package io.fleetsentinel.api.live.signaling;

import static io.fleetsentinel.api.live.model.LiveFailure.Reason.*;
import static org.assertj.core.api.Assertions.*;

import io.fleetsentinel.api.live.model.LiveFailure;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;

class OfferExchangeTest {
    private final OfferExchange service = new OfferExchange();
    private final String id = "1".repeat(48);
    private final Map<String, Object> offer = Map.of("sdp", "v=0");

    @Test void isolatesOffersAndConsumesAnswerExactlyOnce() {
        var answer = service.register(id, offer, () -> true);
        assertFailure(() -> service.register(id, offer, () -> true), EXCHANGE_CONFLICT);
        assertFailure(() -> service.fetch("other"), NOT_FOUND);
        assertThat(service.fetch(id)).isEqualTo(offer);
        assertThatIllegalArgumentException().isThrownBy(() -> service.answer(id, "bad"));
        service.answer(id, "v=0\r\n");
        assertThat(answer).isCompletedWithValue("v=0\r\n");
        assertFailure(() -> service.answer(id, "v=0"), NOT_FOUND);
    }

    @Test void cancellingTheViewerReleasesTheOfferAndLateCompletionCannotReplaceIt() {
        var original = service.register(id, offer, () -> true);
        assertThat(original.cancel(false)).isTrue();
        var replacement = service.register(id, offer, () -> true);
        assertThat(original.complete("late")).isFalse();
        service.answer(id, "v=0");
        assertThat(replacement).isCompletedWithValue("v=0");
    }

    @Test void revokedViewerCannotFinishAnOldNegotiation() {
        var owned = new AtomicBoolean(true);
        var answer = service.register(id, offer, owned::get);
        service.fetch(id);
        owned.set(false);
        assertFailure(() -> service.answer(id, "v=0"), NOT_FOUND);
        assertThatThrownBy(answer::join).cause().isInstanceOfSatisfying(LiveFailure.class,
                failure -> assertThat(failure.getReason()).isEqualTo(EXCHANGE_CONFLICT));
        assertFailure(() -> service.fetch(id), NOT_FOUND);
    }

    private static void assertFailure(Runnable operation, LiveFailure.Reason reason) {
        assertThatThrownBy(operation::run).isInstanceOfSatisfying(LiveFailure.class,
                failure -> assertThat(failure.getReason()).isEqualTo(reason));
    }
}
