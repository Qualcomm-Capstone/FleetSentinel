package io.fleetsentinel.api.telemetry.application;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.*;

import io.fleetsentinel.api.telemetry.model.AlertMessage;
import io.fleetsentinel.api.telemetry.model.AlertMessage.Severity;
import io.fleetsentinel.api.telemetry.model.AlertMessage.Type;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

class AlertStreamServiceTest {
    private final AlertStreamService alerts = new AlertStreamService(2, 15000);

    @AfterEach
    void shutdown() {
        alerts.stop();
    }

    @Test
    void deduplicatesAndReplaysFromOldestWhenCursorHasExpired() {
        var first = alert("e1", "v1");
        var second = alert("e2", "v2");
        var third = alert("e3", "v1");
        var live = alert("e4", "v1");
        alerts.publish(first);
        alerts.publish(second);
        alerts.publish(third);
        var sink = mock(AlertStreamService.Sink.class);
        when(sink.send(any())).thenReturn(true);
        Runnable cancel = alerts.subscribe(null, "e1", sink);
        alerts.publish(third);
        alerts.publish(live);
        verify(sink, timeout(3000)).send(live);
        cancel.run();
        verify(sink, timeout(3000)).close();
        var order = inOrder(sink);
        order.verify(sink).send(second);
        order.verify(sink).send(third);
        order.verify(sink).send(live);
        verifyNoMoreInteractions(sink);
    }

    @Test
    void failedReplayDoesNotSendLaterMessages() {
        var sink = mock(AlertStreamService.Sink.class);
        var first = alert("e1", "v1");
        alerts.publish(first);
        when(sink.send(first)).thenReturn(false);

        alerts.subscribe(null, null, sink);
        alerts.publish(alert("e2", "v1"));
        verify(sink, timeout(3000)).close();
        verify(sink).send(first);
        verifyNoMoreInteractions(sink);
    }

    @Test
    void failedHeartbeatRemovesOnlyTheDisconnectedSubscriber() {
        var streams = new AlertStreamService(2, 50);
        var ended = mock(AlertStreamService.Sink.class);
        var active = mock(AlertStreamService.Sink.class);
        var first = alert("e1", "v1");
        when(ended.heartbeat()).thenReturn(false);
        when(active.heartbeat()).thenReturn(true);
        when(active.send(first)).thenReturn(true);
        streams.subscribe(null, null, ended);
        Runnable cancel = streams.subscribe(null, null, active);

        verify(ended, timeout(3000)).close();
        streams.publish(first);
        verify(active, timeout(3000)).send(first);
        cancel.run();
        cancel.run();
        verify(active, timeout(3000)).close();
        verify(ended).heartbeat();
        verifyNoMoreInteractions(ended);
    }

    @Test
    @Timeout(10)
    void slowWriterDoesNotBlockPublishingAndDisconnectsWhenBacklogged() throws Exception {
        var entered = new CountDownLatch(1);
        var block = new CountDownLatch(1);
        var slow = mock(AlertStreamService.Sink.class);
        var fast = mock(AlertStreamService.Sink.class);
        when(slow.send(any())).thenAnswer(call -> {
            entered.countDown();
            try {
                block.await();
            } catch (InterruptedException cancelled) {
                return false;
            }
            return true;
        });
        when(fast.send(any())).thenReturn(true);
        alerts.subscribe(null, null, slow);
        alerts.subscribe(null, null, fast);
        try {
            alerts.publish(alert("e0", "v1"));
            assertThat(entered.await(3, TimeUnit.SECONDS)).isTrue();
            for (int i = 1; i <= 5; i++) {
                var next = alert("e" + i, "v1");
                alerts.publish(next);
                verify(fast, timeout(1000)).send(next);
            }
            verify(slow, timeout(3000)).close();
            verify(fast, never()).close();
            var resumed = mock(AlertStreamService.Sink.class);
            alerts.subscribe(null, "e4", resumed);
            verify(resumed, timeout(3000)).send(alert("e5", "v1"));
        } finally {
            block.countDown();
        }
    }

    private static AlertMessage alert(String eventId, String vehicleId) {
        return new AlertMessage(eventId, Type.ODD_EXITED, Severity.WARNING,
                vehicleId, "boot-1", 1, 1_000, 1_100,
                "test-map", 1.0, 2.0, "ODD 이탈");
    }
}
