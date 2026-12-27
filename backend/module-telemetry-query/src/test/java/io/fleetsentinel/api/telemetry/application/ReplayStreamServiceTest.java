package io.fleetsentinel.api.telemetry.application;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.junit.jupiter.api.Test;

class ReplayStreamServiceTest {
    @Test
    void failedSendRemovesOnlyOneSubscriberAndRepeatedCancellationIsSafe() {
        var replay = mock(ReplayService.class);
        var streams = new ReplayStreamService(replay);
        var sink = mock(ReplayStreamService.Sink.class);
        var frame = ReplayService.Frame.empty();
        when(replay.poll()).thenReturn(frame);
        when(sink.send(frame)).thenReturn(false, true);
        Runnable cancelFirst = streams.subscribe(null, sink);
        Runnable cancelSecond = streams.subscribe(null, sink);

        streams.push();
        cancelFirst.run();
        cancelFirst.run();
        streams.push();
        cancelSecond.run();
        streams.push();

        verify(replay, times(2)).poll();
        verify(sink, times(3)).send(frame);
    }
}
