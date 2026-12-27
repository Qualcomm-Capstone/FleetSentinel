package io.fleetsentinel.api.telemetry.application;

import io.fleetsentinel.api.telemetry.model.AlertMessage;
import jakarta.annotation.PreDestroy;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

/** 수신 순서와 재생 구간은 서비스에서 관리하고 구독자마다 독립적으로 전송한다. */
@Service
public class AlertStreamService {

    public interface Sink {
        boolean send(AlertMessage alert);
        boolean heartbeat();
        void close();
    }

    private final int replayCapacity;
    private final long heartbeatMs;
    private final LinkedHashMap<String, AlertMessage> recent = new LinkedHashMap<>();
    private final List<Subscriber> subscribers = new CopyOnWriteArrayList<>();

    public AlertStreamService(@Value("${fleetsentinel.alerts.replay-capacity:1000}") int replayCapacity,
                              @Value("${fleetsentinel.alerts.heartbeat-ms:15000}") long heartbeatMs) {
        if (replayCapacity <= 0 || heartbeatMs <= 0) {
            throw new IllegalArgumentException("알림 재생 용량과 heartbeat 주기는 양수여야 한다");
        }
        this.replayCapacity = replayCapacity;
        this.heartbeatMs = heartbeatMs;
    }

    /** Kafka 소비 스레드는 구독자의 네트워크 쓰기를 기다리지 않는다. */
    public synchronized void publish(AlertMessage alert) {
        if (recent.putIfAbsent(alert.eventId(), alert) != null) return;
        if (recent.size() > replayCapacity) recent.pollFirstEntry();

        for (Subscriber subscriber : subscribers) {
            if (subscriber.accepts(alert) && !subscriber.pending.offer(alert)) {
                // 일부 이벤트만 건너뛰면 재생 커서가 어긋나므로 연결을 끝내고 재연결을 유도한다.
                subscriber.cancel();
            }
        }
    }

    /** 재생 대기열을 채우고 구독을 등록하기 전까지 새 이벤트가 끼어들지 않는다. */
    public synchronized Runnable subscribe(String vehicle, String cursor, Sink sink) {
        var subscriber = new Subscriber(vehicle, sink);
        boolean replay = !recent.containsKey(cursor);
        for (var alert : recent.values()) {
            if (replay && subscriber.accepts(alert)) subscriber.pending.add(alert);
            if (alert.eventId().equals(cursor)) replay = true;
        }
        subscribers.add(subscriber);
        subscriber.writer.start();
        return subscriber::cancel;
    }

    @PreDestroy
    void stop() {
        subscribers.forEach(Subscriber::cancel);
    }

    private final class Subscriber {
        private final String vehicle;
        private final Sink sink;
        // 첫 재생 구간이 가득 찬 경우에도 새 이벤트를 받는다. 실제 항목만 메모리를 차지한다.
        private final LinkedBlockingQueue<AlertMessage> pending = new LinkedBlockingQueue<>(replayCapacity * 2);
        private final Thread writer = Thread.ofVirtual().name("alert-stream").unstarted(this::write);
        private volatile boolean cancelled;

        Subscriber(String vehicle, Sink sink) {
            this.vehicle = vehicle;
            this.sink = sink;
        }

        boolean accepts(AlertMessage alert) {
            return vehicle == null || vehicle.isBlank() || vehicle.equals(alert.vehicleId());
        }

        void cancel() {
            if (subscribers.remove(this)) {
                cancelled = true;
                writer.interrupt();
            }
        }

        private void write() {
            try {
                while (!cancelled) {
                    var alert = pending.poll(heartbeatMs, TimeUnit.MILLISECONDS);
                    boolean sent = alert == null ? sink.heartbeat() : sink.send(alert);
                    if (!sent) break;
                }
            } catch (InterruptedException cancelled) {
                Thread.currentThread().interrupt();
            } finally {
                subscribers.remove(this);
                sink.close();
            }
        }
    }
}
