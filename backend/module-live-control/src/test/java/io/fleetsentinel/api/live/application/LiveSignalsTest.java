package io.fleetsentinel.api.live.application;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.fleetsentinel.api.live.application.LiveSignals.Sample;
import io.fleetsentinel.gateway.proto.DoubleVector;
import io.fleetsentinel.gateway.proto.MqttTelemetryBatch;
import io.fleetsentinel.gateway.proto.MqttTelemetryRecord;
import io.fleetsentinel.gateway.proto.VehicleSignal;
import io.fleetsentinel.mqtt.TelemetryEnvelope;
import java.nio.ByteBuffer;
import java.security.MessageDigest;
import java.time.Clock;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.ObjectMapper;

class LiveSignalsTest {
    private static final String STATUS = "fleet/v1/vehicle-1/up/status";
    private static final String EVENT = "fleet/v1/vehicle-1/up/event";
    private final LiveSignals signals = new LiveSignals();

    @Test void overlayRetainsCaptureOrderAndUnitsAcrossRedelivery() throws Exception {
        var batch = wire(STATUS,
                signal("vehicle_monitor", 2_500_000).putValuesNum("vehicle_speed", 18).putValuesNum("brake", 4),
                signal("steeranglefeedback", 1_500_000).putValuesNum("value", 0.2),
                signal("ego_pose", 2_400_000).putValuesNum("speed_mps", 3));
        var changes = signals.observe(TelemetryEnvelope.parse(STATUS, batch));
        var first = signals.snapshot("vehicle-1");
        assertThat(signals.observe(TelemetryEnvelope.parse(STATUS, batch))).isEmpty();
        assertThat(signals.snapshot("vehicle-2")).isEmpty();
        assertThat(first).isEqualTo(Map.of(
                "speed", List.of(new Sample(2_400_000, 3, "m/s"), new Sample(2_500_000, 18, "km/h")),
                "brake", List.of(new Sample(2_500_000, 4, "bar")),
                "steering", List.of(new Sample(1_500_000, 0.2, "rad"))));
        assertThat(new ObjectMapper().valueToTree(changes).at("/brake/0/sensor_us").asLong()).isEqualTo(2_500_000);

        var event = wire(EVENT, signal("fleet_status", 2_520_000)
                        .putValuesNum("brake_command", 1).putValuesNum("steering_rad", Double.NaN),
                signal("pose", 2_510_000).putValuesVec("vel",
                        DoubleVector.newBuilder().addValues(3).addValues(4).build()));
        assertThat(signals.observe(TelemetryEnvelope.parse(EVENT, event))).isEqualTo(Map.of(
                "speed", List.of(new Sample(2_510_000, 5, "m/s")),
                "brake", List.of(new Sample(2_520_000, 1, "command"))));
        assertThat(first.get("brake")).isEqualTo(List.of(new Sample(2_500_000, 4, "bar")));
    }

    @Test void rejectsCorruptOrMismatchedBatchesAndExcludesHistory() throws Exception {
        var sample = signal("ego_pose", 100).putValuesNum("speed_mps", 5);
        var wire = wire(STATUS, sample);
        assertThatThrownBy(() -> TelemetryEnvelope.parse(EVENT, wire)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> TelemetryEnvelope.parse("fleet/v1/vehicle-2/up/status", wire)).isInstanceOf(IllegalArgumentException.class);
        wire[5] ^= 1;
        assertThatThrownBy(() -> TelemetryEnvelope.parse(STATUS, wire)).isInstanceOf(IllegalArgumentException.class);
        String history = "fleet/v1/vehicle-1/up/history";
        assertThat(signals.observe(TelemetryEnvelope.parse(history, wire(history, sample)))).isEmpty();
        assertThat(signals.snapshot("vehicle-1")).isEmpty();
    }

    @Test void boundedHistoryRejectsLateArrivalsAndEvictsInactiveVehicles() throws Exception {
        var bounded = new LiveSignals(1, Clock.systemUTC());
        for (long i = 1; i <= 1026; i++) {
            bounded.observe(TelemetryEnvelope.parse(EVENT, wire(EVENT, signal("vehicle_monitor", i).putValuesNum("brake", i))));
        }
        var brake = (List<?>) bounded.snapshot("vehicle-1").get("brake");
        assertThat(brake).hasSize(1024);
        assertThat(brake.getFirst()).isEqualTo(new Sample(3, 3, "bar"));
        assertThat(bounded.observe(TelemetryEnvelope.parse(EVENT, wire(EVENT, signal("vehicle_monitor", 2).putValuesNum("brake", 2))))).isEmpty();
        bounded.observe(TelemetryEnvelope.parse(EVENT, wire(EVENT, signal("vehicle_monitor", 10_000_000).putValuesNum("brake", 4))));
        assertThat(bounded.observe(TelemetryEnvelope.parse(EVENT, wire(EVENT, signal("vehicle_monitor", 100).putValuesNum("brake", 3))))).isEmpty();
        assertThat(bounded.snapshot("vehicle-1").get("brake")).isEqualTo(List.of(new Sample(10_000_000, 4, "bar")));
        String second = "fleet/v1/vehicle-2/up/status";
        bounded.observe(TelemetryEnvelope.parse(second, wire(second, signal("fleet_status", 100).putValuesNum("speed_mps", 2))));
        assertThat(bounded.snapshot("vehicle-1")).isEmpty();
    }

    @Test void mapUsesOnlyFreshValidPositionsAndAgesByWallTime() throws Exception {
        Clock clock = mock(Clock.class);
        when(clock.millis()).thenReturn(1000L);
        var bounded = new LiveSignals(1, clock);
        var pose = signal("ego_pose", 2).putValuesNum("lat", 0).putValuesNum("lon", 127)
                .putValuesStr("location", "webots:fleet_sensors").putValuesStr("source", "webots");
        var first = wire(STATUS, pose);
        bounded.observe(TelemetryEnvelope.parse(STATUS, first));
        var vehicle = new ObjectMapper().valueToTree(bounded.fleet().getFirst());
        assertThat(vehicle)
                .isEqualTo(new ObjectMapper().valueToTree(Map.of(
                "vehicle_id", "vehicle-1", "scene_name", "scene", "location", "webots:fleet_sensors",
                "source", "webots", "sensor_us", 2L, "lat", 0.0, "lon", 127.0,
                "received_at_ms", 1000L, "stale", false)));
        when(clock.millis()).thenReturn(31_000L);
        bounded.observe(TelemetryEnvelope.parse(STATUS, first));
        bounded.observe(TelemetryEnvelope.parse(STATUS, wire(STATUS, pose.clone().setSensorTime(1),
                pose.clone().setSensorTime(3).putValuesNum("lat", 91),
                pose.clone().setSensorTime(4).removeValuesNum("lon"))));
        assertThat(bounded.fleet().getFirst().stale()).isTrue();
        assertThat(bounded.fleet().getFirst().sensorUs()).isEqualTo(2L);
        String second = "fleet/v1/vehicle-2/up/status";
        bounded.observe(TelemetryEnvelope.parse(second, wire(second, pose)));
        assertThat(bounded.fleet()).hasSize(1);
        assertThat(bounded.fleet().getFirst().vehicleId()).isEqualTo("vehicle-2");
    }

    private static VehicleSignal.Builder signal(String channel, long stamp) {
        return VehicleSignal.newBuilder().setSceneId("scene").setChannel(channel).setSensorTime(stamp);
    }

    private static byte[] wire(String topic, VehicleSignal.Builder... signals) throws Exception {
        var parts = topic.split("/");
        var batch = MqttTelemetryBatch.newBuilder().setVehicleId(parts[2]).setBootId("boot").setStream(parts[4]);
        for (var signal : signals) {
            batch.addRecords(MqttTelemetryRecord.newBuilder().setSeq(batch.getRecordsCount())
                    .setReportIntervalMs(500).setSignal(signal));
        }
        byte[] magic = {'F', 'S', 'M', 'Q', 3};
        byte[] body = batch.build().toByteArray();
        var digest = MessageDigest.getInstance("SHA-256");
        digest.update(magic);
        return ByteBuffer.allocate(magic.length + 32 + body.length)
                .put(magic).put(digest.digest(body)).put(body).array();
    }
}
