package io.fleetsentinel.pipeline.validate;

import static org.assertj.core.api.Assertions.assertThat;

import io.fleetsentinel.gateway.proto.DoubleVector;
import io.fleetsentinel.gateway.proto.PerceptionObject;
import io.fleetsentinel.gateway.proto.SegmentRef;
import io.fleetsentinel.gateway.proto.VehicleSignal;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/** Rules 가 물리적으로 불가능한 값을 실제로 걸러내는지 본다. */
class RulesTest {

    private static VehicleSignal signal(Map<String, Double> num, Map<String, List<Double>> vec) {
        var signal = VehicleSignal.newBuilder().setSceneId("s").setChannel("test")
                .setSensorTime(1).setLogTime(1).putAllValuesNum(num);
        vec.forEach((name, vector) ->
                signal.putValuesVec(name, DoubleVector.newBuilder().addAllValues(vector).build()));
        return signal.build();
    }

    @Test
    @DisplayName("음수 속도는 BUSINESS_RULE_FAILURE")
    void negativeSpeed() throws Exception {
        assertThat(Rules.checkSignal(signal(Map.of("vehicle_speed", -1.0), Map.of())))
                .isPresent();
        assertThat(Rules.checkSignal(signal(Map.of("vehicle_speed", 0.0), Map.of())))
                .isEmpty();
    }

    @Test
    @DisplayName("정규화되지 않은 쿼터니언은 거절한다 — 자세가 무의미해진다")
    void unnormalizedQuaternion() throws Exception {
        assertThat(Rules.checkSignal(signal(Map.of(),
                Map.of("rotation", List.of(1.0, 1.0, 1.0, 1.0)))))     // |q| = 2
                .isPresent();
        assertThat(Rules.checkSignal(signal(Map.of(),
                Map.of("rotation", List.of(1.0, 0.0, 0.0, 0.0)))))     // |q| = 1
                .isEmpty();
    }

    @Test
    void nonfiniteSpeedAndOrientationAreRejected() {
        assertThat(Rules.checkSignal(signal(Map.of("vehicle_speed", Double.NaN), Map.of()))).isPresent();
        assertThat(Rules.checkSignal(signal(Map.of(), Map.of("q", List.of(Double.NaN, 0d, 0d, 0d))))).isPresent();
        assertThat(Rules.checkPerception(perception().setRotW(Double.NaN).build())).isPresent();
    }

    @Test
    @DisplayName("실제 ego_pose 쿼터니언은 통과한다")
    void realQuaternionPasses() throws Exception {
        // scene-0061 첫 ego_pose 실측값
        assertThat(Rules.checkSignal(signal(Map.of(), Map.of("rotation",
                List.of(0.5720320396729045, -0.0016977771610471074,
                        0.011798001930183783, -0.8201446642457809)))))
                .isEmpty();
    }

    @Test
    @DisplayName("크기가 0 이하인 박스는 거절한다")
    void zeroSizeBox() throws Exception {
        var r = perception();
        r.setSizeW(0.0);
        assertThat(Rules.checkPerception(r.build())).isPresent();
    }

    @Test
    @DisplayName("num_lidar_pts=0 은 정상 값으로 유지한다")
    void zeroLidarPointsIsKept() throws Exception {
        var r = perception();
        r.setNumLidarPts(0);
        // 거리나 가림 때문에 0일 수 있으므로 DLQ로 보내지 않는다.
        assertThat(Rules.checkPerception(r.build())).isEmpty();
    }

    @Test
    @DisplayName("클립 체크섬은 대소문자를 구분하지 않고 ASCII 16진수 64자만 허용한다")
    void segmentChecksumRequiresExactly64HexDigits() {
        var segment = SegmentRef.newBuilder().setSegmentId("clip").setState(SegmentRef.State.UPLOADED)
                .setSizeBytes(1).setSampleCount(1);
        String valid = "09abcDEF".repeat(8);
        assertThat(Rules.checkSegment(segment.setChecksum(valid).build())).isEmpty();
        for (String invalid : List.of(valid.substring(1), valid + "0", "z".repeat(64), "０".repeat(64))) {
            assertThat(Rules.checkSegment(segment.setChecksum(invalid).build())).isPresent();
        }
    }

    private static PerceptionObject.Builder perception() {
        return PerceptionObject.newBuilder().setSceneId("s").setSampleId("k").setSensorTime(1)
                .setTrackId("t").setCategory("vehicle.car").setVisibility("v80-100")
                .setCenterX(1).setCenterY(2).setCenterZ(3).setSizeW(1.9).setSizeL(4.7).setSizeH(1.6)
                .setRotW(1).setNumLidarPts(42).setNumRadarPts(3);
    }
}
