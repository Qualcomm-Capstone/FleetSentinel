package io.fleetsentinel.pipeline.geo;

import io.fleetsentinel.gateway.proto.DoubleVector;
import io.fleetsentinel.gateway.proto.VehicleSignal;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class SignalPositionTest {
    private static VehicleSignal.Builder record() {
        return VehicleSignal.newBuilder().setChannel("ego_pose")
                .putAllValuesStr(Map.of("source", "webots", "coordinate_reference", "wgs84",
                        "location", "webots:fleet_sensors"))
                .putAllValuesNum(Map.of("lat", 0.0, "lon", 127.0))
                .putValuesVec("webots_position", DoubleVector.newBuilder().addAllValues(List.of(100.0, 200.0, 0.0)).build());
    }

    @Test void webotsGnssPreservesZeroAndDoesNotUseNuScenesMapOrigins() throws Exception {
        assertThat(SignalPosition.derive(record().build())).containsExactly(0.0, 127.0);
    }

    @Test void webotsGnssRequiresExplicitWgs84AndValidCoordinates() throws Exception {
        var r = record();
        r.clearValuesStr().putAllValuesStr(Map.of("source", "webots", "coordinate_reference", "wgs84"));
        assertThat(SignalPosition.derive(r.build())).containsExactly(0.0, 127.0);
        r.clearValuesNum().putAllValuesNum(Map.of("lat", Double.NaN, "lon", 127.0));
        assertThatThrownBy(() -> SignalPosition.derive(r.build())).isInstanceOf(IllegalArgumentException.class);
        r.clearValuesStr().putAllValuesStr(Map.of("source", "webots", "location", "boston-seaport"));
        r.clearValuesVec().putValuesVec("translation", DoubleVector.newBuilder().addAllValues(List.of(1.0, 2.0, 0.0)).build());
        assertThat(SignalPosition.derive(r.build())).isNull();
    }

    @Test void invalidGnssIsNotPublishedAsAValidPosition() throws Exception {
        for (double lat : new double[]{Double.NaN, Double.POSITIVE_INFINITY, 91}) {
            var r = record();
            r.clearValuesNum().putAllValuesNum(Map.of("lat", lat, "lon", 127.0));
            assertThatThrownBy(() -> SignalPosition.derive(r.build())).isInstanceOf(IllegalArgumentException.class);
        }
        var r = record();
        r.clearValuesNum().putAllValuesNum(Map.of("lat", 0.0, "lon", 181.0));
        assertThatThrownBy(() -> SignalPosition.derive(r.build())).isInstanceOf(IllegalArgumentException.class);
    }

    @Test void missingCoordinateTagOrPartialGnssDoesNotFallBackToEnu() throws Exception {
        var r = record();
        r.clearValuesStr().putAllValuesStr(Map.of("source", "webots", "location", "boston-seaport"));
        r.clearValuesVec().putValuesVec("translation", DoubleVector.newBuilder().addAllValues(List.of(1.0, 2.0, 0.0)).build());
        assertThat(SignalPosition.derive(r.build())).isNull();
        r = record();
        r.clearValuesNum().putAllValuesNum(Map.of("lat", 0.0));
        assertThat(SignalPosition.derive(r.build())).isNull();
    }

    @Test void nativeNuScenesCoordinatesKeepExistingTransformation() throws Exception {
        var r = record();
        r.clearValuesStr().putAllValuesStr(Map.of("location", "boston-seaport"));
        r.clearValuesVec().putValuesVec("translation", DoubleVector.newBuilder().addAllValues(List.of(100.0, 200.0, 0.0)).build());
        assertThat(SignalPosition.derive(r.build())).containsExactly(Enu.toWgs84(100, 200, "boston-seaport"));
        r.setChannel("ms_imu");
        assertThat(SignalPosition.derive(r.build())).isNull();
    }
}
