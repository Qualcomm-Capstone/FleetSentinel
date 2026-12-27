package io.fleetsentinel.pipeline.geo;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.data.Offset.offset;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class EnuParityTest {
    private record Sample(String loc, double x, double y, double lat, double lon) {}

    @Test
    @DisplayName("Python으로 계산한 624개 좌표와 1e-9도 이내로 일치한다")
    void matchesPython() throws Exception {
        var fixture = getClass().getResource("/geo_cross.json");
        var samples = new ObjectMapper().readValue(fixture, Sample[].class);
        assertThat(samples).hasSize(624);
        for (var sample : samples) {
            var actual = Enu.toWgs84(sample.x(), sample.y(), sample.loc());
            assertThat(actual[0]).as("위도 %s", sample).isCloseTo(sample.lat(), offset(1e-9));
            assertThat(actual[1]).as("경도 %s", sample).isCloseTo(sample.lon(), offset(1e-9));
        }
    }

    @Test
    @DisplayName("네 지도 모두 원점에서 1m 이내인 지점까지 왕복 오차가 1mm 미만이다")
    void roundTrip() {
        for (String loc : List.of("boston-seaport", "singapore-onenorth",
                "singapore-queenstown", "singapore-hollandvillage")) {
            // 기존 역변환에서 정밀도가 떨어지던 원점 인근과 지도 바깥의 음수 좌표도 검사한다.
            for (double[] p : new double[][]{{0, 0}, {0, -1}, {0.01, 0.02}, {500, 1200}, {1935.3, 870.2}, {-30, 42.5}}) {
                double[] ll = Enu.toWgs84(p[0], p[1], loc);
                double[] back = Enu.toEnu(ll[0], ll[1], loc);
                assertThat(Math.hypot(back[0] - p[0], back[1] - p[1]))
                        .as("%s (%.2f, %.2f) 왕복 오차(m)", loc, p[0], p[1]).isLessThan(1e-3);
            }
        }
    }

    @Test
    void originMapsToOrigin() {
        double[] ll = Enu.toWgs84(0, 0, "boston-seaport");
        assertThat(ll[0]).isCloseTo(42.336849169438615, offset(1e-12));
        assertThat(ll[1]).isCloseTo(-71.05785369873047, offset(1e-12));
    }

    @Test
    void rejectsUnknownMapAndInvalidDistance() {
        assertThatThrownBy(() -> Enu.toWgs84(0, 0, "seoul-gangnam"))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("알 수 없는 지역");
        assertThatThrownBy(() -> Enu.toWgs84(Double.NaN, 0, "boston-seaport"))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
