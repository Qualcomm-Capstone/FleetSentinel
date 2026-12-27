package io.fleetsentinel.pipeline.alert;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;

class GeoBoundsTest {

    @Test
    void parsesMultipleLocations() {
        var bounds = GeoBounds.parseAll(
                "boston=42.1,42.5,-71.3,-70.9;singapore=1.20,1.50,103.60,104.00");

        assertThat(bounds).containsOnlyKeys("boston", "singapore");
        assertThat(bounds.get("singapore").contains(1.30, 103.80)).isTrue();
        assertThat(bounds.get("singapore").contains(1.60, 103.80)).isFalse();
    }

    @Test
    void includesEdgesAndCornersWithoutSwappingLatitudeAndLongitude() {
        var box = new GeoBounds(1, 2, 103, 104);
        assertThat(box.contains(1, 103)).isTrue();
        assertThat(box.contains(2, 104)).isTrue();
        assertThat(box.contains(1.5, 104)).isTrue();
        assertThat(box.contains(1.5, Math.nextUp(104.0))).isFalse();
        assertThat(box.contains(103, 1)).isFalse();
    }

    @Test
    void rejectsInvalidOrDuplicateBounds() {
        assertThatThrownBy(() -> GeoBounds.parseAll("map=NaN,2,3,4"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> GeoBounds.parseAll("map=1,2,3,4,"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> GeoBounds.parseAll(" "))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> GeoBounds.parseAll("map=2,1,3,4"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> GeoBounds.parseAll("map=1,2,3,4;map=1,2,3,4"))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
