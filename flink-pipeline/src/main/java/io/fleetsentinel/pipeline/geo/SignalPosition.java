package io.fleetsentinel.pipeline.geo;

import io.fleetsentinel.gateway.proto.VehicleSignal;

/** nuScenes ENU and explicitly tagged simulator GNSS have distinct coordinate contracts. */
public final class SignalPosition {
    private SignalPosition() {}

    public static double[] derive(VehicleSignal record) {
        if (!"ego_pose".equals(record.getChannel())) return null;
        var strings = record.getValuesStrMap();
        if ("webots".equals(strings.get("source"))) {
            if (!"wgs84".equals(strings.get("coordinate_reference"))) return null;
            var numbers = record.getValuesNumMap();
            Double lat = numbers.get("lat"), lon = numbers.get("lon");
            if (lat == null || lon == null) return null;
            if (!Double.isFinite(lat) || !Double.isFinite(lon) || Math.abs(lat) > 90 || Math.abs(lon) > 180)
                throw new IllegalArgumentException("invalid simulator GNSS coordinate");
            return new double[]{lat, lon};
        }
        var translation = record.getValuesVecMap().get("translation");
        String location = strings.get("location");
        if (translation == null || translation.getValuesCount() < 2 || location == null) return null;
        return Enu.toWgs84(translation.getValues(0), translation.getValues(1), location);
    }
}
