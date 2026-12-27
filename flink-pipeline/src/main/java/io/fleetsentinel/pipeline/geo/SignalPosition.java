package io.fleetsentinel.pipeline.geo;

import io.fleetsentinel.gateway.proto.VehicleSignal;

/** 위치 신호에서 [위도, 경도]를 구한다. 좌표 정보가 부족하면 위치를 비워 둔다. */
public final class SignalPosition {
    private SignalPosition() {}

    public static double[] derive(VehicleSignal record) {
        if (!"ego_pose".equals(record.getChannel())) return null;

        var tags = record.getValuesStrMap();
        // Webots 로컬 좌표는 nuScenes의 지도 원점과 무관하다. GNSS가 없을 때도 변환을 시도하지 않는다.
        if ("webots".equals(tags.get("source"))) {
            if (!"wgs84".equals(tags.get("coordinate_reference"))) return null;
            return gnss(record);
        }

        var translation = record.getValuesVecMap().get("translation");
        String location = tags.get("location");
        if (translation == null || translation.getValuesCount() < 2 || location == null) return null;
        return Enu.toWgs84(translation.getValues(0), translation.getValues(1), location);
    }

    private static double[] gnss(VehicleSignal record) {
        var numbers = record.getValuesNumMap();
        Double lat = numbers.get("lat"), lon = numbers.get("lon");
        // 적도나 본초 자오선의 0도는 유효하다. 값이 있는데 범위를 벗어난 경우만 오류로 구분한다.
        if (lat == null || lon == null) return null;
        if (!Double.isFinite(lat) || !Double.isFinite(lon) || Math.abs(lat) > 90 || Math.abs(lon) > 180) {
            throw new IllegalArgumentException("invalid simulator GNSS coordinate");
        }
        return new double[]{lat, lon};
    }
}
