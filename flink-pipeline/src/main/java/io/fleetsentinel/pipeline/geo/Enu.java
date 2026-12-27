package io.fleetsentinel.pipeline.geo;

import java.util.Map;
import net.sf.geographiclib.Geodesic;

/** nuScenes 지도 원점에서 동쪽·북쪽으로 이동한 거리(m)를 위도·경도(도)로 변환한다. */
public final class Enu {
    public static final double EARTH_RADIUS_M = 6_378_137.0;

    // simulation/nuscenes/geo.py와 같은 구면 모델이다. 편평률을 바꾸면 경계 근처의 ODD 판정도 바뀐다.
    private static final Geodesic SPHERE = new Geodesic(EARTH_RADIUS_M, 0);

    private record Origin(double latitude, double longitude) {}

    // nuScenes 지도마다 남서쪽 원점이 다르므로 같은 (x, y)라도 지역을 먼저 확인한다.
    private static final Map<String, Origin> ORIGINS = Map.of(
            "boston-seaport", new Origin(42.336849169438615, -71.05785369873047),
            "singapore-onenorth", new Origin(1.2882100868743724, 103.78475189208984),
            "singapore-hollandvillage", new Origin(1.2993652317780957, 103.78217697143555),
            "singapore-queenstown", new Origin(1.2782562240223188, 103.76741409301758));

    private Enu() {}

    public static boolean known(String location) {
        return location != null && ORIGINS.containsKey(location);
    }

    private static Origin origin(String location) {
        if (!known(location)) throw new IllegalArgumentException("알 수 없는 지역: " + location);
        return ORIGINS.get(location);
    }

    public static double[] toWgs84(double east, double north, String location) {
        var origin = origin(location);
        double distance = Math.hypot(east, north);
        if (!Double.isFinite(distance)) throw new IllegalArgumentException("유효하지 않은 ENU 거리");

        // 방위각은 북쪽이 0도이고 동쪽이 90도여서 atan2에 동쪽 거리를 먼저 넣는다.
        double azimuth = Math.toDegrees(Math.atan2(east, north));
        var point = SPHERE.Direct(origin.latitude(), origin.longitude(), azimuth, distance);
        return new double[]{point.lat2, point.lon2};
    }

    /** 두 지점의 거리와 출발 방위각을 동쪽·북쪽 성분으로 나눠 왕복 오차를 확인한다. */
    public static double[] toEnu(double latitude, double longitude, String location) {
        var origin = origin(location);
        var path = SPHERE.Inverse(origin.latitude(), origin.longitude(), latitude, longitude);
        double azimuth = Math.toRadians(path.azi1);
        return new double[]{path.s12 * Math.sin(azimuth), path.s12 * Math.cos(azimuth)};
    }
}
