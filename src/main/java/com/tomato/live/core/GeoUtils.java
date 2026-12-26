package com.tomato.live.core;

/**
 * Geospatial math: Haversine distance, GeoHash cell encoding, ETA & surge pricing.
 */
public final class GeoUtils {
    private static final double EARTH_RADIUS_KM = 6371.0088;
    private static final char[] BASE32 = "0123456789bcdefghjkmnpqrstuvwxyz".toCharArray();
    private static final int[] BITS = {16, 8, 4, 2, 1};

    private GeoUtils() {}

    public static double haversineKm(double lat1, double lng1, double lat2, double lng2) {
        double phi1 = Math.toRadians(lat1);
        double phi2 = Math.toRadians(lat2);
        double dPhi = Math.toRadians(lat2 - lat1);
        double dLambda = Math.toRadians(lng2 - lng1);
        double a = Math.pow(Math.sin(dPhi / 2.0), 2)
                + Math.cos(phi1) * Math.cos(phi2) * Math.pow(Math.sin(dLambda / 2.0), 2);
        return 2.0 * EARTH_RADIUS_KM * Math.asin(Math.min(1.0, Math.sqrt(a)));
    }

    public static String geohashEncode(double lat, double lng, int precision) {
        double[] latInterval = {-90.0, 90.0};
        double[] lngInterval = {-180.0, 180.0};
        boolean even = true;
        int bit = 0;
        int ch = 0;
        StringBuilder out = new StringBuilder(precision);

        while (out.length() < precision) {
            if (even) {
                double mid = (lngInterval[0] + lngInterval[1]) / 2.0;
                if (lng >= mid) {
                    ch |= BITS[bit];
                    lngInterval[0] = mid;
                } else {
                    lngInterval[1] = mid;
                }
            } else {
                double mid = (latInterval[0] + latInterval[1]) / 2.0;
                if (lat >= mid) {
                    ch |= BITS[bit];
                    latInterval[0] = mid;
                } else {
                    latInterval[1] = mid;
                }
            }
            even = !even;
            if (bit < 4) {
                bit++;
            } else {
                out.append(BASE32[ch]);
                bit = 0;
                ch = 0;
            }
        }
        return out.toString();
    }

    public static int estimateEtaSeconds(double distanceKm, double speedKmh, int prepBufferSeconds, double surgeMultiplier) {
        double effectiveSpeed = Math.max(8.0, speedKmh / Math.max(1.0, surgeMultiplier * 0.85));
        double travelSec = (Math.max(0.0, distanceKm) / effectiveSpeed) * 3600.0;
        return (int) Math.round(travelSec + Math.max(0, prepBufferSeconds));
    }

    public static double computeSurgeMultiplier(long pendingOrders, long availableRiders) {
        if (pendingOrders <= 0) return 1.0;
        if (availableRiders <= 0) return 2.0;
        double ratio = (double) pendingOrders / availableRiders;
        if (ratio <= 1.0) return 1.0;
        if (ratio <= 2.0) return Math.round((1.0 + 0.25 * (ratio - 1.0)) * 100.0) / 100.0;
        return Math.round(Math.min(2.5, 1.25 + 0.35 * (ratio - 2.0)) * 100.0) / 100.0;
    }

    public static double round(double value, int decimals) {
        double scale = Math.pow(10, decimals);
        return Math.round(value * scale) / scale;
    }
}
