package com.firewatch;

public class SatelliteStatsMapper extends FireDetectionMapper {
    @Override protected String groupKey(FireDetection detection) {
        String source = detection.source();
        return source.startsWith("VIIRS_") ? source : null;
    }
}
