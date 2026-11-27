package com.firewatch;

public class GridStatsMapper extends FireDetectionMapper {
    @Override protected String groupKey(FireDetection detection) {
        return detection.gridLatitude() + "," + detection.gridLongitude();
    }
}
