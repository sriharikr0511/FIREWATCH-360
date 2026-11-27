package com.firewatch;

public class HourlyStatsMapper extends FireDetectionMapper {
    @Override protected String groupKey(FireDetection detection) {
        return detection.acquisitionHourUtc();
    }
}
