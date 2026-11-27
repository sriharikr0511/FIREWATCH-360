package com.firewatch;

import java.time.LocalDate;

public record FireDetection(
        double latitude,
        double longitude,
        LocalDate acquisitionDate,
        int utcHour,
        String source,
        String confidence,
        Double frpMw,
        String dayNight) {

    public int gridLatitude() { return (int) Math.floor(latitude); }
    public int gridLongitude() { return (int) Math.floor(longitude); }
    public boolean highConfidence() { return "h".equals(confidence) || "high".equals(confidence); }
    public String acquisitionHourUtc() {
        return "%sT%02d:00:00Z".formatted(acquisitionDate, utcHour);
    }
}
