package com.firewatch;

public final class FirewatchCounters {
    private FirewatchCounters() { }
    public enum Records {
        TOTAL_INPUT_RECORDS,
        VALID_RECORDS,
        INVALID_RECORDS,
        INVALID_COORDINATES,
        INVALID_DATE_TIME,
        INVALID_SOURCE,
        MALFORMED_CSV,
        INVALID_FRP,
        MISSING_CONFIDENCE,
        HIGH_CONFIDENCE_RECORDS,
        REPEATED_HEADERS
    }
}
