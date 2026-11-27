package com.firewatch;

import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.time.LocalDate;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class FireStatsWritableTest {
    private FireDetection row(String source, String confidence, Double frp, String dayNight) {
        return new FireDetection(1, 2, LocalDate.parse("2026-01-02"), 12, source, confidence, frp, dayNight);
    }

    @Test void combinerMergePreservesSufficientStatistics() {
        var rows = List.of(
                new FireStatsWritable(row("VIIRS_SNPP_NRT", "h", 10.0, "D")),
                new FireStatsWritable(row("VIIRS_SNPP_NRT", "high", 30.0, "N")),
                new FireStatsWritable(row("VIIRS_SNPP_NRT", "nominal", null, "D")));
        FireStatsWritable direct = new FireStatsWritable();
        rows.forEach(direct::merge);
        FireStatsWritable leftChunk = new FireStatsWritable();
        leftChunk.merge(rows.get(0)); leftChunk.merge(rows.get(1));
        FireStatsWritable combined = new FireStatsWritable();
        combined.merge(leftChunk); combined.merge(rows.get(2));
        assertEquals(direct.detectionCount(), combined.detectionCount());
        assertEquals(3, combined.detectionCount());
        assertEquals(2, combined.highConfidenceCount());
        assertEquals(2, combined.frpValidCount());
        assertEquals("20.0", combined.averageFrpCsv());
        assertEquals("30.0", combined.maximumFrpCsv());
        assertEquals(2, combined.dayCount());
        assertEquals(1, combined.nightCount());
    }

    @Test void writableRoundTripPreservesCountersAndInvalidFrpHandling() throws Exception {
        FireStatsWritable original = new FireStatsWritable(row("VIIRS_SNPP_NRT", "high", null, "N"));
        var bytes = new ByteArrayOutputStream();
        original.write(new DataOutputStream(bytes));
        FireStatsWritable copy = new FireStatsWritable();
        copy.readFields(new DataInputStream(new ByteArrayInputStream(bytes.toByteArray())));
        assertEquals(1, copy.detectionCount());
        assertEquals(1, copy.highConfidenceCount());
        assertEquals(0, copy.frpValidCount());
        assertEquals("", copy.averageFrpCsv());
        assertEquals(1, copy.nightCount());
    }
}
