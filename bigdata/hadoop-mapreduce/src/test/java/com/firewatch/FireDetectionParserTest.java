package com.firewatch;

import org.junit.jupiter.api.Test;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class FireDetectionParserTest {
    private FireDetectionParser.Schema schema(String header) throws Exception {
        return FireDetectionParser.parseHeader(header);
    }

    @Test void parsesNormalizedAndRawHeaderLayoutsByName() throws Exception {
        var normalized = schema("id,latitude,longitude,acq_date,acq_time,source,confidence,frp,daynight");
        var row = FireDetectionParser.parse("id,13.25,77.75,2026-01-02,1305,VIIRS_NOAA20_NRT,h,10.0,D", normalized, "");
        assertTrue(row.valid());
        assertEquals("VIIRS_NOAA20_NRT", row.detection().source());
        assertTrue(row.detection().highConfidence());

        var raw = schema("latitude,longitude,bright_ti4,acq_date,acq_time,satellite,instrument,confidence,frp,daynight");
        var rawRow = FireDetectionParser.parse("13.25,77.75,331.49,2026-01-02,2,N20,VIIRS,n,10.0,D", raw, "VIIRS_NOAA20_NRT");
        assertTrue(rawRow.valid());
        assertEquals("VIIRS_NOAA20_NRT", rawRow.detection().source());
        assertFalse(rawRow.detection().highConfidence());
    }

    @Test void floorsNegativeCoordinatesAndBuildsUtcHourKey() throws Exception {
        var parsed = FireDetectionParser.parse("-0.25,-78.25,2026-01-02,7,VIIRS_NOAA21_NRT,low,20,N",
                schema("latitude,longitude,acq_date,acq_time,source,confidence,frp,daynight"), "");
        assertTrue(parsed.valid());
        assertEquals(-1, parsed.detection().gridLatitude());
        assertEquals(-79, parsed.detection().gridLongitude());
        assertEquals("2026-01-02T00:00:00Z", parsed.detection().acquisitionHourUtc());
    }

    @Test void keepsValidDetectionWhenFrpIsMissingOrInvalid() throws Exception {
        var parsed = FireDetectionParser.parse("1.5,2.5,2026-01-02,2359,VIIRS_SNPP_NRT,,bad,D",
                schema("latitude,longitude,acq_date,acq_time,source,confidence,frp,daynight"), "");
        assertTrue(parsed.valid());
        assertTrue(parsed.invalidFrp());
        assertTrue(parsed.missingConfidence());
        assertNull(parsed.detection().frpMw());
        assertFalse(parsed.detection().highConfidence());
        assertEquals("2026-01-02T23:00:00Z", parsed.detection().acquisitionHourUtc());
    }

    @Test void rejectsInvalidCoordinatesAndDatesAndDetectsRepeatedHeader() throws Exception {
        var csvSchema = schema("latitude,longitude,acq_date,acq_time,source,confidence,frp,daynight");
        assertEquals(FireDetectionParser.InvalidReason.COORDINATES,
                FireDetectionParser.parse("91,10,2026-01-02,1010,VIIRS_SNPP_NRT,h,1,D", csvSchema, "").invalidReason());
        assertEquals(FireDetectionParser.InvalidReason.DATE_TIME,
                FireDetectionParser.parse("1,10,not-a-date,1010,VIIRS_SNPP_NRT,h,1,D", csvSchema, "").invalidReason());
        assertTrue(FireDetectionParser.parse("latitude,longitude,acq_date,acq_time,source,confidence,frp,daynight", csvSchema, "").header());
    }

    @Test void fixtureIsExplicitlySyntheticAndContainsExpectedCases() throws Exception {
        try (var input = getClass().getResourceAsStream("/firms-test-fixture.csv")) {
            assertNotNull(input);
            try (var reader = new BufferedReader(new InputStreamReader(input, StandardCharsets.UTF_8))) {
                assertTrue(reader.readLine().startsWith("# TEST FIXTURE ONLY"));
                var csvSchema = schema(reader.readLine());
                List<FireDetectionParser.ParseResult> rows = reader.lines()
                        .map(line -> {
                            try { return FireDetectionParser.parse(line, csvSchema, ""); }
                            catch (Exception e) { throw new RuntimeException(e); }
                        }).toList();
                assertEquals(4, rows.size());
                assertEquals(3, rows.stream().filter(FireDetectionParser.ParseResult::valid).count());
                assertEquals(1, rows.stream().filter(r -> r.invalidReason() == FireDetectionParser.InvalidReason.COORDINATES).count());
            }
        }
    }
}
