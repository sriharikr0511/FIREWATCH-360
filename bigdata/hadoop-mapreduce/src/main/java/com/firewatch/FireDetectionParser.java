package com.firewatch;

import org.apache.commons.csv.CSVFormat;
import org.apache.commons.csv.CSVParser;
import org.apache.commons.csv.CSVRecord;

import java.io.IOException;
import java.io.StringReader;
import java.time.LocalDate;
import java.time.LocalTime;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/** Header-aware parser for NASA FIRMS raw CSV and FIREWATCH normalized landing CSV. */
public final class FireDetectionParser {
    private FireDetectionParser() { }

    public enum InvalidReason { NONE, COORDINATES, DATE_TIME, SOURCE }

    public record Schema(Map<String, Integer> columns) {
        public int column(String... aliases) {
            for (String alias : aliases) {
                Integer position = columns.get(normalize(alias));
                if (position != null) return position;
            }
            return -1;
        }
        public boolean isHeader(List<String> values) {
            int lat = column("latitude", "lat");
            int lon = column("longitude", "lon", "lng");
            int date = column("acq_date", "acquisition_date", "date");
            return at(values, lat).equalsIgnoreCase("latitude")
                    || at(values, lat).equalsIgnoreCase("lat")
                    || at(values, lon).equalsIgnoreCase("longitude")
                    || at(values, date).equalsIgnoreCase("acq_date");
        }
    }

    public record ParseResult(FireDetection detection, InvalidReason invalidReason, boolean invalidFrp, boolean missingConfidence, boolean header) {
        public boolean valid() { return detection != null && invalidReason == InvalidReason.NONE; }
        static ParseResult invalid(InvalidReason reason) { return new ParseResult(null, reason, false, false, false); }
    }

    public static Schema parseHeader(String line) throws IOException {
        List<String> headers = parseRecord(line);
        if (headers.isEmpty()) throw new IOException("CSV header is empty");
        Map<String, Integer> columns = new HashMap<>();
        for (int i = 0; i < headers.size(); i++) columns.put(normalize(headers.get(i)), i);
        Schema schema = new Schema(Map.copyOf(columns));
        if (schema.column("latitude", "lat") < 0 || schema.column("longitude", "lon", "lng") < 0
                || schema.column("acq_date", "acquisition_date", "date") < 0
                || schema.column("acq_time", "acquisition_time", "time") < 0) {
            throw new IOException("CSV is missing latitude, longitude, acquisition date, or acquisition time columns");
        }
        return schema;
    }

    public static ParseResult parse(String line, Schema schema, String sourceFallback) throws IOException {
        List<String> values = parseRecord(line);
        if (values.isEmpty()) return ParseResult.invalid(InvalidReason.DATE_TIME);
        if (schema.isHeader(values)) return new ParseResult(null, InvalidReason.NONE, false, false, true);

        final double latitude;
        final double longitude;
        try {
            latitude = Double.parseDouble(value(values, schema, "latitude", "lat"));
            longitude = Double.parseDouble(value(values, schema, "longitude", "lon", "lng"));
            if (!Double.isFinite(latitude) || !Double.isFinite(longitude)
                    || latitude < -90 || latitude > 90 || longitude < -180 || longitude > 180) {
                return ParseResult.invalid(InvalidReason.COORDINATES);
            }
        } catch (IllegalArgumentException e) {
            return ParseResult.invalid(InvalidReason.COORDINATES);
        }

        final LocalDate date;
        final int hour;
        try {
            date = LocalDate.parse(value(values, schema, "acq_date", "acquisition_date", "date"));
            String rawTime = value(values, schema, "acq_time", "acquisition_time", "time").split("\\.", 2)[0].replaceAll("\\D", "");
            if (rawTime.isEmpty() || rawTime.length() > 4) return ParseResult.invalid(InvalidReason.DATE_TIME);
            String hhmm = "0".repeat(4 - rawTime.length()) + rawTime;
            LocalTime parsedTime = LocalTime.of(Integer.parseInt(hhmm.substring(0, 2)), Integer.parseInt(hhmm.substring(2, 4)));
            hour = parsedTime.getHour();
        } catch (java.time.DateTimeException | IllegalArgumentException e) {
            return ParseResult.invalid(InvalidReason.DATE_TIME);
        }

        String source = optionalValue(values, schema, "source");
        if (source.isBlank()) source = sourceFallback == null ? "" : sourceFallback.trim();
        if (source.isBlank()) return ParseResult.invalid(InvalidReason.SOURCE);
        String confidence = optionalValue(values, schema, "confidence").toLowerCase(Locale.ROOT);
        boolean missingConfidence = confidence.isBlank();
        if (missingConfidence) confidence = "unclassified";
        String dayNight = optionalValue(values, schema, "daynight", "day_night").toUpperCase(Locale.ROOT);
        if (!dayNight.equals("D") && !dayNight.equals("N")) dayNight = "";

        String rawFrp = optionalValue(values, schema, "frp", "fire_radiative_power");
        Double frp = null;
        boolean invalidFrp = false;
        if (!rawFrp.isBlank() && !rawFrp.equalsIgnoreCase("NA") && !rawFrp.equalsIgnoreCase("N/A")) {
            try {
                double parsedFrp = Double.parseDouble(rawFrp);
                if (Double.isFinite(parsedFrp) && parsedFrp >= 0) frp = parsedFrp;
                else invalidFrp = true;
            } catch (NumberFormatException e) { invalidFrp = true; }
        } else invalidFrp = true;

        return new ParseResult(new FireDetection(latitude, longitude, date, hour, source, confidence, frp, dayNight), InvalidReason.NONE, invalidFrp, missingConfidence, false);
    }

    static List<String> parseRecord(String line) throws IOException {
        String cleaned = line == null ? "" : line.stripLeading();
        if (cleaned.startsWith("\uFEFF")) cleaned = cleaned.substring(1);
        try (CSVParser parser = CSVParser.parse(cleaned, CSVFormat.RFC4180.builder().setTrim(true).get())) {
            var iterator = parser.iterator();
            return iterator.hasNext() ? iterator.next().toList() : List.of();
        }
    }

    private static String value(List<String> values, Schema schema, String... aliases) {
        int index = schema.column(aliases);
        if (index < 0 || index >= values.size()) throw new IllegalArgumentException("CSV field is missing");
        return values.get(index).trim();
    }
    private static String optionalValue(List<String> values, Schema schema, String... aliases) {
        int index = schema.column(aliases);
        return index < 0 || index >= values.size() ? "" : values.get(index).trim();
    }
    private static String at(List<String> values, int index) { return index < 0 || index >= values.size() ? "" : values.get(index).trim(); }
    private static String normalize(String value) { return value == null ? "" : value.strip().replace("\uFEFF", "").toLowerCase(Locale.ROOT); }
}
