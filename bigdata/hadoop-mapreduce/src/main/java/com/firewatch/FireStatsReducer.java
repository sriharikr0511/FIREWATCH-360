package com.firewatch;

import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

import java.io.IOException;

public class FireStatsReducer extends Reducer<Text, FireStatsWritable, NullWritable, Text> {
    static final String HEADER_CONFIG = "firewatch.output.header";
    static final String JOB_CONFIG = "firewatch.job.type";
    private String jobType;

    @Override protected void setup(Context context) throws IOException, InterruptedException {
        jobType = context.getConfiguration().get(JOB_CONFIG, "");
        context.write(NullWritable.get(), new Text(context.getConfiguration().get(HEADER_CONFIG, "")));
    }

    @Override protected void reduce(Text key, Iterable<FireStatsWritable> values, Context context) throws IOException, InterruptedException {
        FireStatsWritable total = new FireStatsWritable();
        for (FireStatsWritable value : values) total.merge(value);
        String row = switch (jobType) {
            case "grid" -> gridRow(key.toString(), total);
            case "satellite" -> satelliteRow(key.toString(), total);
            case "hourly" -> hourlyRow(key.toString(), total);
            default -> throw new IOException("Unsupported FIREWATCH job type: " + jobType);
        };
        context.write(NullWritable.get(), new Text(row));
    }

    private static String gridRow(String key, FireStatsWritable stats) throws IOException {
        String[] parts = key.split(",", -1);
        if (parts.length != 2) throw new IOException("Malformed grid key: " + key);
        int lat = Integer.parseInt(parts[0]);
        int lon = Integer.parseInt(parts[1]);
        return "%d,%d,%.1f,%.1f,%d,%d,%d,%s,%s,%d,%d".formatted(
                lat, lon, lat + 0.5, lon + 0.5, stats.detectionCount(), stats.highConfidenceCount(),
                stats.frpValidCount(), stats.averageFrpCsv(), stats.maximumFrpCsv(), stats.dayCount(), stats.nightCount());
    }
    private static String satelliteRow(String source, FireStatsWritable stats) {
        return "%s,%d,%d,%s,%s,%d,%d".formatted(source, stats.detectionCount(), stats.highConfidenceCount(),
                stats.averageFrpCsv(), stats.maximumFrpCsv(), stats.dayCount(), stats.nightCount());
    }
    private static String hourlyRow(String hour, FireStatsWritable stats) {
        return "%s,%d,%d,%s,%s".formatted(hour, stats.detectionCount(), stats.highConfidenceCount(),
                stats.averageFrpCsv(), stats.maximumFrpCsv());
    }
}
