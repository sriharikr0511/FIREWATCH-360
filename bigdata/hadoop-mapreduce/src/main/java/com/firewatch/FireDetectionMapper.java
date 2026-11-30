package com.firewatch;

import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.MRJobConfig;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.lib.input.FileSplit;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** Loads each file's header by name, so mapper logic never depends on column indexes. */
public abstract class FireDetectionMapper extends Mapper<LongWritable, Text, Text, FireStatsWritable> {
    private static final Pattern SOURCE_PARTITION = Pattern.compile("(?:^|/)source=([^/]+)(?:/|$)");
    private FireDetectionParser.Schema schema;
    private String sourceFallback;
    private String currentFile;
    private final Text outputKey = new Text();

    /** The file the current record comes from. One combined split spans many landing files. */
    private static String inputFile(Context context) throws IOException {
        if (context.getInputSplit() instanceof FileSplit split) return split.getPath().toString();
        // Set by CombineFileRecordReader each time it moves to the next file.
        String file = context.getConfiguration().get(MRJobConfig.MAP_INPUT_FILE);
        if (file == null) throw new IOException("Cannot determine the input file for the current split");
        return file;
    }

    private void loadFile(Path input, Context context) throws IOException {
        schema = null;
        Matcher matcher = SOURCE_PARTITION.matcher(input.toString());
        sourceFallback = matcher.find() ? matcher.group(1) : "";
        FileSystem fs = input.getFileSystem(context.getConfiguration());
        try (FSDataInputStream stream = fs.open(input);
             BufferedReader reader = new BufferedReader(new InputStreamReader(stream, StandardCharsets.UTF_8))) {
            String header = reader.readLine();
            if (header == null) return;
            schema = FireDetectionParser.parseHeader(header);
        }
    }

    @Override protected void map(LongWritable offset, Text text, Context context) throws IOException, InterruptedException {
        String file = inputFile(context);
        if (!file.equals(currentFile)) {
            loadFile(new Path(file), context);
            currentFile = file;
        }
        String line = text.toString();
        if (line.isBlank() || schema == null) return;
        final FireDetectionParser.ParseResult parsed;
        try {
            parsed = FireDetectionParser.parse(line, schema, sourceFallback);
        } catch (IOException | RuntimeException e) {
            context.getCounter(FirewatchCounters.Records.TOTAL_INPUT_RECORDS).increment(1);
            context.getCounter(FirewatchCounters.Records.INVALID_RECORDS).increment(1);
            context.getCounter(FirewatchCounters.Records.MALFORMED_CSV).increment(1);
            return;
        }
        if (parsed.header()) {
            context.getCounter(FirewatchCounters.Records.REPEATED_HEADERS).increment(1);
            return;
        }
        context.getCounter(FirewatchCounters.Records.TOTAL_INPUT_RECORDS).increment(1);
        if (!parsed.valid()) {
            context.getCounter(FirewatchCounters.Records.INVALID_RECORDS).increment(1);
            if (parsed.invalidReason() == FireDetectionParser.InvalidReason.COORDINATES)
                context.getCounter(FirewatchCounters.Records.INVALID_COORDINATES).increment(1);
            if (parsed.invalidReason() == FireDetectionParser.InvalidReason.DATE_TIME)
                context.getCounter(FirewatchCounters.Records.INVALID_DATE_TIME).increment(1);
            if (parsed.invalidReason() == FireDetectionParser.InvalidReason.SOURCE)
                context.getCounter(FirewatchCounters.Records.INVALID_SOURCE).increment(1);
            return;
        }
        FireDetection detection = parsed.detection();
        context.getCounter(FirewatchCounters.Records.VALID_RECORDS).increment(1);
        if (parsed.invalidFrp()) context.getCounter(FirewatchCounters.Records.INVALID_FRP).increment(1);
        if (parsed.missingConfidence()) context.getCounter(FirewatchCounters.Records.MISSING_CONFIDENCE).increment(1);
        if (detection.highConfidence()) context.getCounter(FirewatchCounters.Records.HIGH_CONFIDENCE_RECORDS).increment(1);
        String key = groupKey(detection);
        if (key == null || key.isBlank()) {
            context.getCounter(FirewatchCounters.Records.INVALID_RECORDS).increment(1);
            return;
        }
        outputKey.set(key);
        context.write(outputKey, new FireStatsWritable(detection));
    }

    protected abstract String groupKey(FireDetection detection);
}
