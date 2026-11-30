package com.firewatch;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.lib.input.CombineTextInputFormat;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.mapreduce.lib.output.TextOutputFormat;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

import java.time.Duration;
import java.time.Instant;
import java.util.Locale;

/** Starts real MapReduce jobs through the configured Hadoop client/YARN cluster. */
public class FirewatchDriver extends Configured implements Tool {
    static final String GRID_HEADER = "grid_latitude,grid_longitude,grid_center_latitude,grid_center_longitude,detection_count,high_confidence_count,frp_valid_count,average_frp_mw,maximum_frp_mw,day_count,night_count";
    static final String SATELLITE_HEADER = "source,detection_count,high_confidence_count,average_frp_mw,maximum_frp_mw,day_count,night_count";
    static final String HOURLY_HEADER = "acquisition_hour_utc,detection_count,high_confidence_count,average_frp_mw,maximum_frp_mw";

    private static final long MAX_SPLIT_BYTES = 128L * 1024 * 1024;

    @Override public int run(String[] args) throws Exception {
        if (args.length != 3) {
            System.err.printf("Usage: FirewatchDriver <grid|satellite|hourly> <hdfs-input-path> <new-hdfs-output-path> (received %d arguments)%n", args.length);
            return 2;
        }
        String type = args[0].toLowerCase(Locale.ROOT);
        Class<? extends Mapper> mapper;
        Class<? extends FireStatsCombiner> combiner;
        Class<? extends FireStatsReducer> reducer;
        String header;
        switch (type) {
            case "grid" -> { mapper = GridStatsMapper.class; combiner = GridStatsCombiner.class; reducer = GridStatsReducer.class; header = GRID_HEADER; }
            case "satellite" -> { mapper = SatelliteStatsMapper.class; combiner = SatelliteStatsCombiner.class; reducer = SatelliteStatsReducer.class; header = SATELLITE_HEADER; }
            case "hourly" -> { mapper = HourlyStatsMapper.class; combiner = HourlyStatsCombiner.class; reducer = HourlyStatsReducer.class; header = HOURLY_HEADER; }
            default -> throw new IllegalArgumentException("Unknown MapReduce job type: " + type);
        }
        Path input = new Path(args[1]);
        Path output = new Path(args[2]);
        Configuration configuration = getConf() == null ? new Configuration() : getConf();
        // This driver only supports YARN. The `yarn jar` launcher can start
        // RunJar without propagating mapred-site.xml into this Configuration,
        // even when the CLI preflight read it successfully. Force the
        // verified execution mode before creating the Job.
        configuration.set("mapreduce.framework.name", "yarn");
        if (!"yarn".equalsIgnoreCase(configuration.get("mapreduce.framework.name", "local"))) {
            throw new IllegalStateException("Refusing to run outside YARN: set mapreduce.framework.name=yarn in mapred-site.xml");
        }
        configuration.set(FireStatsReducer.JOB_CONFIG, type);
        configuration.set(FireStatsReducer.HEADER_CONFIG, header);
        FileSystem fs = output.getFileSystem(configuration);
        if (fs.exists(output)) throw new IllegalArgumentException("Refusing to overwrite existing Hadoop output path: " + output);

        Instant started = Instant.now();
        Job job = Job.getInstance(configuration, "firewatch-" + type + "-" + started.toEpochMilli());
        job.setJarByClass(FirewatchDriver.class);
        job.setMapperClass(mapper);
        job.setCombinerClass(combiner);
        job.setReducerClass(reducer);
        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(FireStatsWritable.class);
        job.setOutputKeyClass(NullWritable.class);
        job.setOutputValueClass(Text.class);
        job.setOutputFormatClass(TextOutputFormat.class);
        job.setNumReduceTasks(1);
        // Landing data is many small files under source=/acq_date= folders. Read
        // them recursively and pack them into a few splits, instead of paying for
        // one YARN container per file.
        job.setInputFormatClass(CombineTextInputFormat.class);
        CombineTextInputFormat.setMaxInputSplitSize(job, MAX_SPLIT_BYTES);
        FileInputFormat.setInputDirRecursive(job, true);
        FileInputFormat.addInputPath(job, input);
        FileOutputFormat.setOutputPath(job, output);

        boolean success = job.waitForCompletion(true);
        Instant finished = Instant.now();
        var counters = job.getCounters();
        String jobId = job.getJobID() == null ? "" : job.getJobID().toString();
        System.out.printf("FIREWATCH_JOB_RESULT={\"job_name\":\"%s\",\"job_id\":\"%s\",\"status\":\"%s\",\"started_at\":\"%s\",\"completed_at\":\"%s\",\"duration_seconds\":%.3f,\"input_records\":%d,\"valid_records\":%d,\"invalid_records\":%d,\"invalid_coordinates\":%d,\"invalid_date_time\":%d,\"invalid_source\":%d,\"malformed_csv\":%d,\"invalid_frp\":%d,\"missing_confidence\":%d,\"high_confidence_records\":%d,\"output_records\":%d}%n",
                type, jobId, success ? "SUCCEEDED" : "FAILED", started, finished,
                Duration.between(started, finished).toMillis() / 1000.0,
                counter(counters, FirewatchCounters.Records.TOTAL_INPUT_RECORDS),
                counter(counters, FirewatchCounters.Records.VALID_RECORDS),
                counter(counters, FirewatchCounters.Records.INVALID_RECORDS),
                counter(counters, FirewatchCounters.Records.INVALID_COORDINATES),
                counter(counters, FirewatchCounters.Records.INVALID_DATE_TIME),
                counter(counters, FirewatchCounters.Records.INVALID_SOURCE),
                counter(counters, FirewatchCounters.Records.MALFORMED_CSV),
                counter(counters, FirewatchCounters.Records.INVALID_FRP),
                counter(counters, FirewatchCounters.Records.MISSING_CONFIDENCE),
                counter(counters, FirewatchCounters.Records.HIGH_CONFIDENCE_RECORDS),
                counter(counters, org.apache.hadoop.mapreduce.TaskCounter.REDUCE_OUTPUT_RECORDS) - 1);
        return success ? 0 : 1;
    }

    private static long counter(org.apache.hadoop.mapreduce.Counters counters, Enum<?> counter) {
        return counters.findCounter(counter).getValue();
    }

    public static void main(String[] args) throws Exception {
        System.exit(ToolRunner.run(new Configuration(), new FirewatchDriver(), args));
    }
}
