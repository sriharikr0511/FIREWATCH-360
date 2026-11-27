package com.firewatch;

import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

import java.io.IOException;

public class FireStatsCombiner extends Reducer<Text, FireStatsWritable, Text, FireStatsWritable> {
    @Override protected void reduce(Text key, Iterable<FireStatsWritable> values, Context context) throws IOException, InterruptedException {
        FireStatsWritable total = new FireStatsWritable();
        for (FireStatsWritable value : values) total.merge(value);
        context.write(key, total);
    }
}
