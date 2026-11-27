package com.firewatch;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.util.ToolRunner;

public final class GridStatsDriver {
    private GridStatsDriver() { }
    public static void main(String[] args) throws Exception {
        if (args.length != 2) throw new IllegalArgumentException("Usage: GridStatsDriver <input> <output>");
        System.exit(ToolRunner.run(new Configuration(), new FirewatchDriver(), new String[]{"grid", args[0], args[1]}));
    }
}
