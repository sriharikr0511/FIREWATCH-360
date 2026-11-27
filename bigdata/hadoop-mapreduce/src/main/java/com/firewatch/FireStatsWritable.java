package com.firewatch;

import org.apache.hadoop.io.Writable;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;

/** Associative sufficient statistics for a safe MapReduce combiner. */
public class FireStatsWritable implements Writable {
    private long detectionCount;
    private long highConfidenceCount;
    private long frpValidCount;
    private double frpSum;
    private double maximumFrpMw;
    private long dayCount;
    private long nightCount;

    public FireStatsWritable() { }
    public FireStatsWritable(FireDetection detection) {
        detectionCount = 1;
        highConfidenceCount = detection.highConfidence() ? 1 : 0;
        if (detection.frpMw() != null) {
            frpValidCount = 1;
            frpSum = detection.frpMw();
            maximumFrpMw = detection.frpMw();
        }
        dayCount = "D".equals(detection.dayNight()) ? 1 : 0;
        nightCount = "N".equals(detection.dayNight()) ? 1 : 0;
    }
    public void merge(FireStatsWritable other) {
        detectionCount += other.detectionCount;
        highConfidenceCount += other.highConfidenceCount;
        frpValidCount += other.frpValidCount;
        frpSum += other.frpSum;
        maximumFrpMw = Math.max(maximumFrpMw, other.maximumFrpMw);
        dayCount += other.dayCount;
        nightCount += other.nightCount;
    }
    public long detectionCount() { return detectionCount; }
    public long highConfidenceCount() { return highConfidenceCount; }
    public long frpValidCount() { return frpValidCount; }
    public double frpSum() { return frpSum; }
    public double maximumFrpMw() { return maximumFrpMw; }
    public long dayCount() { return dayCount; }
    public long nightCount() { return nightCount; }
    public String averageFrpCsv() { return frpValidCount == 0 ? "" : Double.toString(frpSum / frpValidCount); }
    public String maximumFrpCsv() { return frpValidCount == 0 ? "" : Double.toString(maximumFrpMw); }

    @Override public void write(DataOutput out) throws IOException {
        out.writeLong(detectionCount); out.writeLong(highConfidenceCount); out.writeLong(frpValidCount);
        out.writeDouble(frpSum); out.writeDouble(maximumFrpMw); out.writeLong(dayCount); out.writeLong(nightCount);
    }
    @Override public void readFields(DataInput in) throws IOException {
        detectionCount = in.readLong(); highConfidenceCount = in.readLong(); frpValidCount = in.readLong();
        frpSum = in.readDouble(); maximumFrpMw = in.readDouble(); dayCount = in.readLong(); nightCount = in.readLong();
    }
}
