package com.example.hadoop.optimized.ghcn;

import org.apache.hadoop.io.DoubleWritable;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

import java.io.IOException;

public class MaxPrcpByDayReducer extends Reducer<Text, IntWritable, Text, DoubleWritable> {

    private final DoubleWritable outValue = new DoubleWritable();

    @Override
    protected void reduce(Text key, Iterable<IntWritable> values, Context context)
            throws IOException, InterruptedException {

        Integer max = null;

        for (IntWritable v : values) {
            if (max == null || v.get() > max) {
                max = v.get();
            }
        }

        if (max != null) {
            outValue.set(max / 10.0);
            context.write(key, outValue);
        }
    }
}
