package com.example.hadoop.classic;

import java.io.IOException;
import org.apache.hadoop.io.DoubleWritable;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

public class MaxPrcpByDayReducer extends Reducer<Text, IntWritable, Text, DoubleWritable> {
    @Override
    protected void reduce(Text key, Iterable<IntWritable> values, Context context)
            throws IOException, InterruptedException {

        int max = Integer.MIN_VALUE;

        for (IntWritable v : values) {
            if (v.get() > max) {
                max = v.get();
            }
        }

        if (max != Integer.MIN_VALUE) {
            double maxMm = max / 10.0;
            context.write(key, new DoubleWritable(maxMm));
        }
    }
}
