package com.example.hadoop.optimized.customers;

import org.apache.hadoop.io.DoubleWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

import java.io.IOException;

public class MaxDoubleReducer extends Reducer<Text, DoubleWritable, Text, DoubleWritable> {
    private final DoubleWritable outValue = new DoubleWritable();

    @Override
    protected void reduce(Text key, Iterable<DoubleWritable> values, Context context)
            throws IOException, InterruptedException {
        Double max = null;
        for (DoubleWritable value : values) {
            double current = value.get();
            if (max == null || current > max) {
                max = current;
            }
        }
        if (max != null) {
            outValue.set(max);
            context.write(key, outValue);
        }
    }
}
