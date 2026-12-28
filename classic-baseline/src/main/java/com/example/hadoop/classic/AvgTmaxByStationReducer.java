package com.example.hadoop.classic;

import java.io.IOException;
import org.apache.hadoop.io.DoubleWritable;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

public class AvgTmaxByStationReducer extends Reducer<Text, IntWritable, Text, DoubleWritable> {
    @Override
    protected void reduce(Text key, Iterable<IntWritable> values, Context context)
            throws IOException, InterruptedException {

        long sum = 0;
        long count = 0;

        for (IntWritable v : values) {
            sum += v.get();
            count++;
        }

        if (count > 0) {
            double avgCelsius = (sum / (double) count) / 10.0;
            context.write(key, new DoubleWritable(avgCelsius));
        }
    }
}
