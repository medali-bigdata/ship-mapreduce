package com.example.hadoop.optimized.ghcn;

import com.example.hadoop.optimized.common.AvgPairWritable;
import org.apache.hadoop.io.DoubleWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

import java.io.IOException;

public class AvgTmaxByStationReducer extends Reducer<Text, AvgPairWritable, Text, DoubleWritable> {

    private final DoubleWritable outValue = new DoubleWritable();

    @Override
    protected void reduce(Text key, Iterable<AvgPairWritable> values, Context context)
            throws IOException, InterruptedException {

        long sum = 0L;
        long count = 0L;

        for (AvgPairWritable v : values) {
            sum += v.getSum();
            count += v.getCount();
        }

        if (count > 0) {
            double avg = (sum / (double) count) / 10.0;
            outValue.set(avg);
            context.write(key, outValue);
        }
    }
}
