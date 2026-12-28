package com.example.hadoop.optimized.taxi;

import com.example.hadoop.optimized.common.AvgPairWritable;
import org.apache.hadoop.io.DoubleWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

import java.io.IOException;

public class AvgMilliMilesReducer extends Reducer<Text, AvgPairWritable, Text, DoubleWritable> {

    private final DoubleWritable outValue = new DoubleWritable();

    @Override
    protected void reduce(Text key, Iterable<AvgPairWritable> values, Context context)
            throws IOException, InterruptedException {
        long sum = 0L;
        long count = 0L;
        for (AvgPairWritable value : values) {
            sum += value.getSum();
            count += value.getCount();
        }
        if (count > 0L) {
            outValue.set((sum / (double) count) / 1000.0);
            context.write(key, outValue);
        }
    }
}
