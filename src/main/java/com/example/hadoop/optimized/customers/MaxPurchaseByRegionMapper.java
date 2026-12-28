package com.example.hadoop.optimized.customers;

import org.apache.hadoop.io.DoubleWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

import java.io.IOException;

public class MaxPurchaseByRegionMapper extends Mapper<LongWritable, Text, Text, DoubleWritable> {
    private final Text outKey = new Text();
    private final DoubleWritable outValue = new DoubleWritable();

    @Override
    protected void map(LongWritable key, Text value, Context context)
            throws IOException, InterruptedException {
        CustomerRecord record = CustomerCsvUtils.parse(value.toString());
        if (record == null || !CustomerCsvUtils.matchesFilters(record, context.getConfiguration())) {
            return;
        }
        outKey.set(record.getRegion());
        outValue.set(record.getPurchaseAmount());
        context.write(outKey, outValue);
    }
}
