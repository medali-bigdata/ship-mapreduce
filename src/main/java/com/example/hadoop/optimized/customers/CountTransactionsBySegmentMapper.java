package com.example.hadoop.optimized.customers;

import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

import java.io.IOException;

public class CountTransactionsBySegmentMapper extends Mapper<LongWritable, Text, Text, IntWritable> {
    private static final IntWritable ONE = new IntWritable(1);
    private final Text outKey = new Text();

    @Override
    protected void map(LongWritable key, Text value, Context context)
            throws IOException, InterruptedException {
        CustomerRecord record = CustomerCsvUtils.parse(value.toString());
        if (record == null || !CustomerCsvUtils.matchesFilters(record, context.getConfiguration())) {
            return;
        }
        outKey.set(record.getSegment());
        context.write(outKey, ONE);
    }
}
