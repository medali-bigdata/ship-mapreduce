package com.example.hadoop.optimized.customers;

import com.example.hadoop.optimized.common.AvgPairWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

import java.io.IOException;

public class AvgSalaryByAgeGroupMapper extends Mapper<LongWritable, Text, Text, AvgPairWritable> {
    private final Text outKey = new Text();

    @Override
    protected void map(LongWritable key, Text value, Context context)
            throws IOException, InterruptedException {
        CustomerRecord record = CustomerCsvUtils.parse(value.toString());
        if (record == null || !CustomerCsvUtils.matchesFilters(record, context.getConfiguration())) {
            return;
        }
        outKey.set(record.getAgeGroup());
        context.write(outKey, new AvgPairWritable(record.getSalaryCents(), 1L));
    }
}
