package com.example.hadoop.optimized.taxi;

import com.example.hadoop.optimized.common.ConfigKeys;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

import java.io.IOException;

public class CountTripsByDayMapper extends Mapper<LongWritable, Text, Text, IntWritable> {

    private static final IntWritable ONE = new IntWritable(1);
    private final Text outKey = new Text();
    private String year;
    private String month;

    @Override
    protected void setup(Context context) {
        year = context.getConfiguration().get(ConfigKeys.FILTER_PREFIX + "year");
        month = context.getConfiguration().get(ConfigKeys.FILTER_PREFIX + "month");
    }

    @Override
    protected void map(LongWritable key, Text value, Context context)
            throws IOException, InterruptedException {
        TaxiTripRecord r = TaxiCsvUtils.parseLine(value.toString());
        if (!TaxiCsvUtils.matchesYearMonth(r, year, month)) {
            return;
        }
        outKey.set(r.getPickupDate());
        context.write(outKey, ONE);
    }
}
