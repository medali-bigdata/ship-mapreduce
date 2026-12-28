package com.example.hadoop.optimized.taxi;

import com.example.hadoop.optimized.common.ConfigKeys;
import org.apache.hadoop.io.DoubleWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

import java.io.IOException;

public class MaxTipByDayMapper extends Mapper<LongWritable, Text, Text, DoubleWritable> {

    private final Text outKey = new Text();
    private final DoubleWritable outValue = new DoubleWritable();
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
        if (!TaxiCsvUtils.matchesYearMonth(r, year, month) || r.getTipAmount() == null) {
            return;
        }
        outKey.set(r.getPickupDate());
        outValue.set(r.getTipAmount());
        context.write(outKey, outValue);
    }
}
