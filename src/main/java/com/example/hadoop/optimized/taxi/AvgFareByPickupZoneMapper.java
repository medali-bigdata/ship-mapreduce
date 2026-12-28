package com.example.hadoop.optimized.taxi;

import com.example.hadoop.optimized.common.AvgPairWritable;
import com.example.hadoop.optimized.common.ConfigKeys;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

import java.io.IOException;

public class AvgFareByPickupZoneMapper extends Mapper<LongWritable, Text, Text, AvgPairWritable> {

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
        if (!TaxiCsvUtils.matchesYearMonth(r, year, month)
                || r.getPickupZone() == null
                || r.getFareAmount() == null) {
            return;
        }
        outKey.set(r.getPickupZone());
        context.write(outKey, new AvgPairWritable(toCents(r.getFareAmount()), 1L));
    }

    private long toCents(double value) {
        return Math.round(value * 100.0);
    }
}
