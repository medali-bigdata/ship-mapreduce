package com.example.hadoop.optimized.taxi;

import com.example.hadoop.optimized.common.AvgPairWritable;
import com.example.hadoop.optimized.common.ConfigKeys;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

import java.io.IOException;

public class AvgDistanceByVendorMapper extends Mapper<LongWritable, Text, Text, AvgPairWritable> {

    private final Text outKey = new Text();
    private String year;
    private String month;
    private String vendor;

    @Override
    protected void setup(Context context) {
        year = context.getConfiguration().get(ConfigKeys.FILTER_PREFIX + "year");
        month = context.getConfiguration().get(ConfigKeys.FILTER_PREFIX + "month");
        vendor = context.getConfiguration().get(ConfigKeys.FILTER_PREFIX + "vendor");
    }

    @Override
    protected void map(LongWritable key, Text value, Context context)
            throws IOException, InterruptedException {
        TaxiTripRecord r = TaxiCsvUtils.parseLine(value.toString());
        if (!TaxiCsvUtils.matchesYearMonth(r, year, month)
                || !TaxiCsvUtils.matchesVendor(r, vendor)
                || r.getVendorId() == null
                || r.getTripDistance() == null) {
            return;
        }
        outKey.set(r.getVendorId());
        context.write(outKey, new AvgPairWritable(toMilliMiles(r.getTripDistance()), 1L));
    }

    private long toMilliMiles(double value) {
        return Math.round(value * 1000.0);
    }
}
