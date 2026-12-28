package com.example.hadoop.optimized.ghcn;

import com.example.hadoop.optimized.common.AvgPairWritable;
import com.example.hadoop.optimized.common.ConfigKeys;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

import java.io.IOException;

public class AvgTmaxByStationMapper extends Mapper<LongWritable, Text, Text, AvgPairWritable> {

    private final Text outKey = new Text();

    private String year;
    private String month;
    private String dateFrom;
    private String dateTo;
    private boolean requireEmptyQFlag;

    @Override
    protected void setup(Context context) {
        year = context.getConfiguration().get(ConfigKeys.FILTER_YEAR);
        month = context.getConfiguration().get(ConfigKeys.FILTER_MONTH);
        dateFrom = context.getConfiguration().get(ConfigKeys.FILTER_DATE_FROM);
        dateTo = context.getConfiguration().get(ConfigKeys.FILTER_DATE_TO);
        requireEmptyQFlag = context.getConfiguration()
                .getBoolean(ConfigKeys.FILTER_REQUIRE_EMPTY_QFLAG, true);
    }

    @Override
    protected void map(LongWritable key, Text value, Context context)
            throws IOException, InterruptedException {

        GhcnCsvRecord r = GhcnCsvUtils.parseLine(value.toString());
        if (r == null) {
            return;
        }

        if (!GhcnCsvUtils.matchesYearMonth(r, year, month)) {
            return;
        }

        if (!GhcnCsvUtils.matchesDateRange(r, dateFrom, dateTo)) {
            return;
        }

        if (!"TMAX".equals(r.getElement())) {
            return;
        }

        if (requireEmptyQFlag && !GhcnCsvUtils.hasEmptyQFlag(r)) {
            return;
        }

        if (r.getId() == null || r.getDataValue() == null) {
            return;
        }

        outKey.set(r.getId());
        context.write(outKey, new AvgPairWritable(r.getDataValue(), 1L));
    }
}
