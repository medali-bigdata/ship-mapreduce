package com.example.hadoop.optimized.ghcn;

import com.example.hadoop.optimized.common.ConfigKeys;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

import java.io.IOException;

public class CountByDayMapper extends Mapper<LongWritable, Text, Text, IntWritable> {

    private static final IntWritable ONE = new IntWritable(1);
    private final Text outKey = new Text();

    private String year;
    private String month;
    private String dateFrom;
    private String dateTo;

    @Override
    protected void setup(Context context) {
        year = context.getConfiguration().get(ConfigKeys.FILTER_YEAR);
        month = context.getConfiguration().get(ConfigKeys.FILTER_MONTH);
        dateFrom = context.getConfiguration().get(ConfigKeys.FILTER_DATE_FROM);
        dateTo = context.getConfiguration().get(ConfigKeys.FILTER_DATE_TO);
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

        if (r.getDt() == null) {
            return;
        }

        outKey.set(r.getDt());
        context.write(outKey, ONE);
    }
}
