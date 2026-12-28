package com.example.hadoop.classic;

import java.io.IOException;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

/**
 * Q4 – MaxPrcpByDay over the second quarter of 2025 (April, May, June).
 *
 * Predicate is hardcoded: year=2025, month IN {04,05,06}, element=PRCP.
 * A separate job class is required because classical MapReduce has no
 * runtime predicate mechanism — each query variant needs its own implementation.
 */
public class MaxPrcpByDayQ4Mapper extends Mapper<LongWritable, Text, Text, IntWritable> {

    private static final int DATE_IDX       = 1;
    private static final int ELEMENT_IDX    = 2;
    private static final int DATA_VALUE_IDX = 3;
    private static final int Q_FLAG_IDX     = 5;

    @Override
    protected void map(LongWritable key, Text value, Context context)
            throws IOException, InterruptedException {

        String line = value.toString().trim();
        if (line.isEmpty() || line.startsWith("ID,DATE,ELEMENT")) {
            return;
        }

        String[] fields = line.split(",", -1);
        if (fields.length < 8) {
            return;
        }

        String dt      = fields[DATE_IDX].trim();
        String element = fields[ELEMENT_IDX].trim();
        String valStr  = fields[DATA_VALUE_IDX].trim();
        String qFlag   = fields[Q_FLAG_IDX].trim();

        // Hardcoded predicate: year=2025, month BETWEEN 04 AND 06
        if (!dt.startsWith("202504") && !dt.startsWith("202505") && !dt.startsWith("202506")) {
            return;
        }

        if (!"PRCP".equals(element) || !qFlag.isEmpty()) {
            return;
        }

        try {
            context.write(new Text(dt), new IntWritable(Integer.parseInt(valStr)));
        } catch (NumberFormatException e) {
            // skip malformed record
        }
    }
}
