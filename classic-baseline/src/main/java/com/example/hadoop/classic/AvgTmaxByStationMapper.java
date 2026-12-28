package com.example.hadoop.classic;

import java.io.IOException;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

public class AvgTmaxByStationMapper extends Mapper<LongWritable, Text, Text, IntWritable> {
    private static final int ID_IDX = 0;
    private static final int DATE_IDX = 1;
    private static final int ELEMENT_IDX = 2;
    private static final int DATA_VALUE_IDX = 3;
    private static final int Q_FLAG_IDX = 5;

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

        String id = fields[ID_IDX].trim();
        String dt = fields[DATE_IDX].trim();
        String element = fields[ELEMENT_IDX].trim();
        String dataValueStr = fields[DATA_VALUE_IDX].trim();
        String qFlag = fields[Q_FLAG_IDX].trim();

        if (!dt.startsWith("202504")) {
            return;
        }

        if (!"TMAX".equals(element)) {
            return;
        }

        if (!qFlag.isEmpty()) {
            return;
        }

        try {
            int dataValue = Integer.parseInt(dataValueStr);
            context.write(new Text(id), new IntWritable(dataValue));
        } catch (NumberFormatException e) {
            // ignorer
        }
    }
}
