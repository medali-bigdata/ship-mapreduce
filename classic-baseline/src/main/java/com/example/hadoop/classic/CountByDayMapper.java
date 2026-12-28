package com.example.hadoop.classic;

import java.io.IOException;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

public class CountByDayMapper extends Mapper<LongWritable, Text, Text, IntWritable> {
    private static final IntWritable ONE = new IntWritable(1);
    private static final int DATE_IDX = 1;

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

        String dt = fields[DATE_IDX].trim();

        if (dt.startsWith("202504")) {
            context.write(new Text(dt), ONE);
        }
    }
}
