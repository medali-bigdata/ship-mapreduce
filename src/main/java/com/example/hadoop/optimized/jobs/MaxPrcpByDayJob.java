package com.example.hadoop.optimized.jobs;

import com.example.hadoop.optimized.common.BaseOptimizedJob;
import com.example.hadoop.optimized.common.ConfigKeys;
import com.example.hadoop.optimized.pruning.GenericPartitionFilter;
import com.example.hadoop.optimized.ghcn.MaxPrcpByDayMapper;
import com.example.hadoop.optimized.ghcn.MaxPrcpByDayReducer;
import org.apache.hadoop.io.DoubleWritable;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;

public class MaxPrcpByDayJob extends BaseOptimizedJob {

    @Override
    protected String jobName() {
        return "Max PRCP By Day";
    }

    @Override
    protected void configureJob(Job job) {
        job.getConfiguration().set(
                ConfigKeys.PARTITION_FILTER_CLASS,
                GenericPartitionFilter.class.getName()
        );

        job.setMapperClass(MaxPrcpByDayMapper.class);
        job.setReducerClass(MaxPrcpByDayReducer.class);

        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(IntWritable.class);

        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(DoubleWritable.class);
    }

    public static void main(String[] args) throws Exception {
        int exitCode = new MaxPrcpByDayJob().runMain(args);
        System.exit(exitCode);
    }
}
