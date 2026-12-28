package com.example.hadoop.optimized.jobs;

import com.example.hadoop.optimized.common.BaseOptimizedJob;
import com.example.hadoop.optimized.common.ConfigKeys;
import com.example.hadoop.optimized.ghcn.CountByDayMapper;
import com.example.hadoop.optimized.ghcn.CountByDayReducer;
import com.example.hadoop.optimized.pruning.GenericPartitionFilter;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;

public class CountByDayJob extends BaseOptimizedJob {

    @Override
    protected String jobName() {
        return "Count By Day";
    }

    @Override
    protected void configureJob(Job job) {
        job.getConfiguration().set(
                ConfigKeys.PARTITION_FILTER_CLASS,
                GenericPartitionFilter.class.getName()
        );

        job.setMapperClass(CountByDayMapper.class);
        job.setReducerClass(CountByDayReducer.class);

        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(IntWritable.class);

        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(IntWritable.class);
    }

    public static void main(String[] args) throws Exception {
        int exitCode = new CountByDayJob().runMain(args);
        System.exit(exitCode);
    }
}
