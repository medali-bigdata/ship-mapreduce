package com.example.hadoop.optimized.taxi.jobs;

import com.example.hadoop.optimized.common.BaseOptimizedJob;
import com.example.hadoop.optimized.common.ConfigKeys;
import com.example.hadoop.optimized.pruning.GenericPartitionFilter;
import com.example.hadoop.optimized.taxi.CountTripsByDayMapper;
import com.example.hadoop.optimized.taxi.SumIntReducer;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;

public class CountTripsByDayJob extends BaseOptimizedJob {

    @Override
    protected String jobName() {
        return "Taxi Count Trips By Day";
    }

    @Override
    protected void configureJob(Job job) {
        job.getConfiguration().set(
                ConfigKeys.PARTITION_FILTER_CLASS,
                GenericPartitionFilter.class.getName()
        );

        job.setMapperClass(CountTripsByDayMapper.class);
        job.setReducerClass(SumIntReducer.class);

        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(IntWritable.class);

        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(IntWritable.class);
    }

    public static void main(String[] args) throws Exception {
        int exitCode = new CountTripsByDayJob().runMain(args);
        System.exit(exitCode);
    }
}
