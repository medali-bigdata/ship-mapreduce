package com.example.hadoop.optimized.taxi.jobs;

import com.example.hadoop.optimized.common.AvgPairWritable;
import com.example.hadoop.optimized.common.BaseOptimizedJob;
import com.example.hadoop.optimized.common.ConfigKeys;
import com.example.hadoop.optimized.pruning.GenericPartitionFilter;
import com.example.hadoop.optimized.taxi.AvgCentsReducer;
import com.example.hadoop.optimized.taxi.AvgFareByPickupZoneMapper;
import org.apache.hadoop.io.DoubleWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;

public class AvgFareByPickupZoneJob extends BaseOptimizedJob {

    @Override
    protected String jobName() {
        return "Taxi Avg Fare By Pickup Zone";
    }

    @Override
    protected void configureJob(Job job) {
        job.getConfiguration().set(
                ConfigKeys.PARTITION_FILTER_CLASS,
                GenericPartitionFilter.class.getName()
        );

        job.setMapperClass(AvgFareByPickupZoneMapper.class);
        job.setReducerClass(AvgCentsReducer.class);

        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(AvgPairWritable.class);

        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(DoubleWritable.class);
    }

    public static void main(String[] args) throws Exception {
        int exitCode = new AvgFareByPickupZoneJob().runMain(args);
        System.exit(exitCode);
    }
}
