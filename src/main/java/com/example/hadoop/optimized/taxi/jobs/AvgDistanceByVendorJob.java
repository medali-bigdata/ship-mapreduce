package com.example.hadoop.optimized.taxi.jobs;

import com.example.hadoop.optimized.common.AvgPairWritable;
import com.example.hadoop.optimized.common.BaseOptimizedJob;
import com.example.hadoop.optimized.common.ConfigKeys;
import com.example.hadoop.optimized.pruning.GenericPartitionFilter;
import com.example.hadoop.optimized.taxi.AvgDistanceByVendorMapper;
import com.example.hadoop.optimized.taxi.AvgMilliMilesReducer;
import org.apache.hadoop.io.DoubleWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;

public class AvgDistanceByVendorJob extends BaseOptimizedJob {

    @Override
    protected String jobName() {
        return "Taxi Avg Distance By Vendor";
    }

    @Override
    protected void configureJob(Job job) {
        job.getConfiguration().set(
                ConfigKeys.PARTITION_FILTER_CLASS,
                GenericPartitionFilter.class.getName()
        );

        job.setMapperClass(AvgDistanceByVendorMapper.class);
        job.setReducerClass(AvgMilliMilesReducer.class);

        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(AvgPairWritable.class);

        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(DoubleWritable.class);
    }

    public static void main(String[] args) throws Exception {
        int exitCode = new AvgDistanceByVendorJob().runMain(args);
        System.exit(exitCode);
    }
}
