package com.example.hadoop.optimized.customers.jobs;

import com.example.hadoop.optimized.common.BaseOptimizedJob;
import com.example.hadoop.optimized.common.ConfigKeys;
import com.example.hadoop.optimized.customers.MaxDoubleReducer;
import com.example.hadoop.optimized.customers.MaxPurchaseByRegionMapper;
import com.example.hadoop.optimized.pruning.GenericPartitionFilter;
import org.apache.hadoop.io.DoubleWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;

public class MaxPurchaseByRegionJob extends BaseOptimizedJob {
    @Override
    protected String jobName() {
        return "customers-max-purchase-by-region";
    }

    @Override
    protected void configureJob(Job job) {
        job.getConfiguration().set(ConfigKeys.PARTITION_FILTER_CLASS, GenericPartitionFilter.class.getName());
        job.setMapperClass(MaxPurchaseByRegionMapper.class);
        job.setCombinerClass(MaxDoubleReducer.class);
        job.setReducerClass(MaxDoubleReducer.class);
        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(DoubleWritable.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(DoubleWritable.class);
    }

    public static void main(String[] args) throws Exception {
        System.exit(new MaxPurchaseByRegionJob().runMain(args));
    }
}
