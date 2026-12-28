package com.example.hadoop.optimized.customers.jobs;

import com.example.hadoop.optimized.common.BaseOptimizedJob;
import com.example.hadoop.optimized.common.ConfigKeys;
import com.example.hadoop.optimized.customers.CountTransactionsBySegmentMapper;
import com.example.hadoop.optimized.customers.SumIntReducer;
import com.example.hadoop.optimized.pruning.GenericPartitionFilter;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;

public class CountTransactionsBySegmentJob extends BaseOptimizedJob {
    @Override
    protected String jobName() {
        return "customers-count-transactions-by-segment";
    }

    @Override
    protected void configureJob(Job job) {
        job.getConfiguration().set(ConfigKeys.PARTITION_FILTER_CLASS, GenericPartitionFilter.class.getName());
        job.setMapperClass(CountTransactionsBySegmentMapper.class);
        job.setCombinerClass(SumIntReducer.class);
        job.setReducerClass(SumIntReducer.class);
        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(IntWritable.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(IntWritable.class);
    }

    public static void main(String[] args) throws Exception {
        System.exit(new CountTransactionsBySegmentJob().runMain(args));
    }
}
