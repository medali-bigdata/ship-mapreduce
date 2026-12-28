package com.example.hadoop.optimized.customers.jobs;

import com.example.hadoop.optimized.common.AvgPairWritable;
import com.example.hadoop.optimized.common.BaseOptimizedJob;
import com.example.hadoop.optimized.common.ConfigKeys;
import com.example.hadoop.optimized.customers.AvgCentsReducer;
import com.example.hadoop.optimized.customers.AvgSalaryByAgeGroupMapper;
import com.example.hadoop.optimized.pruning.GenericPartitionFilter;
import org.apache.hadoop.io.DoubleWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;

public class AvgSalaryByAgeGroupJob extends BaseOptimizedJob {
    @Override
    protected String jobName() {
        return "customers-avg-salary-by-age-group";
    }

    @Override
    protected void configureJob(Job job) {
        job.getConfiguration().set(ConfigKeys.PARTITION_FILTER_CLASS, GenericPartitionFilter.class.getName());
        job.setMapperClass(AvgSalaryByAgeGroupMapper.class);
        job.setReducerClass(AvgCentsReducer.class);
        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(AvgPairWritable.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(DoubleWritable.class);
    }

    public static void main(String[] args) throws Exception {
        System.exit(new AvgSalaryByAgeGroupJob().runMain(args));
    }
}
