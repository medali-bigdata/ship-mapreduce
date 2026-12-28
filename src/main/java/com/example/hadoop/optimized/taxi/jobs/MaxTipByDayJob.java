package com.example.hadoop.optimized.taxi.jobs;

import com.example.hadoop.optimized.common.BaseOptimizedJob;
import com.example.hadoop.optimized.common.ConfigKeys;
import com.example.hadoop.optimized.pruning.GenericPartitionFilter;
import com.example.hadoop.optimized.taxi.MaxDoubleReducer;
import com.example.hadoop.optimized.taxi.MaxTipByDayMapper;
import org.apache.hadoop.io.DoubleWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;

public class MaxTipByDayJob extends BaseOptimizedJob {

    @Override
    protected String jobName() {
        return "Taxi Max Tip By Day";
    }

    @Override
    protected void configureJob(Job job) {
        job.getConfiguration().set(
                ConfigKeys.PARTITION_FILTER_CLASS,
                GenericPartitionFilter.class.getName()
        );

        job.setMapperClass(MaxTipByDayMapper.class);
        job.setReducerClass(MaxDoubleReducer.class);

        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(DoubleWritable.class);

        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(DoubleWritable.class);
    }

    public static void main(String[] args) throws Exception {
        int exitCode = new MaxTipByDayJob().runMain(args);
        System.exit(exitCode);
    }
}
