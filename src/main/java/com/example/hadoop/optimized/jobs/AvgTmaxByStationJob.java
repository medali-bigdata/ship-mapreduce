package com.example.hadoop.optimized.jobs;

import com.example.hadoop.optimized.common.AvgPairWritable;
import com.example.hadoop.optimized.common.BaseOptimizedJob;
import com.example.hadoop.optimized.common.ConfigKeys;
import com.example.hadoop.optimized.ghcn.AvgTmaxByStationMapper;
import com.example.hadoop.optimized.ghcn.AvgTmaxByStationReducer;
import com.example.hadoop.optimized.pruning.GenericPartitionFilter;
import org.apache.hadoop.io.DoubleWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;

public class AvgTmaxByStationJob extends BaseOptimizedJob {

    @Override
    protected String jobName() {
        return "Avg Tmax By Station";
    }

    @Override
    protected void configureJob(Job job) {
        job.getConfiguration().set(
                ConfigKeys.PARTITION_FILTER_CLASS,
                GenericPartitionFilter.class.getName()
        );

        job.setMapperClass(AvgTmaxByStationMapper.class);
        job.setReducerClass(AvgTmaxByStationReducer.class);

        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(AvgPairWritable.class);

        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(DoubleWritable.class);
    }

    public static void main(String[] args) throws Exception {
        int exitCode = new AvgTmaxByStationJob().runMain(args);
        System.exit(exitCode);
    }
}
