package com.example.hadoop.optimized.pruning;

import org.apache.hadoop.conf.Configuration;

public interface PartitionFilter {

    boolean matches(PartitionMetadata metadata, Configuration conf);
}
