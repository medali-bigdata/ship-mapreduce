-- create_hive_table.hql
-- Creates the ghcn external Hive table over the monthly partitioned HDFS layout.
-- Run after measure_table7.sh has completed Phase 3+4.
--
-- Usage: hive -f scripts/create_hive_table.hql

CREATE DATABASE IF NOT EXISTS climate;
USE climate;

DROP TABLE IF EXISTS ghcn;

CREATE EXTERNAL TABLE ghcn (
    id       STRING,
    dt       STRING,
    element  STRING,
    value    INT,
    mflag    STRING,
    qflag    STRING,
    sflag    STRING,
    obs_time STRING
)
PARTITIONED BY (year INT, month INT)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '/data/ghcn/partitions';

-- Auto-discover year=YYYY/month=MM/ partition directories
MSCK REPAIR TABLE ghcn;

-- Verify
SELECT COUNT(*) FROM ghcn;
SHOW PARTITIONS ghcn;
