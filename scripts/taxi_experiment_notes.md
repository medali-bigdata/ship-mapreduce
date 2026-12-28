# NYC Taxi Generic Pruning Example

This package is a dataset-specific example that reuses the existing generic
pruning engine:

- `com.example.hadoop.optimized.common`
- `com.example.hadoop.optimized.pruning`

The Taxi-specific code lives under:

- `com.example.hadoop.optimized.taxi`
- `com.example.hadoop.optimized.taxi.jobs`

## Expected HDFS Layout

```text
/data/nyc_taxi/raw/
  file-25.csv

/data/nyc_taxi/partitions/
  year=2025/
    month=04/
      vendor=1/
      vendor=2/
```

## Expected HBase Row Key Examples

```text
partition|layout=raw|year=2025
partition|layout=partitions|year=2025|month=04
partition|layout=partitions|year=2025|month=04|vendor=1
```

The row should expose at least one path:

```text
partition_info:path=/data/nyc_taxi/raw/file-25.csv
partition_info:path=/data/nyc_taxi/partitions/year=2025/month=04
partition_info:hdfs_path=/data/nyc_taxi/partitions/year=2025/month=04
```

## Prepare HDFS and HBase Metadata

The preparation script can create both layouts from one local TLC yellow taxi
CSV file. The `--anonymous-year-files` option intentionally writes yearly files
such as `file-25.csv` instead of `2025.csv`, so the job can only discover the
right file through HBase metadata.

```bash
python3 scripts/prepare_taxi_hdfs_and_hbase_metadata.py \
--local-csv /path/to/yellow_tripdata_2025-04.csv \
--layout both \
--raw-hdfs-root /data/nyc_taxi/raw \
--partition-hdfs-root /data/nyc_taxi/partitions \
--hbase-table partition_metadata \
--anonymous-year-files \
--clean
```

## Example Commands

Count trips by day:

```bash
hadoop jar target/ghcn-mapreduce-optimized-1.0-SNAPSHOT.jar \
com.example.hadoop.optimized.taxi.jobs.CountTripsByDayJob \
-Doptimized.pruning.enabled=true \
-Doptimized.fallback.enabled=true \
-Doptimized.hbase.metadata.table=partition_metadata \
-Doptimized.hbase.zk.quorum=master \
-Doptimized.hbase.zk.port=2181 \
-Doptimized.filter.keys=year,month \
-Doptimized.filter.year=2025 \
-Doptimized.filter.month=04 \
/data/nyc_taxi/partitions \
/output/taxi_count_trips_day_2025_04
```

Count trips by day with yearly pruning:

```bash
hadoop jar target/ghcn-mapreduce-optimized-1.0-SNAPSHOT.jar \
com.example.hadoop.optimized.taxi.jobs.CountTripsByDayJob \
-Doptimized.pruning.enabled=true \
-Doptimized.fallback.enabled=true \
-Doptimized.hbase.metadata.table=partition_metadata \
-Doptimized.hbase.zk.quorum=master \
-Doptimized.hbase.zk.port=2181 \
-Doptimized.filter.keys=year \
-Doptimized.filter.year=2025 \
/data/nyc_taxi/raw \
/output/taxi_count_trips_day_year_2025
```

Average fare by pickup zone:

```bash
hadoop jar target/ghcn-mapreduce-optimized-1.0-SNAPSHOT.jar \
com.example.hadoop.optimized.taxi.jobs.AvgFareByPickupZoneJob \
-Doptimized.pruning.enabled=true \
-Doptimized.fallback.enabled=true \
-Doptimized.hbase.metadata.table=partition_metadata \
-Doptimized.hbase.zk.quorum=master \
-Doptimized.hbase.zk.port=2181 \
-Doptimized.filter.keys=year,month \
-Doptimized.filter.year=2025 \
-Doptimized.filter.month=04 \
/data/nyc_taxi/partitions \
/output/taxi_avg_fare_zone_2025_04
```

Max tip by day:

```bash
hadoop jar target/ghcn-mapreduce-optimized-1.0-SNAPSHOT.jar \
com.example.hadoop.optimized.taxi.jobs.MaxTipByDayJob \
-Doptimized.pruning.enabled=true \
-Doptimized.fallback.enabled=true \
-Doptimized.hbase.metadata.table=partition_metadata \
-Doptimized.hbase.zk.quorum=master \
-Doptimized.hbase.zk.port=2181 \
-Doptimized.filter.keys=year,month \
-Doptimized.filter.year=2025 \
-Doptimized.filter.month=04 \
/data/nyc_taxi/partitions \
/output/taxi_max_tip_day_2025_04
```

Average distance by vendor:

```bash
hadoop jar target/ghcn-mapreduce-optimized-1.0-SNAPSHOT.jar \
com.example.hadoop.optimized.taxi.jobs.AvgDistanceByVendorJob \
-Doptimized.pruning.enabled=true \
-Doptimized.fallback.enabled=true \
-Doptimized.hbase.metadata.table=partition_metadata \
-Doptimized.hbase.zk.quorum=master \
-Doptimized.hbase.zk.port=2181 \
-Doptimized.filter.keys=year,month,vendor \
-Doptimized.filter.year=2025 \
-Doptimized.filter.month=04 \
-Doptimized.filter.vendor=1 \
/data/nyc_taxi/partitions \
/output/taxi_avg_distance_vendor1_2025_04
```
