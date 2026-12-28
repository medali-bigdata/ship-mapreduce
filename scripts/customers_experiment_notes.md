# Customer Generic Pruning Example

This example is intentionally non-temporal. It demonstrates that the pruning
engine can use arbitrary partition attributes, not only `year` and `month`.

## Dataset Schema

```text
customer_id,region,country,age,age_group,salary,salary_band,purchase_amount,segment
```

## HDFS Layout

```text
/data/customers/partitions/
  region=Africa/
    country=Tunisia/
      age_group=30_39/
        salary_band=medium/
          customers.csv
```

## HBase Row Key Example

```text
partition|layout=partitions|region=Africa|country=Tunisia|age_group=30_39|salary_band=medium
```

The path is stored in HBase, not inferred by the job:

```text
partition_info:path=/data/customers/partitions/region=Africa/country=Tunisia/age_group=30_39/salary_band=medium
```

## Generate Synthetic Data

```bash
python3 scripts/generate_synthetic_customers_csv.py \
--output /tmp/customers_synthetic.csv \
--rows 100000
```

## Prepare HDFS and HBase

```bash
python3 scripts/prepare_customers_hdfs_and_hbase_metadata.py \
--local-csv /tmp/customers_synthetic.csv \
--hdfs-root /data/customers/partitions \
--hbase-table partition_metadata \
--clean
```

## Example Jobs

Count customers by country:

```bash
hadoop jar target/ghcn-mapreduce-optimized-1.0-SNAPSHOT.jar \
com.example.hadoop.optimized.customers.jobs.CountCustomersByCountryJob \
-Doptimized.pruning.enabled=true \
-Doptimized.fallback.enabled=true \
-Doptimized.hbase.metadata.table=partition_metadata \
-Doptimized.hbase.zk.quorum=master \
-Doptimized.hbase.zk.port=2181 \
-Doptimized.filter.keys=region,country \
-Doptimized.filter.region=Africa \
-Doptimized.filter.country=Tunisia \
/data/customers/partitions \
/output/customers_count_country_africa_tunisia
```

Average salary by age group inside a region/country prefix:

```bash
hadoop jar target/ghcn-mapreduce-optimized-1.0-SNAPSHOT.jar \
com.example.hadoop.optimized.customers.jobs.AvgSalaryByAgeGroupJob \
-Doptimized.pruning.enabled=true \
-Doptimized.fallback.enabled=true \
-Doptimized.hbase.metadata.table=partition_metadata \
-Doptimized.hbase.zk.quorum=master \
-Doptimized.hbase.zk.port=2181 \
-Doptimized.filter.keys=region,country,age_group \
-Doptimized.filter.region=Europe \
-Doptimized.filter.country=France \
-Doptimized.filter.age_group=30_39 \
/data/customers/partitions \
/output/customers_avg_salary_france_30_39
```

Max purchase by region with a full non-temporal predicate:

```bash
hadoop jar target/ghcn-mapreduce-optimized-1.0-SNAPSHOT.jar \
com.example.hadoop.optimized.customers.jobs.MaxPurchaseByRegionJob \
-Doptimized.pruning.enabled=true \
-Doptimized.fallback.enabled=true \
-Doptimized.hbase.metadata.table=partition_metadata \
-Doptimized.hbase.zk.quorum=master \
-Doptimized.hbase.zk.port=2181 \
-Doptimized.filter.keys=region,country,age_group,salary_band \
-Doptimized.filter.region=Europe \
-Doptimized.filter.country=France \
-Doptimized.filter.age_group=30_39 \
-Doptimized.filter.salary_band=high \
/data/customers/partitions \
/output/customers_max_purchase_france_30_39_high
```

Count transactions by customer segment:

```bash
hadoop jar target/ghcn-mapreduce-optimized-1.0-SNAPSHOT.jar \
com.example.hadoop.optimized.customers.jobs.CountTransactionsBySegmentJob \
-Doptimized.pruning.enabled=true \
-Doptimized.fallback.enabled=true \
-Doptimized.hbase.metadata.table=partition_metadata \
-Doptimized.hbase.zk.quorum=master \
-Doptimized.hbase.zk.port=2181 \
-Doptimized.filter.keys=region,country,age_group,salary_band \
-Doptimized.filter.region=Africa \
-Doptimized.filter.country=Tunisia \
-Doptimized.filter.age_group=30_39 \
-Doptimized.filter.salary_band=medium \
/data/customers/partitions \
/output/customers_count_segment_tunisia_30_39_medium
```
