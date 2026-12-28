# SHIP: Selective HBase-based InputSplit Pruning

Source code and experiment scripts for the paper *"A Metadata-Driven InputSplit
Pruning for Selective Query Processing in Native MapReduce"* (M. A. Ben Hassine).

SHIP is a custom Hadoop `InputFormat` that overrides `getSplits()` and consults an
external **HBase metadata catalog** (row key = partition attributes, value = HDFS
path) to create InputSplits only for the partitions relevant to a query. Mapper and
Reducer code, and the Hadoop framework itself, are unchanged. When metadata is
unavailable, SHIP falls back to the standard MapReduce behaviour.

## Repository layout

| Path | Content |
|---|---|
| `src/main/java/.../pruning/` | Pruning `InputFormat`, partition filters, HBase metadata reader, query planners |
| `src/main/java/.../common/` | Base job class and configuration keys (`optimized.*`) |
| `src/main/java/.../ghcn/`, `jobs/` | GHCN-Daily workloads (CountByDay, AvgTmaxByStation, MaxPrcpByDay) |
| `src/main/java/.../taxi/`, `customers/` | Additional example workloads (not used in the paper) |
| `classic-baseline/` | Standard MapReduce implementations of the same workloads (baseline without pruning), separate Maven project |
| `scripts/` | Partitioning, HBase catalog population, benchmark runners, metric extraction |
| `src/index_raw_yearly_to_hbase.py` | Helper to index yearly raw files in the HBase catalog |

## Build

Requires JDK 8+ and Maven.

```bash
mvn clean package                       # SHIP (target/ghcn-mapreduce-optimized-1.0-SNAPSHOT.jar)
(cd classic-baseline && mvn clean package)   # classic baseline (target/hadoop-classic-jobs-1.0-SNAPSHOT.jar)
```

The shaded JAR is produced in `target/`.

## Configuration keys

Pruning is driven by job properties, for example:

```
-Doptimized.pruning.enabled=true
-Doptimized.fallback.enabled=true
-Doptimized.filter.keys=year,month,element
-Doptimized.filter.year=2025
-Doptimized.filter.month=4
```

See `src/main/java/com/example/hadoop/optimized/common/ConfigKeys.java` for the full list.

An optional catalog-consistency check is available with `-Doptimized.catalog.validate=true`
(off by default). It reports stale HBase entries and planned row keys missing from the
catalog, and adds a few `[CATALOG-CHECK]` / `[PRUNING-METRICS]` log lines. With the default
setting, the split-generation path is unchanged. The option was not enabled in the
experiments reported in the paper.

## Software versions

The experiments of the paper were run on Hadoop 3.3.2, HBase 2.5.12 and Hive 3.1.3.
The Maven projects compile against the client libraries declared in their `pom.xml`
(SHIP: Hadoop 3.3.6, HBase 2.4.17; `classic-baseline/`: Hadoop 2.7.7, `provided`
scope); at run time, the Hadoop classes of the cluster are used.

## Reproducing the experiments

The scripts in `scripts/` were run on a Hadoop/HBase/Hive cluster (10 workers).
They contain site-specific paths (for instance `/home/u1`, `/data/ghcn/...`) that must
be adapted to your environment. In particular, `JAR_C` (classic baseline jar, built from
`classic-baseline/`) and `JAR_O` (SHIP jar) at the top of the run scripts must point to your builds.

1. Download GHCN-Daily from the NOAA AWS Open Data registry (<https://registry.opendata.aws/noaa-ghcn/>).
2. Partition it in HDFS and populate the HBase catalog with
   `scripts/repartition_hdfs_and_write_hbase_metadata.py`
   (check consistency with `scripts/validate_hbase_hdfs_consistency.py`).
3. Run the benchmarks: `scripts/run_6y_3runs.sh`, `scripts/run_20y_3runs.sh`,
   `scripts/run_classic_benchmarks.sh`, `scripts/run_hive_benchmarks.sh`,
   `scripts/run_optimized_benchmarks.sh`.
4. Raw logs and result tables are not included in this repository (see the *Data availability* statement of the paper).


## Citation

If you use this code, please cite the paper (see `CITATION.cff`).

## License

MIT, see `LICENSE`.
