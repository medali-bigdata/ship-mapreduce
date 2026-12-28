package com.example.hadoop.optimized.pruning;

import com.example.hadoop.optimized.common.ConfigKeys;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.ConnectionFactory;
import org.apache.hadoop.hbase.client.Table;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.InputSplit;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.JobContext;
import org.apache.hadoop.mapreduce.RecordReader;
import org.apache.hadoop.mapreduce.TaskAttemptContext;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;

import java.io.IOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.util.*;

public class HBasePartitionPruningInputFormat extends FileInputFormat<LongWritable, Text> {

    private final TextInputFormat delegate = new TextInputFormat();
    private final HBaseMetadataReader hbaseReader = new HBaseMetadataReader();

    public static void addInputPath(Job job, Path path) throws IOException {
        FileInputFormat.addInputPath(job, path);
    }

    @Override
    public List<InputSplit> getSplits(JobContext context) throws IOException {
        long getSplitsStartNanos = System.nanoTime();
        Configuration conf = context.getConfiguration();
        PruningMetrics metrics = new PruningMetrics();

        boolean pruningEnabled  = conf.getBoolean(ConfigKeys.PRUNING_ENABLED,   false);
        boolean fallbackEnabled = conf.getBoolean(ConfigKeys.FALLBACK_ENABLED,  true);
        boolean validateEnabled = conf.getBoolean(ConfigKeys.CATALOG_VALIDATE,  false);
        String filterClassName  = conf.get(ConfigKeys.PARTITION_FILTER_CLASS);
	conf.setBoolean("mapreduce.input.fileinputformat.input.dir.recursive", true);

	List<String> plannedRowKeys = buildPlannedRowKeys(conf);
        Set<String> inputRoots = getNormalizedInputRoots(context);

        System.out.println("=== HBasePartitionPruningInputFormat ===");
        System.out.println("Pruning enabled      : " + pruningEnabled);
        System.out.println("Fallback enabled     : " + fallbackEnabled);
        System.out.println("Partition filter     : " + filterClassName);
        System.out.println("Planned rowKeys      : " + plannedRowKeys.size());
        System.out.println("Input roots          : " + inputRoots);
        metrics.plannedRowKeys = plannedRowKeys.size();

        if (!pruningEnabled) {
            System.out.println("Pruning disabled -> returning all splits.");
            List<InputSplit> fallbackSplits = computeFullFallbackSplits(context, metrics);
            metrics.returnedSplits = fallbackSplits.size();
            metrics.totalGetSplitsNanos = System.nanoTime() - getSplitsStartNanos;
            logPruningMetrics(metrics);
            return fallbackSplits;
        }

        if (filterClassName == null || filterClassName.trim().isEmpty()) {
            System.out.println("No partition filter configured -> returning all splits.");
            List<InputSplit> fallbackSplits = computeFullFallbackSplits(context, metrics);
            metrics.returnedSplits = fallbackSplits.size();
            metrics.totalGetSplitsNanos = System.nanoTime() - getSplitsStartNanos;
            logPruningMetrics(metrics);
            return fallbackSplits;
        }

        PartitionFilter filter = instantiateFilter(filterClassName);
        if (filter == null) {
            System.out.println("Could not instantiate filter -> returning all splits.");
            List<InputSplit> fallbackSplits = computeFullFallbackSplits(context, metrics);
            metrics.returnedSplits = fallbackSplits.size();
            metrics.totalGetSplitsNanos = System.nanoTime() - getSplitsStartNanos;
            logPruningMetrics(metrics);
            return fallbackSplits;
        }

        if (plannedRowKeys.isEmpty()) {
            if (fallbackEnabled) {
                System.out.println("[SAFE-FALLBACK] No planned HBase rowKeys -> returning all splits.");
                List<InputSplit> fallbackSplits = computeFullFallbackSplits(context, metrics);
                metrics.returnedSplits = fallbackSplits.size();
                metrics.totalGetSplitsNanos = System.nanoTime() - getSplitsStartNanos;
                logPruningMetrics(metrics);
                return fallbackSplits;
            } else {
                metrics.returnedSplits = 0;
                metrics.totalGetSplitsNanos = System.nanoTime() - getSplitsStartNanos;
                logPruningMetrics(metrics);
                return new ArrayList<>();
            }
        }

        Map<String, PartitionMetadata> hbaseHitCache = new HashMap<>();
        Set<String> hbaseMissCache = new HashSet<>();
        Set<String> allowedPaths = new LinkedHashSet<>();

        HBaseHandle handle = null;

        try {
            long hbaseOpenStartNanos = System.nanoTime();
            handle = openHBaseHandle(conf);
            metrics.hbaseOpenNanos = System.nanoTime() - hbaseOpenStartNanos;

            if (handle == null) {
                if (fallbackEnabled) {
                    System.out.println("[SAFE-FALLBACK] HBase unavailable -> returning all splits.");
                    List<InputSplit> fallbackSplits = computeFullFallbackSplits(context, metrics);
                    metrics.returnedSplits = fallbackSplits.size();
                    metrics.totalGetSplitsNanos = System.nanoTime() - getSplitsStartNanos;
                    logPruningMetrics(metrics);
                    return fallbackSplits;
                } else {
                    metrics.returnedSplits = 0;
                    metrics.totalGetSplitsNanos = System.nanoTime() - getSplitsStartNanos;
                    logPruningMetrics(metrics);
                    return new ArrayList<>();
                }
            }

            System.out.println("[HBASE] Shared connection/table opened once for split pruning.");

            for (String rowKey : plannedRowKeys) {
                HBaseLookupResult lookupResult = lookupMetadataByRowKey(
                        rowKey,
                        handle.table,
                        hbaseHitCache,
                        hbaseMissCache,
                        metrics
                );

                if (lookupResult.metadata == null) {
                    continue;
                }

                PartitionMetadata metadata = lookupResult.metadata;

                boolean match;
                try {
                    match = filter.matches(metadata, conf);
                } catch (Exception e) {
                    System.out.println("[HBASE] Filter evaluation error for rowKey=" + rowKey);
                    e.printStackTrace(System.out);
                    continue;
                }

                if (!match) {
                    continue;
                }

                String filePath = firstNonBlank(
                        metadata.get("file_path"),
                        metadata.get("path"),
                        metadata.get("hdfs_path")
                );

                if (filePath == null) {
                    continue;
                }

                String normalized = normalizePath(filePath);

                if (!isUnderAnyRoot(normalized, inputRoots)) {
                    System.out.println("[PRUNING] Ignored path outside current input root: " + normalized);
                    continue;
                }

                allowedPaths.add(normalized);
                metrics.allowedPaths = allowedPaths.size();

                System.out.println("[PRUNING] Allowed partition rowKey=" + rowKey
                        + " -> file_path=" + filePath
                        + " -> normalized=" + normalized
                        + ", source=" + lookupResult.source);
            }

        } finally {
            if (handle != null) {
                try {
                    handle.close();
                } catch (Exception e) {
                    System.out.println("[HBASE] Error closing shared HBase resources.");
                    e.printStackTrace(System.out);
                }
            }
        }

        if (allowedPaths.isEmpty()) {
            if (fallbackEnabled) {
                System.out.println("[SAFE-FALLBACK] No allowed file paths resolved from HBase -> returning all splits.");
                List<InputSplit> fallbackSplits = computeFullFallbackSplits(context, metrics);
                metrics.returnedSplits = fallbackSplits.size();
                metrics.totalGetSplitsNanos = System.nanoTime() - getSplitsStartNanos;
                logPruningMetrics(metrics);
                return fallbackSplits;
            } else {
                metrics.returnedSplits = 0;
                metrics.totalGetSplitsNanos = System.nanoTime() - getSplitsStartNanos;
                logPruningMetrics(metrics);
                return new ArrayList<>();
            }
        }

        List<Path> leafFiles = new ArrayList<>();
        for (String allowed : allowedPaths) {
            leafFiles.addAll(expandToLeafFiles(conf, new Path(allowed)));
        }
        metrics.leafFiles = leafFiles.size();

        if (validateEnabled) {
            checkCatalogConsistency(conf, inputRoots, allowedPaths, hbaseMissCache, leafFiles, metrics);
        }

        if (leafFiles.isEmpty()) {
            if (fallbackEnabled) {
                System.out.println("[SAFE-FALLBACK] Allowed paths resolved, but no leaf files found -> returning all splits.");
                List<InputSplit> fallbackSplits = computeFullFallbackSplits(context, metrics);
                metrics.returnedSplits = fallbackSplits.size();
                metrics.totalGetSplitsNanos = System.nanoTime() - getSplitsStartNanos;
                logPruningMetrics(metrics);
                return fallbackSplits;
            } else {
                metrics.returnedSplits = 0;
                metrics.totalGetSplitsNanos = System.nanoTime() - getSplitsStartNanos;
                logPruningMetrics(metrics);
                return new ArrayList<>();
            }
        }

        System.out.println("Allowed file paths   : " + allowedPaths.size());
        System.out.println("Leaf files resolved  : " + leafFiles.size());

        Job splitJob = Job.getInstance(new Configuration(conf));
        splitJob.getConfiguration().setBoolean("mapreduce.input.fileinputformat.input.dir.recursive", true);

        FileInputFormat.setInputPaths(splitJob, leafFiles.toArray(new Path[0]));
        long prunedSplitStartNanos = System.nanoTime();
        List<InputSplit> prunedSplits = delegate.getSplits(splitJob);
        metrics.prunedSplitGenerationNanos = System.nanoTime() - prunedSplitStartNanos;
        metrics.prunedSplits = prunedSplits.size();

        System.out.println("Splits kept          : " + prunedSplits.size());

        if (prunedSplits.isEmpty()) {
            if (fallbackEnabled) {
                System.out.println("[SAFE-FALLBACK] No split kept after HBase pruning -> returning all splits.");
                List<InputSplit> fallbackSplits = computeFullFallbackSplits(context, metrics);
                metrics.splitsPruned = 0;
                metrics.returnedSplits = fallbackSplits.size();
                metrics.totalGetSplitsNanos = System.nanoTime() - getSplitsStartNanos;
                logPruningMetrics(metrics);
                return fallbackSplits;
            } else {
                metrics.returnedSplits = 0;
                metrics.totalGetSplitsNanos = System.nanoTime() - getSplitsStartNanos;
                logPruningMetrics(metrics);
                return new ArrayList<>();
            }
        }

        // SUCCESS PATH — comptage léger sans delegate.getSplits sur le path racine
        long fallbackCountStartNanos = System.nanoTime();
        int totalFileCount = 0;
        for (String root : inputRoots) {
            totalFileCount += expandToLeafFiles(conf, new Path(root)).size();
        }
        metrics.fallbackCountNanos = System.nanoTime() - fallbackCountStartNanos;
        metrics.fallbackSplits = totalFileCount;
        metrics.splitsPruned = Math.max(0, totalFileCount - prunedSplits.size());
        System.out.println("Splits pruned        : " + metrics.splitsPruned);

        metrics.returnedSplits = prunedSplits.size();
        metrics.totalGetSplitsNanos = System.nanoTime() - getSplitsStartNanos;
        logPruningMetrics(metrics);
        return prunedSplits;
    }

    private List<InputSplit> computeFullFallbackSplits(
            JobContext context, PruningMetrics metrics) throws IOException {
        long t0 = System.nanoTime();
        Job fallbackJob = Job.getInstance(new Configuration(context.getConfiguration()));
        fallbackJob.getConfiguration().setBoolean(
                "mapreduce.input.fileinputformat.input.dir.recursive", true);
        List<InputSplit> splits = delegate.getSplits(fallbackJob);
        metrics.fallbackSplitGenerationNanos = System.nanoTime() - t0;
        metrics.fallbackSplits = splits.size();
        return splits;
    }

    @Override
    public RecordReader<LongWritable, Text> createRecordReader(
            InputSplit split, TaskAttemptContext context) throws IOException {
        return delegate.createRecordReader(split, context);
    }

    private List<String> buildPlannedRowKeys(Configuration conf) {
        String layout = trim(firstNonBlank(
                conf.get(ConfigKeys.INPUT_LAYOUT),
                conf.get(ConfigKeys.FILTER_PREFIX + "layout")
        ));
        if (layout == null) {
            layout = "partitions";
        }

        List<String> layoutColumns = resolveLayoutColumns(conf);
        if (layoutColumns.isEmpty()) {
            return Collections.emptyList();
        }

        List<List<String>> valueOptions = new ArrayList<>();
        for (String column : layoutColumns) {
            List<String> values = resolvePlannedValues(conf, layout, layoutColumns, column);
            if (values.isEmpty()) {
                return Collections.emptyList();
            }
            valueOptions.add(values);
        }

        List<String> rowKeys = new ArrayList<>();
        appendRowKeys(rowKeys, "partition|layout=" + layout, layoutColumns, valueOptions, 0);
        return rowKeys;
    }

    private List<String> resolveLayoutColumns(Configuration conf) {
        String detected = trim(conf.get(ConfigKeys.INPUT_LAYOUT_COLUMNS));
        List<String> columns = splitCsv(detected);
        if (!columns.isEmpty()) {
            List<String> filterKeys = resolveFilterKeys(conf);
            List<String> requestedPartitionColumns = new ArrayList<>();
            for (String column : columns) {
                if (filterKeys.contains(column)) {
                    requestedPartitionColumns.add(column);
                }
            }
            // For year+month partition layouts, always include month so HBase row keys
            // contain all partition dimensions (needed for year-only queries over monthly data)
            if (!requestedPartitionColumns.isEmpty()
                    && isYearMonthLayout(columns)
                    && !requestedPartitionColumns.contains("month")) {
                requestedPartitionColumns.add("month");
            }
            return requestedPartitionColumns.isEmpty() ? columns : requestedPartitionColumns;
        }

        String layout = trim(firstNonBlank(
                conf.get(ConfigKeys.INPUT_LAYOUT),
                conf.get(ConfigKeys.FILTER_PREFIX + "layout")
        ));

        if ("raw".equals(layout)) {
            String year = trim(firstNonBlank(
                    conf.get(ConfigKeys.FILTER_PREFIX + "year"),
                    conf.get(ConfigKeys.FILTER_YEAR)
            ));
            return year == null ? Collections.<String>emptyList() : Collections.singletonList("year");
        }

        List<String> filterKeys = resolveFilterKeys(conf);
        List<String> prunableKeys = new ArrayList<>();
        for (String key : filterKeys) {
            if (!"element".equals(key) && !"layout".equals(key)) {
                prunableKeys.add(key);
            }
        }

        return prunableKeys;
    }

    private List<String> splitCsv(String csv) {
        List<String> values = new ArrayList<>();
        String text = trim(csv);
        if (text == null || text.isEmpty()) {
            return values;
        }

        for (String token : text.split(",")) {
            String value = trim(token);
            if (value != null && !value.isEmpty()) {
                values.add(value);
            }
        }
        return values;
    }

    private String legacyFilterValue(Configuration conf, String column) {
        if ("year".equals(column)) {
            return conf.get(ConfigKeys.FILTER_YEAR);
        }
        if ("month".equals(column)) {
            return conf.get(ConfigKeys.FILTER_MONTH);
        }
        if ("element".equals(column)) {
            return conf.get(ConfigKeys.FILTER_ELEMENT);
        }
        return null;
    }

    private List<String> resolvePlannedValues(
            Configuration conf,
            String layout,
            List<String> layoutColumns,
            String column) {

        String exact = trim(firstNonBlank(
                conf.get(ConfigKeys.FILTER_PREFIX + column),
                legacyFilterValue(conf, column)
        ));
        if (exact != null && !exact.isEmpty()) {
            return Collections.singletonList(exact);
        }

        if ("partitions".equals(layout) && isYearMonthLayout(layoutColumns)) {
            List<String> values = resolveYearMonthRangeValues(conf, column);
            if (!values.isEmpty()) {
                return values;
            }
        }

        return Collections.emptyList();
    }

    private List<String> resolveYearMonthRangeValues(Configuration conf, String column) {
        String dateFrom = trim(conf.get(ConfigKeys.FILTER_DATE_FROM));
        String dateTo = trim(conf.get(ConfigKeys.FILTER_DATE_TO));

        if (!isDate(dateFrom) || !isDate(dateTo)) {
            return Collections.emptyList();
        }

        int fromYear = Integer.parseInt(dateFrom.substring(0, 4));
        int fromMonth = Integer.parseInt(dateFrom.substring(4, 6));
        int toYear = Integer.parseInt(dateTo.substring(0, 4));
        int toMonth = Integer.parseInt(dateTo.substring(4, 6));

        if ("year".equals(column)) {
            List<String> years = new ArrayList<>();
            for (int year = fromYear; year <= toYear; year++) {
                years.add(String.format("%04d", year));
            }
            return years;
        }

        if ("month".equals(column) && fromYear == toYear) {
            List<String> months = new ArrayList<>();
            for (int month = fromMonth; month <= toMonth; month++) {
                months.add(String.format("%02d", month));
            }
            return months;
        }

        return Collections.emptyList();
    }

    private boolean isYearMonthLayout(List<String> layoutColumns) {
        return layoutColumns.size() == 2
                && "year".equals(layoutColumns.get(0))
                && "month".equals(layoutColumns.get(1));
    }

    private void appendRowKeys(
            List<String> rowKeys,
            String prefix,
            List<String> columns,
            List<List<String>> valueOptions,
            int index) {

        if (index >= columns.size()) {
            rowKeys.add(prefix);
            return;
        }

        String column = columns.get(index);
        for (String value : valueOptions.get(index)) {
            appendRowKeys(
                    rowKeys,
                    prefix + "|" + column + "=" + value,
                    columns,
                    valueOptions,
                    index + 1
            );
        }
    }

    private boolean isDate(String value) {
        return value != null && value.matches("\\d{8}");
    }

    private List<String> resolveFilterKeys(Configuration conf) {
        String explicit = trim(conf.get(ConfigKeys.FILTER_KEYS));
        List<String> keys = new ArrayList<>();

        if (explicit != null && !explicit.isEmpty()) {
            for (String token : explicit.split(",")) {
                String k = trim(token);
                if (k != null && !k.isEmpty()) {
                    keys.add(k);
                }
            }
            return keys;
        }

        // compat legacy
        if (hasExactOrRangeFilter(conf, "year", ConfigKeys.FILTER_YEAR)) {
            keys.add("year");
        }
        if (hasExactOrRangeFilter(conf, "month", ConfigKeys.FILTER_MONTH)) {
            keys.add("month");
        }
        if (trim(conf.get(ConfigKeys.FILTER_ELEMENT)) != null) {
            keys.add("element");
        }

        return keys;
    }

    private boolean hasExactOrRangeFilter(Configuration conf, String key, String legacyKey) {
        return trim(conf.get(ConfigKeys.FILTER_PREFIX + key)) != null
                || trim(conf.get(legacyKey)) != null
                || trim(conf.get(ConfigKeys.FILTER_PREFIX + key + ".from")) != null
                || trim(conf.get(ConfigKeys.FILTER_PREFIX + key + ".to")) != null;
    }

    private void checkCatalogConsistency(
            Configuration conf,
            Set<String> inputRoots,
            Set<String> allowedPaths,
            Set<String> hbaseMissCache,
            List<Path> leafFiles,
            PruningMetrics metrics) throws IOException {

        long startNanos = System.nanoTime();

        // 1. Stale HBase entries: paths in catalog that no longer exist in HDFS
        int staleCount = 0;
        for (String ap : allowedPaths) {
            Path p = new Path(ap);
            if (!p.getFileSystem(conf).exists(p)) {
                staleCount++;
                System.out.println("[CATALOG-CHECK] STALE: HBase path missing in HDFS -> " + ap);
            }
        }

        // 2. Catalog misses: planned rowKeys absent from HBase — results incomplete for those partitions
        int missCount = hbaseMissCache.size();
        if (missCount > 0) {
            System.out.println("[CATALOG-CHECK] WARNING: " + missCount
                    + " planned rowKey(s) not indexed in HBase — data in those partitions will be silently skipped.");
            for (String rk : hbaseMissCache) {
                System.out.println("[CATALOG-CHECK] NOT IN CATALOG: " + rk);
            }
        }

        // 3. Unselected HDFS files: full scan of input roots vs files selected by HBase.
        // Includes files legitimately excluded by the query filter AND genuinely uncatalogued files.
        int totalHdfsFiles = 0;
        for (String root : inputRoots) {
            totalHdfsFiles += expandToLeafFiles(conf, new Path(root)).size();
        }
        int unselectedCount = totalHdfsFiles - leafFiles.size();

        metrics.catalogStale         = staleCount;
        metrics.catalogMisses        = missCount;
        metrics.catalogUnselected    = unselectedCount;
        metrics.catalogTotalHdfs     = totalHdfsFiles;
        metrics.catalogValidateNanos = System.nanoTime() - startNanos;

        System.out.printf(Locale.ROOT,
                "[CATALOG-CHECK] stale=%d | not_in_catalog=%d | hdfs_total=%d | selected=%d | unselected=%d | validate_ms=%.3f%n",
                staleCount, missCount, totalHdfsFiles, leafFiles.size(), unselectedCount,
                metrics.catalogValidateNanos / 1_000_000.0d);
    }

    private List<Path> expandToLeafFiles(Configuration conf, Path path) throws IOException {
        List<Path> files = new ArrayList<>();
        FileSystem fs = path.getFileSystem(conf);

        if (!fs.exists(path)) {
            return files;
        }

        FileStatus status = fs.getFileStatus(path);

        if (status.isFile()) {
            files.add(path);
            return files;
        }

        FileStatus[] children = fs.listStatus(path);
        if (children == null) {
            return files;
        }

        for (FileStatus child : children) {
            if (child.isFile()) {
                files.add(child.getPath());
            } else if (child.isDirectory()) {
                files.addAll(expandToLeafFiles(conf, child.getPath()));
            }
        }

        return files;
    }

    private Set<String> getNormalizedInputRoots(JobContext context) {
        Set<String> roots = new LinkedHashSet<>();
        Path[] inputPaths = FileInputFormat.getInputPaths(context);

        if (inputPaths != null) {
            for (Path p : inputPaths) {
                String normalized = normalizePath(p.toString());
                if (normalized != null) {
                    roots.add(normalized);
                }
            }
        }

        return roots;
    }

    private boolean isUnderAnyRoot(String path, Set<String> roots) {
        if (path == null || roots == null || roots.isEmpty()) {
            return false;
        }

        for (String root : roots) {
            if (path.equals(root) || path.startsWith(root + "/")) {
                return true;
            }
        }

        return false;
    }

    private HBaseLookupResult lookupMetadataByRowKey(
            String rowKey,
            Table table,
            Map<String, PartitionMetadata> hbaseHitCache,
            Set<String> hbaseMissCache,
            PruningMetrics metrics) {

        HBaseLookupResult result = new HBaseLookupResult();

        if (hbaseHitCache.containsKey(rowKey)) {
            result.metadata = hbaseHitCache.get(rowKey);
            result.source = "hbase-cache";
            metrics.hbaseCacheHits++;
            return result;
        }

        if (hbaseMissCache.contains(rowKey)) {
            metrics.hbaseMissCacheHits++;
            return result;
        }

        try {
            long lookupStartNanos = System.nanoTime();
            metrics.hbaseRpcCount++;
            PartitionMetadata candidate = hbaseReader.readByRowKey(table, rowKey);
            metrics.hbaseLookupNanos += System.nanoTime() - lookupStartNanos;

            if (candidate != null) {
                hbaseHitCache.put(rowKey, candidate);
                result.metadata = candidate;
                result.source = "hbase";
                metrics.hbaseHits++;
                System.out.println("[HBASE] Hit rowKey=" + rowKey + " -> metadata=" + candidate);
            } else {
                hbaseMissCache.add(rowKey);
                metrics.hbaseMisses++;
            }

        } catch (IOException e) {
            metrics.hbaseErrors++;
            System.out.println("[HBASE] Error while reading rowKey=" + rowKey);
            e.printStackTrace(System.out);
        }

        return result;
    }

    private HBaseHandle openHBaseHandle(Configuration conf) {
        String tableName = trim(conf.get(ConfigKeys.HBASE_METADATA_TABLE));
        if (tableName == null) {
            return null;
        }

        try {
            Configuration hConf = HBaseConfiguration.create(conf);

            String zkQuorum = trim(conf.get(ConfigKeys.HBASE_ZK_QUORUM));
            String zkPort = trim(conf.get(ConfigKeys.HBASE_ZK_PORT));

            if (zkQuorum != null) {
                hConf.set("hbase.zookeeper.quorum", zkQuorum);
            }

            if (zkPort != null) {
                hConf.set("hbase.zookeeper.property.clientPort", zkPort);
            }

            Connection connection = ConnectionFactory.createConnection(hConf);
            Table table = connection.getTable(TableName.valueOf(tableName));

            return new HBaseHandle(connection, table);

        } catch (Exception e) {
            System.out.println("[HBASE] Failed to open table.");
            e.printStackTrace(System.out);
            return null;
        }
    }

    private PartitionFilter instantiateFilter(String className) {
        try {
            Class<?> clazz = Class.forName(className);
            Object instance = clazz.getDeclaredConstructor().newInstance();

            if (instance instanceof PartitionFilter) {
                return (PartitionFilter) instance;
            }

            System.out.println("Configured class does not implement PartitionFilter: " + className);
            return null;

        } catch (Exception e) {
            System.out.println("Error loading partition filter: " + className);
            e.printStackTrace(System.out);
            return null;
        }
    }

    private String normalizePath(String rawPath) {
        if (rawPath == null) {
            return null;
        }

        String trimmed = rawPath.trim();
        if (trimmed.isEmpty()) {
            return null;
        }

        try {
            URI uri = new URI(trimmed);
            String pathOnly = uri.getPath();
            if (pathOnly != null && !pathOnly.trim().isEmpty()) {
                return pathOnly.trim();
            }
        } catch (URISyntaxException ignored) {
        }

        int schemeIdx = trimmed.indexOf("://");
        if (schemeIdx >= 0) {
            int slashAfterAuthority = trimmed.indexOf('/', schemeIdx + 3);
            if (slashAfterAuthority >= 0) {
                return trimmed.substring(slashAfterAuthority).trim();
            }
        }

        return trimmed;
    }

    private String firstNonBlank(String... values) {
        if (values == null) {
            return null;
        }

        for (String value : values) {
            String t = trim(value);
            if (t != null && !t.isEmpty()) {
                return t;
            }
        }

        return null;
    }

    private String trim(String s) {
        return s == null ? null : s.trim();
    }

    private void logPruningMetrics(PruningMetrics metrics) {
        if (metrics == null) {
            return;
        }

        System.out.println("[PRUNING-METRICS] planned_rowkeys=" + metrics.plannedRowKeys);
        System.out.println("[PRUNING-METRICS] fallback_splits=" + metrics.fallbackSplits);
        System.out.println("[PRUNING-METRICS] returned_splits=" + metrics.returnedSplits);
        System.out.println("[PRUNING-METRICS] splits_pruned=" + metrics.splitsPruned);
        System.out.println("[PRUNING-METRICS] allowed_paths=" + metrics.allowedPaths);
        System.out.println("[PRUNING-METRICS] leaf_files=" + metrics.leafFiles);
        System.out.println("[PRUNING-METRICS] hbase_rpc_count=" + metrics.hbaseRpcCount);
        System.out.println("[PRUNING-METRICS] hbase_hits=" + metrics.hbaseHits);
        System.out.println("[PRUNING-METRICS] hbase_misses=" + metrics.hbaseMisses);
        System.out.println("[PRUNING-METRICS] hbase_cache_hits=" + metrics.hbaseCacheHits);
        System.out.println("[PRUNING-METRICS] hbase_miss_cache_hits=" + metrics.hbaseMissCacheHits);
        System.out.println("[PRUNING-METRICS] hbase_errors=" + metrics.hbaseErrors);
        System.out.println("[PRUNING-METRICS] getSplits_total_ms=" + nanosToMillis(metrics.totalGetSplitsNanos));
        System.out.println("[PRUNING-METRICS] fallback_split_generation_ms=" + nanosToMillis(metrics.fallbackSplitGenerationNanos));
        System.out.println("[PRUNING-METRICS] fallback_count_ms=" + nanosToMillis(metrics.fallbackCountNanos));
        System.out.println("[PRUNING-METRICS] hbase_open_ms=" + nanosToMillis(metrics.hbaseOpenNanos));
        System.out.println("[PRUNING-METRICS] hbase_lookup_total_ms=" + nanosToMillis(metrics.hbaseLookupNanos));
        System.out.println("[PRUNING-METRICS] pruned_split_generation_ms=" + nanosToMillis(metrics.prunedSplitGenerationNanos));
        if (metrics.catalogValidateNanos > 0) {
            System.out.println("[PRUNING-METRICS] catalog_stale="      + metrics.catalogStale);
            System.out.println("[PRUNING-METRICS] catalog_misses="     + metrics.catalogMisses);
            System.out.println("[PRUNING-METRICS] catalog_hdfs_total=" + metrics.catalogTotalHdfs);
            System.out.println("[PRUNING-METRICS] catalog_unselected=" + metrics.catalogUnselected);
            System.out.println("[PRUNING-METRICS] catalog_validate_ms=" + nanosToMillis(metrics.catalogValidateNanos));
        }
    }

    private String nanosToMillis(long nanos) {
        return String.format(Locale.ROOT, "%.3f", nanos / 1_000_000.0d);
    }

    private static final class HBaseHandle {
        private final Connection connection;
        private final Table table;

        private HBaseHandle(Connection connection, Table table) {
            this.connection = connection;
            this.table = table;
        }

        private void close() throws IOException {
            try {
                if (table != null) {
                    table.close();
                }
            } finally {
                if (connection != null) {
                    connection.close();
                }
            }
        }
    }

    private static final class HBaseLookupResult {
        private PartitionMetadata metadata;
        private String source = "none";
    }

    private static final class PruningMetrics {
        private int plannedRowKeys;
        private int fallbackSplits;
        private int returnedSplits;
        private int prunedSplits;
        private int splitsPruned;
        private int allowedPaths;
        private int leafFiles;
        private int hbaseRpcCount;
        private int hbaseHits;
        private int hbaseMisses;
        private int hbaseCacheHits;
        private int hbaseMissCacheHits;
        private int hbaseErrors;
        private long totalGetSplitsNanos;
        private long fallbackSplitGenerationNanos;
        private long fallbackCountNanos;
        private long hbaseOpenNanos;
        private long hbaseLookupNanos;
        private long prunedSplitGenerationNanos;
        // catalog validation (populated only when optimized.catalog.validate=true)
        private int  catalogStale;
        private int  catalogMisses;
        private int  catalogUnselected;
        private int  catalogTotalHdfs;
        private long catalogValidateNanos;
    }
}
