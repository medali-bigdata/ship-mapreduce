package com.example.hadoop.optimized.common;

import com.example.hadoop.optimized.ghcn.GhcnDateRangeResolver;
import com.example.hadoop.optimized.pruning.HBasePartitionPruningInputFormat;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

public abstract class BaseOptimizedJob extends Configured implements Tool {

    protected abstract String jobName();

    protected abstract void configureJob(Job job) throws Exception;

    @Override
    public int run(String[] args) throws Exception {

        if (args.length < 2) {
            System.err.println("Usage: <input> <output>");
            return 1;
        }

        Configuration conf = getConf();

        // Normalisation automatique des filtres temporels
        GhcnDateRangeResolver.normalize(conf);

        Job job = Job.getInstance(conf, jobName());

        job.setJarByClass(this.getClass());

        configureInput(job, new Path(args[0]), conf);
        FileOutputFormat.setOutputPath(job, new Path(args[1]));

        configureJob(job);

        return job.waitForCompletion(true) ? 0 : 1;
    }

    public int runMain(String[] args) throws Exception {
        return ToolRunner.run(this, args);
    }

    private void configureInput(Job job, Path requestedInput, Configuration conf) throws IOException {
        boolean pruningEnabled = conf.getBoolean(ConfigKeys.PRUNING_ENABLED, false);

        if (pruningEnabled) {
            Configuration jobConf = job.getConfiguration();
            InputLayout detectedLayout = detectInputLayout(requestedInput, conf);
            applyLayout(conf, detectedLayout);
            applyLayout(jobConf, detectedLayout);
            System.out.println("[INPUT-MODE] " + detectedLayout.name + " -> HBasePartitionPruningInputFormat");
            System.out.println("[INPUT-LAYOUT-COLUMNS] " + detectedLayout.columns);
            job.setInputFormatClass(HBasePartitionPruningInputFormat.class);
            HBasePartitionPruningInputFormat.addInputPath(job, requestedInput);
            return;
        }

        List<Path> rawInputs = resolveRawInputPaths(requestedInput, conf);
        System.out.println("[INPUT-MODE] raw -> TextInputFormat");
        System.out.println("[INPUT-PATHS] " + rawInputs);
        conf.setBoolean(ConfigKeys.PRUNING_ENABLED, false);
        job.getConfiguration().setBoolean("mapreduce.input.fileinputformat.input.dir.recursive", true);
        job.setInputFormatClass(TextInputFormat.class);
        FileInputFormat.setInputPaths(job, rawInputs.toArray(new Path[0]));
    }

    private InputLayout detectInputLayout(Path requestedInput, Configuration conf) throws IOException {
        // Allow explicit layout override via -Doptimized.input.layout=raw|partitions
        String forcedLayout = trim(conf.get(ConfigKeys.INPUT_LAYOUT));
        if ("raw".equals(forcedLayout)) {
            System.out.println("[INPUT-LAYOUT] Forced layout=raw via configuration.");
            return rawLayout(conf);
        }

        FileSystem fs = requestedInput.getFileSystem(conf);

        if (!fs.exists(requestedInput)) {
            throw new IOException("Input path does not exist: " + requestedInput);
        }

        FileStatus status = fs.getFileStatus(requestedInput);
        if (status.isFile()) {
            return rawLayout(conf);
        }

        List<String> partitionColumns = findPartitionColumns(fs, requestedInput, new ArrayList<String>(), 0);
        if (!partitionColumns.isEmpty()) {
            return new InputLayout("partitions", partitionColumns);
        }

        return rawLayout(conf);
    }

    private InputLayout rawLayout(Configuration conf) {
        List<String> columns = new ArrayList<>();

        // Raw files are coarse-grained. Prefer year when available, so month stays a mapper-level predicate.
        if (trim(conf.get(ConfigKeys.FILTER_YEAR)) != null
                || trim(conf.get(ConfigKeys.FILTER_PREFIX + "year")) != null) {
            columns.add("year");
        } else {
            for (String key : resolveFilterKeys(conf)) {
                if (!"element".equals(key) && !"month".equals(key) && !"layout".equals(key)) {
                    columns.add(key);
                }
            }
        }

        return new InputLayout("raw", columns);
    }

    private List<String> findPartitionColumns(
            FileSystem fs,
            Path current,
            List<String> prefix,
            int depth) throws IOException {

        if (depth >= 8) {
            return prefix;
        }

        FileStatus[] children = fs.listStatus(current);
        if (children == null) {
            return prefix;
        }

        List<String> best = prefix;
        for (FileStatus child : children) {
            if (!child.isDirectory()) {
                continue;
            }

            String name = child.getPath().getName();
            if (isIgnoredPathName(name)) {
                continue;
            }

            String key = partitionKey(name);
            if (key == null) {
                List<String> nested = findPartitionColumns(fs, child.getPath(), prefix, depth + 1);
                if (nested.size() > best.size()) {
                    best = nested;
                }
                continue;
            }

            List<String> next = new ArrayList<>(prefix);
            if (!next.contains(key)) {
                next.add(key);
            }

            List<String> nested = findPartitionColumns(fs, child.getPath(), next, depth + 1);
            if (nested.size() > best.size()) {
                best = nested;
            }
        }

        return best;
    }

    private String partitionKey(String name) {
        int idx = name.indexOf('=');
        if (idx <= 0 || idx == name.length() - 1) {
            return null;
        }
        String key = trim(name.substring(0, idx));
        return key == null || key.isEmpty() ? null : key;
    }

    private boolean isIgnoredPathName(String name) {
        return name == null || name.startsWith("_") || name.startsWith(".");
    }

    private void applyLayout(Configuration conf, InputLayout layout) {
        conf.set(ConfigKeys.INPUT_LAYOUT, layout.name);
        conf.set(ConfigKeys.INPUT_LAYOUT_COLUMNS, join(layout.columns));
        conf.set(ConfigKeys.FILTER_PREFIX + "layout", layout.name);
    }

    private List<String> resolveFilterKeys(Configuration conf) {
        String explicit = trim(conf.get(ConfigKeys.FILTER_KEYS));
        if (explicit == null || explicit.isEmpty()) {
            return Collections.emptyList();
        }

        List<String> keys = new ArrayList<>();
        for (String token : explicit.split(",")) {
            String key = trim(token);
            if (key != null && !key.isEmpty()) {
                keys.add(key);
            }
        }
        return keys;
    }

    private String join(List<String> values) {
        if (values == null || values.isEmpty()) {
            return "";
        }
        StringBuilder sb = new StringBuilder();
        for (String value : values) {
            if (sb.length() > 0) {
                sb.append(',');
            }
            sb.append(value);
        }
        return sb.toString();
    }

    private List<Path> resolveRawInputPaths(Path requestedInput, Configuration conf) throws IOException {
        List<Path> resolved = new ArrayList<>();
        FileSystem fs = requestedInput.getFileSystem(conf);

        if (!fs.exists(requestedInput)) {
            throw new IOException("Input path does not exist: " + requestedInput);
        }

        FileStatus status = fs.getFileStatus(requestedInput);
        if (status.isFile()) {
            resolved.add(requestedInput);
            return resolved;
        }

        String year = trim(conf.get(ConfigKeys.FILTER_YEAR));
        if (year != null) {
            Path yearlyFile = new Path(requestedInput, year + ".csv");
            if (fs.exists(yearlyFile) && fs.getFileStatus(yearlyFile).isFile()) {
                resolved.add(yearlyFile);
                System.out.println("[RAW-PRUNING] Using yearly file " + yearlyFile);
                return resolved;
            }
        }

        resolved.add(requestedInput);
        System.out.println("[RAW-PRUNING] No specific yearly file resolved -> scanning " + requestedInput);
        return resolved;
    }

    private String trim(String value) {
        return value == null ? null : value.trim();
    }

    private static final class InputLayout {
        private final String name;
        private final List<String> columns;

        private InputLayout(String name, List<String> columns) {
            this.name = name;
            this.columns = columns == null ? Collections.<String>emptyList() : columns;
        }
    }
}
