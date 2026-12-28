package com.example.hadoop.optimized.common;

public final class ConfigKeys {

    private ConfigKeys() {
        // Utility class
    }

    // ---------------------------
    // General pruning behavior
    // ---------------------------
    public static final String PRUNING_ENABLED = "optimized.pruning.enabled";
    public static final String FALLBACK_ENABLED = "optimized.fallback.enabled";
    public static final String PARTITION_FILTER_CLASS = "optimized.partition.filter.class";

    // ---------------------------
    // Generic filter behavior
    // ---------------------------
    public static final String FILTER_KEYS = "optimized.filter.keys";
    public static final String FILTER_PREFIX = "optimized.filter.";
    public static final String INPUT_LAYOUT = "optimized.input.layout";
    public static final String INPUT_LAYOUT_COLUMNS = "optimized.input.layout.columns";

    // ---------------------------
    // Legacy / common filters
    // ---------------------------
    public static final String FILTER_YEAR = "optimized.filter.year";
    public static final String FILTER_MONTH = "optimized.filter.month";
    public static final String FILTER_ELEMENT = "optimized.filter.element";

    public static final String FILTER_YEAR_FROM = "optimized.filter.year.from";
    public static final String FILTER_YEAR_TO   = "optimized.filter.year.to";

    public static final String FILTER_MONTH_FROM = "optimized.filter.month.from";
    public static final String FILTER_MONTH_TO   = "optimized.filter.month.to";

    public static final String FILTER_DATE_FROM = "optimized.filter.date.from";
    public static final String FILTER_DATE_TO   = "optimized.filter.date.to";

    public static final String FILTER_REQUIRE_EMPTY_QFLAG = "optimized.filter.require.empty.qflag";

    // ---------------------------
    // HBase metadata configuration
    // ---------------------------
    public static final String HBASE_METADATA_TABLE = "optimized.hbase.metadata.table";
    public static final String HBASE_TABLE = HBASE_METADATA_TABLE;

    public static final String HBASE_ZK_QUORUM = "optimized.hbase.zk.quorum";
    public static final String HBASE_ZK_PORT   = "optimized.hbase.zk.port";

    // ---------------------------
    // Catalog consistency validation (opt-in, off by default)
    // ---------------------------
    public static final String CATALOG_VALIDATE = "optimized.catalog.validate";

    // ---------------------------
    // Optional future extensions
    // ---------------------------
    public static final String HBASE_CACHE_ENABLED = "optimized.hbase.cache.enabled";
    public static final String HBASE_DEBUG_ENABLED = "optimized.hbase.debug.enabled";
}
