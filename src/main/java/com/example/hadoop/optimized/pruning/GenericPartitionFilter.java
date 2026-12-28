package com.example.hadoop.optimized.pruning;

import com.example.hadoop.optimized.common.ConfigKeys;
import org.apache.hadoop.conf.Configuration;

import java.util.ArrayList;
import java.util.List;

public class GenericPartitionFilter implements PartitionFilter {

    @Override
    public boolean matches(PartitionMetadata metadata, Configuration conf) {
        if (metadata == null) {
            return false;
        }

        // 1) Exact generic filters: optimized.filter.keys=year,month,element,...
        List<String> keys = resolveFilterKeys(conf);
        for (String key : keys) {
            String expected = trim(conf.get(ConfigKeys.FILTER_PREFIX + key));
            if (expected == null) {
                continue;
            }

            String actual = trim(metadata.get(key));

            // Compatibilité: tenter de dériver year/month depuis date_min si besoin
            if (actual == null) {
                actual = deriveFromMetadata(key, metadata);
            }

            if (!matchesExpectedValue(key, expected, actual, metadata)) {
                return false;
            }
        }

        // 2) Generic range filters: optimized.filter.<key>.from / .to
        for (String key : keys) {
            String from = trim(conf.get(ConfigKeys.FILTER_PREFIX + key + ".from"));
            String to   = trim(conf.get(ConfigKeys.FILTER_PREFIX + key + ".to"));

            if (from == null && to == null) {
                continue;
            }

            // For yearly (raw) partitions, a month range always overlaps the full year
            if ("month".equals(key) && "raw".equals(metadata.get("layout"))) {
                continue;
            }

            String actual = trim(metadata.get(key));
            if (actual == null) {
                actual = deriveFromMetadata(key, metadata);
            }

            if (actual == null) {
                return false;
            }

            if (from != null && actual.compareTo(from) < 0) {
                return false;
            }
            if (to != null && actual.compareTo(to) > 0) {
                return false;
            }
        }

        // 3) Special date overlap support (range queries)
        if (!matchesDateRange(metadata,
                trim(conf.get(ConfigKeys.FILTER_DATE_FROM)),
                trim(conf.get(ConfigKeys.FILTER_DATE_TO)))) {
            return false;
        }

        // 4) Special QFLAG capability support
        boolean requireEmptyQFlag =
                conf.getBoolean(ConfigKeys.FILTER_REQUIRE_EMPTY_QFLAG, false);

        if (requireEmptyQFlag && !matchesQFlagCapability(metadata)) {
            return false;
        }

        return true;
    }

    private List<String> resolveFilterKeys(Configuration conf) {
        List<String> keys = new ArrayList<>();

        String explicit = trim(conf.get(ConfigKeys.FILTER_KEYS));
        if (explicit != null && !explicit.isEmpty()) {
            for (String token : explicit.split(",")) {
                String key = trim(token);
                if (key != null && !key.isEmpty()) {
                    keys.add(key);
                }
            }
            return keys;
        }

        // Compatibilité avec les anciens jobs
        if (trim(conf.get(ConfigKeys.FILTER_YEAR)) != null) {
            keys.add("year");
        }
        if (trim(conf.get(ConfigKeys.FILTER_MONTH)) != null) {
            keys.add("month");
        }
        if (trim(conf.get(ConfigKeys.FILTER_ELEMENT)) != null) {
            keys.add("element");
        }

        return keys;
    }

    private boolean matchesDateRange(PartitionMetadata metadata, String from, String to) {
        if (from == null && to == null) {
            return true;
        }

        String minDate = trim(firstNonBlank(
                metadata.get("date_min"),
                metadata.get("partition_values")
        ));

        String maxDate = trim(firstNonBlank(
                metadata.get("date_max"),
                metadata.get("limit")
        ));

        if (from != null && maxDate != null && maxDate.compareTo(from) < 0) {
            return false;
        }

        if (to != null && minDate != null && minDate.compareTo(to) > 0) {
            return false;
        }

        return true;
    }

    private boolean matchesQFlagCapability(PartitionMetadata metadata) {
        String hasEmptyQFlag = trim(metadata.get("has_empty_qflag"));
        String qflagMode = trim(metadata.get("qflag_mode"));

        if ("true".equalsIgnoreCase(hasEmptyQFlag)) {
            return true;
        }

        if ("empty_only".equalsIgnoreCase(qflagMode)) {
            return true;
        }

        // compatibilité ancienne: si absent, on ne bloque pas
        return hasEmptyQFlag == null && qflagMode == null;
    }

    private String deriveFromMetadata(String key, PartitionMetadata metadata) {
        String dateMin = trim(firstNonBlank(
                metadata.get("date_min"),
                metadata.get("partition_values")
        ));

        if ("year".equals(key) && dateMin != null && dateMin.length() >= 4) {
            return dateMin.substring(0, 4);
        }

        if ("month".equals(key) && dateMin != null && dateMin.length() >= 6) {
            return dateMin.substring(4, 6);
        }

        return null;
    }

    private boolean matchesExpectedValue(
            String key,
            String expected,
            String actual,
            PartitionMetadata metadata) {

        if (actual != null && expected.equals(actual)) {
            return true;
        }

        if ("element".equals(key)) {
            return containsCsvValue(metadata.get("elements"), expected);
        }

        if ("month".equals(key) && "raw".equals(metadata.get("layout"))) {
            return rawDateRangeContainsMonth(metadata, expected);
        }

        return false;
    }

    private boolean containsCsvValue(String csv, String expected) {
        String text = trim(csv);
        if (text == null || expected == null) {
            return false;
        }

        for (String token : text.split(",")) {
            String value = trim(token);
            if (expected.equals(value)) {
                return true;
            }
        }

        return false;
    }

    private boolean rawDateRangeContainsMonth(PartitionMetadata metadata, String expectedMonth) {
        String month = trim(expectedMonth);
        if (month == null || !month.matches("\\d{2}")) {
            return false;
        }

        String minDate = trim(metadata.get("date_min"));
        String maxDate = trim(metadata.get("date_max"));
        if (minDate == null || maxDate == null || minDate.length() < 6 || maxDate.length() < 6) {
            return false;
        }

        String year = trim(metadata.get("year"));
        if (year == null || year.length() != 4) {
            year = minDate.substring(0, 4);
        }

        String monthStart = year + month + "01";
        String monthEnd = year + month + "31";

        return maxDate.compareTo(monthStart) >= 0 && minDate.compareTo(monthEnd) <= 0;
    }

    private String firstNonBlank(String... values) {
        if (values == null) {
            return null;
        }
        for (String v : values) {
            String t = trim(v);
            if (t != null && !t.isEmpty()) {
                return t;
            }
        }
        return null;
    }

    private String trim(String s) {
        return s == null ? null : s.trim();
    }
}
