package com.example.hadoop.optimized.pruning;

import com.example.hadoop.optimized.common.ConfigKeys;
import org.apache.hadoop.conf.Configuration;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

public final class GenericPartitionQueryPlanner {

    private GenericPartitionQueryPlanner() {
    }

    public static List<String> buildRowKeys(Configuration conf) {
        List<String> rowKeys = new ArrayList<>();
        Set<String> uniqueKeys = new LinkedHashSet<>();

        // 1) Cas générique : clés explicites
        List<String> keys = resolveFilterKeys(conf);

        if (!keys.isEmpty()) {
            String rowKey = buildGenericRowKey(conf, keys);
            if (rowKey != null && !rowKey.isEmpty()) {
                uniqueKeys.add(rowKey);
            }
        }

        // 2) Compatibilité avec l’ancien mode date range / GHCN
        String dateFrom = trim(conf.get(ConfigKeys.FILTER_DATE_FROM));
        String dateTo = trim(conf.get(ConfigKeys.FILTER_DATE_TO));

        if (isDate(dateFrom) && isDate(dateTo)) {
            // on garde une row key générique basée sur les attributs déjà présents
            // si year/month existent dans la conf, on les utilise
            String year = trim(conf.get(ConfigKeys.FILTER_YEAR));
            String month = trim(conf.get(ConfigKeys.FILTER_MONTH));

            if (year != null && month != null) {
                String compatMonthly = "partition|year=" + year + "|month=" + month;
                uniqueKeys.add(compatMonthly);
            }
        }

        rowKeys.addAll(uniqueKeys);

        System.out.println("[GENERIC-PLANNER] Generated rowKeys=" + rowKeys.size() + " -> " + rowKeys);
        return rowKeys;
    }

    private static List<String> resolveFilterKeys(Configuration conf) {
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

        // Compatibilité avec anciens jobs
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

    private static String buildGenericRowKey(Configuration conf, List<String> keys) {
        List<String> parts = new ArrayList<>();

        for (String key : keys) {
            String value = trim(conf.get(ConfigKeys.FILTER_PREFIX + key));

            // Compatibilité anciens noms
            if (value == null) {
                if ("year".equals(key)) {
                    value = trim(conf.get(ConfigKeys.FILTER_YEAR));
                } else if ("month".equals(key)) {
                    value = trim(conf.get(ConfigKeys.FILTER_MONTH));
                } else if ("element".equals(key)) {
                    value = trim(conf.get(ConfigKeys.FILTER_ELEMENT));
                }
            }

            if (value == null || value.isEmpty()) {
                return null;
            }

            parts.add(key + "=" + value);
        }

        return "partition|" + String.join("|", parts);
    }

    private static boolean isDate(String v) {
        return v != null && v.matches("\\d{8}");
    }

    private static String trim(String v) {
        return (v == null || v.trim().isEmpty()) ? null : v.trim();
    }
}
