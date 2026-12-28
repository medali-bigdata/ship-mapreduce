package com.example.hadoop.optimized.ghcn;

import com.example.hadoop.optimized.common.ConfigKeys;
import org.apache.hadoop.conf.Configuration;

import java.time.YearMonth;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

public final class GhcnPartitionQueryPlanner {

    private GhcnPartitionQueryPlanner() {
    }

    public static List<String> buildRowKeys(Configuration conf) {
        List<String> rowKeys = new ArrayList<>();
        Set<String> uniqueKeys = new HashSet<>();

        GhcnDateRangeResolver.normalize(conf);

        String dateFrom = trim(conf.get(ConfigKeys.FILTER_DATE_FROM));
        String dateTo = trim(conf.get(ConfigKeys.FILTER_DATE_TO));

        if (!isDate(dateFrom) || !isDate(dateTo)) {
            System.out.println("[PLANNER] No valid normalized date range -> HBase planning disabled");
            return rowKeys;
        }

        int fromYear = Integer.parseInt(dateFrom.substring(0, 4));
        int fromMonth = Integer.parseInt(dateFrom.substring(4, 6));

        int toYear = Integer.parseInt(dateTo.substring(0, 4));
        int toMonth = Integer.parseInt(dateTo.substring(4, 6));

        int currentYear = fromYear;
        int currentMonth = fromMonth;

        while (currentYear < toYear || (currentYear == toYear && currentMonth <= toMonth)) {
            String yearStr = String.valueOf(currentYear);
            String monthStr = String.format("%02d", currentMonth);

            YearMonth ym = YearMonth.of(currentYear, currentMonth);
            String lastDay = String.format("%02d", ym.lengthOfMonth());

            // --- ancien format (compatibilité) ---
            String legacyRowKey =
                    "DATE=" + yearStr + monthStr + "01"
                            + "_limit=" + yearStr + monthStr + lastDay
                            + "_file=" + yearStr;

            // --- nouveau format mensuel ---
            String monthlyRowKey =
                    "file=" + yearStr
                            + "|year=" + yearStr
                            + "|month=" + monthStr;

            if (uniqueKeys.add(legacyRowKey)) {
                rowKeys.add(legacyRowKey);
            }

            if (uniqueKeys.add(monthlyRowKey)) {
                rowKeys.add(monthlyRowKey);
            }

            currentMonth++;
            if (currentMonth > 12) {
                currentMonth = 1;
                currentYear++;
            }
        }

        System.out.println("[PLANNER] Generated rowKeys=" + rowKeys.size()
                + " from=" + dateFrom + " to=" + dateTo);

        return rowKeys;
    }

    private static boolean isDate(String v) {
        return v != null && v.matches("\\d{8}");
    }

    private static String trim(String v) {
        return (v == null || v.trim().isEmpty()) ? null : v.trim();
    }
}
