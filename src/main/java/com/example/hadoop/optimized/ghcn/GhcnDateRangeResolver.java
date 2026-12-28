package com.example.hadoop.optimized.ghcn;

import com.example.hadoop.optimized.common.ConfigKeys;
import org.apache.hadoop.conf.Configuration;

import java.time.Month;
import java.time.YearMonth;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;

public final class GhcnDateRangeResolver {

    private GhcnDateRangeResolver() {}

    private static final Map<String, String> MONTH_MAP = new HashMap<>();

    static {
        for (Month m : Month.values()) {
            String num = String.format("%02d", m.getValue());

            MONTH_MAP.put(m.name().toLowerCase(Locale.ROOT), num);
            MONTH_MAP.put(m.name().substring(0, 3).toLowerCase(Locale.ROOT), num);
            MONTH_MAP.put(String.valueOf(m.getValue()), num);
            MONTH_MAP.put(num, num);
        }

        // French support
        MONTH_MAP.put("janvier", "01");
        MONTH_MAP.put("fevrier", "02");
        MONTH_MAP.put("février", "02");
        MONTH_MAP.put("mars", "03");
        MONTH_MAP.put("avril", "04");
        MONTH_MAP.put("mai", "05");
        MONTH_MAP.put("juin", "06");
        MONTH_MAP.put("juillet", "07");
        MONTH_MAP.put("aout", "08");
        MONTH_MAP.put("août", "08");
        MONTH_MAP.put("septembre", "09");
        MONTH_MAP.put("octobre", "10");
        MONTH_MAP.put("novembre", "11");
        MONTH_MAP.put("decembre", "12");
        MONTH_MAP.put("décembre", "12");
    }

    public static void normalize(Configuration conf) {

        String year = trim(conf.get(ConfigKeys.FILTER_YEAR));
        String month = normalizeMonth(trim(conf.get(ConfigKeys.FILTER_MONTH)));

        String yearFrom = trim(conf.get(ConfigKeys.FILTER_YEAR_FROM));
        String yearTo = trim(conf.get(ConfigKeys.FILTER_YEAR_TO));

        String monthFrom = normalizeMonth(trim(conf.get(ConfigKeys.FILTER_MONTH_FROM)));
        String monthTo = normalizeMonth(trim(conf.get(ConfigKeys.FILTER_MONTH_TO)));

        String dateFrom = trim(conf.get(ConfigKeys.FILTER_DATE_FROM));
        String dateTo = trim(conf.get(ConfigKeys.FILTER_DATE_TO));

        // Normalisation mois
        safeSet(conf, ConfigKeys.FILTER_MONTH, month);
        safeSet(conf, ConfigKeys.FILTER_MONTH_FROM, monthFrom);
        safeSet(conf, ConfigKeys.FILTER_MONTH_TO, monthTo);

        // =========================
        // PRIORITE 1: DATE RANGE
        // =========================
        if (isDate(dateFrom) && isDate(dateTo)) {
            deriveMissingTemporalHints(conf, dateFrom, dateTo);
            log(conf, "EXPLICIT-DATE-RANGE");
            return;
        }

        if (isDate(dateFrom)) {
            dateTo = endOfSameMonth(dateFrom);
            conf.set(ConfigKeys.FILTER_DATE_TO, dateTo);
            deriveMissingTemporalHints(conf, dateFrom, dateTo);
            log(conf, "FROM-ONLY");
            return;
        }

        if (isDate(dateTo)) {
            dateFrom = startOfSameMonth(dateTo);
            conf.set(ConfigKeys.FILTER_DATE_FROM, dateFrom);
            deriveMissingTemporalHints(conf, dateFrom, dateTo);
            log(conf, "TO-ONLY");
            return;
        }

        // =========================
        // PRIORITE 2: YEAR + MONTH
        // =========================
        if (isYear(year) && month != null) {
            conf.set(ConfigKeys.FILTER_DATE_FROM, year + month + "01");
            conf.set(ConfigKeys.FILTER_DATE_TO, year + month + lastDayOfMonth(year, month));
            log(conf, "SINGLE-MONTH");
            return;
        }

        // =========================
        // PRIORITE 3: MONTH RANGE
        // =========================
        if (isYear(year) && monthFrom != null && monthTo != null) {

            String from = minMonth(monthFrom, monthTo);
            String to = maxMonth(monthFrom, monthTo);

            conf.set(ConfigKeys.FILTER_DATE_FROM, year + from + "01");
            conf.set(ConfigKeys.FILTER_DATE_TO, year + to + lastDayOfMonth(year, to));

            log(conf, "MONTH-RANGE");
            return;
        }

        // =========================
        // PRIORITE 4: SINGLE YEAR
        // =========================
        if (isYear(year)) {
            conf.set(ConfigKeys.FILTER_DATE_FROM, year + "0101");
            conf.set(ConfigKeys.FILTER_DATE_TO, year + "1231");
            log(conf, "YEAR");
            return;
        }

        // =========================
        // PRIORITE 5: YEAR RANGE
        // =========================
        if (isYear(yearFrom) && isYear(yearTo)) {

            String from = minYear(yearFrom, yearTo);
            String to = maxYear(yearFrom, yearTo);

            conf.set(ConfigKeys.FILTER_DATE_FROM, from + "0101");
            conf.set(ConfigKeys.FILTER_DATE_TO, to + "1231");

            log(conf, "YEAR-RANGE");
            return;
        }

        log(conf, "NO-NORMALIZATION");
    }

    private static void safeSet(Configuration conf, String key, String value) {
        if (value != null) {
            conf.set(key, value);
        }
    }

    private static void deriveMissingTemporalHints(Configuration conf, String from, String to) {

        if (isSameYear(from, to)) {
            safeSet(conf, ConfigKeys.FILTER_YEAR, from.substring(0, 4));
        }

        if (isSameMonth(from, to)) {
            safeSet(conf, ConfigKeys.FILTER_MONTH, from.substring(4, 6));
        }

        safeSet(conf, ConfigKeys.FILTER_YEAR_FROM, from.substring(0, 4));
        safeSet(conf, ConfigKeys.FILTER_YEAR_TO, to.substring(0, 4));
    }

    private static boolean isSameYear(String a, String b) {
        return a.substring(0, 4).equals(b.substring(0, 4));
    }

    private static boolean isSameMonth(String a, String b) {
        return a.substring(0, 6).equals(b.substring(0, 6));
    }

    private static String normalizeMonth(String raw) {
        if (raw == null) return null;

        String m = MONTH_MAP.get(raw.toLowerCase(Locale.ROOT));

        if (m == null) {
            System.out.println("[DATE-NORMALIZER] Unknown month: " + raw);
        }

        return m;
    }

    private static String lastDayOfMonth(String year, String month) {
        return String.format("%02d",
                YearMonth.of(Integer.parseInt(year), Integer.parseInt(month)).lengthOfMonth());
    }

    private static String startOfSameMonth(String d) {
        return d.substring(0, 6) + "01";
    }

    private static String endOfSameMonth(String d) {
        return d.substring(0, 4) + d.substring(4, 6) +
                lastDayOfMonth(d.substring(0, 4), d.substring(4, 6));
    }

    private static String minMonth(String a, String b) {
        return Integer.parseInt(a) <= Integer.parseInt(b) ? a : b;
    }

    private static String maxMonth(String a, String b) {
        return Integer.parseInt(a) >= Integer.parseInt(b) ? a : b;
    }

    private static String minYear(String a, String b) {
        return Integer.parseInt(a) <= Integer.parseInt(b) ? a : b;
    }

    private static String maxYear(String a, String b) {
        return Integer.parseInt(a) >= Integer.parseInt(b) ? a : b;
    }

    private static boolean isYear(String v) {
        return v != null && v.matches("\\d{4}");
    }

    private static boolean isDate(String v) {
        return v != null && v.matches("\\d{8}");
    }

    private static String trim(String v) {
        return (v == null || v.trim().isEmpty()) ? null : v.trim();
    }

    private static void log(Configuration conf, String mode) {
        System.out.println("[DATE-NORMALIZER] mode=" + mode +
                " from=" + conf.get(ConfigKeys.FILTER_DATE_FROM) +
                " to=" + conf.get(ConfigKeys.FILTER_DATE_TO));
    }
}
