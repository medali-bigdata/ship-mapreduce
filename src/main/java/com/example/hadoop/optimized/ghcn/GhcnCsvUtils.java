package com.example.hadoop.optimized.ghcn;

public final class GhcnCsvUtils {

    private GhcnCsvUtils() {
    }

    public static GhcnCsvRecord parseLine(String line) {

        if (line == null || line.trim().isEmpty()) {
            return null;
        }

        String[] p = line.split(",", -1);
        if (p.length < 8) {
            return null;
        }

        Integer value;
        try {
            value = Integer.parseInt(p[3].trim());
        } catch (Exception e) {
            return null;
        }

        return new GhcnCsvRecord(
                trimToNull(p[0]),
                trimToNull(p[1]),
                trimToNull(p[2]),
                value,
                trimToNull(p[4]),
                trimToNull(p[5]),
                trimToNull(p[6]),
                trimToNull(p[7])
        );
    }

    public static boolean isEmpty(String s) {
        return s == null || s.trim().isEmpty();
    }

    public static boolean hasEmptyQFlag(GhcnCsvRecord r) {
        return r != null && isEmpty(r.getQFlag());
    }

    public static boolean matchesYearMonth(GhcnCsvRecord r, String year, String month) {
        if (r == null) {
            return false;
        }

        boolean okYear = year == null || year.equals(r.getYear());
        boolean okMonth = month == null || month.equals(r.getMonth());

        return okYear && okMonth;
    }

    public static boolean matchesDateRange(GhcnCsvRecord r, String from, String to) {
        if (r == null || r.getDt() == null) {
            return false;
        }

        String dt = r.getDt();

        if (from != null && dt.compareTo(from) < 0) {
            return false;
        }

        if (to != null && dt.compareTo(to) > 0) {
            return false;
        }

        return true;
    }

    public static boolean matchesElement(GhcnCsvRecord r, String element) {
        return r != null && (element == null || element.equals(r.getElement()));
    }

    private static String trimToNull(String s) {
        if (s == null) {
            return null;
        }

        String t = s.trim();
        return t.isEmpty() ? null : t;
    }
}
