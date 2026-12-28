package com.example.hadoop.optimized.taxi;

import java.util.ArrayList;
import java.util.List;

public final class TaxiCsvUtils {

    private TaxiCsvUtils() {
        // Utility class
    }

    public static TaxiTripRecord parseLine(String line) {
        if (line == null || line.trim().isEmpty() || line.startsWith("VendorID,")) {
            return null;
        }

        List<String> c = splitCsv(line);
        if (c.size() < 17) {
            return null;
        }

        String vendorId = value(c, 0);
        String pickupDateTime = value(c, 1);
        String pickupDate = pickupDate(pickupDateTime);
        if (pickupDate == null) {
            return null;
        }

        return new TaxiTripRecord(
                vendorId,
                pickupDate,
                pickupDate.substring(0, 4),
                pickupDate.substring(5, 7),
                value(c, 7),
                parseDouble(value(c, 4)),
                parseDouble(value(c, 10)),
                parseDouble(value(c, 13))
        );
    }

    public static boolean matchesYearMonth(TaxiTripRecord r, String year, String month) {
        if (r == null) {
            return false;
        }
        if (hasText(year) && !year.equals(r.getPickupYear())) {
            return false;
        }
        return !hasText(month) || month.equals(r.getPickupMonth());
    }

    public static boolean matchesVendor(TaxiTripRecord r, String vendor) {
        return !hasText(vendor) || (r != null && vendor.equals(r.getVendorId()));
    }

    private static String pickupDate(String dateTime) {
        if (!hasText(dateTime) || dateTime.length() < 10) {
            return null;
        }
        String date = dateTime.substring(0, 10);
        return date.charAt(4) == '-' && date.charAt(7) == '-' ? date : null;
    }

    private static List<String> splitCsv(String line) {
        List<String> out = new ArrayList<>();
        StringBuilder current = new StringBuilder();
        boolean quoted = false;

        for (int i = 0; i < line.length(); i++) {
            char ch = line.charAt(i);
            if (ch == '"') {
                quoted = !quoted;
            } else if (ch == ',' && !quoted) {
                out.add(current.toString());
                current.setLength(0);
            } else {
                current.append(ch);
            }
        }
        out.add(current.toString());
        return out;
    }

    private static String value(List<String> columns, int index) {
        if (index >= columns.size()) {
            return null;
        }
        String value = columns.get(index);
        return hasText(value) ? value.trim() : null;
    }

    private static Double parseDouble(String value) {
        if (!hasText(value)) {
            return null;
        }
        try {
            return Double.parseDouble(value);
        } catch (NumberFormatException e) {
            return null;
        }
    }

    private static boolean hasText(String value) {
        return value != null && !value.trim().isEmpty();
    }
}
