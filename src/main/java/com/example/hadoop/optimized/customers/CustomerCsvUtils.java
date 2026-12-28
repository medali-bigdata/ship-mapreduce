package com.example.hadoop.optimized.customers;

public final class CustomerCsvUtils {
    private static final int CUSTOMER_ID = 0;
    private static final int REGION = 1;
    private static final int COUNTRY = 2;
    private static final int AGE = 3;
    private static final int AGE_GROUP = 4;
    private static final int SALARY = 5;
    private static final int SALARY_BAND = 6;
    private static final int PURCHASE_AMOUNT = 7;
    private static final int SEGMENT = 8;

    private CustomerCsvUtils() {
    }

    public static CustomerRecord parse(String line) {
        if (line == null || line.trim().isEmpty() || line.startsWith("customer_id,")) {
            return null;
        }

        String[] fields = line.split(",", -1);
        if (fields.length <= SEGMENT) {
            return null;
        }

        try {
            String customerId = clean(fields[CUSTOMER_ID]);
            String region = clean(fields[REGION]);
            String country = clean(fields[COUNTRY]);
            int age = Integer.parseInt(clean(fields[AGE]));
            String ageGroup = clean(fields[AGE_GROUP]);
            long salaryCents = Math.round(Double.parseDouble(clean(fields[SALARY])) * 100.0);
            String salaryBand = clean(fields[SALARY_BAND]);
            double purchaseAmount = Double.parseDouble(clean(fields[PURCHASE_AMOUNT]));
            String segment = clean(fields[SEGMENT]);

            if (customerId.isEmpty() || region.isEmpty() || country.isEmpty()
                    || ageGroup.isEmpty() || salaryBand.isEmpty() || segment.isEmpty()) {
                return null;
            }

            return new CustomerRecord(
                    customerId,
                    region,
                    country,
                    age,
                    ageGroup,
                    salaryCents,
                    salaryBand,
                    purchaseAmount,
                    segment);
        } catch (NumberFormatException e) {
            return null;
        }
    }

    public static boolean matchesFilters(CustomerRecord record, org.apache.hadoop.conf.Configuration conf) {
        return matches("region", record.getRegion(), conf)
                && matches("country", record.getCountry(), conf)
                && matches("age_group", record.getAgeGroup(), conf)
                && matches("salary_band", record.getSalaryBand(), conf)
                && matches("segment", record.getSegment(), conf);
    }

    private static boolean matches(String key, String actual, org.apache.hadoop.conf.Configuration conf) {
        String expected = trim(conf.get("optimized.filter." + key));
        return expected == null || expected.equals(actual);
    }

    private static String clean(String value) {
        return value == null ? "" : value.trim();
    }

    private static String trim(String value) {
        if (value == null) {
            return null;
        }
        String trimmed = value.trim();
        return trimmed.isEmpty() ? null : trimmed;
    }
}
