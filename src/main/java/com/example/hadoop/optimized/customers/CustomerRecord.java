package com.example.hadoop.optimized.customers;

public class CustomerRecord {
    private final String customerId;
    private final String region;
    private final String country;
    private final int age;
    private final String ageGroup;
    private final long salaryCents;
    private final String salaryBand;
    private final double purchaseAmount;
    private final String segment;

    public CustomerRecord(
            String customerId,
            String region,
            String country,
            int age,
            String ageGroup,
            long salaryCents,
            String salaryBand,
            double purchaseAmount,
            String segment) {
        this.customerId = customerId;
        this.region = region;
        this.country = country;
        this.age = age;
        this.ageGroup = ageGroup;
        this.salaryCents = salaryCents;
        this.salaryBand = salaryBand;
        this.purchaseAmount = purchaseAmount;
        this.segment = segment;
    }

    public String getCustomerId() {
        return customerId;
    }

    public String getRegion() {
        return region;
    }

    public String getCountry() {
        return country;
    }

    public int getAge() {
        return age;
    }

    public String getAgeGroup() {
        return ageGroup;
    }

    public long getSalaryCents() {
        return salaryCents;
    }

    public String getSalaryBand() {
        return salaryBand;
    }

    public double getPurchaseAmount() {
        return purchaseAmount;
    }

    public String getSegment() {
        return segment;
    }
}
