package com.example.hadoop.optimized.taxi;

public class TaxiTripRecord {

    private final String vendorId;
    private final String pickupDate;
    private final String pickupYear;
    private final String pickupMonth;
    private final String pickupZone;
    private final Double tripDistance;
    private final Double fareAmount;
    private final Double tipAmount;

    public TaxiTripRecord(
            String vendorId,
            String pickupDate,
            String pickupYear,
            String pickupMonth,
            String pickupZone,
            Double tripDistance,
            Double fareAmount,
            Double tipAmount) {
        this.vendorId = vendorId;
        this.pickupDate = pickupDate;
        this.pickupYear = pickupYear;
        this.pickupMonth = pickupMonth;
        this.pickupZone = pickupZone;
        this.tripDistance = tripDistance;
        this.fareAmount = fareAmount;
        this.tipAmount = tipAmount;
    }

    public String getVendorId() {
        return vendorId;
    }

    public String getPickupDate() {
        return pickupDate;
    }

    public String getPickupYear() {
        return pickupYear;
    }

    public String getPickupMonth() {
        return pickupMonth;
    }

    public String getPickupZone() {
        return pickupZone;
    }

    public Double getTripDistance() {
        return tripDistance;
    }

    public Double getFareAmount() {
        return fareAmount;
    }

    public Double getTipAmount() {
        return tipAmount;
    }
}
