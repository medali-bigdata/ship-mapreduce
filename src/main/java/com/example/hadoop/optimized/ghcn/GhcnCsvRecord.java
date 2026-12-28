package com.example.hadoop.optimized.ghcn;

public class GhcnCsvRecord {

    private final String id;
    private final String dt;
    private final String element;
    private final Integer dataValue;
    private final String mFlag;
    private final String qFlag;
    private final String sFlag;
    private final String obsTime;

    public GhcnCsvRecord(String id, String dt, String element, Integer dataValue,
                         String mFlag, String qFlag, String sFlag, String obsTime) {
        this.id = id;
        this.dt = dt;
        this.element = element;
        this.dataValue = dataValue;
        this.mFlag = mFlag;
        this.qFlag = qFlag;
        this.sFlag = sFlag;
        this.obsTime = obsTime;
    }

    public String getId() {
        return id;
    }

    public String getDt() {
        return dt;
    }

    public String getElement() {
        return element;
    }

    public Integer getDataValue() {
        return dataValue;
    }

    public String getMFlag() {
        return mFlag;
    }

    public String getQFlag() {
        return qFlag;
    }

    public String getSFlag() {
        return sFlag;
    }

    public String getObsTime() {
        return obsTime;
    }

    public String getYear() {
        return dt != null && dt.length() >= 4 ? dt.substring(0, 4) : null;
    }

    public String getMonth() {
        return dt != null && dt.length() >= 6 ? dt.substring(4, 6) : null;
    }
}
