package com.example.hadoop.optimized.pruning;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

public class PartitionMetadata {

    private final Map<String, String> values = new HashMap<>();

    public PartitionMetadata() {
    }

    public void put(String key, String value) {
        if (key == null) {
            return;
        }
        values.put(key, value);
    }

    public String get(String key) {
        return values.get(key);
    }

    public String getOrDefault(String key, String defaultValue) {
        return values.getOrDefault(key, defaultValue);
    }

    public boolean containsKey(String key) {
        return values.containsKey(key);
    }

    public Map<String, String> asMap() {
        return Collections.unmodifiableMap(values);
    }

    @Override
    public String toString() {
        return values.toString();
    }
}
