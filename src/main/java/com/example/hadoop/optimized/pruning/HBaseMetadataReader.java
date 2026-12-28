package com.example.hadoop.optimized.pruning;

import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.CellUtil;
import org.apache.hadoop.hbase.client.Get;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.Table;
import org.apache.hadoop.hbase.util.Bytes;

import java.io.IOException;
import java.util.List;

public class HBaseMetadataReader {

    private static final byte[] CF_METADATA = Bytes.toBytes("metadata");
    private static final byte[] CF_PARTITION_INFO = Bytes.toBytes("partition_info");

    public PartitionMetadata readByRowKey(Table table, String rowKey) throws IOException {
        if (table == null || rowKey == null || rowKey.trim().isEmpty()) {
            return null;
        }

        Get get = new Get(Bytes.toBytes(rowKey));
        Result result = table.get(get);

        if (result == null || result.isEmpty()) {
            return null;
        }

        PartitionMetadata metadata = new PartitionMetadata();

        // Lecture générique de toutes les cellules
        putAllFromFamily(result, metadata, CF_METADATA);
        putAllFromFamily(result, metadata, CF_PARTITION_INFO);

        // Compatibilité : si date_min/date_max absents, les dériver
        if (!metadata.containsKey("date_min") && metadata.containsKey("partition_values")) {
            metadata.put("date_min", metadata.get("partition_values"));
        }

        if (!metadata.containsKey("date_max") && metadata.containsKey("limit")) {
            metadata.put("date_max", metadata.get("limit"));
        }

        // Compatibilité : si year/month absents, les dériver de date_min
        if (!metadata.containsKey("year")) {
            String dateMin = metadata.get("date_min");
            if (dateMin != null && dateMin.length() >= 4) {
                metadata.put("year", dateMin.substring(0, 4));
            }
        }

        if (!metadata.containsKey("month")) {
            String dateMin = metadata.get("date_min");
            if (dateMin != null && dateMin.length() >= 6) {
                metadata.put("month", dateMin.substring(4, 6));
            }
        }

        return metadata;
    }

    private void putAllFromFamily(Result result, PartitionMetadata metadata, byte[] family) {
        List<Cell> cells = result.getColumnCells(family, Bytes.toBytes("dummy_never_exists"));
        // La ligne au-dessus ne suffit pas pour toute la famille, donc on parcourt toutes les cellules :
        for (Cell cell : result.rawCells()) {
            if (!Bytes.equals(CellUtil.cloneFamily(cell), family)) {
                continue;
            }

            String qualifier = Bytes.toString(CellUtil.cloneQualifier(cell));
            String value = Bytes.toString(CellUtil.cloneValue(cell));

            if (qualifier != null && value != null) {
                metadata.put(qualifier, value);
            }
        }
    }
}
