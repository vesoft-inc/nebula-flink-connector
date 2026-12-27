/*
 * Copyright (c) 2025 vesoft inc. All rights reserved.
 *
 * This source code is licensed under Apache 2.0 License.
 */

package org.apache.flink.connector.nebula.sink;

import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.connector.nebula.connection.GraphProvider;
import org.apache.flink.table.connector.sink.DynamicTableSink.DataStructureConverter;
import org.apache.flink.table.data.RowData;
import org.apache.flink.types.Row;

public class NebulaTableBufferReducedExecutor implements NebulaBatchExecutor<RowData> {
    private final DataStructureConverter dataStructureConverter;
    private final Function<Row, Row> keyExtractor;
    private final NebulaBatchExecutor<Row> insertExecutor;
    private final NebulaBatchExecutor<Row> deleteExecutor;
    private final List<String> mergeFields;
    private final Map<Row, Tuple2<Boolean, Row>> reduceBuffer = new HashMap<>();

    public NebulaTableBufferReducedExecutor(DataStructureConverter dataStructureConverter,
                                            Function<Row, Row> keyExtractor,
                                            NebulaBatchExecutor<Row> insertExecutor,
                                            NebulaBatchExecutor<Row> deleteExecutor) {
        this(dataStructureConverter, keyExtractor, insertExecutor, deleteExecutor,
             Collections.emptyList());
    }

    NebulaTableBufferReducedExecutor(DataStructureConverter dataStructureConverter,
                                     Function<Row, Row> keyExtractor,
                                     NebulaBatchExecutor<Row> insertExecutor,
                                     NebulaBatchExecutor<Row> deleteExecutor,
                                     List<String> mergeFields) {
        this.dataStructureConverter = dataStructureConverter;
        this.keyExtractor = keyExtractor;
        this.insertExecutor = insertExecutor;
        this.deleteExecutor = deleteExecutor;
        this.mergeFields = mergeFields;
    }

    @Override
    public void addToBatch(RowData record) {
        boolean isUpsert;
        switch (record.getRowKind()) {
            case INSERT:
            case UPDATE_AFTER:
                isUpsert = true;
                break;
            case UPDATE_BEFORE:
            case DELETE:
                isUpsert = false;
                break;
            default:
                return;
        }
        Row row = (Row) dataStructureConverter.toExternal(record);
        Row key = keyExtractor.apply(row);
        if (isUpsert && !mergeFields.isEmpty()) {
            Tuple2<Boolean, Row> previous = reduceBuffer.get(key);
            if (previous != null && previous.f0) {
                Row merged = Row.withNames();
                for (String field : mergeFields) {
                    Object value = row.getField(field);
                    merged.setField(field, value == null ? previous.f1.getField(field) : value);
                }
                row = merged;
            }
        }
        reduceBuffer.put(key, Tuple2.of(isUpsert, row));
    }

    @Override
    public String executeBatch(GraphProvider provider) {
        for (Tuple2<Boolean, Row> value : reduceBuffer.values()) {
            boolean isUpsert = value.f0;
            Row row = value.f1;
            if (isUpsert) {
                insertExecutor.addToBatch(row);
            } else {
                deleteExecutor.addToBatch(row);
            }
        }
        String insertErrorStatement = insertExecutor.executeBatch(provider);
        String deleteErrorStatement = deleteExecutor.executeBatch(provider);
        reduceBuffer.clear();
        String errorStatements = Stream.of(insertErrorStatement, deleteErrorStatement)
                .filter(Objects::nonNull).collect(Collectors.joining("; "));
        return errorStatements.isEmpty() ? null : errorStatements;
    }
}
