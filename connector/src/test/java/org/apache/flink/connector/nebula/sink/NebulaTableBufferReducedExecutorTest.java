/*
 * Copyright (c) 2026 vesoft inc. All rights reserved.
 *
 * This source code is licensed under Apache 2.0 License.
 */

package org.apache.flink.connector.nebula.sink;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import org.apache.flink.connector.nebula.connection.GraphProvider;
import org.apache.flink.table.connector.RuntimeConverter.Context;
import org.apache.flink.table.connector.sink.DynamicTableSink.DataStructureConverter;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.types.Row;
import org.junit.Assert;
import org.junit.Test;

public class NebulaTableBufferReducedExecutorTest {
    private static final List<String> FIELDS = Arrays.asList("id", "name", "age");

    @Test
    public void testSparseUpsertMergesNonNullFieldsWithinEachBatch() {
        RecordingExecutor inserts = new RecordingExecutor();
        NebulaTableBufferReducedExecutor executor = createExecutor(inserts, FIELDS);

        executor.addToBatch(GenericRowData.of(1, "Jack", null));
        executor.addToBatch(GenericRowData.of(1, null, 30));
        executor.addToBatch(GenericRowData.of(1, "Jackson", null));
        executor.addToBatch(GenericRowData.of(2, "Bob", null));
        executor.executeBatch(null);

        Assert.assertEquals(2, inserts.rows.size());
        Assert.assertTrue(inserts.rows.contains(toRow(GenericRowData.of(1, "Jackson", 30))));
        Assert.assertTrue(inserts.rows.contains(toRow(GenericRowData.of(2, "Bob", null))));

        inserts.rows.clear();
        executor.addToBatch(GenericRowData.of(1, null, 31));
        executor.executeBatch(null);

        Assert.assertEquals(Collections.singletonList(toRow(GenericRowData.of(1, null, 31))),
                            inserts.rows);
    }

    @Test
    public void testDefaultSinkKeepsTheLastWholeRow() {
        RecordingExecutor inserts = new RecordingExecutor();
        NebulaTableBufferReducedExecutor executor = createExecutor(inserts,
                                                                  Collections.emptyList());

        executor.addToBatch(GenericRowData.of(1, "Jack", null));
        executor.addToBatch(GenericRowData.of(1, null, 30));
        executor.executeBatch(null);

        Assert.assertEquals(Collections.singletonList(toRow(GenericRowData.of(1, null, 30))),
                            inserts.rows);
    }

    private static NebulaTableBufferReducedExecutor createExecutor(RecordingExecutor inserts,
                                                                  List<String> fields) {
        DataStructureConverter converter = new DataStructureConverter() {
            @Override
            public void open(Context context) {
            }

            @Override
            public Object toExternal(Object data) {
                return toRow((GenericRowData) data);
            }
        };
        return new NebulaTableBufferReducedExecutor(converter, row -> Row.of(row.getField("id")),
                                                    inserts, new RecordingExecutor(), fields);
    }

    private static Row toRow(GenericRowData data) {
        Row row = Row.withNames();
        for (int i = 0; i < FIELDS.size(); i++) {
            row.setField(FIELDS.get(i), data.getField(i));
        }
        return row;
    }

    private static class RecordingExecutor implements NebulaBatchExecutor<Row> {
        private final List<Row> rows = new ArrayList<>();

        @Override
        public void addToBatch(Row row) {
            rows.add(row);
        }

        @Override
        public String executeBatch(GraphProvider ignored) {
            return null;
        }
    }
}
