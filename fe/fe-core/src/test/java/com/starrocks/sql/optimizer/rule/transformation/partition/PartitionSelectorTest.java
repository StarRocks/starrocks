// Copyright 2021-present StarRocks, Inc. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package com.starrocks.sql.optimizer.rule.transformation.partition;

import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.TableName;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.SimpleExecutor;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.parser.SqlParser;
import com.starrocks.thrift.TResultBatch;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.StarRocksTestBase;
import com.starrocks.utframe.UtFrameUtils;
import mockit.Invocation;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.atomic.AtomicInteger;

public class PartitionSelectorTest extends StarRocksTestBase {
    private static final String DB_NAME = "retention_validation_87686";
    private static final String INITIAL_CONDITION = "dt != '99999999'";
    private static final String RETENTION_CONDITION = "length(dt) >= 8";

    private static ConnectContext connectContext;

    @BeforeAll
    static void beforeClass() throws Exception {
        UtFrameUtils.createMinStarRocksCluster();
        connectContext = UtFrameUtils.createDefaultCtx();
        starRocksAssert = new StarRocksAssert(connectContext);
        starRocksAssert.withDatabase(DB_NAME).useDatabase(DB_NAME);
    }

    @AfterAll
    static void afterClass() throws Exception {
        starRocksAssert.dropDatabase(DB_NAME);
    }

    private OlapTable createListTable(String tableName) throws Exception {
        starRocksAssert.withTable(
                "CREATE TABLE " + tableName + " ("
                        + "id BIGINT, dt VARCHAR(10), name VARCHAR(100)) "
                        + "DUPLICATE KEY(id) "
                        + "PARTITION BY LIST (dt) ("
                        + "PARTITION p1 VALUES IN ('20240101')) "
                        + "DISTRIBUTED BY HASH(id) BUCKETS 1 "
                        + "PROPERTIES ('replication_num' = '1')");
        return (OlapTable) starRocksAssert.getTable(DB_NAME, tableName);
    }

    private void alterRetentionCondition(String tableName, String condition) throws Exception {
        starRocksAssert.alterTableProperties(
                "ALTER TABLE " + tableName
                        + " SET (\"partition_retention_condition\" = \""
                        + condition + "\")");
    }

    @Test
    void testAlterRetentionConditionDoesNotQueryPartitionsMeta() throws Exception {
        String tableName = "test_alter_retention";
        OlapTable table = createListTable(tableName);

        AtomicInteger queryCount = new AtomicInteger();
        Thread testThread = Thread.currentThread();

        new MockUp<SimpleExecutor>() {
            @Mock
            public List<TResultBatch> executeDQL(Invocation invocation, String sql) {
                String normalizedSql = sql.toLowerCase(Locale.ROOT);
                if (!normalizedSql.contains("partitions_meta")
                        || !normalizedSql.contains(tableName)) {
                    return invocation.proceed();
                }

                if (Thread.currentThread() == testThread) {
                    queryCount.incrementAndGet();
                }

                TResultBatch batch = new TResultBatch();
                batch.setRows(List.of(ByteBuffer.wrap(
                        "{\"data\":[\"p1\"]}".getBytes(StandardCharsets.UTF_8))));
                return List.of(batch);
            }
        };

        // Prove that this predicate exercises the existing runtime fallback.
        Expr predicate = SqlParser.parseSqlToExpr(
                RETENTION_CONDITION,
                connectContext.getSessionVariable().getSqlMode());

        List<Long> selectedPartitions = PartitionSelector.getPartitionIdsByExpr(
                connectContext, new TableName(DB_NAME, tableName),
                table, predicate, false);

        Assertions.assertEquals(List.of(table.getPartition("p1").getId()), selectedPartitions);
        Assertions.assertTrue(queryCount.get() > 0,
                "The predicate must exercise the partitions_meta fallback");

        alterRetentionCondition(tableName, INITIAL_CONDITION);
        queryCount.set(0);

        // ALTER must validate the condition without executing the runtime query.
        alterRetentionCondition(tableName, RETENTION_CONDITION);

        Assertions.assertEquals(0, queryCount.get(),
                "ALTER TABLE must not query partitions_meta during validation");
        Assertions.assertEquals(RETENTION_CONDITION,
                table.getTableProperty().getPartitionRetentionCondition());
    }

    @Test
    void testInvalidRetentionConditionsDoNotModifyProperty() throws Exception {
        String tableName = "test_invalid_retention";
        OlapTable table = createListTable(tableName);

        alterRetentionCondition(tableName, INITIAL_CONDITION);

        for (String condition : List.of(
                "name = 'test'",
                "1 = 1",
                "dt MATCH '20240101'",
                "dt = '20240102' OR (dt MATCH '20240101')",
                "max(dt) > '20240101'",
                "row_number() over (order by dt) > 0",
                "nonexistent_function_87686(dt) > 0")) {
            Assertions.assertThrows(SemanticException.class,
                    () -> alterRetentionCondition(tableName, condition));
            Assertions.assertEquals(INITIAL_CONDITION,
                    table.getTableProperty().getPartitionRetentionCondition());
        }
    }
}
