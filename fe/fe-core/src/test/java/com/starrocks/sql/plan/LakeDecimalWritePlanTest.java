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

package com.starrocks.sql.plan;

import com.starrocks.catalog.HiveTable;
import com.starrocks.common.util.UUIDUtil;
import com.starrocks.connector.hive.HiveStorageFormat;
import com.starrocks.planner.PlanFragment;
import com.starrocks.qe.SessionVariable;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.StatementPlanner;
import com.starrocks.sql.ast.IcebergRewriteStmt;
import com.starrocks.sql.ast.InsertStmt;
import com.starrocks.sql.ast.SetType;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.ast.SystemVariable;
import com.starrocks.sql.ast.expression.StringLiteral;
import com.starrocks.sql.optimizer.dump.QueryDumpInfo;
import com.starrocks.sql.parser.SqlParser;
import com.starrocks.thrift.TDataSink;
import com.starrocks.thrift.TExplainLevel;
import com.starrocks.thrift.TTypeDesc;
import com.starrocks.type.ArrayType;
import com.starrocks.type.PrimitiveType;
import com.starrocks.type.Type;
import com.starrocks.type.TypeFactory;
import com.starrocks.type.TypeSerializer;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

// The sinks of Iceberg and Hive tables check DECIMAL values against the declared types, which the FE sends. The casts to
// these types keep an overflow for them to report.
public class LakeDecimalWritePlanTest extends ConnectorPlanTestBase {
    private static final String TARGET = "iceberg0.unpartitioned_db.t_decimal";
    private static final Type DECIMAL72 = TypeFactory.createDecimalV3Type(PrimitiveType.DECIMAL32, 7, 2);
    private static final Map<String, TTypeDesc> TARGET_TYPES = Map.of("d", TypeSerializer.toThrift(DECIMAL72),
            "a", TypeSerializer.toThrift(new ArrayType(DECIMAL72)));

    @BeforeAll
    public static void beforeClass() throws Exception {
        ConnectorPlanTestBase.beforeClass();
        GlobalStateMgr.getCurrentState().getVariableMgr().setSystemVariable(connectContext.getSessionVariable(),
                new SystemVariable(SetType.SESSION, SessionVariable.ENABLE_WRITE_HIVE_EXTERNAL_TABLE,
                        new StringLiteral("true")), true);
        for (String table : List.of("decimal_source (id INT, n BIGINT, s VARCHAR(40), a ARRAY<BIGINT>)",
                "decimal_target (id INT, d DECIMAL(7, 2))")) {
            starRocksAssert.withTable("CREATE TABLE " + table + " DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 " +
                    "PROPERTIES ('replication_num' = '1')");
        }
    }

    private static StatementBase parse(String sql) {
        return SqlParser.parse(sql, connectContext.getSessionVariable().getSqlMode()).get(0);
    }

    private static ExecPlan plan(String sql) {
        return plan(parse(sql));
    }

    private static ExecPlan plan(StatementBase statement) {
        connectContext.setQueryId(UUIDUtil.genUUID());
        connectContext.setExecutionId(UUIDUtil.toTUniqueId(connectContext.getQueryId()));
        connectContext.setDumpInfo(new QueryDumpInfo(connectContext));
        // Planning an UPDATE or a MERGE replaces the session variable
        SessionVariable sessionVariable = connectContext.getSessionVariable();
        try {
            return StatementPlanner.plan(statement, connectContext);
        } finally {
            connectContext.setSessionVariable(sessionVariable);
        }
    }

    private static TDataSink sink(ExecPlan plan) {
        return plan.getFragments().get(0).toThrift().getOutput_sink();
    }

    private static boolean keepsOverflow(ExecPlan plan) {
        return plan.getFragments().stream().map(PlanFragment::toThrift)
                .anyMatch(fragment -> fragment.toString().contains("cast_keep_decimal_overflow:true"));
    }

    private static void assertChecked(String sql) {
        ExecPlan plan = plan(sql);
        assertTrue(keepsOverflow(plan), sql);
        assertEquals(TARGET_TYPES, sink(plan).getIceberg_table_sink().getDecimal_column_types(), sql);
    }

    @Test
    public void testInsertIntoIceberg() {
        assertChecked("INSERT INTO " + TARGET + " SELECT id, n, NULL FROM decimal_source");
        assertChecked("INSERT INTO " + TARGET + " SELECT id, s, NULL FROM decimal_source");
        assertChecked("INSERT INTO " + TARGET + " SELECT id, NULL, a FROM decimal_source");
        assertChecked("INSERT INTO " + TARGET + " SELECT id, n, NULL FROM decimal_source LIMIT 1");
        // Constants past the range of DECIMAL32 are not folded to NULL
        assertChecked("INSERT INTO " + TARGET + " SELECT 1, 45447405, NULL");
        assertChecked("INSERT INTO " + TARGET + " SELECT 1, '45447405.68', NULL");
        assertChecked("INSERT INTO " + TARGET + " SELECT 1, NULL, [1, 45447405]");
        assertChecked("INSERT INTO " + TARGET + " VALUES (1, 45447404 + 1, NULL)");
        assertChecked("INSERT INTO " + TARGET + " VALUES (1, NULL, [45447404 + 1])");
    }

    @Test
    public void testNoCastBetweenDecimalsOfTheSameStorageType() {
        ExecPlan plan = plan("INSERT INTO " + TARGET + " SELECT id, CAST(id AS DECIMAL32(9, 2)), NULL FROM decimal_source");
        assertFalse(keepsOverflow(plan));
        assertEquals(TARGET_TYPES, sink(plan).getIceberg_table_sink().getDecimal_column_types());
    }

    @Test
    public void testExplicitCastKeepsNoOverflow() {
        assertFalse(keepsOverflow(
                plan("INSERT INTO " + TARGET + " SELECT id, CAST(n AS DECIMAL32(7, 2)), NULL FROM decimal_source")));
    }

    @Test
    public void testUpdateIceberg() {
        assertChecked("UPDATE " + TARGET + " SET d = id * 1000 WHERE id > 1");
        assertChecked("UPDATE " + TARGET + " SET a = [id * 1000] WHERE id > 1");
    }

    @Test
    public void testMergeIntoIceberg() {
        assertChecked("MERGE INTO " + TARGET + " t USING decimal_source s ON t.id = s.id " +
                "WHEN MATCHED THEN UPDATE SET d = s.n");
        assertChecked("MERGE INTO " + TARGET + " t USING decimal_source s ON t.id = s.id " +
                "WHEN NOT MATCHED THEN INSERT (id, d, a) VALUES (s.id, s.n, s.a)");
    }

    // The common type of DECIMAL(7, 2) and DECIMAL(38, 0) is DOUBLE
    @Test
    public void testMergeIntoIcebergKeepsDigits() {
        String merge = "MERGE INTO " + TARGET + " t USING (SELECT id, CAST(n AS DECIMAL(38, 0)) AS d, " +
                "[CAST(n AS DECIMAL(38, 0))] AS a FROM decimal_source) s ON t.id = s.id ";
        for (String clauses : List.of(
                "WHEN MATCHED THEN UPDATE SET d = s.d, a = s.a",
                "WHEN MATCHED AND s.id > 1 THEN UPDATE SET d = s.d WHEN MATCHED THEN DELETE",
                "WHEN MATCHED THEN DELETE WHEN NOT MATCHED THEN INSERT *",
                "WHEN MATCHED THEN DELETE WHEN NOT MATCHED THEN INSERT (id, d, a) VALUES (s.id, s.d, s.a)",
                "WHEN MATCHED THEN DELETE WHEN NOT MATCHED THEN INSERT VALUES (s.id, s.d, s.a)")) {
            assertChecked(merge + clauses);
            String explain = plan(merge + clauses).getExplainString(TExplainLevel.VERBOSE);
            assertFalse(explain.contains("DOUBLE"), explain);
        }
    }

    @Test
    public void testMergeOfLiteralsIntoIceberg() {
        for (String assignments : List.of("d = NULL, a = NULL", "d = 1, a = []", "d = 1.5, a = [1, 2.5, NULL]")) {
            ExecPlan plan = plan("MERGE INTO " + TARGET + " t USING decimal_source s ON t.id = s.id " +
                    "WHEN MATCHED AND s.id > 1 THEN UPDATE SET d = s.n WHEN MATCHED THEN UPDATE SET " + assignments);
            assertEquals(TARGET_TYPES, sink(plan).getIceberg_table_sink().getDecimal_column_types());
        }
    }

    @Test
    public void testNotStrictIsCheckedToo() {
        connectContext.getSessionVariable().setEnableInsertStrict(false);
        try {
            assertChecked("INSERT INTO " + TARGET + " SELECT id, n, NULL FROM decimal_source");
            assertChecked("INSERT INTO " + TARGET + " PROPERTIES ('strict_mode' = 'false') " +
                    "SELECT id, n, NULL FROM decimal_source");
            assertChecked("UPDATE " + TARGET + " SET d = id * 1000 WHERE id > 1");
            assertChecked("MERGE INTO " + TARGET + " t USING decimal_source s ON t.id = s.id " +
                    "WHEN MATCHED THEN UPDATE SET d = s.n");
        } finally {
            connectContext.getSessionVariable().setEnableInsertStrict(true);
        }
    }

    @Test
    public void testExplicitCastInMergeKeepsNoOverflow() {
        ExecPlan plan = plan("MERGE INTO " + TARGET + " t USING decimal_source s ON t.id = s.id " +
                "WHEN MATCHED THEN UPDATE SET d = CAST(s.n AS DECIMAL32(7, 2))");
        assertFalse(keepsOverflow(plan), plan.getExplainString(TExplainLevel.VERBOSE));
    }

    @Test
    public void testRewriteOfIcebergFilesKeepsTheirValues() {
        InsertStmt insert = (InsertStmt) parse("INSERT INTO " + TARGET + " SELECT id, id * 1000, NULL FROM " + TARGET);
        ExecPlan plan = plan(new IcebergRewriteStmt(insert, true, false, false));
        assertFalse(plan.getFragments().get(0).toThrift().toString().contains("cast_keep_decimal_overflow"));
        assertFalse(sink(plan).getIceberg_table_sink().isSetDecimal_column_types());
    }

    @Test
    public void testInsertIntoHive() {
        new MockUp<HiveTable>() {
            @Mock
            public String getTableLocation() {
                return "hdfs://hive0/tpch/partsupp";
            }

            @Mock
            public HiveStorageFormat getStorageFormat() {
                return HiveStorageFormat.PARQUET;
            }
        };
        String sql = "INSERT INTO hive0.tpch.partsupp SELECT id, id, id, n, s FROM decimal_source";
        ExecPlan plan = plan(sql);
        assertTrue(keepsOverflow(plan), sql);
        assertEquals(Map.of("ps_supplycost", TypeSerializer.toThrift(TypeFactory.createUnifiedDecimalType(15, 2))),
                sink(plan).getHive_table_sink().getDecimal_column_types());
    }

    @Test
    public void testInsertIntoOlapTable() {
        assertFalse(keepsOverflow(plan("INSERT INTO decimal_target SELECT id, n FROM decimal_source")));
    }
}
