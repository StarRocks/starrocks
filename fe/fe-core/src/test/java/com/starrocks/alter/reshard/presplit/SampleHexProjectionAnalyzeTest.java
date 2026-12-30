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

package com.starrocks.alter.reshard.presplit;

import com.starrocks.catalog.Column;
import com.starrocks.qe.ConnectContext;
import com.starrocks.sql.ast.QueryStatement;
import com.starrocks.sql.ast.SelectRelation;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.FunctionCallExpr;
import com.starrocks.type.TypeFactory;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.UtFrameUtils;
import com.starrocks.warehouse.cngroup.ComputeResource;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.List;

/**
 * Analyzes the sampling SELECT the executor emits for string-family keys against a real table, so each generated
 * {@code hex(CAST(... AS VARCHAR))} is proven to resolve to the {@code hex} overload over VARCHAR, never the one that
 * hexes an integer.
 */
class SampleHexProjectionAnalyzeTest {

    private static final String DB_NAME = "sample_hex_db";
    private static ConnectContext connectContext;

    @BeforeAll
    static void beforeAll() throws Exception {
        UtFrameUtils.createMinStarRocksCluster();
        connectContext = UtFrameUtils.createDefaultCtx();
        new StarRocksAssert(connectContext).withDatabase(DB_NAME).useDatabase(DB_NAME)
                .withTable("CREATE TABLE t (n BIGINT, vc VARCHAR(32), c CHAR(8), vb VARBINARY(16)) "
                        + "DUPLICATE KEY(n) DISTRIBUTED BY HASH(n) BUCKETS 1 PROPERTIES('replication_num' = '1')");
    }

    @Test
    void everyStringKeyProjectionResolvesToHexOverVarchar() throws Exception {
        List<String> projections = List.of(
                // A BIGINT source feeding a VARBINARY key, as FILES may infer a digit-only field.
                "`n`",
                "`vc`",
                "`c`",
                "`vb`",
                // A computed string key under its target cast.
                "CAST(concat(`vc`, 'x') AS varchar(40))",
                // An online-rewrite origin cast to the new key type, with its alias.
                "CAST(`n` AS varchar(32)) AS `k`",
                // An alias-free expression, as a sync materialized view's key projection is.
                "upper(`vc`)");
        List<Column> sortKey = List.of(
                new Column("k0", TypeFactory.createVarbinary(16)),
                new Column("k1", TypeFactory.createVarcharType(32)),
                new Column("k2", TypeFactory.createCharType(8)),
                new Column("k3", TypeFactory.createVarbinary(16)),
                new Column("k4", TypeFactory.createVarcharType(40)),
                new Column("k5", TypeFactory.createVarcharType(32)),
                new Column("k6", TypeFactory.createVarcharType(32)));
        StringBuilder capturedSql = new StringBuilder();
        InternalPartitionSampleSubqueryExecutor executor = new InternalPartitionSampleSubqueryExecutor(
                (sql, computeResource, ignoredTimeout) -> {
                    capturedSql.append(sql);
                    return List.of();
                });

        executor.execute(new SampleRequest(
                new InternalPartitionScanContext(DB_NAME, "t", "t", projections, List.of(), 0L,
                        Mockito.mock(ComputeResource.class), /*sortKeyProjectionIsVerbatim=*/ true),
                sortKey, /*sampleByteLimit=*/ Long.MAX_VALUE, /*seed=*/ 0L));

        QueryStatement statement = (QueryStatement) UtFrameUtils.parseStmtWithNewParser(
                capturedSql.toString(), connectContext);
        List<Expr> outputs = ((SelectRelation) statement.getQueryRelation()).getOutputExpression();
        Assertions.assertEquals(projections.size(), outputs.size(), capturedSql.toString());
        for (int i = 0; i < outputs.size(); i++) {
            String message = projections.get(i) + " in " + capturedSql;
            FunctionCallExpr hex = Assertions.assertInstanceOf(FunctionCallExpr.class, outputs.get(i), message);
            Assertions.assertEquals("hex", hex.getFunctionName(), message);
            Assertions.assertTrue(hex.getFn().getArgs()[0].isVarchar(), message);
            Assertions.assertTrue(hex.getFn().getReturnType().isVarchar(), message);
        }
    }
}
