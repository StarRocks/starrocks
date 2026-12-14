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

import com.starrocks.authorization.SecurityPolicyRewriteRule;
import com.starrocks.catalog.TableName;
import com.starrocks.common.util.UUIDUtil;
import com.starrocks.connector.ConnectorMetadata;
import com.starrocks.connector.MockedMetadataMgr;
import com.starrocks.connector.iceberg.MockIcebergMetadata;
import com.starrocks.planner.IcebergMetadataDeleteNode;
import com.starrocks.sql.StatementPlanner;
import com.starrocks.sql.analyzer.Authorizer;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.optimizer.dump.QueryDumpInfo;
import com.starrocks.sql.parser.SqlParser;
import com.starrocks.thrift.TExplainLevel;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.Map;

/**
 * A DELETE under a row access policy removes only the rows its user may see (DmlTargetPolicyCheck). Iceberg can
 * delete whole files from the DELETE's predicate alone, which would drop the policy's filter: such a DELETE must be
 * planned as a scan of the rows it removes.
 */
public class IcebergDeleteUnderRowFilterPlanTest extends PlanTestBase {
    private static final String DELETE = "DELETE FROM iceberg0.unpartitioned_db.t0_v2 WHERE id > 0";

    @BeforeAll
    public static void beforeClass() throws Exception {
        PlanTestBase.beforeClass();
        ConnectorPlanTestBase.mockCatalog(connectContext, MockIcebergMetadata.MOCKED_ICEBERG_CATALOG_NAME);
        // Every file matches the predicate, as `id > 0` on a table of positive ids does.
        MockedMetadataMgr metadataMgr = (MockedMetadataMgr) connectContext.getGlobalStateMgr().getMetadataMgr();
        ConnectorMetadata metadata = Mockito.spy(metadataMgr
                .getOptionalMetadata(MockIcebergMetadata.MOCKED_ICEBERG_CATALOG_NAME).orElseThrow());
        Mockito.doReturn(true).when(metadata).canDeleteUsingMetadata(Mockito.any(), Mockito.any());
        metadataMgr.registerMockedMetadata(MockIcebergMetadata.MOCKED_ICEBERG_CATALOG_NAME, metadata);
    }

    private static ExecPlan plan(Expr rowFilter) throws Exception {
        connectContext.setQueryId(UUIDUtil.genUUID());
        connectContext.setExecutionId(UUIDUtil.toTUniqueId(connectContext.getQueryId()));
        connectContext.setDumpInfo(new QueryDumpInfo(connectContext));
        try (MockedStatic<Authorizer> authorizer = Mockito.mockStatic(Authorizer.class, Mockito.CALLS_REAL_METHODS)) {
            authorizer.when(() -> Authorizer.getRowAccessPolicy(Mockito.any(),
                    Mockito.argThat((TableName t) -> t != null && "t0_v2".equals(t.getTbl())))).thenReturn(rowFilter);
            authorizer.when(() -> Authorizer.getColumnMaskingPolicy(Mockito.any(), Mockito.any(), Mockito.any()))
                    .thenReturn(Map.of());
            StatementBase statement = SqlParser.parse(DELETE, connectContext.getSessionVariable()).get(0);
            SecurityPolicyRewriteRule.markRelationsForRewrite(statement);
            return StatementPlanner.plan(statement, connectContext);
        }
    }

    private static boolean isMetadataDelete(ExecPlan plan) {
        return plan.getFragments().get(0).getPlanRoot() instanceof IcebergMetadataDeleteNode;
    }

    @Test
    public void withoutAPolicyWholeFilesAreDeletedFromThePredicate() throws Exception {
        Assertions.assertTrue(isMetadataDelete(plan(null)));
    }

    @Test
    public void underARowFilterTheRowsAreScannedThroughThePolicy() throws Exception {
        ExecPlan plan = plan(SqlParser.parseSqlToExpr("id = 1", connectContext.getSessionVariable().getSqlMode()));

        Assertions.assertFalse(isMetadataDelete(plan));
        String explain = plan.getExplainString(TExplainLevel.NORMAL);
        Assertions.assertTrue(explain.contains("id = 1"), explain);
    }
}
