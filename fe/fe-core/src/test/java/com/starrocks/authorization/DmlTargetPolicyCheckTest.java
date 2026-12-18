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

package com.starrocks.authorization;

import com.starrocks.catalog.TableName;
import com.starrocks.common.ErrorCode;
import com.starrocks.common.ErrorReportException;
import com.starrocks.qe.ConnectContext;
import com.starrocks.sql.analyzer.Analyzer;
import com.starrocks.sql.analyzer.Authorizer;
import com.starrocks.sql.ast.AstTraverser;
import com.starrocks.sql.ast.DeleteStmt;
import com.starrocks.sql.ast.MergeIntoStmt;
import com.starrocks.sql.ast.MergeWhenMatchedUpdateClause;
import com.starrocks.sql.ast.MergeWhenNotMatchedInsertClause;
import com.starrocks.sql.ast.ParseNode;
import com.starrocks.sql.ast.Relation;
import com.starrocks.sql.ast.SelectRelation;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.ast.SubqueryRelation;
import com.starrocks.sql.ast.TableRelation;
import com.starrocks.sql.ast.UpdateStmt;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.parser.SqlParser;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.UtFrameUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentMatcher;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * The policies of an INSERT, UPDATE, DELETE or MERGE INTO target, as Trino applies them: a mask refuses all four, a
 * row filter refuses UPDATE and MERGE INTO, a DELETE under a row filter removes only the rows its user may see, and
 * an INSERT under one writes only such rows (refused when it could change rows already in the table).
 * The relations these statements read from are marked for the policy rewrite before analysis, as a query's are.
 */
public class DmlTargetPolicyCheckTest {
    private static ConnectContext connectContext;

    @BeforeAll
    public static void beforeClass() throws Exception {
        UtFrameUtils.createMinStarRocksCluster();
        connectContext = UtFrameUtils.createDefaultCtx();
        new StarRocksAssert(connectContext).withDatabase("db_dml").useDatabase("db_dml")
                .withTable("CREATE TABLE customers (id BIGINT, phone VARCHAR(64)) PRIMARY KEY(id) " +
                        "DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ('replication_num' = '1')")
                .withTable("CREATE TABLE customers_dup (id BIGINT, phone VARCHAR(64)) DUPLICATE KEY(id) " +
                        "DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ('replication_num' = '1')")
                .withTable("CREATE TABLE customers_auto (id BIGINT AUTO_INCREMENT, phone VARCHAR(64)) " +
                        "DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ('replication_num' = '1')")
                .withTable("CREATE TABLE other (id BIGINT, v VARCHAR(64)) PRIMARY KEY(id) " +
                        "DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ('replication_num' = '1')");
    }

    private static Expr expr(String sql) {
        return SqlParser.parseSqlToExpr(sql, connectContext.getSessionVariable().getSqlMode());
    }

    private static StatementBase parse(String sql) {
        return SqlParser.parse(sql, connectContext.getSessionVariable()).get(0);
    }

    /** Every TableRelation reachable from the nodes, CTE references included. */
    private static List<TableRelation> tables(List<? extends ParseNode> nodes) {
        List<TableRelation> found = new ArrayList<>();
        AstTraverser<Void, Void> collector = new AstTraverser<>() {
            @Override
            public Void visitTable(TableRelation relation, Void context) {
                found.add(relation);
                return null;
            }
        };
        nodes.stream().filter(n -> n != null).forEach(collector::visit);
        return found;
    }

    private interface Body {
        void run(StatementBase stmt);
    }

    /** Whether the lookups of a test ran under it reached the audited lookups, and how often. */
    private static final int[] AUDITED_LOOKUPS = new int[1];

    /**
     * Runs body with a row filter or masks on db_dml.customers*, through the audited lookups and the unaudited
     * ones alike; returns what it threw, or null.
     */
    private static Throwable withPolicy(String sql, Expr rowFilter, Map<String, Expr> masks, Body body) {
        ArgumentMatcher<TableName> customers = t -> t != null && t.getTbl().startsWith("customers");
        AUDITED_LOOKUPS[0] = 0;
        try (MockedStatic<Authorizer> authorizer = Mockito.mockStatic(Authorizer.class, Mockito.CALLS_REAL_METHODS)) {
            authorizer.when(() -> Authorizer.getRowAccessPolicy(Mockito.any(), Mockito.argThat(customers)))
                    .thenAnswer(invocation -> {
                        AUDITED_LOOKUPS[0]++;
                        return rowFilter;
                    });
            authorizer.when(() -> Authorizer.getRowAccessPolicyWithoutAudit(Mockito.any(), Mockito.argThat(customers)))
                    .thenReturn(rowFilter);
            authorizer.when(() -> Authorizer.getColumnMaskingPolicy(Mockito.any(), Mockito.argThat(customers),
                    Mockito.any())).thenAnswer(invocation -> {
                        AUDITED_LOOKUPS[0]++;
                        return masks;
                    });
            authorizer.when(() -> Authorizer.getColumnMaskingPolicyWithoutAudit(Mockito.any(),
                    Mockito.argThat(customers), Mockito.any())).thenReturn(masks);
            StatementBase stmt = parse(sql);
            try {
                body.run(stmt);
                return null;
            } catch (Throwable t) {
                return t;
            }
        }
    }

    /** Marks, analyzes and authorizes `sql`, as a statement from a client goes; marked=false as one the FE runs. */
    private static Throwable run(String sql, Expr rowFilter, Map<String, Expr> masks, boolean marked,
                                 List<StatementBase> analyzed) {
        return withPolicy(sql, rowFilter, masks, stmt -> {
            if (marked) {
                SecurityPolicyRewriteRule.markRelationsForRewrite(stmt);
            }
            analyzed.add(stmt);
            Analyzer.analyze(stmt, connectContext);
            Authorizer.check(stmt, connectContext);
        });
    }

    private static Throwable client(String sql, Expr rowFilter, Map<String, Expr> masks) {
        return run(sql, rowFilter, masks, true, new ArrayList<>());
    }

    private static boolean refused(Throwable t, String policy) {
        return t instanceof ErrorReportException e && e.getErrorCode() == ErrorCode.ERR_ACCESS_DENIED_DML_UNDER_POLICY
                && e.getMessage().contains(policy);
    }

    @Test
    public void aMaskOnTheTargetRefusesUpdateAndDelete() {
        Map<String, Expr> masks = Map.of("phone", expr("NULL"));
        Throwable update = client("UPDATE db_dml.customers SET phone = 'y' WHERE phone = '010'", null, masks);
        Throwable delete = client("DELETE FROM db_dml.customers WHERE phone = '010'", null, masks);

        Assertions.assertTrue(refused(update, "column masking"), String.valueOf(update));
        Assertions.assertTrue(refused(delete, "column masking"), String.valueOf(delete));
    }

    @Test
    public void aRowFilterOnTheTargetRefusesUpdate() {
        Throwable update = client("UPDATE db_dml.customers SET phone = 'x' WHERE id = 2", expr("id = 1"), Map.of());

        Assertions.assertTrue(refused(update, "row access"), String.valueOf(update));
    }

    @Test
    public void aDeleteUnderARowFilterDeletesOnlyVisibleRows() {
        List<StatementBase> analyzed = new ArrayList<>();
        Throwable delete = run("DELETE FROM db_dml.customers WHERE id = 2", expr("id = 1"), Map.of(), true, analyzed);

        Assertions.assertNull(delete);
        // The target the DELETE reads is the policy's view of customers, not the table.
        SelectRelation select = (SelectRelation) ((DeleteStmt) analyzed.get(0)).getQueryStatement().getQueryRelation();
        Assertions.assertInstanceOf(SubqueryRelation.class, select.getRelation(), select.getRelation().toString());
    }

    @Test
    public void aDeleteThatHandsItsConditionsToTheStorageIsRefusedUnderARowFilter() {
        // A duplicate key table deletes by condition, without reading rows the filter could narrow.
        Throwable delete = client("DELETE FROM db_dml.customers_dup WHERE id = 2", expr("id = 1"), Map.of());

        Assertions.assertTrue(refused(delete, "row access"), String.valueOf(delete));
    }

    @Test
    public void aPolicyOnTheMergeTargetRefusesMergeInto() {
        // MERGE INTO needs an Iceberg target to analyze; the check only needs the mark and the target's name.
        String merge = "MERGE INTO db_dml.customers t USING (SELECT 2 AS id) s ON t.id = s.id WHEN MATCHED THEN DELETE";
        Body markAndCheck = stmt -> {
            SecurityPolicyRewriteRule.markRelationsForRewrite(stmt);
            DmlTargetPolicyCheck.check(stmt, connectContext);
        };
        Throwable filtered = withPolicy(merge, expr("id = 1"), Map.of(), markAndCheck);
        Throwable masked = withPolicy(merge, null, Map.of("phone", expr("NULL")), markAndCheck);

        Assertions.assertTrue(refused(filtered, "row access"), String.valueOf(filtered));
        Assertions.assertTrue(refused(masked, "column masking"), String.valueOf(masked));
        Assertions.assertTrue(filtered.getMessage().contains("MERGE INTO"), filtered.getMessage());
    }

    @Test
    public void writesWithoutAPolicyOnTheTargetStayAllowed() {
        Map<String, Expr> masks = Map.of("phone", expr("NULL"));
        Throwable none = client("UPDATE db_dml.customers SET phone = 'x' WHERE id = 2", null, Map.of());
        Throwable other = client("DELETE FROM db_dml.other WHERE id = 2", expr("id = 1"), masks);
        // Reading a table under a policy is not refused: its relations are rewritten, as in a query.
        Throwable fromPolicyTable = client("UPDATE db_dml.other SET v = c.phone FROM db_dml.customers c " +
                "WHERE other.id = c.id", expr("id = 1"), masks);

        Assertions.assertNull(none);
        Assertions.assertNull(other);
        Assertions.assertNull(fromPolicyTable);
    }

    @Test
    public void statementsTheFeRunsOnItsOwnAreNotChecked() {
        List<StatementBase> analyzed = new ArrayList<>();
        Throwable update = run("UPDATE db_dml.customers SET phone = 'x' WHERE id = 2", expr("id = 1"),
                Map.of("phone", expr("NULL")), false, new ArrayList<>());
        Throwable delete = run("DELETE FROM db_dml.customers WHERE id = 2", expr("id = 1"), Map.of(), false, analyzed);

        Assertions.assertNull(update);
        Assertions.assertNull(delete);
        Assertions.assertFalse(SecurityPolicyRewriteRule.isTargetUnderPolicy(analyzed.get(0)));
        SelectRelation select = (SelectRelation) ((DeleteStmt) analyzed.get(0)).getQueryStatement().getQueryRelation();
        Assertions.assertInstanceOf(TableRelation.class, select.getRelation());
    }

    @Test
    public void aMaskOnTheTargetRefusesInsert() {
        Throwable insert = client("INSERT INTO db_dml.customers_dup VALUES (5, '010')", null,
                Map.of("phone", expr("NULL")));

        Assertions.assertTrue(refused(insert, "column masking"), String.valueOf(insert));
        Assertions.assertTrue(insert.getMessage().contains("INSERT"), insert.getMessage());
    }

    @Test
    public void anInsertUnderARowFilterThatOnlyAddsRowsIsChecked() {
        // Allowed here; InsertPlanner checks the rows it writes (InsertUnderRowFilterPlanTest).
        Throwable insert = client("INSERT INTO db_dml.customers_dup VALUES (1, '010')", expr("id = 1"), Map.of());

        Assertions.assertNull(insert);
    }

    @Test
    public void anInsertThatCanChangeRowsAlreadyThereIsRefusedUnderARowFilter() {
        // A primary key table replaces the row with the same key, which may be one the user may not see.
        Throwable upsert = client("INSERT INTO db_dml.customers VALUES (2, '010')", expr("id = 1"), Map.of());
        Throwable overwrite = client("INSERT OVERWRITE db_dml.customers_dup VALUES (1, '010')", expr("id = 1"),
                Map.of());

        Assertions.assertTrue(refused(upsert, "row access"), String.valueOf(upsert));
        Assertions.assertTrue(refused(overwrite, "row access"), String.valueOf(overwrite));
        Assertions.assertTrue(overwrite.getMessage().contains("INSERT OVERWRITE"), overwrite.getMessage());
    }

    @Test
    public void insertsTheFeRunsOnItsOwnAreNotChecked() {
        Throwable insert = run("INSERT INTO db_dml.customers VALUES (2, '010')", expr("id = 1"),
                Map.of("phone", expr("NULL")), false, new ArrayList<>());

        Assertions.assertNull(insert);
    }

    @Test
    public void updateAndDeleteSourcesAreMarkedBeforeAnalysis() {
        UpdateStmt update = (UpdateStmt) parse("WITH w AS (SELECT id FROM db_dml.customers) UPDATE db_dml.other " +
                "SET v = (SELECT max(phone) FROM db_dml.customers) FROM db_dml.customers c " +
                "WHERE other.id = c.id AND other.id IN (SELECT id FROM w)");
        DeleteStmt delete = (DeleteStmt) parse("DELETE FROM db_dml.other USING db_dml.customers c " +
                "WHERE other.id = c.id AND other.id IN (SELECT id FROM db_dml.customers)");

        SecurityPolicyRewriteRule.markRelationsForRewrite(update);
        SecurityPolicyRewriteRule.markRelationsForRewrite(delete);

        List<ParseNode> updateParts = new ArrayList<>(update.getCommonTableExpressions());
        updateParts.addAll(update.getFromRelations());
        updateParts.add(update.getWherePredicate());
        update.getAssignments().forEach(a -> updateParts.add(a.getExpr()));
        List<ParseNode> deleteParts = new ArrayList<>(delete.getUsingRelations());
        deleteParts.add(delete.getWherePredicate());
        List<TableRelation> updateTables = tables(updateParts);
        List<TableRelation> deleteTables = tables(deleteParts);

        // the CTE body, the FROM relation, the CTE reference in WHERE, the subquery in SET
        Assertions.assertEquals(4, updateTables.size(), updateTables.toString());
        Assertions.assertEquals(2, deleteTables.size(), deleteTables.toString());
        Assertions.assertTrue(updateTables.stream().allMatch(Relation::isNeedRewrittenByPolicy));
        Assertions.assertTrue(deleteTables.stream().allMatch(Relation::isNeedRewrittenByPolicy));
        Assertions.assertTrue(SecurityPolicyRewriteRule.isTargetUnderPolicy(update));
        Assertions.assertTrue(SecurityPolicyRewriteRule.isTargetUnderPolicy(delete));
    }

    @Test
    public void mergeSourcesAndConditionsAreMarkedBeforeAnalysis() {
        MergeIntoStmt merge = (MergeIntoStmt) parse("MERGE INTO db_dml.other t " +
                "USING (SELECT id, phone FROM db_dml.customers) s " +
                "ON t.id = s.id AND s.id IN (SELECT id FROM db_dml.customers) " +
                "WHEN MATCHED AND s.phone IN (SELECT phone FROM db_dml.customers) THEN " +
                "UPDATE SET v = (SELECT max(phone) FROM db_dml.customers) " +
                "WHEN NOT MATCHED THEN INSERT (id, v) VALUES (s.id, (SELECT min(phone) FROM db_dml.customers))");

        SecurityPolicyRewriteRule.markRelationsForRewrite(merge);

        List<ParseNode> parts = new ArrayList<>(List.of(merge.getSourceRelation(), merge.getMergeCondition()));
        merge.getWhenClauses().forEach(c -> {
            parts.add(c.getOptionalCondition());
            if (c instanceof MergeWhenMatchedUpdateClause u) {
                u.getAssignments().forEach(a -> parts.add(a.getExpr()));
            } else if (c instanceof MergeWhenNotMatchedInsertClause i) {
                parts.addAll(i.getValues());
            }
        });
        List<TableRelation> tables = tables(parts);

        // source, ON, WHEN condition, UPDATE SET value, INSERT value
        Assertions.assertEquals(5, tables.size(), tables.toString());
        Assertions.assertTrue(tables.stream().allMatch(Relation::isNeedRewrittenByPolicy));
        Assertions.assertTrue(SecurityPolicyRewriteRule.isTargetUnderPolicy(merge));
    }

    @Test
    public void anInsertUnderARowFilterThatCannotBeCheckedOnTheRowsIsRefused() {
        // The INSERT's own rows cannot answer a policy that reads other tables, nor one that reads an AUTO_INCREMENT
        // column, which the table fills in after the check: refused with the reason, not failing in the planner.
        Throwable subquery = client("INSERT INTO db_dml.customers_dup VALUES (1, '010')",
                expr("id IN (SELECT id FROM db_dml.other)"), Map.of());
        Throwable exists = client("INSERT INTO db_dml.customers_dup VALUES (1, '010')",
                expr("EXISTS (SELECT 1 FROM db_dml.other o WHERE o.id = id)"), Map.of());
        Throwable autoIncrement = client("INSERT INTO db_dml.customers_auto (phone) VALUES ('010')",
                expr("id IS NOT NULL"), Map.of());

        for (Throwable t : List.of(subquery, exists)) {
            Assertions.assertTrue(t instanceof ErrorReportException e
                    && e.getErrorCode() == ErrorCode.ERR_ACCESS_DENIED_INSERT_UNDER_UNCHECKABLE_POLICY
                    && e.getMessage().contains("it reads other tables"), String.valueOf(t));
        }
        Assertions.assertTrue(autoIncrement instanceof ErrorReportException e
                && e.getErrorCode() == ErrorCode.ERR_ACCESS_DENIED_INSERT_UNDER_UNCHECKABLE_POLICY
                && e.getMessage().contains("AUTO_INCREMENT column id"), String.valueOf(autoIncrement));
    }

    @Test
    public void theCheckLooksThePoliciesUpWithoutAudit() {
        // Ranger audits a policy hit: only the lookup that applies the policy may count, so a statement the check
        // lets through is audited once, by the analyzer or the planner, and one it refuses not twice.
        Throwable insert = client("INSERT INTO db_dml.customers_dup VALUES (1, '010')", expr("id = 1"), Map.of());
        int insertLookups = AUDITED_LOOKUPS[0];
        Throwable delete = client("DELETE FROM db_dml.customers WHERE id = 2", expr("id = 1"), Map.of());
        int deleteLookups = AUDITED_LOOKUPS[0];
        Throwable update = client("UPDATE db_dml.customers SET phone = 'x' WHERE id = 2", expr("id = 1"), Map.of());
        int updateLookups = AUDITED_LOOKUPS[0];

        Assertions.assertNull(insert);
        Assertions.assertNull(delete);
        Assertions.assertTrue(refused(update, "row access"), String.valueOf(update));
        // INSERT: applied by InsertPlanner, not run here. DELETE: the analyzer's rewrite of the target, for the row
        // filter and the masks. UPDATE: refused, its target never read.
        Assertions.assertEquals(0, insertLookups);
        Assertions.assertEquals(2, deleteLookups);
        Assertions.assertEquals(0, updateLookups);
    }
}
