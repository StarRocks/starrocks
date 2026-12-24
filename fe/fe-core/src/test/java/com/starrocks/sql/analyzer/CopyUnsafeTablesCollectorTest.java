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

package com.starrocks.sql.analyzer;

import com.google.common.collect.ImmutableList;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.ExternalOlapTable;
import com.starrocks.catalog.HiveTable;
import com.starrocks.catalog.MysqlTable;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.plan.ConnectorPlanTestBase;
import com.starrocks.type.IntegerType;
import com.starrocks.utframe.UtFrameUtils;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Only a table the meta lock can actually protect may decide how long that lock is held. Tables in an external
 * catalog abstain, and are never in the lock set to begin with; so do the internal-database tables whose
 * published object is never written (Table#isMetaLockTarget). Everything else keeps both properties.
 */
public class CopyUnsafeTablesCollectorTest extends ConnectorPlanTestBase {

    @BeforeAll
    public static void createInternalDbExternalEngineTables() throws Exception {
        starRocksAssert.useDatabase("test")
                .withTable("CREATE EXTERNAL TABLE mysql_ext_tbl\n" +
                        "(\n" +
                        "    k1 INT,\n" +
                        "    k2 VARCHAR(64)\n" +
                        ")\n" +
                        "ENGINE=mysql\n" +
                        "PROPERTIES\n" +
                        "(\n" +
                        "    \"host\" = \"127.0.0.1\",\n" +
                        "    \"port\" = \"3306\",\n" +
                        "    \"user\" = \"mysql_user\",\n" +
                        "    \"password\" = \"mysql_passwd\",\n" +
                        "    \"database\" = \"mysql_db_test\",\n" +
                        "    \"table\" = \"mysql_table_test\"\n" +
                        ");")
                .withView("CREATE VIEW lock_scope_view AS SELECT v1, v2 FROM test.t0")
                .withView("CREATE VIEW lock_scope_cte_view AS WITH t1 AS (SELECT v1, v2 FROM test.t0) "
                        + "SELECT v1, v2 FROM t1");
    }

    private static boolean isCopySafe(String sql) throws Exception {
        return AnalyzerUtils.areTablesCopySafe(UtFrameUtils.parseStmtWithNewParser(sql, connectContext));
    }

    /**
     * The lock set as production computes it: PlannerMetaLocker is built in StatementPlanner before
     * Analyzer.analyze, so a view is still a TableRelation there. Analyzing first would turn it into a
     * ViewRelation and hide it from the collector entirely.
     */
    private static Set<Long> lockedTableIds(String sql) throws Exception {
        StatementBase stmt = UtFrameUtils.parseStmtWithNewParserNotIncludeAnalyzer(sql, connectContext);
        Map<Long, Database> dbs = new HashMap<>();
        Map<Long, Set<Long>> tables = new HashMap<>();
        PlannerMetaLocker.collectTablesNeedLock(stmt, connectContext, dbs, tables);
        return tables.values().stream().flatMap(Set::stream).collect(Collectors.toSet());
    }

    private static long tableId(String dbName, String tblName) {
        return GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(dbName, tblName).getId();
    }

    @Test
    public void testExternalCatalogTableAbstains() throws Exception {
        // JDBC and Paimon are not in IMMUTABLE_EXTERNAL_TABLES, so before the fix they voted copy-unsafe and
        // made the planner hold the lockable tables' locks for the whole planning phase.
        Assertions.assertTrue(isCopySafe("select * from jdbc0.partitioned_db0.tbl0"));
        Assertions.assertTrue(isCopySafe("select * from paimon0.pmn_db1.unpartitioned_table"));
        Assertions.assertTrue(isCopySafe("select * from hive0.tpch.lineitem"));
    }

    @Test
    public void testMixedInternalAndExternalCatalogIsCopySafe() throws Exception {
        Assertions.assertTrue(isCopySafe(
                "select * from test.t0 join jdbc0.partitioned_db0.tbl0 on true"));
        Assertions.assertTrue(isCopySafe(
                "select * from test.t0, paimon0.pmn_db1.unpartitioned_table"));
        Assertions.assertTrue(isCopySafe(
                "with cte as (select * from test.t0) " +
                        "select * from cte join jdbc0.partitioned_db0.tbl0 on true"));
    }

    /** An external-catalog table must not add itself to the lock set, alone or mixed with a lockable table. */
    @Test
    public void testExternalCatalogTableIsNotInTheLockSet() throws Exception {
        Assertions.assertEquals(Set.of(), lockedTableIds("select * from jdbc0.partitioned_db0.tbl0"));
        Assertions.assertEquals(Set.of(tableId("test", "t0")),
                lockedTableIds("select * from test.t0 join jdbc0.partitioned_db0.tbl0 on true"));
    }

    /**
     * An internal view is neither native nor an FE transaction participant, but AlterJobMgr.alterView rewrites
     * its definition, schema, comment and security in place under this table's WRITE lock, so it must stay in
     * the lock set. It still abstains from voting, so the lock is released after analysis as before. The tables
     * its body reads are locked with it: planning reads them, before analysis has expanded the view.
     */
    @Test
    public void testInternalViewIsLockableAndAbstains() throws Exception {
        Assertions.assertTrue(
                GlobalStateMgr.getCurrentState().getLocalMetastore().getTable("test", "lock_scope_view")
                        .isMetaLockTarget());
        Assertions.assertEquals(Set.of(tableId("test", "lock_scope_view"), tableId("test", "t0")),
                lockedTableIds("select * from test.lock_scope_view"));
        Assertions.assertEquals(Set.of(tableId("test", "lock_scope_view"), tableId("test", "t0")),
                lockedTableIds("select * from test.lock_scope_view v join test.t0 on v.v1 = test.t0.v1"));
        // Views never reach the collector -- AstTraverser.visitView descends into the expanded query -- so a
        // statement over one stays copy-safe and the lock is released after analysis.
        Assertions.assertTrue(isCopySafe("select * from test.lock_scope_view"));
    }

    /**
     * A name a with clause in scope declares is the CTE, not a table of that name: it stays out of the lock set,
     * in the statement and in a view body. But only where the analyzer reads the CTE -- in its own definition the
     * name is still the table, and leaving that out would leave a table planning reads unlocked.
     */
    @Test
    public void testACteIsNotLockedAsATable() throws Exception {
        Assertions.assertEquals(Set.of(tableId("test", "t0")),
                lockedTableIds("with t1 as (select * from test.t0) select * from t1"));
        Assertions.assertEquals(Set.of(tableId("test", "t0")),
                lockedTableIds("select * from (with t1 as (select * from test.t0) select * from t1) s"));
        Assertions.assertEquals(Set.of(tableId("test", "t1")),
                lockedTableIds("with t1 as (select * from t1) select * from t1"));
        Assertions.assertEquals(Set.of(tableId("test", "t0"), tableId("test", "t1")),
                lockedTableIds("with c as (select * from test.t0) select * from t1"));
        Assertions.assertEquals(Set.of(tableId("test", "lock_scope_cte_view"), tableId("test", "t0")),
                lockedTableIds("select * from test.lock_scope_cte_view"));
        Assertions.assertEquals(Set.of(tableId("test", "tprimary"), tableId("test", "t0")),
                lockedTableIds("with t1 as (select * from test.t0) "
                        + "delete from test.tprimary using t1 where tprimary.pk = t1.v1"));
    }

    /**
     * In WITH x AS (...) (SELECT ...) the with clause belongs to the parenthesized query, a subquery, and the
     * analyzer reads it there. The tables its CTEs read are locked, used or not, and a name the query reads that a
     * CTE defines is that CTE: w is no table, and the t0 CTE leaves the table t0 unlocked.
     */
    @Test
    public void testWithClauseOfAParenthesizedQueryIsLocked() throws Exception {
        Assertions.assertEquals(Set.of(tableId("test", "t1")),
                lockedTableIds("with w as (select v4 from test.t1) (select * from w)"));
        Assertions.assertEquals(Set.of(tableId("test", "t0"), tableId("test", "t1")),
                lockedTableIds("with x as (select v4 from test.t1) (select v1 from test.t0)"));
        Assertions.assertEquals(Set.of(tableId("test", "t1")),
                lockedTableIds("with t0 as (select v4 as v1 from test.t1) (select v1 from t0)"));
        Assertions.assertEquals(Set.of(tableId("test", "t1")),
                lockedTableIds("select * from (with w as (select v4 from test.t1) (select * from w)) s"));
    }

    /**
     * In WITH RECURSIVE a CTE defined by a union is in scope after its anchor, as the analyzer has it: a
     * self-reference in a recursive member is the CTE, not a table of that name, and stays out of the lock set.
     * The anchor is still before the CTE, so a same-named table read there is locked. Without RECURSIVE the CTE
     * is in scope only after its whole definition.
     */
    @Test
    public void testARecursiveCteSelfReferenceIsNotLockedAsATable() throws Exception {
        Assertions.assertEquals(Set.of(tableId("test", "t0")),
                lockedTableIds("with recursive t1 as (select v1 from test.t0 "
                        + "union all select v1 + 1 from t1 where v1 < 3) select * from t1"));
        Assertions.assertEquals(Set.of(tableId("test", "t1")),
                lockedTableIds("with recursive t1 as (select v4 from t1 "
                        + "union all select v4 + 1 from t1 where v4 < 3) select * from t1"));
        Assertions.assertEquals(Set.of(tableId("test", "t0"), tableId("test", "t1")),
                lockedTableIds("with t1 as (select v1 from test.t0 "
                        + "union all select v4 from t1) select * from t1"));
    }

    /**
     * The union that defines a recursive CTE can have a with clause of its own, which the analyzer has in scope for
     * all the operands. An operand's t0 is then the union's t0 CTE, not the table t0, and only the t1 that CTE reads
     * is locked: whether the CTE turns out recursive or not, and with the recursive CTE's own name still in scope for
     * its recursive member and the outer query.
     */
    @Test
    public void testARecursiveCteUnionWithClauseIsInScopeForItsOperands() throws Exception {
        Assertions.assertEquals(Set.of(tableId("test", "t1")),
                lockedTableIds("with recursive r as (with t0 as (select v4 as v1 from test.t1) "
                        + "select v1 from t0 union all select v1 from t0) select * from r"));
        Assertions.assertEquals(Set.of(tableId("test", "t1")),
                lockedTableIds("with recursive r as (with t0 as (select v4 as v1 from test.t1) "
                        + "select v1 from t0 union all select v1 + 1 from r where v1 < 3) select * from r"));
    }

    /**
     * The lock collection also walks analyzed statements, to check the lock covers what analysis brought in. There a
     * reference to a recursive CTE shares the definition's query, so walking into it goes round a cycle. A recursive
     * member with a WITH RECURSIVE of its own has the walk treat such a reference as a recursive CTE definition.
     */
    @Test
    public void testLockCollectionOverAnAnalyzedRecursiveCteEnds() throws Exception {
        String sql = "with recursive r as (select v1 from test.t0 union all "
                + "(with recursive x as (select 1 as m) select r.v1 + x.m from r, x where r.v1 < 3)) select * from r";
        StatementBase parsed = UtFrameUtils.parseStmtWithNewParserNotIncludeAnalyzer(sql, connectContext);
        StatementBase analyzed = UtFrameUtils.parseStmtWithNewParser(sql, connectContext);
        try (PlannerMetaLocker locker = new PlannerMetaLocker(connectContext, parsed)) {
            PlannerMetaLocker all =
                    Assertions.assertDoesNotThrow(() -> locker.forAllTablesOf(connectContext, analyzed));
            Assertions.assertFalse(all.isEmpty(), "t0 has to be in the lock set");
        }
    }

    /**
     * ENGINE=MYSQL and ENGINE=JDBC from a resource live in an internal database, but nothing writes a published
     * one, so they are no lock target: neither in the lock set nor a vote for holding the lock over the whole
     * planning phase -- alone, joined with a native table, or with an external-catalog table.
     */
    @Test
    public void testInternalDbExternalEngineTableIsNotALockTarget() throws Exception {
        for (String tbl : List.of("mysql_ext_tbl", "jdbc_test")) {
            Assertions.assertFalse(
                    GlobalStateMgr.getCurrentState().getLocalMetastore().getTable("test", tbl).isMetaLockTarget(),
                    tbl);
            Assertions.assertTrue(isCopySafe("select * from test." + tbl), tbl);
            Assertions.assertTrue(isCopySafe("select * from test.t0 join test." + tbl + " on true"), tbl);
            Assertions.assertTrue(isCopySafe(
                    "select * from test." + tbl + " join jdbc0.partitioned_db0.tbl0 on true"), tbl);

            Assertions.assertEquals(Set.of(), lockedTableIds("select * from test." + tbl), tbl);
            Assertions.assertEquals(Set.of(tableId("test", "t0")),
                    lockedTableIds("select * from test.t0 join test." + tbl + " on true"), tbl);
        }
        // Written to, too: the statement is judged like INSERT INTO an external catalog.
        Assertions.assertTrue(isCopySafe("insert into test.mysql_ext_tbl select v1, 'a' from test.t0"));
    }

    /**
     * FILES() and BLACKHOLE() build their table per statement; it is never published in a database, so the lock
     * never covered it and it must not keep the other tables of the statement under the lock either.
     */
    @Test
    public void testPerStatementTablesAreNotLockTargets() throws Exception {
        Assertions.assertTrue(isCopySafe("insert into blackhole() select * from test.t0"));
        Assertions.assertTrue(isCopySafe("insert into files(\"path\" = \"hdfs://127.0.0.1:9000/files/\", "
                + "\"format\" = \"parquet\", \"compression\" = \"uncompressed\") select * from test.t0"));
    }

    /**
     * A lock target with no snapshot to plan against keeps the statement copy-unsafe whatever else it reads. No
     * table kind is one any more, so ENGINE=MYSQL is forced back to a lock target to stand for a kind nobody has
     * classified yet -- the rule stays fail-closed.
     */
    @Test
    public void testATableWithNoSnapshotIsStillCopyUnsafe() throws Exception {
        new MockUp<MysqlTable>() {
            @Mock
            public boolean isMetaLockTarget() {
                return true;
            }
        };
        Assertions.assertFalse(isCopySafe("select * from test.mysql_ext_tbl"));
        Assertions.assertFalse(isCopySafe("insert into test.mysql_ext_tbl select v1, 'a' from test.t0"));
        Assertions.assertFalse(isCopySafe(
                "select * from test.mysql_ext_tbl join jdbc0.partitioned_db0.tbl0 on true"));
    }

    @Test
    public void testNativeTableIsUnchanged() throws Exception {
        Assertions.assertTrue(isCopySafe("select * from test.t0"));
        Assertions.assertTrue(isCopySafe("select * from test.t0 join test.t1 on test.t0.v1 = test.t1.v4"));

        Assertions.assertEquals(Set.of(tableId("test", "t0"), tableId("test", "t1")),
                lockedTableIds("select * from test.t0 join test.t1 on test.t0.v1 = test.t1.v4"));
    }

    /**
     * A resource-mapping table reports a resource_mapping_inside_catalog_* name, yet lives in an internal
     * database. The default isMetaLockTarget() would lock it (it uses !isExternalCatalog, not
     * isInternalCatalog); HiveTable answers false itself, because a published HiveTable is never written in
     * place -- a schema refresh swaps in new collections -- so the reference a query resolved is a snapshot.
     */
    @Test
    public void testResourceMappingTableIsNotALockTarget() {
        HiveTable table = HiveTable.builder()
                .setId(1L)
                .setTableName("tbl1")
                .setFullSchema(ImmutableList.of(new Column("k", IntegerType.INT, true)))
                .setResourceName("my_hive_resource")
                .build();
        Assertions.assertTrue(
                com.starrocks.server.CatalogMgr.ResourceMappingCatalog.isResourceMappingCatalog(
                        table.getCatalogName()));
        Assertions.assertFalse(com.starrocks.server.CatalogMgr.isInternalCatalog(table.getCatalogName()));
        Assertions.assertFalse(com.starrocks.server.CatalogMgr.isExternalCatalog(table.getCatalogName()));
        Assertions.assertFalse(table.isMetaLockTarget());
    }

    /**
     * ENGINE=OLAP pointing at a remote cluster lives in an internal database, but its published object is never
     * written: an INSERT syncs and plans on a private copy, taken before the lock.
     */
    @Test
    public void testExternalOlapTableIsNotALockTarget() {
        Assertions.assertFalse(new ExternalOlapTable().isMetaLockTarget());
    }
<<<<<<< HEAD
=======

    /**
     * Runs {@code body} with {@code test.t0} carrying one more related MV than
     * {@code skip_whole_phase_lock_mv_limit} allows, which is what puts a native table over that limit in
     * production. Synthetic MvIds rather than real MVs on purpose: the predicate only reads the set's size,
     * and real MVs would drag MV rewrite into a test about how long a lock is held.
     */
    private static void withT0OverTheMvLimit(Executable body) throws Throwable {
        int limit = Config.skip_whole_phase_lock_mv_limit;
        long dbId = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test").getId();
        Table t0 = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable("test", "t0");
        List<MvId> added = Lists.newArrayList();
        for (int i = 0; i <= limit; i++) {
            MvId mvId = new MvId(dbId, 10086L + i);
            t0.addRelatedMaterializedView(mvId);
            added.add(mvId);
        }
        try {
            Assertions.assertTrue(t0.getRelatedMaterializedViews().size() > limit,
                    "the fixture did not put t0 over the limit, the assertions below prove nothing");
            body.execute();
        } finally {
            added.forEach(t0::removeRelatedMaterializedView);
        }
    }

    /**
     * A native table over skip_whole_phase_lock_mv_limit keeps holding the lock for the whole planning phase
     * when nothing else in the statement makes that expensive. The limit trades snapshot cost against
     * lock-held time, and for a purely local statement both sides are CPU, so the trade stands.
     */
    @Test
    public void testNativeTableOverTheMvLimitStillHoldsTheLockForALocalStatement() throws Throwable {
        withT0OverTheMvLimit(() -> {
            Assertions.assertFalse(isCopySafe("select * from test.t0"));
            Assertions.assertFalse(isCopySafe("select * from test.t0 join test.t1 on test.t0.v1 = test.t1.v4"));
        });
    }

    /**
     * ... but not when the statement also reads through a connector. Then the lock would be held across
     * partition listing, statistics and file listing on a system the FE does not control, while protecting
     * nothing on that side -- an external table is never in the lock set. The snapshot is the cheaper half of
     * that trade, so the limit does not get to decide.
     *
     * <p>Asserted in both orders because the verdict for the native table depends on a table the collector may
     * not have reached yet.
     */
    @Test
    public void testNativeTableOverTheMvLimitYieldsToAConnectorTable() throws Throwable {
        withT0OverTheMvLimit(() -> {
            Assertions.assertTrue(isCopySafe(
                    "select * from test.t0 join hive0.tpch.lineitem on test.t0.v1 = l_orderkey"));
            Assertions.assertTrue(isCopySafe(
                    "select * from hive0.tpch.lineitem join test.t0 on test.t0.v1 = l_orderkey"));
            Assertions.assertTrue(isCopySafe(
                    "select * from test.t1 join test.t0 on test.t1.v4 = test.t0.v1 "
                            + "join jdbc0.partitioned_db0.tbl0 on true"));
        });
    }

    /**
     * A connector table rescues the MV limit, never a table the lock does have to protect for the whole phase.
     * No table kind is such a table any more, so one is made up: ENGINE=MYSQL forced back to a lock target
     * stands for a kind nobody has classified yet. It has no snapshot to plan against, so the statement stays
     * copy-unsafe whatever else it reads -- the rule stays fail-closed.
     */
    @Test
    public void testAConnectorTableDoesNotRescueATableWithNoSnapshot() throws Throwable {
        new MockUp<MysqlTable>() {
            @Mock
            public boolean isMetaLockTarget() {
                return true;
            }
        };
        Assertions.assertFalse(isCopySafe("select * from test.mysql_ext_tbl"));
        Assertions.assertFalse(isCopySafe("insert into test.mysql_ext_tbl select v1, 'a' from test.t0"));
        withT0OverTheMvLimit(() -> Assertions.assertFalse(isCopySafe(
                "select * from test.t0 join test.mysql_ext_tbl on test.t0.v1 = mysql_ext_tbl.k1 "
                        + "join hive0.tpch.lineitem on true")));
    }

    /**
     * The connector table is found wherever it sits in the statement, not just in a top-level join. Each shape
     * reaches visitTable by a different route through AstTraverser, and the MV-limit verdict is only taken
     * after the walk, so a shape that hides the connector table from the walk would silently keep the lock.
     */
    @Test
    public void testAConnectorTableIsFoundInEveryStatementShape() throws Throwable {
        withT0OverTheMvLimit(() -> {
            Assertions.assertTrue(isCopySafe(
                    "select * from test.t0 where v1 in (select l_orderkey from hive0.tpch.lineitem)"),
                    "IN subquery");
            Assertions.assertTrue(isCopySafe(
                    "select * from test.t0 where v1 > (select max(l_orderkey) from hive0.tpch.lineitem)"),
                    "scalar subquery");
            Assertions.assertTrue(isCopySafe(
                    "with c as (select l_orderkey from hive0.tpch.lineitem) "
                            + "select * from test.t0 join c on test.t0.v1 = c.l_orderkey"),
                    "CTE");
            Assertions.assertTrue(isCopySafe(
                    "select v1 from test.t0 union all select l_orderkey from hive0.tpch.lineitem"),
                    "union all");
            Assertions.assertTrue(isCopySafe(
                    "select * from test.t0 join (select l_orderkey from hive0.tpch.lineitem) d "
                            + "on test.t0.v1 = d.l_orderkey"),
                    "derived table");
            Assertions.assertTrue(isCopySafe(
                    "select * from test.lock_scope_view v join hive0.tpch.lineitem on v.v1 = l_orderkey"),
                    "view over the over-the-limit table");
            Assertions.assertTrue(isCopySafe(
                    "select * from test.t0 join jdbc0.partitioned_db0.tbl0 on true "
                            + "join paimon0.pmn_db1.unpartitioned_table on true"),
                    "several catalogs at once");
        });
    }

    /**
     * A purely local INSERT keeps holding the lock for the whole planning phase. The target is snapshot-able
     * like any other native table, so what decides here is the same trade the MV limit makes: for a statement
     * whose planning is local, both sides of the scale are CPU and the lock stays.
     */
    @Test
    public void testAPurelyLocalInsertStillHoldsTheLock() throws Throwable {
        Assertions.assertFalse(isCopySafe("insert into test.t0 select v4, v5, v6 from test.t1"));
        Assertions.assertFalse(isCopySafe("insert into test.t0 values (1, 2, 3)"));
    }

    /**
     * ... but not when the SELECT reads through a connector. Then the whole optimization -- external
     * statistics, partition lists, file lists -- runs with the lock held while protecting nothing on that
     * side, which is the shape {@code INSERT INTO internal SELECT FROM external} takes.
     *
     * <p>This used to be unreachable for a different reason than the MV limit: TableCollector puts the INSERT
     * target into the copy-unsafe set unconditionally (it was added there to collect tables for the privilege
     * check), so no INSERT had ever been copy-safe and StatementPlanner.isLockFreeInsertStmt had always
     * answered false.
     */
    @Test
    public void testAnInsertReadingThroughAConnectorDoesNotHoldTheLock() throws Throwable {
        Assertions.assertTrue(isCopySafe(
                "insert into test.t0 select l_orderkey, l_partkey, l_suppkey from hive0.tpch.lineitem"));
        // The target being over the MV limit does not bring the lock back: same trade, same answer.
        withT0OverTheMvLimit(() -> Assertions.assertTrue(isCopySafe(
                "insert into test.t0 select l_orderkey, l_partkey, l_suppkey from hive0.tpch.lineitem")));
    }

    /**
     * UPDATE / DELETE / MERGE INTO are judged exactly like an INSERT: the write target goes through the same
     * verdict as any other table, and the trade only tips when the statement reads through a connector.
     *
     * <p>MERGE INTO targets an Iceberg table, so its target abstains outright (the lock never covered it)
     * and what has to be snapshot-able is the internal source it reads.
     */
    @Test
    public void testADmlReadingThroughAConnectorDoesNotHoldTheLock() throws Throwable {
        Assertions.assertFalse(isCopySafe("delete from test.tprimary where pk in (select v4 from test.t1)"),
                "a purely local DELETE");
        Assertions.assertFalse(isCopySafe("update test.tprimary set v2 = 1 where pk in (select v4 from test.t1)"),
                "a purely local UPDATE");

        Assertions.assertTrue(isCopySafe(
                "delete from test.tprimary where pk in (select l_orderkey from hive0.tpch.lineitem)"),
                "a DELETE whose predicate reads a connector");
        Assertions.assertTrue(isCopySafe(
                "update test.tprimary set v2 = 1 where pk in (select l_orderkey from hive0.tpch.lineitem)"),
                "an UPDATE whose predicate reads a connector");
        Assertions.assertTrue(isCopySafe(
                "merge into iceberg0.unpartitioned_db.t0_v2 as t using test.tprimary as s on t.id = s.pk "
                        + "when matched then update set data = s.v1"),
                "a MERGE INTO an external target from an internal source");

        // A table over the MV limit on the read side does not bring the lock back either: same trade, same
        // answer as for a SELECT.
        withT0OverTheMvLimit(() -> Assertions.assertTrue(isCopySafe(
                "delete from test.tprimary where pk in (select v1 from test.t0 "
                        + "union select l_orderkey from hive0.tpch.lineitem)")));
    }

    /**
     * Everything a DML reads has to be in the lock set, not just its target. {@code PlannerMetaLocker} is
     * built before {@code Analyzer.analyze}, so at that point a DML has no query statement and the inherited
     * traversal reaches nothing: the other tables are still in the raw USING / FROM clause and in the where
     * predicate's subqueries. That matters twice over now -- planning snapshots every OlapTable of the
     * analyzed statement while this lock is held, so a table missing here would be copied without one.
     */
    @Test
    public void testADmlLocksTheTablesItReadsAndNotJustItsTarget() throws Exception {
        long tprimary = tableId("test", "tprimary");
        long t0 = tableId("test", "t0");
        long t1 = tableId("test", "t1");

        Assertions.assertEquals(Set.of(tprimary, t0),
                lockedTableIds("delete from test.tprimary where pk in (select v1 from test.t0)"),
                "the DELETE's subquery table is not locked");
        Assertions.assertEquals(Set.of(tprimary, t0),
                lockedTableIds("update test.tprimary set v2 = 1 where pk in (select v1 from test.t0)"),
                "the UPDATE's subquery table is not locked");
        Assertions.assertEquals(Set.of(tprimary, t0, t1),
                lockedTableIds("delete from test.tprimary using test.t0 join test.t1 on t0.v1 = t1.v4 "
                        + "where test.tprimary.pk = test.t0.v1"),
                "the DELETE's USING tables are not locked");

        // An external catalog stays out of it, the way it does for every other statement.
        Assertions.assertEquals(Set.of(tprimary),
                lockedTableIds("delete from test.tprimary where pk in "
                        + "(select l_orderkey from hive0.tpch.lineitem)"));
    }

    /**
     * A target with no snapshot to plan against stays copy-unsafe whatever the SELECT reads -- the gate the
     * target passes through is the same one {@link #testAConnectorTableDoesNotRescueATableWithNoSnapshot}
     * asserts for a table on the read side. ENGINE=MYSQL is no such target any more, so it is forced back to a
     * lock target to stand for a kind nobody has classified yet.
     */
    @Test
    public void testAnInsertTargetWithNoSnapshotIsStillCopyUnsafe() throws Throwable {
        String sql = "insert into test.mysql_ext_tbl select l_orderkey, l_comment from hive0.tpch.lineitem";
        Assertions.assertTrue(isCopySafe(sql));
        new MockUp<MysqlTable>() {
            @Mock
            public boolean isMetaLockTarget() {
                return true;
            }
        };
        Assertions.assertFalse(isCopySafe(sql));
    }

    /** The verdict enable_lock_free_insert_planning takes for an INSERT that does no MV rewrite. */
    private static boolean isSnapshotable(String sql) throws Exception {
        return AnalyzerUtils.areLockTargetsSnapshotable(UtFrameUtils.parseStmtWithNewParser(sql, connectContext));
    }

    /**
     * The verdict enable_lock_free_insert_planning asks for waives the two trades: a purely local INSERT is
     * copy-safe, its target included, and so is one that reads or writes a table over the MV limit. A query keeps
     * the limit, and so does an INSERT without the waiver: that is the rule the flag leaves alone when it is off.
     */
    @Test
    public void testSnapshotEveryTableWaivesTheTradesForAnInsert() throws Throwable {
        String local = "insert into test.t0 select v4, v5, v6 from test.t1";
        Assertions.assertFalse(isCopySafe(local));
        Assertions.assertTrue(isSnapshotable(local));
        Assertions.assertTrue(isSnapshotable("insert into test.t0 select * from test.t0"),
                "an INSERT reading its own target");
        withT0OverTheMvLimit(() -> {
            Assertions.assertTrue(isSnapshotable("insert into test.t1 select * from test.t0"),
                    "a source over the MV limit");
            Assertions.assertTrue(isSnapshotable(local), "a target over the MV limit");
            Assertions.assertFalse(isCopySafe("insert into test.t1 select * from test.t0"));
            Assertions.assertFalse(isCopySafe("select * from test.t0"), "a query keeps the MV limit");
        });
    }

    /**
     * ... but not the gate: a table the lock covers with no snapshot to plan against keeps the lock for the whole
     * phase, as the target and as a source. ENGINE=MYSQL is forced back to a lock target to stand for such a kind.
     */
    @Test
    public void testSnapshotEveryTableKeepsTheGateForAnInsert() throws Throwable {
        new MockUp<MysqlTable>() {
            @Mock
            public boolean isMetaLockTarget() {
                return true;
            }
        };
        Assertions.assertFalse(isSnapshotable("insert into test.mysql_ext_tbl select v1, 'a' from test.t0"),
                "a target with no snapshot");
        Assertions.assertFalse(isSnapshotable("insert into test.t0 select k1, k1, k1 from test.mysql_ext_tbl"),
                "a source with no snapshot");
    }

    /**
     * TableType.STARROCKS (enterprise-only) only ever exists inside a `starrocks` external catalog, so it
     * abstains. Asserting on the predicate rather than on a query because StarRocksConnector.bindConfig calls
     * feClient.getCapabilities(), so creating such a catalog in a UT would try to reach a remote FE.
     *
     * <p>That is also why there is no end-to-end "statistics are not fetched under the lock" test for this
     * connector, the one the lock report asked for: besides bindConfig, building the fragment calls
     * {@code StarRocksFeClient.fromCatalog(...).prepareScan(...)}, so a UT cannot plan such a statement at
     * all -- it needs a live remote FE, i.e. an integration test. The property itself does not depend on the
     * connector: the verdict below is what releases the lock, and every {@code compute*ScanNode} runs after
     * that release. {@code FlussScanTest#testFlussMetadataIsNotFetchedUnderTheLock} pins the same shape end
     * to end for a connector a UT can create.
     */
    @Test
    public void testStarRocksExternalTableAbstains() {
        StarRocksExternalTable table = new StarRocksExternalTable(1L, "sr0", "db1", "tbl1",
                ImmutableList.of(new Column("k", IntegerType.INT, true)), 7L, 10086L,
                ImmutableList.of(), 0L, null);
        Assertions.assertFalse(table.isMetaLockTarget());
    }

    // dict_mapping names its dictionary table in a string literal; the analyzer reads its partitions under the lock,
    // so the lock set must hold it, whether qualified or resolved against the current database.
    @Test
    public void testDictMappingTableIsLocked() throws Exception {
        starRocksAssert.useDatabase("test").withTable("CREATE TABLE lock_dict_tbl (\n" +
                "   k VARCHAR(32) NOT NULL,\n" +
                "   v BIGINT NOT NULL AUTO_INCREMENT\n" +
                ") PRIMARY KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1\n" +
                "PROPERTIES ('replication_num' = '1')");
        long dictId = tableId("test", "lock_dict_tbl");
        long t0 = tableId("test", "t0");
        Assertions.assertEquals(Set.of(t0, dictId),
                lockedTableIds("select dict_mapping('test.lock_dict_tbl', cast(v1 as varchar)) from test.t0"));
        Assertions.assertEquals(Set.of(t0, dictId),
                lockedTableIds("select dict_mapping('lock_dict_tbl', cast(v1 as varchar)) from test.t0"));

        // A dictionary in another database is locked, but does not count as a database the statement reads, which
        // classifies it into a resource group.
        starRocksAssert.withDatabase("lock_dict_db").useDatabase("lock_dict_db").withTable(
                "CREATE TABLE lock_dict_tbl2 (\n" +
                "   k VARCHAR(32) NOT NULL,\n" +
                "   v BIGINT NOT NULL AUTO_INCREMENT\n" +
                ") PRIMARY KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1\n" +
                "PROPERTIES ('replication_num' = '1')");
        starRocksAssert.useDatabase("test");
        String sql = "select dict_mapping('lock_dict_db.lock_dict_tbl2', cast(v1 as varchar)) from test.t0";
        Assertions.assertEquals(Set.of(t0, tableId("lock_dict_db", "lock_dict_tbl2")), lockedTableIds(sql));
        new PlannerMetaLocker(connectContext, UtFrameUtils.parseStmtWithNewParserNotIncludeAnalyzer(sql, connectContext));
        Assertions.assertEquals(Set.of(GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test").getId()),
                connectContext.getCurrentSqlDbIds());
    }
>>>>>>> d976a1bf558... [BugFix][RB-225] Correctness fixes: renamed Iceberg columns in ORC files without field ids, unlocked failover partition drop and dict_mapping table, partition expression exactness, CREATE TABLE LIKE in connectors (#74988)
}
