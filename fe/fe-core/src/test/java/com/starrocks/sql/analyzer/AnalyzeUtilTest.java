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

import com.google.common.base.Strings;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.TableName;
import com.starrocks.common.Pair;
import com.starrocks.qe.ConnectContext;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.StatementPlanner;
import com.starrocks.sql.ast.AddPartitionClause;
import com.starrocks.sql.ast.CTERelation;
import com.starrocks.sql.ast.CreateViewStmt;
import com.starrocks.sql.ast.InsertStmt;
import com.starrocks.sql.ast.ListPartitionDesc;
import com.starrocks.sql.ast.MultiItemListPartitionDesc;
import com.starrocks.sql.ast.PartitionDesc;
import com.starrocks.sql.ast.QueryStatement;
import com.starrocks.sql.ast.SelectRelation;
import com.starrocks.sql.ast.SetOperationRelation;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.parser.SqlParser;
import com.starrocks.utframe.UtFrameUtils;
import org.apache.hadoop.util.Sets;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;

import static com.starrocks.sql.analyzer.AnalyzeTestUtil.DB_NAME;
import static com.starrocks.sql.analyzer.AnalyzeTestUtil.analyzeSuccess;
import static com.starrocks.sql.analyzer.AnalyzeTestUtil.starRocksAssert;

public class AnalyzeUtilTest {
    @BeforeAll
    public static void beforeClass() throws Exception {
        AnalyzeTestUtil.init();
    }

    @Test
    public void testSubQuery() throws Exception {
        String sql;
        sql = "select count(*) from (select v1 from t0 group by v1) tx";
        List<StatementBase> statementBase =
                SqlParser.parse(sql, AnalyzeTestUtil.getConnectContext().getSessionVariable().getSqlMode());
        Map<String, Database> stringDatabaseMap =
                AnalyzerUtils.collectAllDatabase(AnalyzeTestUtil.getConnectContext(), statementBase.get(0));
        Assertions.assertEquals(1, stringDatabaseMap.size());
        sql = "select count(*) from (select * from tarray, unnest(v3))";
        statementBase = SqlParser.parse(sql, AnalyzeTestUtil.getConnectContext().getSessionVariable().getSqlMode());
        stringDatabaseMap = AnalyzerUtils.collectAllDatabase(AnalyzeTestUtil.getConnectContext(), statementBase.get(0));
        Assertions.assertEquals(1, stringDatabaseMap.size());
        sql = "with mview as (select count(*) from t0) select * from mview";
        statementBase = SqlParser.parse(sql, AnalyzeTestUtil.getConnectContext().getSessionVariable().getSqlMode());
        stringDatabaseMap = AnalyzerUtils.collectAllDatabase(AnalyzeTestUtil.getConnectContext(), statementBase.get(0));
        Assertions.assertEquals(1, stringDatabaseMap.size());
        // test view
        String viewTestDB = "view_test";
        AnalyzeTestUtil.getStarRocksAssert().withDatabase(viewTestDB).useDatabase(viewTestDB);
        sql = "create view basic as select v1 from test.t0;";
        CreateViewStmt createTableStmt =
                (CreateViewStmt) UtFrameUtils.parseStmtWithNewParser(sql, AnalyzeTestUtil.getConnectContext());
        GlobalStateMgr.getCurrentState().getLocalMetastore().createView(createTableStmt);
        sql = "select v1 from basic";
        statementBase = SqlParser.parse(sql, AnalyzeTestUtil.getConnectContext().getSessionVariable().getSqlMode());
        final ConnectContext session = AnalyzeTestUtil.getConnectContext();
        com.starrocks.sql.analyzer.Analyzer.analyze(statementBase.get(0), session);
        stringDatabaseMap = AnalyzerUtils.collectAllDatabase(AnalyzeTestUtil.getConnectContext(), statementBase.get(0));
        Assertions.assertEquals(stringDatabaseMap.size(), 2);

        sql = "insert into test.t0 select * from db1.t0,db2.t1";
        statementBase = SqlParser.parse(sql, AnalyzeTestUtil.getConnectContext().getSessionVariable().getSqlMode());
        stringDatabaseMap = AnalyzerUtils.collectAllDatabase(AnalyzeTestUtil.getConnectContext(), statementBase.get(0));
        Assertions.assertEquals(stringDatabaseMap.size(), 3);
        Assertions.assertEquals("[db1, test, db2]", stringDatabaseMap.keySet().toString());

        sql = "update test.t0 set v1 = 1";
        statementBase = SqlParser.parse(sql, AnalyzeTestUtil.getConnectContext().getSessionVariable().getSqlMode());
        stringDatabaseMap = AnalyzerUtils.collectAllDatabase(AnalyzeTestUtil.getConnectContext(), statementBase.get(0));
        Assertions.assertEquals(stringDatabaseMap.size(), 1);
        Assertions.assertEquals("[test]", stringDatabaseMap.keySet().toString());

        sql = "delete from test.t0 where v1 = 1";
        statementBase = SqlParser.parse(sql, AnalyzeTestUtil.getConnectContext().getSessionVariable().getSqlMode());
        stringDatabaseMap = AnalyzerUtils.collectAllDatabase(AnalyzeTestUtil.getConnectContext(), statementBase.get(0));
        Assertions.assertEquals(stringDatabaseMap.size(), 1);
        Assertions.assertEquals("[test]", stringDatabaseMap.keySet().toString());
    }

    @Test
    public void testCollectTable() {
        String sql = "select * from db1.t0, db2.t0";
        StatementBase statementBase = analyzeSuccess(sql);
        Map<TableName, Table> m = AnalyzerUtils.collectAllTableAndView(statementBase);
        Assertions.assertEquals("[db2.t0, db1.t0]", m.keySet().toString());

        m = AnalyzerUtils.collectAllTableAndView(
                analyzeSuccess("select * from db1.t0 where t0.v1 = (select v1 from db2.t0)"));
        Assertions.assertEquals("[db2.t0, db1.t0]", m.keySet().toString());

        m = AnalyzerUtils.collectAllTableAndView(analyzeSuccess(
                "select * from db1.t0 where t0.v1 = (select db2.t0.v1 from db2.t0 where db2.t0.v2 = db1.t0.v1)"));
        Assertions.assertEquals("[db2.t0, db1.t0]", m.keySet().toString());

        m = AnalyzerUtils.collectAllTableAndView(
                analyzeSuccess("select * from db1.t0 where t0.v1 in (select v1 from db2.t0)"));
        Assertions.assertEquals("[db2.t0, db1.t0]", m.keySet().toString());

        m = AnalyzerUtils.collectAllTableAndView(
                analyzeSuccess("select * from db1.t0 where exists (select v1 from db2.t0)"));
        Assertions.assertEquals("[db2.t0, db1.t0]", m.keySet().toString());

        m = AnalyzerUtils.collectAllTableAndView(
                analyzeSuccess("select db1.t0.v1 from db1.t0 group by db1.t0.v1 having db1.t0.v1 = (select v1 from db2.t0)"));
        Assertions.assertEquals("[db2.t0, db1.t0]", m.keySet().toString());

        m = AnalyzerUtils.collectAllTableAndView(
                analyzeSuccess("select (select v1 from db2.t0), db1.t0.v1 from db1.t0"));
        Assertions.assertEquals("[db2.t0, db1.t0]", m.keySet().toString());

        m = AnalyzerUtils.collectAllTableAndView(
                analyzeSuccess("with cte as (select v1 from db2.t0) select db1.t0.v1 from db1.t0, cte"));
        Assertions.assertEquals("[db2.t0, db1.t0]", m.keySet().toString());

        m = AnalyzerUtils.collectAllTableAndView(
                analyzeSuccess("with cte as (select v1 from db2.t0) select db1.t0.v1 from db1.t0 union select * from cte"));
        Assertions.assertEquals("[db2.t0, db1.t0]", m.keySet().toString());

        m = AnalyzerUtils.collectAllTableAndView(analyzeSuccess("insert into db1.t0 select * from db2.t0"));
        Assertions.assertEquals("[db2.t0, db1.t0]", m.keySet().toString());

        m = AnalyzerUtils.collectAllTableAndView(analyzeSuccess(
                "update tprimary set v2 = tp2.v2 from tprimary2 tp2 where tprimary.pk = tp2.pk"));
        Assertions.assertEquals("[test.tprimary2, test.tprimary]", m.keySet().toString());

        m = AnalyzerUtils.collectAllTableAndView(analyzeSuccess(
                "update tprimary set v2 = tp2.v2 from tprimary2 tp2 join t0 where tprimary.pk = tp2.pk " +
                        "and tp2.pk = t0.v1 and t0.v2 > 0"));
        Assertions.assertEquals("[test.tprimary2, test.t0, test.tprimary]", m.keySet().toString());

        m = AnalyzerUtils.collectAllTableAndView(analyzeSuccess(
                "with tp2cte as (select * from tprimary2 where v2 < 10) update tprimary set v2 = tp2cte.v2 " +
                        "from tp2cte where tprimary.pk = tp2cte.pk"));
        Assertions.assertEquals("[test.tprimary2, test.tprimary]", m.keySet().toString());

        m = AnalyzerUtils.collectAllTableAndView(
                analyzeSuccess("delete from tprimary using tprimary2 tp2 where tprimary.pk = tp2.pk"));
        Assertions.assertEquals("[test.tprimary2, test.tprimary]", m.keySet().toString());

        m = AnalyzerUtils.collectAllTableAndView(analyzeSuccess(
                "delete from tprimary using tprimary2 tp2 join t0 where tprimary.pk = tp2.pk " +
                        "and tp2.pk = t0.v1 and t0.v2 > 0"));
        Assertions.assertEquals("[test.tprimary2, test.t0, test.tprimary]", m.keySet().toString());

        m = AnalyzerUtils.collectAllTableAndView(analyzeSuccess(
                "with tp2cte as (select * from tprimary2 where v2 < 10) delete from tprimary using " +
                        "tp2cte where tprimary.pk = tp2cte.pk"));
        Assertions.assertEquals("[test.tprimary2, test.tprimary]", m.keySet().toString());
    }

    @Test
    public void testCollectTableAndViewSkipsCteReferenceWithoutAnalyze() {
        String sql = "with x as (select v1 from db2.t0) " +
                "select db1.t0.v1 from db1.t0 join x on db1.t0.v1 = x.v1";
        StatementBase statementBase = SqlParser.parse(sql, 0L).get(0);
        Map<TableName, Table> m = AnalyzerUtils.collectAllTableAndView(statementBase);
        Set<String> tableNames = m.keySet().stream().map(TableName::toString).collect(Collectors.toSet());
        Set<String> expectedTables = new HashSet<>(Lists.newArrayList("db1.t0", "db2.t0"));

        Assertions.assertEquals(expectedTables, tableNames);
    }

    @Test
    public void testCollectTableAndViewKeepsBaseTableInsideCteDefinitionWithoutAnalyze() {
        String sql = "with t0 as (select * from t0) select * from t0";
        StatementBase statementBase = SqlParser.parse(sql, 0L).get(0);
        Map<TableName, Table> m = AnalyzerUtils.collectAllTableAndView(statementBase);
        Set<String> tableNames = m.keySet().stream().map(TableName::toString).collect(Collectors.toSet());
        Set<String> expectedTables = new HashSet<>(Lists.newArrayList("t0"));

        Assertions.assertEquals(expectedTables, tableNames);

        sql = "with x as (select * from y), y as (select * from t0) select * from y";
        statementBase = SqlParser.parse(sql, 0L).get(0);
        m = AnalyzerUtils.collectAllTableAndView(statementBase);
        tableNames = m.keySet().stream().map(TableName::toString).collect(Collectors.toSet());
        expectedTables = new HashSet<>(Lists.newArrayList("y", "t0"));

        Assertions.assertEquals(expectedTables, tableNames);

        sql = "with X as (select * from t0) select * from x";
        statementBase = SqlParser.parse(sql, 0L).get(0);
        m = AnalyzerUtils.collectAllTableAndView(statementBase);
        tableNames = m.keySet().stream().map(TableName::toString).collect(Collectors.toSet());
        expectedTables = new HashSet<>(Lists.newArrayList("t0", "x"));

        Assertions.assertEquals(expectedTables, tableNames);

        sql = "with recursive cte(n) as " +
                "(select v1 from t0 union all select n from cte where n < 10) select * from cte";
        statementBase = SqlParser.parse(sql, 0L).get(0);
        m = AnalyzerUtils.collectAllTableAndView(statementBase);
        tableNames = m.keySet().stream().map(TableName::toString).collect(Collectors.toSet());
        expectedTables = new HashSet<>(Lists.newArrayList("t0"));

        Assertions.assertEquals(expectedTables, tableNames);

        sql = "with recursive cte(n) as " +
                "(select v1 from cte union all select n from cte where n < 10) select * from cte";
        statementBase = SqlParser.parse(sql, 0L).get(0);
        m = AnalyzerUtils.collectAllTableAndView(statementBase);
        tableNames = m.keySet().stream().map(TableName::toString).collect(Collectors.toSet());
        expectedTables = new HashSet<>(Lists.newArrayList("cte"));

        Assertions.assertEquals(expectedTables, tableNames);

        sql = "with recursive cte as (select v1 from t0 except select v1 from cte) select * from cte";
        statementBase = SqlParser.parse(sql, 0L).get(0);
        m = AnalyzerUtils.collectAllTableAndView(statementBase);
        tableNames = m.keySet().stream().map(TableName::toString).collect(Collectors.toSet());
        expectedTables = new HashSet<>(Lists.newArrayList("t0", "cte"));

        Assertions.assertEquals(expectedTables, tableNames);

        sql = "with recursive cte as " +
                "(select v1 from t0 union all select v1 + 1 from cte where v1 < 10) select * from cte";
        statementBase = SqlParser.parse(sql, 0L).get(0);
        QueryStatement queryStatement = (QueryStatement) statementBase;
        CTERelation cteRelation = queryStatement.getQueryRelation().getCteRelations().get(0);
        SetOperationRelation setOperationRelation =
                (SetOperationRelation) cteRelation.getCteQueryStatement().getQueryRelation();
        SelectRelation recursiveMember = (SelectRelation) setOperationRelation.getRelations().get(1);
        recursiveMember.setRelation(new CTERelation(cteRelation.getCteMouldId(), cteRelation.getName(),
                cteRelation.getColumnOutputNames(), cteRelation.getCteQueryStatement(), true, false));
        m = AnalyzerUtils.collectAllTableAndView(statementBase);
        tableNames = m.keySet().stream().map(TableName::toString).collect(Collectors.toSet());
        expectedTables = new HashSet<>(Lists.newArrayList("t0"));

        Assertions.assertEquals(expectedTables, tableNames);
    }

    @Test
    public void testQueryStatementCollectColumns() {
        // base
        String sql = "select * from db1.t0";
        StatementBase statementBase = analyzeSuccess(sql);
        Map<TableName, Set<String>> m = AnalyzerUtils.collectAllSelectTableColumns(statementBase);
        Assertions.assertEquals("[db1.t0]", m.keySet().toString());
        Assertions.assertEquals("[[*]]", m.values().toString());

        // select count(*), count(*) FunctionCallExpr children are null, handle this problem in
        // com.starrocks.sql.analyzer.AuthorizerStmtVisitor.checkCanSelectFromColumns
        sql = "select count(*) from db1.t0";
        statementBase = analyzeSuccess(sql);
        m = AnalyzerUtils.collectAllSelectTableColumns(statementBase);
        Assertions.assertEquals("[]", m.keySet().toString());
        Assertions.assertEquals("[]", m.values().toString());

        // multi table select *
        sql = "select * from db1.t0,db2.t0,test.t0";
        statementBase = analyzeSuccess(sql);
        m = AnalyzerUtils.collectAllSelectTableColumns(statementBase);
        Assertions.assertEquals("[test.t0, db2.t0, db1.t0]", m.keySet().toString());
        Assertions.assertEquals("[[*], [*], [*]]", m.values().toString());

        // SubqueryRelation
        sql = "select v11 from (select v1 as v11 from db2.t0) t1";
        statementBase = analyzeSuccess(sql);
        m = AnalyzerUtils.collectAllSelectTableColumns(statementBase);
        Assertions.assertEquals("[db2.t0]", m.keySet().toString());
        Assertions.assertEquals("[[v1]]", m.values().toString());

        // view
        sql = "select k1 from test.view_to_drop";
        statementBase = analyzeSuccess(sql);
        m = AnalyzerUtils.collectAllSelectTableColumns(statementBase);
        Assertions.assertEquals("[test.view_to_drop]", m.keySet().toString());
        Assertions.assertEquals("[[k1]]", m.values().toString());

        // subquery
        sql = "select (select v1 as v11 from db2.t0), v1 as v12,v2 from db1.t0";
        statementBase = analyzeSuccess(sql);
        m = AnalyzerUtils.collectAllSelectTableColumns(statementBase);
        Assertions.assertEquals("[db2.t0, db1.t0]", m.keySet().toString());
        Assertions.assertEquals("[[v1], [v1, v2]]", m.values().toString());

        // CTE
        sql = "with cte as (select * from db2.t0) select db1.t0.v1,v2 from db1.t0 union select v1,v2 from cte";
        statementBase = analyzeSuccess(sql);
        m = AnalyzerUtils.collectAllSelectTableColumns(statementBase);
        Assertions.assertEquals("[db2.t0, db1.t0]", m.keySet().toString());
        Assertions.assertEquals("[[*], [v1, v2]]", m.values().toString());

        // Predicate
        sql = "with cte as (select v1,v2 from db2.t0 where v3=1) select db1.t0.v1,v2 from db1.t0 union select v1,v2 from cte";
        statementBase = analyzeSuccess(sql);
        m = AnalyzerUtils.collectAllSelectTableColumns(statementBase);
        Assertions.assertEquals("[db2.t0, db1.t0]", m.keySet().toString());
        Assertions.assertEquals("[[v1, v2, v3], [v1, v2]]", m.values().toString());

        // Predicate subquery
        sql = "select v2 from db1.t0 where t0.v1 in (select v1 from db2.t0)";
        statementBase = analyzeSuccess(sql);
        m = AnalyzerUtils.collectAllSelectTableColumns(statementBase);
        Assertions.assertEquals("[db2.t0, db1.t0]", m.keySet().toString());
        Assertions.assertEquals("[[v1], [v1, v2]]", m.values().toString());

        // OrderBy
        sql = "with cte as (select v1 from db2.t0 where v3=1 order by lower(v2))" +
                " select db1.t0.v1 from db1.t0 union select v1 from cte";
        statementBase = analyzeSuccess(sql);
        m = AnalyzerUtils.collectAllSelectTableColumns(statementBase);
        Assertions.assertEquals("[db2.t0, db1.t0]", m.keySet().toString());
        Assertions.assertEquals("[[v1, v2, v3], [v1]]", m.values().toString());

        // GroupBy
        sql = "with cte as (select count(distinct v1) v11 from db2.t0 group by v2) " +
                "select db1.t0.v1 from db1.t0 union select v11 from cte";
        statementBase = analyzeSuccess(sql);
        m = AnalyzerUtils.collectAllSelectTableColumns(statementBase);
        Assertions.assertEquals("[db2.t0, db1.t0]", m.keySet().toString());
        Assertions.assertEquals("[[v1, v2], [v1]]", m.values().toString());

        // Having
        sql = "with cte as (select v2 from db2.t0 group by v2 having count(v1) > 100) " +
                "select db1.t0.v1 from db1.t0 union select v2 from cte";
        statementBase = analyzeSuccess(sql);
        m = AnalyzerUtils.collectAllSelectTableColumns(statementBase);
        Assertions.assertEquals("[db2.t0, db1.t0]", m.keySet().toString());
        Assertions.assertEquals("[[v1, v2], [v1]]", m.values().toString());

        // Join
        sql = "select v3, v4 from (select a.v2 v3,b.v2 v4 from db1.t0 a join db2.t0 b on a.v1=b.v1) c";
        statementBase = analyzeSuccess(sql);
        m = AnalyzerUtils.collectAllSelectTableColumns(statementBase);
        Assertions.assertEquals("[db2.t0, db1.t0]", m.keySet().toString());
        Assertions.assertEquals("[[v1, v2], [v1, v2]]", m.values().toString());

        // alias
        sql = "select a.v2,a.v1 from db1.t0 a";
        statementBase = analyzeSuccess(sql);
        m = AnalyzerUtils.collectAllSelectTableColumns(statementBase);
        Assertions.assertEquals("[db1.t0]", m.keySet().toString());
        Assertions.assertEquals("[[v1, v2]]", m.values().toString());

        // view alias
        sql = "select a.k1 from test.view_to_drop a";
        statementBase = analyzeSuccess(sql);
        m = AnalyzerUtils.collectAllSelectTableColumns(statementBase);
        Assertions.assertEquals("[test.view_to_drop]", m.keySet().toString());
        Assertions.assertEquals("[[k1]]", m.values().toString());

    }

    @Test
    public void testDeleteStatementCollectColumns() {
        // PK table delete with subquery
        String sql = "delete from test.tprimary where v1 in (select v1 from db2.t0 where v2=3)";
        StatementBase statementBase = analyzeSuccess(sql);
        Map<TableName, Set<String>> m = AnalyzerUtils.collectAllSelectTableColumns(statementBase);
        Assertions.assertEquals("[test.tprimary, db2.t0]", m.keySet().toString());
        Assertions.assertEquals("[[pk, v1], [v1, v2]]", m.values().toString());

        // PK table delete with subquery 2
        sql = "delete from test.tprimary where exists (select v1 from db2.t0 where test.tprimary.v1=db2.t0.v1 and v2=3)";
        statementBase = analyzeSuccess(sql);
        m = AnalyzerUtils.collectAllSelectTableColumns(statementBase);
        Assertions.assertEquals("[test.tprimary, db2.t0]", m.keySet().toString());
        Assertions.assertEquals("[[pk, v1], [v1, v2]]", m.values().toString());

        // PK table delete with CTE
        sql = "with cte as (select v1 from db2.t0 where v2=3) " +
                "delete from test.tprimary using cte where test.tprimary.v1=cte.v1";
        statementBase = analyzeSuccess(sql);
        m = AnalyzerUtils.collectAllSelectTableColumns(statementBase);
        // SelectRelation getRelation是joinRelation
        Assertions.assertEquals("[test.tprimary, db2.t0]", m.keySet().toString());
        Assertions.assertEquals("[[pk, v1], [v1, v2]]", m.values().toString());

        m = AnalyzerUtils.collectAllSelectTableColumns(
                analyzeSuccess("delete from test.tprimary using test.tprimary2 tp2 where test.tprimary.pk = tp2.pk"));
        Assertions.assertEquals("[test.tprimary2, test.tprimary]", m.keySet().toString());
        Assertions.assertEquals("[[pk], [pk]]", m.values().toString());

        m = AnalyzerUtils.collectAllSelectTableColumns(analyzeSuccess(
                "delete from test.tprimary using test.tprimary2 tp2 join test.t0 where test.tprimary.pk = tp2.pk " +
                        "and tp2.pk = t0.v1 and t0.v2 > 0"));
        Assertions.assertEquals("[test.t0, test.tprimary2, test.tprimary]", m.keySet().toString());
        Assertions.assertEquals("[[v1, v2], [pk], [pk]]", m.values().toString());

        m = AnalyzerUtils.collectAllSelectTableColumns(analyzeSuccess(
                "with tp2cte as (select * from test.tprimary2 where v2 < 10) delete from test.tprimary using " +
                        "tp2cte where test.tprimary.pk = tp2cte.pk"));
        Assertions.assertEquals("[test.tprimary2, test.tprimary]", m.keySet().toString());
        Assertions.assertEquals("[[*, v2], [pk]]", m.values().toString());

    }

    @Test
    public void testInsertStatementCollectColumns() {
        // insert into all
        String sql = "insert into db2.t0 values (1, 1, 1)";
        StatementBase statementBase = analyzeSuccess(sql);
        Map<TableName, Set<String>> m = AnalyzerUtils.collectAllSelectTableColumns(statementBase);
        Assertions.assertEquals("[]", m.keySet().toString());

        // insert into with query
        sql = "insert into db2.t0 (v1, v2) select v1,v2 from db1.t0";
        statementBase = analyzeSuccess(sql);
        m = AnalyzerUtils.collectAllSelectTableColumns(statementBase);
        Assertions.assertEquals("[db1.t0]", m.keySet().toString());
        Assertions.assertEquals("[[v1, v2]]", m.values().toString());

        // insert overwrite partition
        sql = "insert overwrite test.table_to_drop PARTITION(p1) select * from test.table_to_drop";
        statementBase = analyzeSuccess(sql);
        m = AnalyzerUtils.collectAllSelectTableColumns(statementBase);
        Assertions.assertEquals("[test.table_to_drop]", m.keySet().toString());
        Assertions.assertEquals("[[*]]", m.values().toString());

    }

    @Test
    public void testUpdateStatementCollectColumns() {
        // Primary Key
        // multi table update
        String sql = "update test.tprimary set v2 = tp2.v2 from test.tprimary2 tp2 where test.tprimary.pk = tp2.pk";
        StatementBase statementBase = analyzeSuccess(sql);
        Map<TableName, Set<String>> m = AnalyzerUtils.collectAllSelectTableColumns(statementBase);
        Assertions.assertEquals("[test.tprimary2, test.tprimary]", m.keySet().toString());
        Assertions.assertEquals("[[pk, v2], [pk]]", m.values().toString());

        // single table update without condition
        sql = "update test.tprimary set v2 = 1";
        statementBase = analyzeSuccess(sql);
        m = AnalyzerUtils.collectAllSelectTableColumns(statementBase);
        Assertions.assertEquals("[]", m.keySet().toString());
        Assertions.assertEquals("[]", m.values().toString());

        // single table update
        sql = "update test.tprimary set v2 = 1 where v1 = 2";
        statementBase = analyzeSuccess(sql);
        m = AnalyzerUtils.collectAllSelectTableColumns(statementBase);
        Assertions.assertEquals("[test.tprimary]", m.keySet().toString());
        Assertions.assertEquals("[[v1]]", m.values().toString());

        // single table update subquery
        sql = "update test.tprimary set v2 = v4+1 where v1 < (select avg(v1) from test.tprimary)";
        statementBase = analyzeSuccess(sql);
        m = AnalyzerUtils.collectAllSelectTableColumns(statementBase);
        Assertions.assertEquals("[test.tprimary]", m.keySet().toString());
        Assertions.assertEquals("[[v1, v4]]", m.values().toString());

        // multi table update plus
        m = AnalyzerUtils.collectAllSelectTableColumns(analyzeSuccess(
                "update test.tprimary set v2 = tp2.v2 from test.tprimary2 tp2 join test.t0 where " +
                        "test.tprimary.pk = tp2.pk and tp2.pk = test.t0.v1 and test.t0.v2 > 0"));
        Assertions.assertEquals("[test.t0, test.tprimary2, test.tprimary]", m.keySet().toString());
        Assertions.assertEquals("[[v1, v2], [pk, v2], [pk]]", m.values().toString());

        // multi table update cte
        m = AnalyzerUtils.collectAllSelectTableColumns(analyzeSuccess(
                "with tp2cte as (select * from test.tprimary2 where v2 < 10) update test.tprimary " +
                        "set v2 = tp2cte.v2 from tp2cte where test.tprimary.pk = tp2cte.pk"));
        Assertions.assertEquals("[test.tprimary2, test.tprimary]", m.keySet().toString());
        Assertions.assertEquals("[[*, v2], [pk]]", m.values().toString());

    }

    @Test
    public void testContainsNonDeterministicFunction() {
        String[] sqls = {
                "select current_date(), a.v2, a.v1 from db1.t0 a",
                "select a.v2, a.v1 from db1.t0 a where current_date() > '2024-08-06'",
                "select a.v2, a.v1 from db1.t0 a where curdate() > '2024-08-06'",
                "select a.v2, a.v1 from db1.t0 a where now() > '2024-08-06'",
                "select * from (select current_date(), a.v2, a.v1 from db1.t0 a) t",
                "with cte as (select * from (select current_date(), a.v2, a.v1 from db1.t0 a) t) select * from cte",
        };
        for (String sql : sqls) {
            StatementBase statementBase = analyzeSuccess(sql);
            Pair<Boolean, String> result = AnalyzerUtils.containsNonDeterministicFunction(statementBase);
            Assertions.assertEquals(true, result.first);
            Assertions.assertTrue(!Strings.isNullOrEmpty(result.second));
        }
    }

    @Test
    public void testUnixTimestampWithStableArguments() {
        String[] sqls = {
                "select unix_timestamp(cast('2024-08-06 00:00:00' as datetime))",
                "select UNIX_TIMESTAMP(cast('2024-08-06' as date))",
                "select unix_timestamp('2024-08-06', '%Y-%m-%d')",
                "select unix_timestamp(null)",
                "select coalesce(unix_timestamp(cast('2024-08-06' as datetime)), 0)",
                "select a.v1 from db1.t0 a where unix_timestamp(cast('2024-08-06' as datetime)) > 0",
                "select a.v1, max(cast('2024-08-06' as datetime)) as ts from db1.t0 a " +
                        "group by a.v1 having unix_timestamp(ts) > 0",
        };
        for (String sql : sqls) {
            Pair<Boolean, String> result = AnalyzerUtils.containsNonDeterministicFunction(analyzeSuccess(sql));
            Assertions.assertFalse(result.first, sql);
            Assertions.assertNull(result.second, sql);
        }
    }

    @Test
    public void testUnixTimestampWithNonDeterministicArguments() {
        String[][] cases = {
                {"select unix_timestamp()", "unix_timestamp"},
                {"select unix_timestamp() + 1", "unix_timestamp"},
                {"select unix_timestamp(now())", "now"},
                {"select unix_timestamp(current_timestamp())", "current_timestamp"},
                {"select unix_timestamp('2024-08-06', if(rand() > 0.5, '%Y-%m-%d', '%Y-%d-%m'))", "rand"},
                {"select a.v1 from db1.t0 a where unix_timestamp(now()) > 0", "now"},
                {"select a.v1, max(now()) as ts from db1.t0 a group by a.v1 having unix_timestamp(ts) > 0", "now"},
        };
        for (String[] testCase : cases) {
            Pair<Boolean, String> result = AnalyzerUtils.containsNonDeterministicFunction(analyzeSuccess(testCase[0]));
            Assertions.assertTrue(result.first, testCase[0]);
            Assertions.assertEquals(testCase[1], result.second, testCase[0]);
        }
    }

    @Test
    public void testCalculateStringDiff() throws Exception {
        OlapTable t1 = (OlapTable) starRocksAssert.getTable(DB_NAME, "auto_tbl1");
        List<String> combinations = generateCaseCombinations("aac_def?gHi|Gx.com");
        List<List<String>> partitionValues = combinations.stream()
                .map(s -> Lists.newArrayList(s))
                .collect(Collectors.toList());
        Map<String, PartitionDesc> partitionNames = Maps.newTreeMap(String.CASE_INSENSITIVE_ORDER);
        {
            AddPartitionClause addPartitionClauses =
                    AnalyzerUtils.getAddPartitionClauseFromPartitionValues(t1, partitionValues, false, "");
            ListPartitionDesc listPartitionDesc = (ListPartitionDesc) addPartitionClauses.getPartitionDesc();
            List<PartitionDesc> descs = listPartitionDesc.getPartitionDescs();
            Assertions.assertEquals(combinations.size(), descs.size());
            for (PartitionDesc desc : descs) {
                Assertions.assertTrue(partitionNames.get(desc.getPartitionName()) == null);
                partitionNames.put(desc.getPartitionName(), desc);
            }
        }

        {
            AddPartitionClause addPartitionClauses =
                    AnalyzerUtils.getAddPartitionClauseFromPartitionValues(t1, partitionValues, false, "");
            ListPartitionDesc listPartitionDesc = (ListPartitionDesc) addPartitionClauses.getPartitionDesc();
            List<PartitionDesc> descs = listPartitionDesc.getPartitionDescs();
            Assertions.assertEquals(combinations.size(), descs.size());
            for (PartitionDesc desc : descs) {
                Assertions.assertTrue(partitionNames.get(desc.getPartitionName()) != null);
            }
        }

        {
            AddPartitionClause addPartitionClauses =
                    AnalyzerUtils.getAddPartitionClauseFromPartitionValues(t1, partitionValues, false, "");
            ListPartitionDesc listPartitionDesc = (ListPartitionDesc) addPartitionClauses.getPartitionDesc();
            List<PartitionDesc> descs = listPartitionDesc.getPartitionDescs();
            Assertions.assertEquals(combinations.size(), descs.size());
            for (PartitionDesc desc : descs) {
                Assertions.assertTrue(partitionNames.get(desc.getPartitionName()) != null);
            }
        }
    }

    /**
     * Test that different partition values which produce the same formatted name
     * (due to hyphen stripping in getFormatPartitionValue) each get their own partition
     * with a unique name, rather than having the second value silently skipped.
     */
    @Test
    public void testPartitionNameCollisionWithHyphens() throws Exception {
        OlapTable t1 = (OlapTable) starRocksAssert.getTable(DB_NAME, "auto_tbl1");

        // These two values produce the same formatted partition name because hyphens are stripped:
        // "eightfolddemo-hiring-test.com" -> "eightfolddemohiringtest2ecom"
        // "eightfolddemo-hiringtest.com"  -> "eightfolddemohiringtest2ecom"
        List<List<String>> partitionValues = Lists.newArrayList();
        partitionValues.add(Lists.newArrayList("eightfolddemo-hiring-test.com"));
        partitionValues.add(Lists.newArrayList("eightfolddemo-hiringtest.com"));

        AddPartitionClause clause =
                AnalyzerUtils.getAddPartitionClauseFromPartitionValues(t1, partitionValues, false, null);
        ListPartitionDesc listPartitionDesc = (ListPartitionDesc) clause.getPartitionDesc();
        List<PartitionDesc> descs = listPartitionDesc.getPartitionDescs();

        // Both values must produce a partition (not just one)
        Assertions.assertEquals(2, descs.size());

        // Partition names must be unique
        Set<String> names = new HashSet<>();
        for (PartitionDesc desc : descs) {
            Assertions.assertTrue(names.add(desc.getPartitionName()),
                    "Duplicate partition name: " + desc.getPartitionName());
        }

        // Each partition must have the correct value
        Set<String> values = new HashSet<>();
        for (PartitionDesc desc : descs) {
            MultiItemListPartitionDesc multiDesc = (MultiItemListPartitionDesc) desc;
            List<List<String>> multiValues = multiDesc.getMultiValues();
            Assertions.assertEquals(1, multiValues.size());
            values.add(multiValues.get(0).get(0));
        }
        Assertions.assertTrue(values.contains("eightfolddemo-hiring-test.com"));
        Assertions.assertTrue(values.contains("eightfolddemo-hiringtest.com"));
    }

    /**
     * Test deduplication works correctly: identical partition values in the same batch
     * should be deduplicated (only one partition created).
     */
    @Test
    public void testPartitionValueDeduplication() throws Exception {
        OlapTable t1 = (OlapTable) starRocksAssert.getTable(DB_NAME, "auto_tbl1");

        List<List<String>> partitionValues = Lists.newArrayList();
        partitionValues.add(Lists.newArrayList("same-value"));
        partitionValues.add(Lists.newArrayList("same-value"));
        partitionValues.add(Lists.newArrayList("different-value"));

        AddPartitionClause clause =
                AnalyzerUtils.getAddPartitionClauseFromPartitionValues(t1, partitionValues, false, null);
        ListPartitionDesc listPartitionDesc = (ListPartitionDesc) clause.getPartitionDesc();
        List<PartitionDesc> descs = listPartitionDesc.getPartitionDescs();

        // Duplicate value should be deduplicated, leaving 2 distinct partitions
        Assertions.assertEquals(2, descs.size());
    }

    /**
     * Test multiple different values that all collide on the same formatted partition name.
     * e.g., "a-b", "a:b", "a b", "ab" all format to "ab".
     */
    @Test
    public void testMultiplePartitionNameCollisions() throws Exception {
        OlapTable t1 = (OlapTable) starRocksAssert.getTable(DB_NAME, "auto_tbl1");

        // All these values format to "ab" because hyphens, colons, and spaces are stripped
        List<List<String>> partitionValues = Lists.newArrayList();
        partitionValues.add(Lists.newArrayList("ab"));
        partitionValues.add(Lists.newArrayList("a-b"));
        partitionValues.add(Lists.newArrayList("a:b"));
        partitionValues.add(Lists.newArrayList("a b"));

        AddPartitionClause clause =
                AnalyzerUtils.getAddPartitionClauseFromPartitionValues(t1, partitionValues, false, null);
        ListPartitionDesc listPartitionDesc = (ListPartitionDesc) clause.getPartitionDesc();
        List<PartitionDesc> descs = listPartitionDesc.getPartitionDescs();

        // All 4 distinct values must each get a partition
        Assertions.assertEquals(4, descs.size());

        // All partition names must be unique
        Set<String> names = new HashSet<>();
        for (PartitionDesc desc : descs) {
            Assertions.assertTrue(names.add(desc.getPartitionName()),
                    "Duplicate partition name: " + desc.getPartitionName());
        }

        // All values must be present
        Set<String> values = descs.stream()
                .map(d -> ((MultiItemListPartitionDesc) d).getMultiValues().get(0).get(0))
                .collect(Collectors.toSet());
        Assertions.assertEquals(Set.of("ab", "a-b", "a:b", "a b"), values);
    }

    @Test
    public void testIntToHexString() {
        int j = Integer.MAX_VALUE - 50;
        Set<String> values = Sets.newTreeSet();
        for (int i = 0; i < 100; i++) {
            j += 1;
            String v = Integer.toHexString(j);
            Assertions.assertTrue(!values.contains(v));
            values.add(v);
        }
    }

    @Test
    public void testCollectTableKeepsParenthesizedQueryWithClauseWithoutAnalyze() {
        // The tables a parsed, unanalyzed statement reads, as collectAllTable reports them (SPM auto capture uses so).
        Function<String, Set<String>> tablesRead = sql -> AnalyzerUtils.collectAllTable(SqlParser.parse(sql, 0L).get(0))
                .keySet().stream().map(TableName::toString).collect(Collectors.toSet());

        // WITH w AS (...) (SELECT ...): the with clause is on the parenthesized query, and w is that CTE.
        Assertions.assertEquals(Set.of("t1", "t2"),
                tablesRead.apply("with w as (select v1 from t1) (select w.v1 from w join t2 on w.v1 = t2.v1)"));
        // A CTE no one reads still has its table collected.
        Assertions.assertEquals(Set.of("t0", "t1"),
                tablesRead.apply("with x as (select v1 from t1) (select v1 from t0)"));
        // A CTE shadows a same-named table.
        Assertions.assertEquals(Set.of("t1"),
                tablesRead.apply("with t0 as (select v1 from t1) (select v1 from t0)"));
        // Nested in FROM: the CTE is in scope inside the subquery only.
        Assertions.assertEquals(Set.of("t1", "w"),
                tablesRead.apply("select * from (with w as (select v1 from t1) (select v1 from w)) s " +
                        "join w on s.v1 = w.v1"));
        // WITH RECURSIVE on a parenthesized query: the self-reference is the CTE.
        Assertions.assertEquals(Set.of("t0"),
                tablesRead.apply("with recursive q(n) as (select v1 from t0 union all select n + 1 from q where n < 3) " +
                        "(select n from q)"));
    }

    public static List<String> generateCaseCombinations(String input) {
        List<String> results = Lists.newArrayList();
        generateHelper(input.toCharArray(), 0, results);
        return results;
    }

    private static void generateHelper(char[] chars, int index, List<String> results) {
        if (index == chars.length) {
            // Add the current combination to the results
            results.add(new String(chars));
            return;
        }

        // If the current character is alphabetic, generate both lowercase and uppercase
        if (Character.isLetter(chars[index])) {
            // Recurse with the lowercase version
            chars[index] = Character.toLowerCase(chars[index]);
            generateHelper(chars, index + 1, results);

            // Recurse with the uppercase version
            chars[index] = Character.toUpperCase(chars[index]);
            generateHelper(chars, index + 1, results);
        } else {
            // If not alphabetic, just continue to the next character
            generateHelper(chars, index + 1, results);
        }
    }

    // c1 reads t0, and every further CTE and the query joins the one before it with itself, four times over.
    private static String chainedCtes(int levels) {
        StringBuilder sql = new StringBuilder("with c1 as (select v1, v2 from test.t0)");
        for (int i = 2; i <= levels; i++) {
            sql.append(", c").append(i).append(" as (").append(selfJoin("c" + (i - 1))).append(")");
        }
        return sql.append(" ").append(selfJoin("c" + levels)).toString();
    }

    private static String nestedCtes(int levels) {
        String sql = "select v1, v2 from test.t0";
        for (int i = 1; i <= levels; i++) {
            sql = "with c" + i + " as (" + sql + ") " + selfJoin("c" + i);
        }
        return sql;
    }

    private static String selfJoin(String from) {
        return String.format("select r0.v1, r0.v2 from %1$s r0 join %1$s r1 on r0.v1 = r1.v1 " +
                "join %1$s r2 on r0.v1 = r2.v1 join %1$s r3 on r0.v1 = r3.v1", from);
    }

    /**
     * The walks of an analyzed statement made while the meta lock is held, or by the thread that checks timeouts, stay
     * linear in the number of CTEs. Expanding each reference, these statements would take more than 4^20 visits.
     */
    @Test
    public void testWalksOfCtesReadingCtesAreLinear() {
        ConnectContext session = AnalyzeTestUtil.getConnectContext();
        for (String sql : List.of(chainedCtes(20), nestedCtes(20))) {
            StatementBase stmt = SqlParser.parse(sql, session.getSessionVariable()).get(0);
            PlannerMetaLocker locker = new PlannerMetaLocker(session, stmt);
            com.starrocks.sql.analyzer.Analyzer.analyze(stmt, session);
            Assertions.assertTimeoutPreemptively(Duration.ofSeconds(60), () -> {
                Assertions.assertTrue(AnalyzerUtils.areTablesCopySafe(stmt));
                Assertions.assertEquals(1, AnalyzerUtils.collectAllTable(stmt).size());
                Assertions.assertFalse(AnalyzerUtils.hasExternalTables(stmt));
                Assertions.assertEquals(1, AnalyzerUtils.collectOlapTablesToCopy(stmt).size());
                Assertions.assertTrue(locker.forTablesNotLockedOf(session, stmt).isEmpty());
                Assertions.assertTrue(AnalyzerUtils.collectAllTableRelation(stmt).size() > 1);
                Assertions.assertTrue(StatementPlanner.collectSourceTablesCount(session, stmt) > 1);
                // what running the statement adds: classifying it, checking its functions, auditing it
                Assertions.assertFalse(AnalyzerUtils.isStatisticsJob(session, stmt));
                Assertions.assertEquals(Set.of("test"), AnalyzerUtils.collectAllDatabase(session, stmt).keySet());
                Assertions.assertFalse(ResolvedAIFunctionDetector.contains(stmt));
                Assertions.assertFalse(Authorizer.containsGetQueryProfile(stmt));
                Assertions.assertEquals(1, AnalyzerUtils.collectAllTableAndViewRelationNamesForAudit(stmt).size());
            });
        }
    }

    /** The same for the walks only an INSERT makes, some of them with the lock held, and those of creating an MV. */
    @Test
    public void testInsertAndMvWalksOfCtesReadingCtesAreLinear() {
        ConnectContext session = AnalyzeTestUtil.getConnectContext();
        for (String sql : List.of(chainedCtes(20), nestedCtes(20))) {
            StatementBase insert = SqlParser.parse("insert into test.t0(v1, v2) " + sql, session.getSessionVariable()).get(0);
            PlannerMetaLocker locker = new PlannerMetaLocker(session, insert);
            Assertions.assertTimeoutPreemptively(Duration.ofSeconds(60), () -> {
                com.starrocks.sql.analyzer.Analyzer.analyze(insert, session);
                QueryStatement query = ((InsertStmt) insert).getQueryStatement();
                InsertSourceRefresher.refreshRemaining(query, session);
                locker.addTablesReadByExternalTablePolicies(session, insert);
                Assertions.assertTrue(locker.forTablesNotLockedOf(session, insert).isEmpty());

                Assertions.assertTrue(AnalyzerUtils.collectViewRelations(query).isEmpty());
                AgentBaseRelations.rejectContextObjects(query, "A materialized view");
                AnalyzerUtils.checkNondeterministicFunction(query);
                Assertions.assertFalse(AnalyzerUtils.containsNonDeterministicFunction(query).first);
                Assertions.assertFalse(AnalyzerUtils.containsFunction(query, fn -> true));

                // the INSERT of a CTAS is planned with its query analyzed already
                Assertions.assertTrue(new PlannerMetaLocker(session, insert).forTablesNotLockedOf(session, insert).isEmpty());
                new QueryAnalyzer(session).analyzeExternalTablesOnly(insert);
            });
        }
    }

    /**
     * MV refresh reads the number of relations of a table as "is it self joined", which a CTE read twice is although
     * the table is written once; walking the body a bounded number of times must not hide that.
     */
    @Test
    public void testTableReadThroughRepeatedCteIsStillCollectedMoreThanOnce() {
        ConnectContext session = AnalyzeTestUtil.getConnectContext();
        StatementBase stmt = analyzeSuccess("select v1 from test.t0");
        Assertions.assertEquals(1, AnalyzerUtils.collectTableRelations(stmt).size());
        Assertions.assertEquals(1, AnalyzerUtils.collectAllTableRelation(stmt).size());
        Assertions.assertEquals(1, StatementPlanner.collectSourceTablesCount(session, stmt));

        for (String sql : List.of(
                "with c as (select v1 from test.t0) select a.v1 from c a join c b on a.v1 = b.v1",
                "with c as (select v1 from test.t0), d as (select v1 from c) select a.v1 from d a join d b on a.v1 = b.v1",
                "with d as (with c as (select v1 from test.t0) select v1 from c) " +
                        "select a.v1 from d a join d b on a.v1 = b.v1")) {
            stmt = analyzeSuccess(sql);
            Assertions.assertTrue(AnalyzerUtils.collectTableRelations(stmt).size() > 1, sql);
            Assertions.assertTrue(AnalyzerUtils.collectAllTableRelation(stmt).size() > 1, sql);
            Assertions.assertTrue(StatementPlanner.collectSourceTablesCount(session, stmt) > 1, sql);
        }
    }

    /** A table only one CTE reads is found wherever the CTE is defined, referenced or not. */
    @Test
    public void testTablesOfEveryCteAreCollected() {
        for (String sql : List.of(
                "with a as (select v1 from db1.t0), b as (select v1 from db2.t0) select a.v1 from a join a x on a.v1 = x.v1",
                "with a as (select v1 from db1.t0), b as (select a.v1 from a join db2.t0 t on a.v1 = t.v1) " +
                        "select v1 from a union all select v1 from b union all select v1 from b",
                "with a as (select v1 from db1.t0) select v1 from a where v1 in " +
                        "(with b as (select v1 from db2.t0) select b.v1 from b join a on a.v1 = b.v1)")) {
            Set<String> names = AnalyzerUtils.collectAllTable(analyzeSuccess(sql)).keySet().stream()
                    .map(TableName::toString).collect(Collectors.toSet());
            Assertions.assertEquals(Set.of("db1.t0", "db2.t0"), names, sql);
        }
    }
}
