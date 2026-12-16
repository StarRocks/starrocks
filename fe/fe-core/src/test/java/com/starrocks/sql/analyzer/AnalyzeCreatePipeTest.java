// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//   http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package com.starrocks.sql.analyzer;

import com.starrocks.load.pipe.FilePipePiece;
import com.starrocks.load.pipe.FilePipeSource;
import com.starrocks.load.pipe.Pipe;
import com.starrocks.load.pipe.PipeFileRecord;
import com.starrocks.sql.StatementPlanner;
import com.starrocks.sql.ast.FileTableFunctionRelation;
import com.starrocks.sql.ast.InsertStmt;
import com.starrocks.sql.ast.SelectRelation;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.pipe.CreatePipeStmt;
import com.starrocks.type.ArrayType;
import com.starrocks.type.GeoType;
import com.starrocks.type.GeoTypeDescriptor;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;

public class AnalyzeCreatePipeTest {
    private static final String FILES = " FROM FILES('path'='fake://somewhere/*.parquet','format'='parquet')";
    private static final String INSERT = "INSERT INTO pipe_geo_target ";

    @BeforeAll
    public static void beforeClass() throws Exception {
        AnalyzeTestUtil.init();
        AnalyzeTestUtil.getStarRocksAssert().withTable("CREATE TABLE pipe_geo_target(id INT NOT NULL, txt VARCHAR(80)) "
                + "DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES('replication_num'='1')");
    }

    @Test
    public void testNormal() {
        {
            // pipe's database: not set
            // target table's database: not set
            // result: current database
            CreatePipeStmt stmt = (CreatePipeStmt) AnalyzeTestUtil.analyzeSuccess(
                    "create pipe pipe5 properties(\"auto_ingest\"=\"true\") as " +
                            "insert into t0 select col_int, col_string, 1 from files(\"path\"=\"fake://somewhere/1.parquet\"," +
                            " \"format\"=\"parquet\")");
            Assertions.assertEquals("test", com.starrocks.catalog.TableName
                    .fromTableRef(stmt.getInsertStmt().getTableRef()).getDb());
            Assertions.assertEquals(stmt.getPipeName().getDbName(),
                    com.starrocks.catalog.TableName.fromTableRef(stmt.getInsertStmt().getTableRef()).getDb());
        }
        {
            // pipe's database: not set
            // target table's database: 'test'
            // result: target table's database
            CreatePipeStmt stmt = (CreatePipeStmt) AnalyzeTestUtil.analyzeSuccess(
                    "create pipe pipe5 properties(\"auto_ingest\"=\"true\") as " +
                            "insert into test.t0 select col_int, col_string, 1 from files(" +
                            "\"path\"=\"fake://somewhere/1.parquet\"," +
                            " \"format\"=\"parquet\")");
            Assertions.assertEquals(stmt.getPipeName().getDbName(),
                    com.starrocks.catalog.TableName.fromTableRef(stmt.getInsertStmt().getTableRef()).getDb());
        }
        {
            // pipe's database: 'test1'
            // target table's database: 'test'
            // result: error
            AnalyzeTestUtil.analyzeFail(
                    "create pipe test1.pipe5 properties(\"auto_ingest\"=\"true\") as " +
                            "insert into test.t0 select col_int, col_string, 1 from files(" +
                            "\"path\"=\"fake://somewhere/1.parquet\"," +
                            " \"format\"=\"parquet\")");
        }
    }

    @Test
    public void testBatchSizeErrorIsReported() {
        String insert = " as insert into t0 select col_int, col_string, 1 from files(" +
                "\"path\"=\"fake://somewhere/1.parquet\", \"format\"=\"parquet\")";
        AnalyzeTestUtil.analyzeSuccess("create pipe pipe5 properties(\"batch_size\"=\"2GB\")" + insert);
        AnalyzeTestUtil.analyzeFail("create pipe pipe5 properties(\"batch_size\"=\"17179869184G\")" + insert,
                "batch_size: data volume overflow: 17179869184G");
        AnalyzeTestUtil.analyzeFail("create pipe pipe5 properties(\"batch_size\"=\"0G\")" + insert,
                "batch_size: Data volume must larger than 0");
        AnalyzeTestUtil.analyzeFail("create pipe pipe5 properties(\"batch_size\"=\"abc\")" + insert,
                "batch_size: invalid data volume expression:abc");
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testNestedGeoInLoadSql(boolean geography) {
        String geo = geography ? "ST_GeogFromText(col_string)" : "ST_GeomFromText(col_string, 'EPSG:03857')";
        GeoTypeDescriptor expected = geography ? GeoTypeDescriptor.geography("OGC:CRS84")
                : new GeoTypeDescriptor(GeoTypeDescriptor.LogicalType.GEOMETRY,
                        GeoTypeDescriptor.EdgeAlgorithm.PLANAR, "EPSG:03857", 3857);
        String arrayElement = "[" + geo + "][1]";
        for (String element : List.of(arrayElement, "MAP{1:" + geo + "}[1]", "(named_struct('g'," + geo + ")).g")) {
            String text = "ST_AsText(" + element + ")";
            String insert = INSERT + "SELECT col_int, " + text + FILES + " WHERE " + text + " IS NOT NULL";
            CreatePipeStmt stmt = Assertions.assertInstanceOf(CreatePipeStmt.class,
                    AnalyzeTestUtil.analyzeSuccess("CREATE PIPE geo_pipe AS " + insert));
            Pipe pipe = Pipe.fromStatement(1L, stmt);
            Pipe restored = Pipe.fromJson(pipe.toJson());
            Assertions.assertEquals(insert, restored.getOriginSql());

            String file = "fake://somewhere/part-000.parquet";
            FilePipePiece piece = new FilePipePiece();
            piece.addFile(new PipeFileRecord(restored.getId(), file, "v1", 1));
            String taskSql = FilePipeSource.buildInsertSql(restored, piece, "geo_load");
            InsertStmt load = Assertions.assertInstanceOf(InsertStmt.class, AnalyzeTestUtil.analyzeSuccess(taskSql));
            Assertions.assertEquals("geo_load", load.getLabel());
            SelectRelation select = Assertions.assertInstanceOf(SelectRelation.class,
                    load.getQueryStatement().getQueryRelation());
            FileTableFunctionRelation source = Assertions.assertInstanceOf(FileTableFunctionRelation.class,
                    select.getRelation());
            Assertions.assertEquals(file, source.getProperties().get("path"));
            Expr projectedGeo = select.getOutputExpression().get(1).getChild(0);
            Expr filteredGeo = select.getWhereClause().getChild(0).getChild(0);
            Assertions.assertEquals(expected, Assertions.assertInstanceOf(GeoType.class, projectedGeo.getType())
                    .getGeoDescriptor(), taskSql);
            Assertions.assertEquals(expected, Assertions.assertInstanceOf(GeoType.class, filteredGeo.getType())
                    .getGeoDescriptor(), taskSql);
            if (element.equals(arrayElement)) {
                ArrayType array = Assertions.assertInstanceOf(ArrayType.class, projectedGeo.getChild(0).getType());
                Assertions.assertEquals(expected, Assertions.assertInstanceOf(GeoType.class, array.getItemType())
                        .getGeoDescriptor(), taskSql);
            }
        }
    }

    @Test
    public void testNestedGeoKeepsPipeAndTargetChecks() {
        String pipe = "CREATE PIPE geo_pipe AS ";
        String text = "ST_AsText([ST_GeogFromText(col_string)][1])";
        String select = "SELECT col_int, " + text + FILES;
        AnalyzeTestUtil.analyzeFail(pipe + INSERT + select + " LIMIT 1", "must be a vanilla select statement");
        AnalyzeTestUtil.analyzeFail(pipe + INSERT + select + " ORDER BY col_int", "must be a vanilla select statement");
        AnalyzeTestUtil.analyzeFail(pipe + INSERT + "SELECT min(col_int), min(" + text + ")" + FILES,
                "must be a vanilla select statement");
        AnalyzeTestUtil.analyzeFail(pipe + INSERT + "WITH LABEL geo_load " + select, "INSERT INTO cannot with label");
        AnalyzeTestUtil.analyzeFail(pipe + INSERT.replace("INTO", "OVERWRITE") + select,
                "INSERT INTO cannot be OVERWRITE");
        AnalyzeTestUtil.analyzeFail(pipe + INSERT + "SELECT v1, ST_AsText([ST_GeogFromText('POINT (1 2)')][1]) FROM t0",
                "only support FileTableFunction");
        AnalyzeTestUtil.analyzeFail(pipe + INSERT + "SELECT " + text + FILES, "Inserted target column count");

        InsertStmt rawGeoLoad = Assertions.assertInstanceOf(InsertStmt.class,
                AnalyzeTestUtil.parseSql(INSERT + "SELECT col_int, [ST_GeogFromText(col_string)]" + FILES));
        SemanticException error = Assertions.assertThrows(SemanticException.class,
                () -> StatementPlanner.plan(rawGeoLoad, AnalyzeTestUtil.getConnectContext()));
        Assertions.assertTrue(error.getDetailMsg().contains("Use ST_AsText/ST_AsBinary for VARCHAR/VARBINARY targets"));
    }
}
