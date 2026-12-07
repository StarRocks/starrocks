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

import com.starrocks.sql.ast.pipe.CreatePipeStmt;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

public class AnalyzeCreatePipeTest {
    @BeforeAll
    public static void beforeClass() throws Exception {
        AnalyzeTestUtil.init();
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
}
