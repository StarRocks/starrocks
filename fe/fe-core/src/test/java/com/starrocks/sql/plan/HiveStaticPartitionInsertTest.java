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
import com.starrocks.connector.hive.HiveStorageFormat;
import com.starrocks.qe.SessionVariable;
import com.starrocks.qe.VariableMgr;
import com.starrocks.sql.analyzer.SetStmtAnalyzer;
import com.starrocks.sql.ast.SetStmt;
import com.starrocks.sql.ast.SetType;
import com.starrocks.sql.ast.SystemVariable;
import com.starrocks.sql.ast.expression.BoolLiteral;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;

public class HiveStaticPartitionInsertTest extends ConnectorPlanTestBase {
    @BeforeEach
    public void setUp() {
        super.setUp();
        try {
            connectContext.changeCatalogDb("hive0.partitioned_db");
            SystemVariable variable = new SystemVariable(SetType.SESSION,
                    SessionVariable.ENABLE_WRITE_HIVE_EXTERNAL_TABLE, new BoolLiteral(true));
            SetStmtAnalyzer.analyze(new SetStmt(List.of(variable)), connectContext);
            new VariableMgr().setSystemVariable(connectContext.getSessionVariable(), variable, false);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    // The analyzer matches PARTITION (col = value) case-insensitively; planning the constant column has to as well.
    @Test
    public void testStaticPartitionColumnNameIsCaseInsensitive() throws Exception {
        // The mocked table has no location or storage format, which the sink needs.
        new MockUp<HiveTable>() {
            @Mock
            public String getTableLocation() {
                return "hdfs://127.0.0.1:9000/partitioned_db/t1";
            }

            @Mock
            public HiveStorageFormat getStorageFormat() {
                return HiveStorageFormat.PARQUET;
            }
        };
        String plan = getFragmentPlan("insert into t1 partition(PAR_COL = 1) select c1, c2, c3 from t1");
        assertContains(plan, "Hive TABLE SINK");
    }
}
