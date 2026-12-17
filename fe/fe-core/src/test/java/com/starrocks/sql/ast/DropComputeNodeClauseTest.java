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

package com.starrocks.sql.ast;

import com.starrocks.qe.SqlModeHelper;
import com.starrocks.sql.parser.NodePosition;
import com.starrocks.sql.parser.ParsingException;
import com.starrocks.sql.parser.SqlParser;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;

public class DropComputeNodeClauseTest {

    @Test
    public void testDropComputeNodeIntoWarehouse() {
        String sqlText = "ALTER SYSTEM DROP COMPUTE NODE 'backend01:9010' FROM WAREHOUSE warehouse1";
        AlterSystemStmt stmt =
                (AlterSystemStmt) SqlParser.parseSingleStatement(sqlText, SqlModeHelper.MODE_DEFAULT);
        DropComputeNodeClause dropStmt = (DropComputeNodeClause) stmt.getAlterClause();
        Assertions.assertEquals("warehouse1", dropStmt.getWarehouse());
        Assertions.assertTrue(dropStmt.getCNGroupName().isEmpty());
    }
    @Test
    public void testDropComputeNodeWithoutWarehouse() {
        String sqlText = "ALTER SYSTEM DROP COMPUTE NODE 'backend01:9010'";
        AlterSystemStmt stmt =
                (AlterSystemStmt) SqlParser.parseSingleStatement(sqlText, SqlModeHelper.MODE_DEFAULT);
        DropComputeNodeClause dropStmt = (DropComputeNodeClause) stmt.getAlterClause();
        Assertions.assertTrue(dropStmt.getWarehouse().isEmpty());
        Assertions.assertTrue(dropStmt.getCNGroupName().isEmpty());
    }

    @Test
    public void testDropComputeNodeIntoWarehouseCnGroup() {
        String sqlText = "ALTER SYSTEM DROP COMPUTE NODE 'backend01:9010' FROM WAREHOUSE warehouse1 CNGROUP cngroup1";
        AlterSystemStmt stmt =
                (AlterSystemStmt) SqlParser.parseSingleStatement(sqlText, SqlModeHelper.MODE_DEFAULT);
        DropComputeNodeClause dropStmt = (DropComputeNodeClause) stmt.getAlterClause();
        Assertions.assertEquals("warehouse1", dropStmt.getWarehouse());
        Assertions.assertEquals("cngroup1", dropStmt.getCNGroupName());
    }

    @Test
    public void testDropComputeNodeIntoWarehouseCnGroupBadStatement() {
        {
            String sqlText = "ALTER SYSTEM DROP COMPUTE NODE 'backend01:9010' FROM WAREHOUSE warehouse1 CNGROUP";
            Assertions.assertThrows(ParsingException.class,
                    () -> SqlParser.parseSingleStatement(sqlText, SqlModeHelper.MODE_DEFAULT));
        }
        {
            String sqlText = "ALTER SYSTEM DROP COMPUTE NODE 'backend01:9010' FROM WAREHOUSE warehouse1 cngroup1";
            Assertions.assertThrows(ParsingException.class,
                    () -> SqlParser.parseSingleStatement(sqlText, SqlModeHelper.MODE_DEFAULT));
        }
    }

    // [Part B] FORCE drops a decommissioning node that still has work to finish.
    @Test
    public void testDropComputeNodeForce() {
        String[] notForced = {
                "ALTER SYSTEM DROP COMPUTE NODE 'backend01:9010'",
                "ALTER SYSTEM DROP COMPUTE NODE 'backend01:9010', 'backend02:9010'",
                "ALTER SYSTEM DROP COMPUTE NODE 'backend01:9010' FROM WAREHOUSE warehouse1",
                "ALTER SYSTEM DROP COMPUTE NODE 'backend01:9010' FROM WAREHOUSE warehouse1 CNGROUP cngroup1",
        };
        for (String sqlText : notForced) {
            AlterSystemStmt stmt =
                    (AlterSystemStmt) SqlParser.parseSingleStatement(sqlText, SqlModeHelper.MODE_DEFAULT);
            DropComputeNodeClause plain = (DropComputeNodeClause) stmt.getAlterClause();
            Assertions.assertFalse(plain.isForce(), sqlText);

            stmt = (AlterSystemStmt) SqlParser.parseSingleStatement(sqlText + " FORCE", SqlModeHelper.MODE_DEFAULT);
            DropComputeNodeClause forced = (DropComputeNodeClause) stmt.getAlterClause();
            Assertions.assertTrue(forced.isForce(), sqlText);
            // FORCE changes nothing else
            Assertions.assertEquals(plain.getHostPorts(), forced.getHostPorts());
            Assertions.assertEquals(plain.getWarehouse(), forced.getWarehouse());
            Assertions.assertEquals(plain.getCNGroupName(), forced.getCNGroupName());
        }

        // the constructors that take no FORCE
        Assertions.assertFalse(new DropComputeNodeClause(List.of("backend01:9010"), "warehouse1").isForce());
        Assertions.assertFalse(
                new DropComputeNodeClause(List.of("backend01:9010"), "warehouse1", "", NodePosition.ZERO).isForce());
        Assertions.assertTrue(
                new DropComputeNodeClause(List.of("backend01:9010"), "warehouse1", "", true, NodePosition.ZERO).isForce());

        // FORCE comes last
        Assertions.assertThrows(ParsingException.class, () -> SqlParser.parseSingleStatement(
                "ALTER SYSTEM DROP COMPUTE NODE 'backend01:9010' FORCE FROM WAREHOUSE warehouse1",
                SqlModeHelper.MODE_DEFAULT));
    }
}
