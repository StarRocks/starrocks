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

public class DecommissionComputeNodeClauseTest {

    @Test
    public void testDecommissionComputeNode() {
        String sqlText = "ALTER SYSTEM DECOMMISSION COMPUTE NODE \"cn01:9050\"";
        AlterSystemStmt stmt = (AlterSystemStmt) SqlParser.parseSingleStatement(sqlText, SqlModeHelper.MODE_DEFAULT);
        Assertions.assertInstanceOf(DecommissionComputeNodeClause.class, stmt.getAlterClause());
        DecommissionComputeNodeClause clause = (DecommissionComputeNodeClause) stmt.getAlterClause();
        Assertions.assertEquals(List.of("cn01:9050"), clause.getHostPorts());
        // filled by the analyzer
        Assertions.assertTrue(clause.getHostPortPairs().isEmpty());
    }

    @Test
    public void testDecommissionMultipleComputeNodes() {
        String sqlText = "alter system decommission compute node 'cn01:9050', \"cn02:9051\", '192.168.1.3:9052'";
        AlterSystemStmt stmt = (AlterSystemStmt) SqlParser.parseSingleStatement(sqlText, SqlModeHelper.MODE_DEFAULT);
        DecommissionComputeNodeClause clause = (DecommissionComputeNodeClause) stmt.getAlterClause();
        Assertions.assertEquals(List.of("cn01:9050", "cn02:9051", "192.168.1.3:9052"), clause.getHostPorts());
    }

    @Test
    public void testDecommissionComputeNodeToAndExclude() {
        AlterSystemStmt stmt = (AlterSystemStmt) SqlParser.parseSingleStatement(
                "ALTER SYSTEM DECOMMISSION COMPUTE NODE \"cn01:9050\", \"cn02:9050\" TO \"cn03:9050\", 'cn04:9050' "
                        + "EXCLUDE \"cn05:9050\"", SqlModeHelper.MODE_DEFAULT);
        DecommissionComputeNodeClause clause = (DecommissionComputeNodeClause) stmt.getAlterClause();
        Assertions.assertEquals(List.of("cn01:9050", "cn02:9050"), clause.getHostPorts());
        Assertions.assertEquals(List.of("cn03:9050", "cn04:9050"), clause.getTargetHostPorts());
        Assertions.assertEquals(List.of("cn05:9050"), clause.getExcludeHostPorts());
        // filled by the analyzer
        Assertions.assertTrue(clause.getTargetHostPortPairs().isEmpty());
        Assertions.assertTrue(clause.getExcludeHostPortPairs().isEmpty());

        stmt = (AlterSystemStmt) SqlParser.parseSingleStatement(
                "alter system decommission compute node 'cn01:9050' to 'cn03:9050'", SqlModeHelper.MODE_DEFAULT);
        clause = (DecommissionComputeNodeClause) stmt.getAlterClause();
        Assertions.assertEquals(List.of("cn01:9050"), clause.getHostPorts());
        Assertions.assertEquals(List.of("cn03:9050"), clause.getTargetHostPorts());
        Assertions.assertTrue(clause.getExcludeHostPorts().isEmpty());

        stmt = (AlterSystemStmt) SqlParser.parseSingleStatement(
                "alter system decommission compute node 'cn01:9050' exclude 'cn05:9050', 'cn06:9050'",
                SqlModeHelper.MODE_DEFAULT);
        clause = (DecommissionComputeNodeClause) stmt.getAlterClause();
        Assertions.assertEquals(List.of("cn01:9050"), clause.getHostPorts());
        Assertions.assertTrue(clause.getTargetHostPorts().isEmpty());
        Assertions.assertEquals(List.of("cn05:9050", "cn06:9050"), clause.getExcludeHostPorts());

        // without TO and EXCLUDE both lists are empty
        clause = new DecommissionComputeNodeClause(List.of("cn01:9050"));
        Assertions.assertTrue(clause.getTargetHostPorts().isEmpty());
        Assertions.assertTrue(clause.getExcludeHostPorts().isEmpty());
    }

    @Test
    public void testDecommissionBackendIsNotAComputeNodeClause() {
        String sqlText = "ALTER SYSTEM DECOMMISSION BACKEND \"be01:9050\"";
        AlterSystemStmt stmt = (AlterSystemStmt) SqlParser.parseSingleStatement(sqlText, SqlModeHelper.MODE_DEFAULT);
        Assertions.assertInstanceOf(DecommissionBackendClause.class, stmt.getAlterClause());
    }

    @Test
    public void testDecommissionComputeNodeBadStatement() {
        String[] bad = {
                "ALTER SYSTEM DECOMMISSION COMPUTE NODE",
                "ALTER SYSTEM DECOMMISSION COMPUTE \"cn01:9050\"",
                "ALTER SYSTEM DECOMMISSION COMPUTE NODE cn01",
                "ALTER SYSTEM DECOMMISSION COMPUTE NODE \"cn01:9050\" \"cn02:9050\"",
                // no warehouse and no FORCE: the node is found by its address, and the statement never drops it
                "ALTER SYSTEM DECOMMISSION COMPUTE NODE \"cn01:9050\" FROM WAREHOUSE warehouse1",
                "ALTER SYSTEM DECOMMISSION COMPUTE NODE \"cn01:9050\" FORCE",
                "ALTER SYSTEM DECOMMISSION COMPUTE NODE \"cn01:9050\" TO",
                "ALTER SYSTEM DECOMMISSION COMPUTE NODE \"cn01:9050\" EXCLUDE",
                "ALTER SYSTEM DECOMMISSION COMPUTE NODE \"cn01:9050\" TO cn02",
                // TO comes before EXCLUDE, and each at most once
                "ALTER SYSTEM DECOMMISSION COMPUTE NODE \"cn01:9050\" EXCLUDE \"cn02:9050\" TO \"cn03:9050\"",
                "ALTER SYSTEM DECOMMISSION COMPUTE NODE \"cn01:9050\" TO \"cn02:9050\" TO \"cn03:9050\"",
        };
        for (String sqlText : bad) {
            Assertions.assertThrows(ParsingException.class,
                    () -> SqlParser.parseSingleStatement(sqlText, SqlModeHelper.MODE_DEFAULT), sqlText);
        }
    }

    @Test
    public void testVisitor() {
        DecommissionComputeNodeClause clause = new DecommissionComputeNodeClause(List.of("cn01:9050"));
        Assertions.assertEquals(List.of("cn01:9050"), clause.getHostPorts());

        // a visitor that only knows compute node clauses still gets it
        AstVisitor<String, Void> fallback = new AstVisitor<>() {
            @Override
            public String visitComputeNodeClause(ComputeNodeClause computeNodeClause, Void context) {
                return "computeNodeClause";
            }
        };
        Assertions.assertEquals("computeNodeClause", clause.accept(fallback, null));

        AstVisitor<String, Void> specific = new AstVisitor<>() {
            @Override
            public String visitDecommissionComputeNodeClause(DecommissionComputeNodeClause c, Void context) {
                return "decommissionComputeNodeClause";
            }
        };
        Assertions.assertEquals("decommissionComputeNodeClause", clause.accept(specific, null));
    }

    @Test
    public void testCancelDecommissionComputeNode() {
        String sqlText = "CANCEL DECOMMISSION COMPUTE NODE \"cn01:9050\", 'cn02:9051'";
        CancelAlterSystemStmt stmt =
                (CancelAlterSystemStmt) SqlParser.parseSingleStatement(sqlText, SqlModeHelper.MODE_DEFAULT);
        Assertions.assertTrue(stmt.isComputeNode());
        Assertions.assertEquals(List.of("cn01:9050", "cn02:9051"), stmt.getHostPorts());
    }

    @Test
    public void testCancelDecommissionBackendIsNotComputeNode() {
        String sqlText = "CANCEL DECOMMISSION BACKEND \"be01:9050\", 'be02:9051'";
        CancelAlterSystemStmt stmt =
                (CancelAlterSystemStmt) SqlParser.parseSingleStatement(sqlText, SqlModeHelper.MODE_DEFAULT);
        Assertions.assertFalse(stmt.isComputeNode());
        Assertions.assertEquals(List.of("be01:9050", "be02:9051"), stmt.getHostPorts());

        // the constructors that take no node kind mean a backend
        Assertions.assertFalse(new CancelAlterSystemStmt(List.of("be01:9050")).isComputeNode());
        Assertions.assertFalse(new CancelAlterSystemStmt(List.of("be01:9050"), NodePosition.ZERO).isComputeNode());
        Assertions.assertTrue(new CancelAlterSystemStmt(List.of("cn01:9050"), true, NodePosition.ZERO).isComputeNode());
    }

    @Test
    public void testCancelDecommissionBadStatement() {
        String[] bad = {
                "CANCEL DECOMMISSION COMPUTE NODE",
                "CANCEL DECOMMISSION COMPUTE \"cn01:9050\"",
                "CANCEL DECOMMISSION NODE \"cn01:9050\"",
                "CANCEL DECOMMISSION BACKEND COMPUTE NODE \"cn01:9050\"",
                "CANCEL DECOMMISSION \"cn01:9050\"",
        };
        for (String sqlText : bad) {
            Assertions.assertThrows(ParsingException.class,
                    () -> SqlParser.parseSingleStatement(sqlText, SqlModeHelper.MODE_DEFAULT), sqlText);
        }
    }
}
