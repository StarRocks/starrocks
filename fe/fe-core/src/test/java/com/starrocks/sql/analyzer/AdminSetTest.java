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

import com.starrocks.common.util.CredentialMask;
import com.starrocks.sql.ast.AdminSetReplicaStatusStmt;
import com.starrocks.sql.ast.AdminSetReplicaStatusStmt.ReplicaTarget;
import com.starrocks.sql.ast.ReplicaStatus;
import com.starrocks.sql.formatter.AST2SQLVisitor;
import com.starrocks.sql.formatter.AST2StringVisitor;
import com.starrocks.sql.formatter.FormatOptions;
import com.starrocks.sql.parser.SqlParser;
import com.starrocks.utframe.UtFrameUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static com.starrocks.sql.analyzer.AnalyzeTestUtil.analyzeFail;
import static com.starrocks.sql.analyzer.AnalyzeTestUtil.analyzeSuccess;

public class AdminSetTest {
    @BeforeAll
    public static void beforeClass() throws Exception {
        UtFrameUtils.createMinStarRocksCluster();
        AnalyzeTestUtil.init();
    }

    @Test
    public void testAdminSetConfig() {
        analyzeSuccess("admin set frontend config(\"alter_table_timeout_second\" = \"60\");");
        analyzeFail("admin set frontend config;", "Getting syntax error at line 1, column 25. " +
                "Detail message: Unexpected input ';', the most similar input is {'('}.");
    }

    @Test
    public void testAdminSetReplicaStatus() {
        AdminSetReplicaStatusStmt stmt = (AdminSetReplicaStatusStmt) analyzeSuccess(
                "admin set replica status properties(\"tablet_id\" = \"10003\",\"backend_id\" = \"10001\",\"status\" = \"ok\");");
        Assertions.assertEquals(10003, stmt.getTabletId());
        Assertions.assertEquals(10001, stmt.getBackendId());
        Assertions.assertEquals("OK", stmt.getStatus().name());

        analyzeFail("admin set replica status properties(\"backend_id\" = \"10001\",\"status\" = \"ok\");",
                "Getting analyzing error from line 1, column 59 to line 1, column 70. Detail message: " +
                        "Missing necessary properties 'TABLET_ID, BACKEND_ID and STATUS'.");
        analyzeFail("admin set replica status properties(\"tablet_id\" = \"10003\",\"status\" = \"ok\");",
                "Getting analyzing error from line 1, column 58 to line 1, column 69. Detail message: " +
                        "Missing necessary properties 'TABLET_ID, BACKEND_ID and STATUS'.");
        analyzeFail("admin set replica status properties(\"tablet_id\" = \"10003\",\"backend_id\" = \"10001\");",
                "Getting analyzing error from line 1, column 58 to line 1, column 73. Detail message: " +
                        "Missing necessary properties 'TABLET_ID, BACKEND_ID and STATUS'.");
        analyzeFail("admin set replica status " +
                        "properties(\"tablet_id\" = \"10003\",\"backend_id\" = \"10001\",\"status\" = \"MISSING\");",
                "Getting analyzing error from line 1, column 81 to line 1, column 92. Detail message: " +
                        "Invalid replica status value 'MISSING'.");
        analyzeFail("Getting analyzing error from line 1, column 36 to line 1, column 55. Detail message: " +
                "Unsupported properties 'unknown_config'.");
    }
    @Test
    public void testAdminSetBatchReplicaStatus() {
        String prefix = "ADMIN SET REPLICA STATUS FOR REPLICAS ";
        AdminSetReplicaStatusStmt stmt = (AdminSetReplicaStatusStmt) analyzeSuccess(
                prefix + "((1, 2), (3, 4), (1, 4)) TO bAd");
        Assertions.assertEquals(List.of(new ReplicaTarget(1, 2), new ReplicaTarget(3, 4),
                new ReplicaTarget(1, 4)), stmt.getReplicaTargets());
        Assertions.assertEquals(ReplicaStatus.BAD, stmt.getStatus());
        stmt = (AdminSetReplicaStatusStmt) analyzeSuccess(prefix + "((1, 9223372036854775807)) TO oK");
        Assertions.assertEquals(ReplicaStatus.OK, stmt.getStatus());
        Assertions.assertEquals(Long.MAX_VALUE, stmt.getReplicaTargets().get(0).backendId());

        analyzeFail(prefix + "() TO OK");
        analyzeFail(prefix + "((1, 2)) TO MISSING");
        analyzeFail(prefix + "((1, 2), (1, 2)) TO BAD", "Duplicate replica target");
        analyzeFail(prefix + "((0, 2)) TO BAD", "IDs must be positive");
        analyzeFail(prefix + "((2, 0)) TO BAD", "IDs must be positive");
        analyzeFail(prefix + "((-1, 2)) TO OK", "IDs must be positive");
        analyzeFail(prefix + "((2, -1)) TO OK", "IDs must be positive");
        analyzeFail(prefix + "((2, 9223372036854775808)) TO OK", "must fit in a signed 64-bit integer");

        int limit = 100;
        String pairs = IntStream.rangeClosed(1, limit).mapToObj(i -> "(" + i + ", 1)")
                .collect(Collectors.joining(", "));
        stmt = (AdminSetReplicaStatusStmt) analyzeSuccess(prefix + "(" + pairs + ") TO OK");
        Assertions.assertEquals(limit, stmt.getReplicaTargets().size());
        analyzeFail(prefix + "(" + pairs + ", (" + (limit + 1) + ", 1)) TO OK", "At most " + limit);
        String thousandPairs = IntStream.rangeClosed(1, 1000).mapToObj(i -> "(" + i + ", 1)")
                .collect(Collectors.joining(", "));
        analyzeFail(prefix + "(" + thousandPairs + ") TO OK", "At most " + limit);
    }

    @Test
    public void testAdminSetReplicaStatusFormatRoundTrip() {
        String fallback = "SELECT 1; SELECT 2";
        for (String sql : List.of(
                "admin set replica status properties ('TABLET_ID'='10', 'backend_id'='20', 'status'='oK')",
                "admin set replica status for replicas ((10, 20), (30, 40)) to bAd")) {
            AdminSetReplicaStatusStmt parsed = (AdminSetReplicaStatusStmt) SqlParser.parse(sql, 0).get(0);
            AdminSetReplicaStatusStmt expected = (AdminSetReplicaStatusStmt) analyzeSuccess(sql);
            String desensitized = AstToSQLBuilder.toDesensitizedSQL(parsed);
            Assertions.assertEquals(expected.isBatch()
                            ? "ADMIN SET REPLICA STATUS FOR REPLICAS ((?, ?), ...) TO BAD"
                            : "ADMIN SET REPLICA STATUS PROPERTIES (...)",
                    desensitized);
            String formattedSql = AstToSQLBuilder.toSQLOrDefault(parsed, fallback);
            Assertions.assertNotEquals(fallback, formattedSql);
            for (String formatted : List.of(formattedSql, AstToStringBuilder.toString(parsed))) {
                AdminSetReplicaStatusStmt reparsed = (AdminSetReplicaStatusStmt) analyzeSuccess(formatted);
                Assertions.assertEquals(expected.isBatch(), reparsed.isBatch());
                Assertions.assertEquals(expected.getStatus(), reparsed.getStatus());
                if (expected.isBatch()) {
                    Assertions.assertEquals(expected.getReplicaTargets(), reparsed.getReplicaTargets());
                } else {
                    Assertions.assertEquals(expected.getTabletId(), reparsed.getTabletId());
                    Assertions.assertEquals(expected.getBackendId(), reparsed.getBackendId());
                }
            }
        }
    }

    @Test
    public void testAdminSetReplicaStatusFormatHideCredential() {
        // Keep the unsupported property in the parse-only AST to exercise formatting before analysis.
        String sql = "ADMIN SET REPLICA STATUS PROPERTIES ('password' = 'a''b\\\\c', 'tablet_id' = '10')";
        AdminSetReplicaStatusStmt parsed = (AdminSetReplicaStatusStmt) SqlParser.parse(sql, 0).get(0);
        Assertions.assertEquals("a'b\\c", parsed.getProperties().getPropertyValue("password"));
        for (boolean hideCredential : List.of(true, false)) {
            FormatOptions options = FormatOptions.allEnable().setEnableDigest(false).setHideCredential(hideCredential);
            for (String formatted : List.of(AST2StringVisitor.withOptions(options).visit(parsed),
                    AST2SQLVisitor.withOptions(options).visit(parsed))) {
                AdminSetReplicaStatusStmt reparsed = (AdminSetReplicaStatusStmt) SqlParser.parse(formatted, 0).get(0);
                String password = hideCredential ? CredentialMask.SHORT : parsed.getProperties().getPropertyValue("password");
                Assertions.assertEquals(password, reparsed.getProperties().getPropertyValue("password"));
                Assertions.assertEquals("10", reparsed.getProperties().getPropertyValue("tablet_id"));
            }
        }
    }
}
