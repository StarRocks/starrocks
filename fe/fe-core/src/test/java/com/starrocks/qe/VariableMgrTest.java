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

// This file is based on code available under the Apache license here:
//   https://github.com/apache/incubator-doris/blob/master/fe/fe-core/src/test/java/org/apache/doris/qe/VariableMgrTest.java

// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package com.starrocks.qe;

import com.google.common.collect.Lists;
import com.google.gson.annotations.SerializedName;
import com.starrocks.common.DdlException;
import com.starrocks.common.StarRocksException;
import com.starrocks.persist.GlobalVarPersistInfo;
import com.starrocks.persist.metablock.SRMetaBlockID;
import com.starrocks.persist.metablock.SRMetaBlockWriter;
import com.starrocks.sql.analyzer.ExpressionAnalyzer;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.analyzer.SetStmtAnalyzer;
import com.starrocks.sql.ast.SetStmt;
import com.starrocks.sql.ast.SetType;
import com.starrocks.sql.ast.SystemVariable;
import com.starrocks.sql.ast.expression.FloatLiteral;
import com.starrocks.sql.ast.expression.IntLiteral;
import com.starrocks.sql.ast.expression.StringLiteral;
import com.starrocks.sql.ast.expression.VariableExpr;
import com.starrocks.type.IntegerType;
import com.starrocks.utframe.UtFrameUtils;
import com.starrocks.utframe.UtFrameUtils.PseudoImage;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertThrows;

public class VariableMgrTest {
    private static final Logger LOG = LoggerFactory.getLogger(VariableMgrTest.class);


    @BeforeEach
    public void setUp() {
        // Initialize test environment
        UtFrameUtils.setUpForPersistTest();
    }

    @AfterEach
    public void tearDown() {
        UtFrameUtils.tearDownForPersisTest();
    }

    @Test
    public void testBroadcastCostMultiplierSettings() throws Exception {
        String name = SessionVariable.BROADCAST_MEM_EXCEEDED_PENALTY_FACTOR;
        double maxMultiplier = SessionVariable.MAX_BROADCAST_MEM_EXCEEDED_PENALTY_FACTOR;
        for (SetType scope : List.of(SetType.SESSION, SetType.GLOBAL)) {
            VariableMgr variableMgr = new VariableMgr();
            SessionVariable session = variableMgr.newSessionVariable();
            Assertions.assertTrue(variableMgr.dump(scope, session, null).stream()
                    .anyMatch(row -> row.get(0).equals(name) && row.get(1).equals("1000.0")));
            for (double value : new double[] {1.0, 2.5, 10.0, 1000.0, Math.nextDown(maxMultiplier), maxMultiplier}) {
                SystemVariable variable = new SystemVariable(scope, name, new FloatLiteral(value));
                SetStmtAnalyzer.analyze(new SetStmt(List.of(variable)), null);
                variableMgr.setSystemVariable(session, variable, false);
                Assertions.assertEquals(value, session.getBroadcastMemExceededPenaltyFactor());
                Assertions.assertEquals(scope == SetType.GLOBAL ? value : 1000.0,
                        variableMgr.newSessionVariable().getBroadcastMemExceededPenaltyFactor());
                Assertions.assertEquals(SessionVariable.DEFAULT_EXEC_MEM_LIMIT, session.getMaxExecMemByte());
            }

            variableMgr.applySessionVariable(Map.of(name, "2.5"), session);
            Assertions.assertEquals(2.5, session.getBroadcastMemExceededPenaltyFactor());
            double globalValue = variableMgr.newSessionVariable().getBroadcastMemExceededPenaltyFactor();
            for (String value : List.of("0", "-1", "0.999", Double.toString(Math.nextUp(maxMultiplier)),
                    Double.toString(maxMultiplier + 1), Double.toString(Double.MAX_VALUE),
                    "NaN", "Infinity", "-Infinity", "1e309", "invalid")) {
                SystemVariable variable = new SystemVariable(scope, name, new StringLiteral(value));
                SemanticException error = Assertions.assertThrows(SemanticException.class,
                        () -> SetStmtAnalyzer.analyze(new SetStmt(List.of(variable)), null));
                Assertions.assertTrue(error.getMessage().contains(name));
                Assertions.assertTrue(error.getMessage().contains("finite number in [1.0, " + maxMultiplier + "]"));
                Assertions.assertThrows(DdlException.class,
                        () -> variableMgr.applySessionVariable(Map.of(name, value), session));
                Assertions.assertEquals(2.5, session.getBroadcastMemExceededPenaltyFactor());
                Assertions.assertEquals(globalValue,
                        variableMgr.newSessionVariable().getBroadcastMemExceededPenaltyFactor());
            }

            SystemVariable reset = new SystemVariable(scope, name, null);
            SetStmtAnalyzer.analyze(new SetStmt(List.of(reset)), null);
            variableMgr.setSystemVariable(session, reset, false);
            Assertions.assertEquals(1000.0, session.getBroadcastMemExceededPenaltyFactor());
        }
    }

    @Test
    public void testBroadcastMemThresholdSettings() throws Exception {
        VariableMgr variableMgr = new VariableMgr();
        SessionVariable session = variableMgr.newSessionVariable();
        String name = SessionVariable.BROADCAST_MEM_THRESHOLD;
        Assertions.assertTrue(variableMgr.dump(SetType.SESSION, session, null).stream()
                .anyMatch(row -> row.get(0).equals(name) && row.get(1).equals("2147483648")));
        for (SetType scope : List.of(SetType.SESSION, SetType.GLOBAL)) {
            for (long value : new long[] {0, 1024, 4294967296L, Long.MAX_VALUE}) {
                SystemVariable variable = new SystemVariable(scope, name, new IntLiteral(value));
                SetStmtAnalyzer.analyze(new SetStmt(List.of(variable)), null);
                variableMgr.setSystemVariable(session, variable, false);
                Assertions.assertEquals(value, session.getBroadcastMemThreshold());
                Assertions.assertEquals(scope == SetType.GLOBAL ? value : 2147483648L,
                        variableMgr.newSessionVariable().getBroadcastMemThreshold());
                Assertions.assertEquals(SessionVariable.DEFAULT_EXEC_MEM_LIMIT, session.getMaxExecMemByte());
            }
        }

        variableMgr.applySessionVariable(Map.of(name, "1024"), session);
        Assertions.assertEquals(1024L, session.getBroadcastMemThreshold());
        for (String value : List.of("-1", "9223372036854775808", "invalid")) {
            for (SetType scope : List.of(SetType.SESSION, SetType.GLOBAL)) {
                SystemVariable variable = new SystemVariable(scope, name, new StringLiteral(value));
                Assertions.assertThrows(SemanticException.class,
                        () -> SetStmtAnalyzer.analyze(new SetStmt(List.of(variable)), null));
            }
            Assertions.assertThrows(DdlException.class,
                    () -> variableMgr.applySessionVariable(Map.of(name, value), session));
            Assertions.assertEquals(1024L, session.getBroadcastMemThreshold());
        }
    }

    @Test
    public void testThriftPlanProtocolSettings() throws Exception {
        String name = SessionVariable.THRIFT_PLAN_PROTOCOL;
        for (SetType scope : List.of(SetType.SESSION, SetType.GLOBAL)) {
            VariableMgr variableMgr = new VariableMgr();
            SessionVariable session = variableMgr.newSessionVariable();
            for (String value : List.of("compact", "json", "binary", "JSON", "Compact", "BINARY")) {
                String expected = value.toLowerCase();
                SystemVariable variable = new SystemVariable(scope, name, new StringLiteral(value));
                SetStmtAnalyzer.analyze(new SetStmt(List.of(variable)), null);
                variableMgr.setSystemVariable(session, variable, false);
                Assertions.assertEquals(expected, session.getThriftPlanProtocol());
                Assertions.assertEquals(scope == SetType.GLOBAL ? expected : "binary",
                        variableMgr.newSessionVariable().getThriftPlanProtocol());
                Assertions.assertTrue(variableMgr.dump(SetType.SESSION, session, null).stream()
                        .anyMatch(row -> row.get(0).equals(name) && row.get(1).equals(expected)));
            }

            // SET_VAR hints and properties do not go through SetStmtAnalyzer
            variableMgr.applySessionVariable(Map.of(name, "JSON"), session);
            Assertions.assertEquals("json", session.getThriftPlanProtocol());
            for (String value : List.of("simple_json", "SIMPLE_JSON", "unknown", "")) {
                SystemVariable variable = new SystemVariable(scope, name, new StringLiteral(value));
                assertThrows(SemanticException.class,
                        () -> SetStmtAnalyzer.analyze(new SetStmt(List.of(variable)), null));
                assertThrows(DdlException.class,
                        () -> variableMgr.applySessionVariable(Map.of(name, value), session));
                Assertions.assertEquals("json", session.getThriftPlanProtocol());
            }
        }
    }

    @Test
    public void testReplayThriftPlanProtocol() throws Exception {
        VariableMgr mgr = new VariableMgr();
        GlobalVarPersistInfo info = new GlobalVarPersistInfo();
        info.setPersistJsonString("{\"thrift_plan_protocol\":\"JSON\"}");
        mgr.replayGlobalVariableV2(info);
        Assertions.assertEquals("json", mgr.newSessionVariable().getThriftPlanProtocol());

        info.setPersistJsonString("{\"thrift_plan_protocol\":\"simple_json\",\"query_timeout\":100}");
        mgr.replayGlobalVariableV2(info);
        Assertions.assertEquals("json", mgr.newSessionVariable().getThriftPlanProtocol());
        Assertions.assertEquals(100, mgr.newSessionVariable().getQueryTimeoutS());
    }

    @Test
    public void testAITopNHybridVariablesVisibility() {
        VariableMgr variableMgr = new VariableMgr();
        for (SetType scope : List.of(SetType.SESSION, SetType.GLOBAL)) {
            SessionVariable session = variableMgr.newSessionVariable();
            Assertions.assertTrue(session.isEnableAITopnPushdown());
            List<List<String>> variables = variableMgr.dump(scope, session, null);
            Assertions.assertFalse(variables.stream().anyMatch(row -> row.get(0).equals("enable_ai_topn_pushdown")),
                    scope + " dump should hide the AI TopN switch by default");
            Assertions.assertTrue(variables.stream().anyMatch(row ->
                    row.get(0).equals("ai_topn_pushdown_max_global_limit") && row.get(1).equals("1000")));
            Assertions.assertFalse(variables.stream().anyMatch(row -> row.get(0).equals("ai_topn_pushdown_max_limit")));

            session.setEnableShowAllVariables(true);
            variables = variableMgr.dump(scope, session, null);
            Assertions.assertTrue(variables.stream().anyMatch(row ->
                    row.get(0).equals("enable_ai_topn_pushdown") && row.get(1).equals("true")));
            Assertions.assertTrue(variables.stream().anyMatch(row ->
                    row.get(0).equals("ai_topn_pushdown_max_global_limit") && row.get(1).equals("1000")));
            Assertions.assertFalse(variables.stream().anyMatch(row -> row.get(0).equals("ai_topn_pushdown_max_limit")));
        }
    }

    @Test
    public void testAITopNSwitchSessionAndGlobalSettings() throws Exception {
        VariableMgr variableMgr = new VariableMgr();
        SessionVariable session = variableMgr.newSessionVariable();
        String name = SessionVariable.ENABLE_AI_TOPN_PUSHDOWN;
        for (SetType scope : List.of(SetType.SESSION, SetType.GLOBAL)) {
            for (boolean value : List.of(false, true)) {
                SystemVariable variable = new SystemVariable(scope, name, new StringLiteral(Boolean.toString(value)));
                SetStmtAnalyzer.analyze(new SetStmt(List.of(variable)), null);
                variableMgr.setSystemVariable(session, variable, false);
                Assertions.assertEquals(value, session.isEnableAITopnPushdown());
                Assertions.assertEquals(scope != SetType.GLOBAL || value,
                        variableMgr.newSessionVariable().isEnableAITopnPushdown());
            }
        }
        variableMgr.applySessionVariable(Map.of(name, "false"), session);
        Assertions.assertFalse(session.isEnableAITopnPushdown());
        Assertions.assertThrows(DdlException.class,
                () -> variableMgr.applySessionVariable(Map.of(name, "invalid"), session));
        Assertions.assertFalse(session.isEnableAITopnPushdown());
    }

    @Test
    public void testAITopNThresholdSessionAndGlobalSettings() throws Exception {
        VariableMgr variableMgr = new VariableMgr();
        SessionVariable session = variableMgr.newSessionVariable();
        String name = SessionVariable.AI_TOPN_PUSHDOWN_MAX_GLOBAL_LIMIT;
        Assertions.assertTrue(variableMgr.dump(SetType.SESSION, session, null).stream()
                .anyMatch(row -> row.get(0).equals(name) && row.get(1).equals("1000")));
        for (SetType scope : List.of(SetType.SESSION, SetType.GLOBAL)) {
            for (long value : new long[] {0, 1, 1000, Long.MAX_VALUE}) {
                SystemVariable variable = new SystemVariable(scope, name, new IntLiteral(value));
                SetStmtAnalyzer.analyze(new SetStmt(List.of(variable)), null);
                variableMgr.setSystemVariable(session, variable, false);
                Assertions.assertEquals(value, session.getAITopnPushdownMaxGlobalLimit());
                Assertions.assertEquals(scope == SetType.GLOBAL ? value : 1000,
                        variableMgr.newSessionVariable().getAITopnPushdownMaxGlobalLimit());
            }
        }
    }

    @Test
    public void testInvalidAITopNThresholdRejectedBeforeGlobalPersistence() {
        for (SetType scope : List.of(SetType.SESSION, SetType.GLOBAL)) {
            for (String value : List.of("-1", "9223372036854775808", "invalid")) {
                SystemVariable variable = new SystemVariable(
                        scope, SessionVariable.AI_TOPN_PUSHDOWN_MAX_GLOBAL_LIMIT, new StringLiteral(value));
                // Reject invalid SET GLOBAL values before VariableMgr can write a journal entry.
                Assertions.assertThrows(SemanticException.class,
                        () -> SetStmtAnalyzer.analyze(new SetStmt(List.of(variable)), null));
            }
        }
    }

    @Test
    public void testAITopNThresholdHintValidation() throws Exception {
        VariableMgr variableMgr = new VariableMgr();
        SessionVariable session = variableMgr.newSessionVariable();
        String name = SessionVariable.AI_TOPN_PUSHDOWN_MAX_GLOBAL_LIMIT;
        variableMgr.applySessionVariable(Map.of(name, "0"), session);
        Assertions.assertEquals(0, session.getAITopnPushdownMaxGlobalLimit());
        for (String value : List.of("-1", "9223372036854775808", "invalid")) {
            Assertions.assertThrows(DdlException.class,
                    () -> variableMgr.applySessionVariable(Map.of(name, value), session));
            Assertions.assertEquals(0, session.getAITopnPushdownMaxGlobalLimit());
        }
    }

    @Test
    public void testNormal() throws IllegalAccessException, NoSuchFieldException, StarRocksException {
        VariableMgr variableMgr = new VariableMgr();
        SessionVariable var = variableMgr.newSessionVariable();
        Assertions.assertEquals(2147483648L, var.getMaxExecMemByte());
        Assertions.assertEquals(300, var.getQueryTimeoutS());
        Assertions.assertEquals(false, var.isEnableProfile());
        Assertions.assertEquals(32L, var.getSqlMode());
        Assertions.assertEquals(true, var.isInnodbReadOnly());

        List<List<String>> rows = variableMgr.dump(SetType.SESSION, var, null);
        Assertions.assertTrue(rows.size() > 5);
        for (List<String> row : rows) {
            if (row.get(0).equalsIgnoreCase("exec_mem_limit")) {
                Assertions.assertEquals("2147483648", row.get(1));
            } else if (row.get(0).equalsIgnoreCase("enable_profile")) {
                Assertions.assertEquals("false", row.get(1));
            } else if (row.get(0).equalsIgnoreCase("query_timeout")) {
                Assertions.assertEquals("300", row.get(1));
            } else if (row.get(0).equalsIgnoreCase("sql_mode")) {
                Assertions.assertEquals("ONLY_FULL_GROUP_BY", row.get(1));
            }
        }

        // Set global variable
        SystemVariable setVar = new SystemVariable(SetType.GLOBAL, "exec_mem_limit", new IntLiteral(12999934L));
        SetStmtAnalyzer.analyze(new SetStmt(Lists.newArrayList(setVar)), null);
        variableMgr.setSystemVariable(var, setVar, false);
        Assertions.assertEquals(12999934L, var.getMaxExecMemByte());
        var = variableMgr.newSessionVariable();
        Assertions.assertEquals(12999934L, var.getMaxExecMemByte());

        SystemVariable setVar2 = new SystemVariable(SetType.GLOBAL, "parallel_fragment_exec_instance_num", new IntLiteral(5L));
        SetStmtAnalyzer.analyze(new SetStmt(Lists.newArrayList(setVar2)), null);
        variableMgr.setSystemVariable(var, setVar2, false);
        Assertions.assertEquals(5L, var.getParallelExecInstanceNum());
        var = variableMgr.newSessionVariable();
        Assertions.assertEquals(5L, var.getParallelExecInstanceNum());

        SystemVariable setVar3 = new SystemVariable(SetType.GLOBAL, "time_zone", new StringLiteral("Asia/Shanghai"));
        SetStmtAnalyzer.analyze(new SetStmt(Lists.newArrayList(setVar3)), null);
        variableMgr.setSystemVariable(var, setVar3, false);
        Assertions.assertEquals("Asia/Shanghai", var.getTimeZone());
        var = variableMgr.newSessionVariable();
        Assertions.assertEquals("Asia/Shanghai", var.getTimeZone());

        setVar3 = new SystemVariable(SetType.GLOBAL, "time_zone", new StringLiteral("CST"));
        SetStmtAnalyzer.analyze(new SetStmt(Lists.newArrayList(setVar3)), null);
        variableMgr.setSystemVariable(var, setVar3, false);
        Assertions.assertEquals("CST", var.getTimeZone());
        var = variableMgr.newSessionVariable();
        Assertions.assertEquals("CST", var.getTimeZone());

        // Set session variable
        setVar = new SystemVariable(SetType.GLOBAL, "exec_mem_limit", new IntLiteral(12999934L));
        SetStmtAnalyzer.analyze(new SetStmt(Lists.newArrayList(setVar)), null);
        variableMgr.setSystemVariable(var, setVar, false);
        Assertions.assertEquals(12999934L, var.getMaxExecMemByte());

        // onlySessionVar
        setVar = new SystemVariable(SetType.GLOBAL, "exec_mem_limit", new IntLiteral(12999935L));
        SetStmtAnalyzer.analyze(new SetStmt(Lists.newArrayList(setVar)), null);
        variableMgr.setSystemVariable(var, setVar, true);
        Assertions.assertEquals(12999935L, var.getMaxExecMemByte());

        setVar3 = new SystemVariable(SetType.SESSION, "time_zone", new StringLiteral("Asia/Jakarta"));
        SetStmtAnalyzer.analyze(new SetStmt(Lists.newArrayList(setVar3)), null);
        variableMgr.setSystemVariable(var, setVar3, false);
        Assertions.assertEquals("Asia/Jakarta", var.getTimeZone());

        // exec_mem_limit in expr style
        setVar = new SystemVariable(SetType.GLOBAL, "exec_mem_limit", new StringLiteral("20G"));
        SetStmtAnalyzer.analyze(new SetStmt(Lists.newArrayList(setVar)), null);
        variableMgr.setSystemVariable(var, setVar, true);
        Assertions.assertEquals(21474836480L, var.getMaxExecMemByte());
        setVar = new SystemVariable(SetType.GLOBAL, "exec_mem_limit", new StringLiteral("20m"));
        SetStmtAnalyzer.analyze(new SetStmt(Lists.newArrayList(setVar)), null);
        variableMgr.setSystemVariable(var, setVar, true);
        Assertions.assertEquals(20971520L, var.getMaxExecMemByte());

        // Get from name
        VariableExpr desc = new VariableExpr("exec_mem_limit");
        Assertions.assertEquals(var.getMaxExecMemByte() + "", variableMgr.getValue(var, desc));

        SystemVariable setVar4 = new SystemVariable(SetType.SESSION, "sql_mode", new StringLiteral(
                SqlModeHelper.encode("PIPES_AS_CONCAT").toString()));
        SetStmtAnalyzer.analyze(new SetStmt(Lists.newArrayList(setVar4)), null);
        variableMgr.setSystemVariable(var, setVar4, false);
        Assertions.assertEquals(2L, var.getSqlMode());

        // Test checkTimeZoneValidAndStandardize
        SystemVariable setVar5 = new SystemVariable(SetType.GLOBAL, "time_zone", new StringLiteral("+8:00"));
        SetStmtAnalyzer.analyze(new SetStmt(Lists.newArrayList(setVar5)), null);
        variableMgr.setSystemVariable(var, setVar5, false);
        Assertions.assertEquals("+08:00", variableMgr.newSessionVariable().getTimeZone());

        SystemVariable setVar6 = new SystemVariable(SetType.GLOBAL, "time_zone", new StringLiteral("8:00"));
        SetStmtAnalyzer.analyze(new SetStmt(Lists.newArrayList(setVar6)), null);
        variableMgr.setSystemVariable(var, setVar6, false);
        Assertions.assertEquals("+08:00", variableMgr.newSessionVariable().getTimeZone());

        SystemVariable setVar7 = new SystemVariable(SetType.GLOBAL, "time_zone", new StringLiteral("-8:00"));
        SetStmtAnalyzer.analyze(new SetStmt(Lists.newArrayList(setVar7)), null);
        variableMgr.setSystemVariable(var, setVar7, false);
        Assertions.assertEquals("-08:00", variableMgr.newSessionVariable().getTimeZone());
    }

    @Test
    public void testInvalidType() {
        assertThrows(SemanticException.class, () -> {
            // Set global variable
            SystemVariable setVar = new SystemVariable(SetType.SESSION, "exec_mem_limit", new StringLiteral("abc"));
            try {
                SetStmtAnalyzer.analyze(new SetStmt(Lists.newArrayList(setVar)), null);
            } catch (Exception e) {
                throw e;
            }
            Assertions.fail("No exception throws.");
        });
    }

    @Test
    public void testInvalidTimeZoneRegion() {
        assertThrows(SemanticException.class, () -> {
            // Set global variable
            // utc should be upper case (UTC)
            SystemVariable setVar = new SystemVariable(SetType.SESSION, "time_zone", new StringLiteral("utc"));
            try {
                SetStmtAnalyzer.analyze(new SetStmt(Lists.newArrayList(setVar)), null);
            } catch (Exception e) {
                throw e;
            }
            Assertions.fail("No exception throws.");
        });
    }

    @Test
    public void testInvalidTimeZoneOffset() {
        assertThrows(SemanticException.class, () -> {
            // Set global variable
            SystemVariable setVar = new SystemVariable(SetType.SESSION, "time_zone", new StringLiteral("+15:00"));
            try {
                SetStmtAnalyzer.analyze(new SetStmt(Lists.newArrayList(setVar)), null);
            } catch (Exception e) {
                throw e;
            }
            Assertions.fail("No exception throws.");
        });
    }

    @Test
    public void testInvalidExecMemLimit() {
        // Set global variable
        String[] values = {"2097151", "1k"};
        for (String value : values) {
            SystemVariable setVar = new SystemVariable(SetType.SESSION, "exec_mem_limit", new StringLiteral(value));
            try {
                SetStmtAnalyzer.analyze(new SetStmt(Lists.newArrayList(setVar)), null);
                Assertions.fail("No exception throws.");
            } catch (Exception e) {
                Assertions.assertEquals("Getting analyzing error. Detail message: exec_mem_limit must be equal " +
                        "or greater than 2097152.", e.getMessage());
            }
        }
    }

    @Test
    public void testBinaryEncodingVariables() throws IllegalAccessException, DdlException {
        VariableMgr variableMgr = new VariableMgr();
        SessionVariable sessionVariable = variableMgr.newSessionVariable();

        SystemVariable formatVar =
                new SystemVariable(SetType.SESSION, SessionVariable.BINARY_ENCODING_FORMAT, new StringLiteral("BASE64"));
        SetStmtAnalyzer.analyze(new SetStmt(Lists.newArrayList(formatVar)), null);
        variableMgr.setSystemVariable(sessionVariable, formatVar, false);
        Assertions.assertEquals("base64", sessionVariable.getBinaryEncodingFormat());

        SystemVariable levelVar =
                new SystemVariable(SetType.SESSION, SessionVariable.BINARY_ENCODING_LEVEL, new StringLiteral("ALL"));
        SetStmtAnalyzer.analyze(new SetStmt(Lists.newArrayList(levelVar)), null);
        variableMgr.setSystemVariable(sessionVariable, levelVar, false);
        Assertions.assertEquals("all", sessionVariable.getBinaryEncodingLevel());

        Assertions.assertThrows(SemanticException.class, () -> {
            SystemVariable invalidFormat =
                    new SystemVariable(SetType.SESSION, SessionVariable.BINARY_ENCODING_FORMAT, new StringLiteral("foo"));
            SetStmtAnalyzer.analyze(new SetStmt(Lists.newArrayList(invalidFormat)), null);
        });

        Assertions.assertThrows(SemanticException.class, () -> {
            SystemVariable invalidLevel =
                    new SystemVariable(SetType.SESSION, SessionVariable.BINARY_ENCODING_LEVEL, new StringLiteral("foo"));
            SetStmtAnalyzer.analyze(new SetStmt(Lists.newArrayList(invalidLevel)), null);
        });
    }

    @Test
    public void testReadOnly() {
        assertThrows(DdlException.class, () -> {
            VariableMgr variableMgr = new VariableMgr();
            VariableExpr desc = new VariableExpr("version_comment");
            LOG.info(variableMgr.getValue(null, desc));

            // Set global variable
            SystemVariable setVar = new SystemVariable(SetType.SESSION, "version_comment", null);
            variableMgr.setSystemVariable(null, setVar, false);
            Assertions.fail("No exception throws.");
        });
    }

    @Test
    public void testDumpInvisible() {
        VariableMgr variableMgr = new VariableMgr();
        SessionVariable sv = new SessionVariable();
        List<List<String>> vars = variableMgr.dump(SetType.SESSION, sv, null);
        Assertions.assertFalse(vars.toString().contains("enable_show_all_variables"));
        Assertions.assertFalse(vars.toString().contains("cbo_use_correlated_join_estimate"));

        sv.setEnableShowAllVariables(true);
        vars = variableMgr.dump(SetType.SESSION, sv, null);
        Assertions.assertTrue(vars.toString().contains("cbo_use_correlated_join_estimate"));

        vars = variableMgr.dump(SetType.SESSION, null, null);
        List<List<String>> vars1 = variableMgr.dump(SetType.GLOBAL, null, null);
        Assertions.assertTrue(vars.size() < vars1.size());

        List<List<String>> vars2 = variableMgr.dump(SetType.SESSION, null, null);
        Assertions.assertTrue(vars.size() == vars2.size());
    }

    @Test
    public void testWarehouseVar() {
        SystemVariable systemVariable =
                new SystemVariable(SetType.GLOBAL, SessionVariable.WAREHOUSE_NAME, new StringLiteral("warehouse_1"));
        VariableMgr variableMgr = new VariableMgr();
        try {
            variableMgr.setSystemVariable(null, systemVariable, false);
        } catch (DdlException e) {
            Assertions.assertEquals("Variable 'warehouse' is a SESSION variable and can't be used with SET GLOBAL",
                    e.getMessage());
        }
    }

    @Test
    public void testAITopNVariablesReplayAndImagePersist() throws Exception {
        VariableMgr mgr = new VariableMgr();
        GlobalVarPersistInfo info = new GlobalVarPersistInfo();
        info.setPersistJsonString("{\"enable_ai_topn_pushdown\":false,\"ai_topn_pushdown_max_global_limit\":0}");
        mgr.replayGlobalVariableV2(info);
        Assertions.assertFalse(mgr.newSessionVariable().isEnableAITopnPushdown());
        Assertions.assertEquals(0, mgr.newSessionVariable().getAITopnPushdownMaxGlobalLimit());

        PseudoImage image = new PseudoImage();
        mgr.save(image.getImageWriter());
        VariableMgr restored = new VariableMgr();
        restored.load(image.getMetaBlockReader());
        Assertions.assertFalse(restored.newSessionVariable().isEnableAITopnPushdown());
        Assertions.assertEquals(0, restored.newSessionVariable().getAITopnPushdownMaxGlobalLimit());
    }

    @Test
    public void testImagePersist() throws Exception {
        VariableMgr mgr = new VariableMgr();
        GlobalVarPersistInfo info = new GlobalVarPersistInfo();
        info.setPersistJsonString("{\"query_timeout\":100}");
        mgr.replayGlobalVariableV2(info);

        PseudoImage image = new PseudoImage();
        mgr.save(image.getImageWriter());

        VariableMgr mgr2 = new VariableMgr();
        mgr2.load(image.getMetaBlockReader());

        Assertions.assertEquals(100, mgr2.getDefaultSessionVariable().getQueryTimeoutS());
    }

    @Test
    public void testCboCteReferenceReuseThresholdAcceptsNegative() throws Exception {
        SessionVariable sessionVariable = variableMgr.newSessionVariable();
        SystemVariable setVar = new SystemVariable(SetType.SESSION,
                SessionVariable.CBO_CTE_MAX_NUM_REFERENCE_FORCE_REUSE, new IntLiteral(-1L));
        SetStmtAnalyzer.analyze(new SetStmt(Lists.newArrayList(setVar)), null);

        variableMgr.setSystemVariable(sessionVariable, setVar, true);
        Assertions.assertEquals(-1, sessionVariable.getCboCTEMaxNumReferenceForceReuse());

        sessionVariable.setCboCTEMaxNumReferenceForceReuse(-2);
        Assertions.assertEquals(-2, sessionVariable.getCboCTEMaxNumReferenceForceReuse());
    }

    @Test
    public void testEnableAdaptiveSinkDopDefaultIsTrue() {
        VariableMgr mgr = new VariableMgr();
        Assertions.assertTrue(mgr.getDefaultSessionVariable().getEnableAdaptiveSinkDop());
        Assertions.assertTrue(mgr.newSessionVariable().getEnableAdaptiveSinkDop());
    }

    @Test
    public void testPersistedEnableAdaptiveSinkDopOverridesDefault() throws Exception {
        // A cluster upgraded from v2.4 or earlier persisted enable_adaptive_sink_dop=false in its image.
        // The persisted value must keep winning over the code default (true).
        PseudoImage image = new PseudoImage();
        SRMetaBlockWriter writer = image.getImageWriter().getBlockWriter(SRMetaBlockID.VARIABLE_MGR, 1 + 1 + 1);
        writer.writeInt(1);
        writer.writeJson(new PersistedVariable(SessionVariable.ENABLE_ADAPTIVE_SINK_DOP, "false"));
        writer.writeInt(0);
        writer.close();

        VariableMgr mgr = new VariableMgr();
        mgr.load(image.getMetaBlockReader());
        Assertions.assertFalse(mgr.getDefaultSessionVariable().getEnableAdaptiveSinkDop());
        Assertions.assertFalse(mgr.newSessionVariable().getEnableAdaptiveSinkDop());

        // The value survives another checkpoint.
        PseudoImage image2 = new PseudoImage();
        mgr.save(image2.getImageWriter());
        VariableMgr restored = new VariableMgr();
        restored.load(image2.getMetaBlockReader());
        Assertions.assertFalse(restored.newSessionVariable().getEnableAdaptiveSinkDop());
    }

    @Test
    public void testImageWithoutEnableAdaptiveSinkDopUsesDefault() throws Exception {
        // An image written by a version that did not know the variable falls back to the code default.
        PseudoImage image = new PseudoImage();
        SRMetaBlockWriter writer = image.getImageWriter().getBlockWriter(SRMetaBlockID.VARIABLE_MGR, 1 + 1 + 1);
        writer.writeInt(1);
        writer.writeJson(new PersistedVariable(SessionVariable.QUERY_TIMEOUT, "100"));
        writer.writeInt(0);
        writer.close();

        VariableMgr mgr = new VariableMgr();
        mgr.load(image.getMetaBlockReader());
        Assertions.assertEquals(100, mgr.newSessionVariable().getQueryTimeoutS());
        Assertions.assertTrue(mgr.newSessionVariable().getEnableAdaptiveSinkDop());
    }

    @Test
    public void testResetEnableAdaptiveSinkDopToDefaultIgnoresPersistedValue() throws Exception {
        // `SET [GLOBAL] enable_adaptive_sink_dop = DEFAULT` resolves to the code default (true), not to the
        // value persisted in the image. A cluster holding a persisted false switches to true after the reset.
        String name = SessionVariable.ENABLE_ADAPTIVE_SINK_DOP;
        for (SetType scope : List.of(SetType.SESSION, SetType.GLOBAL)) {
            PseudoImage image = new PseudoImage();
            SRMetaBlockWriter writer = image.getImageWriter().getBlockWriter(SRMetaBlockID.VARIABLE_MGR, 1 + 1 + 1);
            writer.writeInt(1);
            writer.writeJson(new PersistedVariable(name, "false"));
            writer.writeInt(0);
            writer.close();

            VariableMgr mgr = new VariableMgr();
            mgr.load(image.getMetaBlockReader());
            SessionVariable session = mgr.newSessionVariable();
            Assertions.assertFalse(session.getEnableAdaptiveSinkDop());
            Assertions.assertEquals("true", mgr.getDefaultValue(name));
            // SHOW VERBOSE VARIABLES reports the code default and marks the persisted false as changed.
            Assertions.assertTrue(mgr.dump(SetType.VERBOSE, session, null).stream()
                    .anyMatch(row -> row.get(0).equals(name) && row.get(1).equals("false")
                            && row.get(2).equals("true") && row.get(3).equals("1")));

            SystemVariable reset = new SystemVariable(scope, name, null);
            SetStmtAnalyzer.analyze(new SetStmt(List.of(reset)), null);
            mgr.setSystemVariable(session, reset, false);
            Assertions.assertTrue(session.getEnableAdaptiveSinkDop());
            Assertions.assertEquals(scope == SetType.GLOBAL,
                    mgr.newSessionVariable().getEnableAdaptiveSinkDop());
        }
    }

    // Same layout as VariableMgr.VariableInfo, used to write an image as a newer build would.
    private static class PersistedVariable {
        @SerializedName(value = "n")
        private String name;
        @SerializedName(value = "v")
        private String variable;

        PersistedVariable(String name, String variable) {
            this.name = name;
            this.variable = variable;
        }
    }

    @Test
    public void testImageLoadKeepsCurrentValueOfRejectedVariable() throws Exception {
        int globalConcurrencyLimit = GlobalVariable.getQueryQueueConcurrencyLimit();

        PseudoImage image = new PseudoImage();
        SRMetaBlockWriter writer = image.getImageWriter().getBlockWriter(SRMetaBlockID.VARIABLE_MGR, 1 + 2 + 1 + 1);
        writer.writeInt(2);
        writer.writeJson(new PersistedVariable(SessionVariable.LARGE_DECIMAL_UNDERLYING_TYPE, "future_type"));
        writer.writeJson(new PersistedVariable(SessionVariable.QUERY_TIMEOUT, "100"));
        writer.writeInt(1);
        writer.writeJson(new PersistedVariable(GlobalVariable.QUERY_QUEUE_CONCURRENCY_LIMIT, "not_a_number"));
        writer.close();

        VariableMgr mgr = new VariableMgr();
        mgr.load(image.getMetaBlockReader());

        SessionVariable sv = mgr.newSessionVariable();
        Assertions.assertEquals(SessionVariableConstants.PANIC, sv.getLargeDecimalUnderlyingType());
        Assertions.assertEquals(100, sv.getQueryTimeoutS());
        Assertions.assertEquals(globalConcurrencyLimit, GlobalVariable.getQueryQueueConcurrencyLimit());
    }

    @Test
    public void testReplayKeepsCurrentValueOfRejectedVariable() throws Exception {
        VariableMgr mgr = new VariableMgr();
        GlobalVarPersistInfo info = new GlobalVarPersistInfo();
        info.setPersistJsonString("{\"large_decimal_underlying_type\":\"future_type\",\"query_timeout\":100}");
        mgr.replayGlobalVariableV2(info);

        SessionVariable sv = mgr.newSessionVariable();
        Assertions.assertEquals(SessionVariableConstants.PANIC, sv.getLargeDecimalUnderlyingType());
        Assertions.assertEquals(100, sv.getQueryTimeoutS());
    }

    @Test
    public void testAutoCommit() throws Exception {
        VariableExpr desc = new VariableExpr("autocommit");
        ExpressionAnalyzer.analyzeExpressionIgnoreSlot(desc, UtFrameUtils.createDefaultCtx());

        Assertions.assertEquals("autocommit", desc.getName());
        Assertions.assertEquals(IntegerType.BIGINT, desc.getType());
        Assertions.assertEquals((long) desc.getValue(), 1);
    }
}
