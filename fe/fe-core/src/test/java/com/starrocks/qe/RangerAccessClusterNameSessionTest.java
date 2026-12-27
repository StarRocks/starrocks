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
package com.starrocks.qe;

import com.starrocks.authentication.AuthenticationMgr;
import com.starrocks.authentication.UserProperty;
import com.starrocks.catalog.UserIdentity;
import com.starrocks.common.Config;
import com.starrocks.common.DdlException;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.analyzer.TaskAnalyzer;
import com.starrocks.sql.ast.ExecuteAsStmt;
import com.starrocks.sql.ast.SetListItem;
import com.starrocks.sql.ast.SetStmt;
import com.starrocks.sql.ast.SetType;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.ast.SystemVariable;
import com.starrocks.sql.ast.UserRef;
import com.starrocks.sql.ast.expression.StringLiteral;
import com.starrocks.sql.parser.SqlParser;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Who may set the session variable ranger_access_cluster_name, and that nothing else (SET_VAR hint,
 * user properties, EXECUTE AS) changes it.
 */
public class RangerAccessClusterNameSessionTest {
    private static final String VAR = SessionVariable.RANGER_ACCESS_CLUSTER_NAME;
    private String savedSetters;

    @BeforeEach
    public void setUp() {
        savedSetters = Config.ranger_access_cluster_name_setters;
        Config.ranger_access_cluster_name_setters = "gateway, other_gateway";
    }

    @AfterEach
    public void tearDown() {
        Config.ranger_access_cluster_name_setters = savedSetters;
        ConnectContext.remove();
    }

    private static ConnectContext contextOf(String loginUser) {
        ConnectContext ctx = new ConnectContext();
        ctx.setGlobalStateMgr(GlobalStateMgr.getCurrentState());
        ctx.setQualifiedUser(loginUser);
        ctx.setCurrentUserIdentity(new UserIdentity(loginUser, "%", false));
        return ctx;
    }

    private static SystemVariable set(String value) {
        return new SystemVariable(SetType.SESSION, VAR, new StringLiteral(value));
    }

    @Test
    public void testNotAllowedLoginUserIsRefused() {
        ConnectContext ctx = contextOf("client");
        DdlException e = assertThrows(DdlException.class, () -> ctx.modifySystemVariable(set("gw"), true));
        Assertions.assertTrue(e.getMessage().contains("not allowed to set"));
        Assertions.assertEquals("", ctx.getSessionVariable().getRangerAccessClusterName());

        // an empty list means nobody
        Config.ranger_access_cluster_name_setters = "";
        ConnectContext gateway = contextOf("gateway");
        assertThrows(DdlException.class, () -> gateway.modifySystemVariable(set("gw"), true));
    }

    @Test
    public void testAllowedSetterSetsOnce() throws Exception {
        ConnectContext ctx = contextOf("gateway");
        Assertions.assertTrue(ctx.modifySystemVariable(set("gw"), true));
        Assertions.assertEquals("gw", ctx.getSessionVariable().getRangerAccessClusterName());

        DdlException e = assertThrows(DdlException.class, () -> ctx.modifySystemVariable(set("other"), true));
        Assertions.assertTrue(e.getMessage().contains("already set for this session"));
        Assertions.assertEquals("gw", ctx.getSessionVariable().getRangerAccessClusterName());

        // not as GLOBAL either
        assertThrows(DdlException.class, () -> contextOf("gateway")
                .modifySystemVariable(new SystemVariable(SetType.GLOBAL, VAR, new StringLiteral("gw")), false));
    }

    @Test
    public void testSetVarHintRefused() throws Exception {
        for (String user : List.of("client", "gateway")) {
            ConnectContext ctx = contextOf(user);
            ctx.setThreadLocalInfo();
            StatementBase stmt = SqlParser.parse("select /*+ SET_VAR(ranger_access_cluster_name='x') */ 1",
                    ctx.getSessionVariable()).get(0);
            StmtExecutor executor = new StmtExecutor(ctx, stmt);
            DdlException e = assertThrows(DdlException.class, executor::processQueryScopeHint);
            Assertions.assertTrue(e.getMessage().contains("SET_VAR"));
            assertThrows(DdlException.class, executor::processQueryScopeSetVarHint);
            Assertions.assertEquals("", ctx.getSessionVariable().getRangerAccessClusterName());
        }

        // also after the value is set
        ConnectContext ctx = contextOf("gateway");
        ctx.setThreadLocalInfo();
        ctx.modifySystemVariable(set("gw"), true);
        StatementBase stmt = SqlParser.parse("select /*+ SET_VAR(ranger_access_cluster_name='gw') */ 1",
                ctx.getSessionVariable()).get(0);
        assertThrows(DdlException.class, new StmtExecutor(ctx, stmt)::processQueryScopeHint);
        Assertions.assertEquals("gw", ctx.getSessionVariable().getRangerAccessClusterName());
    }

    @Test
    public void testExecuteAsKeepsValueAndDoesNotChangeLoginUser() throws Exception {
        UserProperty withProperty = new UserProperty();
        Map<String, String> vars = new HashMap<>();
        vars.put(VAR, "from-user-property");
        vars.put("query_timeout", "123");
        withProperty.setSessionVariables(vars);
        new MockUp<AuthenticationMgr>() {
            @Mock
            public UserProperty getUserProperty(String userName) {
                return "target".equals(userName) ? withProperty : new UserProperty();
            }
        };

        ConnectContext ctx = contextOf("gateway");
        ctx.modifySystemVariable(set("gw"), true);
        ExecuteAsExecutor.execute(new ExecuteAsStmt(new UserRef("target", "%"), false), ctx);

        // the user property was applied, but it did not touch the Ranger cluster name
        Assertions.assertEquals(123, ctx.getSessionVariable().getQueryTimeoutS());
        Assertions.assertEquals("gw", ctx.getSessionVariable().getRangerAccessClusterName());
        Assertions.assertEquals("gateway", ctx.getQualifiedUser());
        Assertions.assertEquals("target", ctx.getCurrentUserIdentity().getUser());

        // still set-once after EXECUTE AS, and the impersonated user is not a setter
        assertThrows(DdlException.class, () -> ctx.modifySystemVariable(set("other"), true));
        // the SET statement forwarded to the leader (and re-run by EXECUTE AS) is the same value: a no-op
        SetStmt forwarded = ctx.getModifiedSessionVariables();
        for (SetListItem item : forwarded.getSetListItems()) {
            ctx.modifySystemVariable((SystemVariable) item, true);
        }
        Assertions.assertEquals("gw", ctx.getSessionVariable().getRangerAccessClusterName());
    }

    @Test
    public void testUserPropertyCannotSetIt() {
        UserProperty property = new UserProperty();
        Map<String, String> vars = new HashMap<>();
        vars.put(VAR, "from-user-property");
        property.setSessionVariables(vars);
        ConnectContext ctx = contextOf("client");
        ctx.updateByUserProperty(property);
        Assertions.assertEquals("", ctx.getSessionVariable().getRangerAccessClusterName());
    }

    @Test
    public void testUseWarehouseKeepsValue() throws Exception {
        // USE WAREHOUSE builds a new SessionVariable; the warehouse's own variables are not under test here
        new MockUp<ConnectContext>() {
            @Mock
            public void applyWarehouseSessionVariable(String warehouse, SessionVariable sv) {
            }
        };
        ConnectContext ctx = contextOf("gateway");
        ctx.modifySystemVariable(set("gw"), true);
        SessionVariable before = ctx.getSessionVariable();
        ctx.setCurrentWarehouse("another_warehouse");
        Assertions.assertNotSame(before, ctx.getSessionVariable());
        Assertions.assertEquals("gw", ctx.getSessionVariable().getRangerAccessClusterName());
    }

    @Test
    public void testSessionVariableCopiesKeepPin() throws Exception {
        // SET_VAR hints and per-query copies (processQueryScopeSetVarHint, InsertPlanner and other
        // SessionVariable.clone() callers) must keep the pin, or a statement would run under the default name
        ConnectContext ctx = contextOf("gateway");
        ctx.modifySystemVariable(set("gw"), true);
        SessionVariable copy = ctx.getSessionVariable().clone();
        Assertions.assertNotSame(ctx.getSessionVariable(), copy);
        Assertions.assertEquals("gw", copy.getRangerAccessClusterName());
        // the copy does not open a second chance to set it either
        ctx.setSessionVariable(copy);
        assertThrows(DdlException.class, () -> ctx.modifySystemVariable(set("other"), true));
        Assertions.assertEquals("gw", ctx.getSessionVariable().getRangerAccessClusterName());
    }

    @Test
    public void testHttpSessionVariablesCannotSetIt() throws Exception {
        // ExecuteSqlAction applies the "session_variables" of a request straight through VariableMgr
        ConnectContext ctx = contextOf("gateway");
        SystemVariable variable = new SystemVariable(VAR, new StringLiteral("x"));
        DdlException e = assertThrows(DdlException.class, () -> GlobalStateMgr.getCurrentState().getVariableMgr()
                .setSystemVariable(ctx.getSessionVariable(), variable, true));
        Assertions.assertTrue(e.getMessage().contains("SET statement"));
        Assertions.assertEquals("", ctx.getSessionVariable().getRangerAccessClusterName());
    }

    @Test
    public void testResetConnectionKeepsPinButChangeUserDoesNot() throws Exception {
        ConnectContext ctx = contextOf("gateway");
        ctx.modifySystemVariable(set("gw"), true);

        // COM_RESET_CONNECTION: same user, not re-authenticated, so the pin and its forwarding entry stay
        ctx.resetSessionVariableKeepingRangerAccessClusterName();
        Assertions.assertEquals("gw", ctx.getSessionVariable().getRangerAccessClusterName());
        assertThrows(DdlException.class, () -> ctx.modifySystemVariable(set("other"), true));
        Assertions.assertTrue(ctx.getModifiedSessionVariables().getSetListItems().stream()
                .anyMatch(item -> VAR.equals(((SystemVariable) item).getVariable())));

        // COM_CHANGE_USER authenticates somebody else: nothing is kept
        ctx.resetSessionVariable();
        Assertions.assertEquals("", ctx.getSessionVariable().getRangerAccessClusterName());

        // resetting a session that was never pinned stays unpinned
        ConnectContext unpinned = contextOf("client");
        unpinned.resetSessionVariableKeepingRangerAccessClusterName();
        Assertions.assertEquals("", unpinned.getSessionVariable().getRangerAccessClusterName());
    }

    @Test
    public void testTaskPropertiesCannotSetIt() {
        for (String key : List.of(VAR, VAR.toUpperCase(), "session." + VAR)) {
            Map<String, String> properties = new HashMap<>();
            properties.put(key, "x");
            assertThrows(Exception.class, () -> TaskAnalyzer.analyzeTaskProperties(properties));
        }
        Map<String, String> ok = new HashMap<>();
        ok.put("query_timeout", "10");
        TaskAnalyzer.analyzeTaskProperties(ok);
    }
}
