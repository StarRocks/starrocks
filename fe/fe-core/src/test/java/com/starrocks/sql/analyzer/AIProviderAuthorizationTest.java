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

import com.starrocks.authorization.AccessControlProvider;
import com.starrocks.authorization.AccessController;
import com.starrocks.authorization.PrivilegeBuiltinConstants;
import com.starrocks.catalog.InternalCatalog;
import com.starrocks.catalog.UserIdentity;
import com.starrocks.common.ErrorReportException;
import com.starrocks.common.util.CredentialMask;
import com.starrocks.context.ai.AIProviderType;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.DDLStmtExecutor;
import com.starrocks.qe.ShowExecutor;
import com.starrocks.qe.ShowResultSet;
import com.starrocks.server.AIProviderMgr;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.ast.ShowStmt;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.parser.SqlParser;
import com.starrocks.sql.plan.PlanTestNoneDBBase;
import com.starrocks.utframe.UtFrameUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

public class AIProviderAuthorizationTest extends PlanTestNoneDBBase {
    private static final AtomicInteger NEXT_ID = new AtomicInteger();
    private static final String SECRET_KEY = "sk-provider-auth-secret";
    private final List<String> createdProviders = new ArrayList<>();
    private String user;
    private ConnectContext caller;

    @BeforeEach
    public void setUpCaller() throws Exception {
        user = "ai_provider_auth_user_" + NEXT_ID.incrementAndGet();
        executeAsRoot("CREATE USER '" + user + "' IDENTIFIED BY ''");
        caller = UtFrameUtils.initCtxForNewPrivilege(new UserIdentity(user, "%"));
        caller.setCurrentRoleIds(Set.of());
    }

    @AfterEach
    public void tearDownCaller() throws Exception {
        AIProviderMgr mgr = GlobalStateMgr.getCurrentState().getAIProviderMgr();
        for (String provider : createdProviders) {
            mgr.dropProvider(provider, true);
        }
        createdProviders.clear();
        executeAsRoot("DROP USER IF EXISTS '" + user + "'");
        connectContext.setThreadLocalInfo();
    }

    @Test
    public void testCreateAIProviderRequiresCreateAIProviderOnSystem() throws Exception {
        String provider = nextProviderName("create");
        String sql = "CREATE AI PROVIDER " + provider + " TYPE chat PROPERTIES ("
                + "'endpoint' = 'https://models.example.test/v1/chat/completions', "
                + "'model' = 'test-model', 'api_key' = '" + SECRET_KEY + "')";

        assertDenied(sql, caller, "CREATE AI PROVIDER", "SYSTEM");

        executeAsRoot("GRANT OPERATE ON SYSTEM TO '" + user + "'");
        assertDenied(sql, caller, "CREATE AI PROVIDER", "SYSTEM");
        executeAsRoot("REVOKE OPERATE ON SYSTEM FROM '" + user + "'");

        executeAsRoot("GRANT CREATE AI PROVIDER ON SYSTEM TO '" + user + "'");
        createdProviders.add(provider);
        executeAs(sql, caller);
        Assertions.assertNotNull(GlobalStateMgr.getCurrentState().getAIProviderMgr().getProvider(provider));

        executeAsRoot("REVOKE CREATE AI PROVIDER ON SYSTEM FROM '" + user + "'");
        assertDenied(sql, caller, "CREATE AI PROVIDER", "SYSTEM");
    }

    @Test
    public void testAlterAndDropAIProviderRequireObjectPrivileges() throws Exception {
        String p1 = createTestProvider("alter_drop_1", AIProviderType.CHAT);
        String p2 = createTestProvider("alter_drop_2", AIProviderType.CHAT);
        String alterSql = "ALTER AI PROVIDER " + p1 + " SET ('model' = 'updated-model')";
        String alterIfExistsSql = "ALTER AI PROVIDER IF EXISTS " + p1 + " SET ('model' = 'updated-model-2')";
        String dropSql = "DROP AI PROVIDER " + p1;
        String dropIfExistsSql = "DROP AI PROVIDER IF EXISTS " + p2;

        // Neither OPERATE ON SYSTEM nor other AI PROVIDER privileges satisfy ALTER or DROP.
        executeAsRoot("GRANT OPERATE ON SYSTEM TO '" + user + "'");
        executeAsRoot("GRANT USAGE, DROP ON AI PROVIDER " + p1 + " TO '" + user + "'");
        assertDenied(alterSql, caller, "ALTER", "AI PROVIDER " + p1);
        assertDenied(alterIfExistsSql, caller, "ALTER", "AI PROVIDER " + p1);

        executeAsRoot("REVOKE DROP ON AI PROVIDER " + p1 + " FROM '" + user + "'");
        executeAsRoot("GRANT ALTER ON AI PROVIDER " + p1 + " TO '" + user + "'");
        assertDenied(dropSql, caller, "DROP", "AI PROVIDER " + p1);
        assertDenied(dropIfExistsSql, caller, "DROP", "AI PROVIDER " + p2);

        // Named ALTER grant allows ALTER; wildcard ALTER covers other providers.
        executeAs(alterSql, caller);
        AIProviderMgr mgr = GlobalStateMgr.getCurrentState().getAIProviderMgr();
        Assertions.assertEquals("updated-model", mgr.getProvider(p1).getModel());
        executeAsRoot("REVOKE ALTER ON AI PROVIDER " + p1 + " FROM '" + user + "'");
        executeAsRoot("GRANT ALTER ON ALL AI PROVIDERS TO '" + user + "'");
        executeAs(alterIfExistsSql, caller);
        Assertions.assertEquals("updated-model-2", mgr.getProvider(p1).getModel());

        // Named DROP grant allows DROP; wildcard DROP covers other providers.
        executeAsRoot("GRANT DROP ON AI PROVIDER " + p1 + " TO '" + user + "'");
        executeAs(dropSql, caller);
        Assertions.assertNull(mgr.getProvider(p1));
        executeAsRoot("GRANT DROP ON ALL AI PROVIDERS TO '" + user + "'");
        executeAs(dropIfExistsSql, caller);
        Assertions.assertNull(mgr.getProvider(p2));
    }

    @Test
    public void testSetDefaultAIProviderRequiresOperateOnSystem() throws Exception {
        String provider = createTestProvider("default", AIProviderType.CHAT);
        String setDefaultSql = "SET " + provider + " AS DEFAULT AI PROVIDER";

        assertDenied(setDefaultSql, caller, "OPERATE", "SYSTEM");

        // Object-level ALL and CREATE AI PROVIDER ON SYSTEM do not suffice for SET DEFAULT.
        executeAsRoot("GRANT CREATE AI PROVIDER ON SYSTEM TO '" + user + "'");
        executeAsRoot("GRANT ALL ON AI PROVIDER " + provider + " TO '" + user + "'");
        assertDenied(setDefaultSql, caller, "OPERATE", "SYSTEM");

        // OPERATE ON SYSTEM authorizes SET DEFAULT.
        executeAsRoot("GRANT OPERATE ON SYSTEM TO '" + user + "'");
        authorize(setDefaultSql, caller);
        executeAsRoot("REVOKE OPERATE ON SYSTEM FROM '" + user + "'");
        assertDenied(setDefaultSql, caller, "OPERATE", "SYSTEM");

        // Built-in security_admin role has OPERATE ON SYSTEM and can authorize SET DEFAULT.
        executeAsRoot("GRANT security_admin TO '" + user + "'");
        caller.setCurrentRoleIds(Set.of(PrivilegeBuiltinConstants.SECURITY_ADMIN_ROLE_ID));
        authorize(setDefaultSql, caller);
    }

    @Test
    public void testShowAndDescAIProviderFilterByAnyPrivilegeAndMaskApiKey() throws Exception {
        String pUsage = createTestProvider("show_usage", AIProviderType.CHAT);
        String pAlter = createTestProvider("show_alter", AIProviderType.EMBEDDING);
        String pDrop = createTestProvider("show_drop", AIProviderType.CHAT);
        String pHidden = createTestProvider("show_hidden", AIProviderType.CHAT);

        // Without any AI PROVIDER privilege (even with OPERATE / CREATE AI PROVIDER on SYSTEM),
        // SHOW returns empty and DESC is denied.
        executeAsRoot("GRANT OPERATE, CREATE AI PROVIDER ON SYSTEM TO '" + user + "'");
        Assertions.assertTrue(showProviders("SHOW AI PROVIDERS", caller).isEmpty());
        assertDenied("DESC AI PROVIDER " + pUsage, caller, "ANY", "AI PROVIDER " + pUsage);

        // Grant distinct single privileges on three providers, leaving pHidden ungranted.
        executeAsRoot("GRANT USAGE ON AI PROVIDER " + pUsage + " TO '" + user + "'");
        executeAsRoot("GRANT ALTER ON AI PROVIDER " + pAlter + " TO '" + user + "'");
        executeAsRoot("GRANT DROP ON AI PROVIDER " + pDrop + " TO '" + user + "'");

        List<List<String>> allVisible = showProviders("SHOW AI PROVIDERS", caller);
        Set<String> visibleNames = allVisible.stream().map(row -> row.get(0)).collect(Collectors.toSet());
        Assertions.assertEquals(Set.of(pUsage, pAlter, pDrop), visibleNames);
        Assertions.assertFalse(visibleNames.contains(pHidden));
        for (List<String> row : allVisible) {
            Assertions.assertEquals(CredentialMask.LONG, row.get(9));
            Assertions.assertFalse(row.toString().contains(SECRET_KEY));
        }

        // TYPE and LIKE filters compose with privilege filtering.
        Set<String> chatNames = showProviders("SHOW AI PROVIDERS TYPE chat", caller).stream()
                .map(row -> row.get(0)).collect(Collectors.toSet());
        Assertions.assertEquals(Set.of(pUsage, pDrop), chatNames);
        Set<String> likeNames = showProviders("SHOW AI PROVIDERS LIKE '" + pAlter + "'", caller).stream()
                .map(row -> row.get(0)).collect(Collectors.toSet());
        Assertions.assertEquals(Set.of(pAlter), likeNames);

        // DESC succeeds for any of USAGE / ALTER / DROP and masks api_key; denied for pHidden.
        for (String visible : List.of(pUsage, pAlter, pDrop)) {
            List<List<String>> descRows = showProviders("DESC AI PROVIDER " + visible, caller);
            Assertions.assertTrue(descRows.stream()
                    .anyMatch(row -> "api_key".equals(row.get(0)) && CredentialMask.LONG.equals(row.get(1))));
            Assertions.assertTrue(descRows.stream().noneMatch(row -> row.toString().contains(SECRET_KEY)));
        }
        assertDenied("DESC AI PROVIDER " + pHidden, caller, "ANY", "AI PROVIDER " + pHidden);
    }

    @Test
    public void testExternalAccessControllerFailsClosed() throws Exception {
        String provider = createTestProvider("fail_closed", AIProviderType.CHAT);
        AccessControlProvider acProvider = Authorizer.getInstance();
        AccessController original = acProvider.catalogToAccessControl.put(
                InternalCatalog.DEFAULT_INTERNAL_CATALOG_NAME, new AccessController() { });
        try {
            assertDenied("ALTER AI PROVIDER " + provider + " SET ('model' = 'm2')",
                    connectContext, "ALTER", "AI PROVIDER " + provider);
            assertDenied("DROP AI PROVIDER " + provider,
                    connectContext, "DROP", "AI PROVIDER " + provider);
            assertDenied("DESC AI PROVIDER " + provider,
                    connectContext, "ANY", "AI PROVIDER " + provider);
            Assertions.assertTrue(showProviders("SHOW AI PROVIDERS", connectContext).isEmpty());
        } finally {
            acProvider.catalogToAccessControl.put(InternalCatalog.DEFAULT_INTERNAL_CATALOG_NAME, original);
        }
    }

    private String nextProviderName(String tag) {
        return "ai_prov_auth_" + tag + "_" + NEXT_ID.incrementAndGet();
    }

    private String createTestProvider(String tag, AIProviderType type) throws Exception {
        String name = nextProviderName(tag);
        String endpoint = type == AIProviderType.EMBEDDING
                ? "https://models.example.test/v1/embeddings"
                : "https://models.example.test/v1/chat/completions";
        GlobalStateMgr.getCurrentState().getAIProviderMgr().createProvider(name, type, Map.of(
                "endpoint", endpoint,
                "model", "initial-model",
                "api_key", SECRET_KEY), "");
        createdProviders.add(name);
        return name;
    }

    private static StatementBase analyze(String sql, ConnectContext ctx) {
        try (var ignored = ctx.bindScope()) {
            StatementBase stmt = SqlParser.parse(sql, ctx.getSessionVariable()).get(0);
            Analyzer.analyze(stmt, ctx);
            return stmt;
        }
    }

    private static void authorize(String sql, ConnectContext ctx) {
        try (var ignored = ctx.bindScope()) {
            Authorizer.check(analyze(sql, ctx), ctx);
        }
    }

    private static void executeAs(String sql, ConnectContext ctx) throws Exception {
        try (var ignored = ctx.bindScope()) {
            StatementBase stmt = analyze(sql, ctx);
            Authorizer.check(stmt, ctx);
            DDLStmtExecutor.execute(stmt, ctx);
        }
    }

    private static List<List<String>> showProviders(String sql, ConnectContext ctx) throws Exception {
        try (var ignored = ctx.bindScope()) {
            StatementBase stmt = analyze(sql, ctx);
            Authorizer.check(stmt, ctx);
            ShowResultSet result = ShowExecutor.execute((ShowStmt) stmt, ctx);
            return result.getResultRows();
        }
    }

    private static void assertDenied(String sql, ConnectContext ctx, String expectedPriv, String expectedObj) {
        ErrorReportException error = Assertions.assertThrows(ErrorReportException.class, () -> authorize(sql, ctx));
        Assertions.assertTrue(error.getMessage().contains(expectedPriv), error.getMessage());
        Assertions.assertTrue(error.getMessage().contains(expectedObj), error.getMessage());
        Assertions.assertFalse(error.getMessage().contains(SECRET_KEY), error.getMessage());
    }

    private static void executeAsRoot(String sql) throws Exception {
        try (var ignored = connectContext.bindScope()) {
            DDLStmtExecutor.execute(analyze(sql, connectContext), connectContext);
        }
    }
}
