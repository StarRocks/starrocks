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

import com.google.gson.Gson;
import com.starrocks.authorization.AccessControlProvider;
import com.starrocks.authorization.AccessController;
import com.starrocks.authorization.AccessDeniedException;
import com.starrocks.authorization.PrivilegeBuiltinConstants;
import com.starrocks.authorization.PrivilegeType;
import com.starrocks.authorization.ranger.starrocks.RangerStarRocksAccessController;
import com.starrocks.catalog.InternalCatalog;
import com.starrocks.catalog.UserIdentity;
import com.starrocks.common.ErrorReportException;
import com.starrocks.common.util.CredentialMask;
import com.starrocks.context.ai.AIProvider;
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
import mockit.Mock;
import mockit.MockUp;
import org.apache.ranger.plugin.model.RangerPolicy;
import org.apache.ranger.plugin.model.RangerServiceDef;
import org.apache.ranger.plugin.policyengine.RangerAccessRequest;
import org.apache.ranger.plugin.policyengine.RangerAccessRequestImpl;
import org.apache.ranger.plugin.policyengine.RangerAccessResult;
import org.apache.ranger.plugin.policyengine.RangerPolicyEngine;
import org.apache.ranger.plugin.resourcematcher.RangerDefaultResourceMatcher;
import org.apache.ranger.plugin.service.RangerBasePlugin;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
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
    public void testLegacyProviderNamesAndMissingProviders() throws Exception {
        AIProviderMgr mgr = GlobalStateMgr.getCurrentState().getAIProviderMgr();
        // Simulate persisted legacy 4.2.0 providers whose names do not match checkCommonName.
        String legacyHyphen = "CHAT-PROD-" + NEXT_ID.incrementAndGet();
        mgr.createProvider(legacyHyphen, AIProviderType.CHAT, Map.of(
                "endpoint", "https://models.example.test/v1/chat/completions",
                "model", "initial-model",
                "api_key", SECRET_KEY), "");
        createdProviders.add(legacyHyphen);
        mgr.createProvider("*", AIProviderType.CHAT, Map.of(
                "endpoint", "https://models.example.test/v1/chat/completions",
                "model", "star-model",
                "api_key", SECRET_KEY), "");
        createdProviders.add("*");
        String other = createTestProvider("other", AIProviderType.CHAT);

        // User with USAGE only on an unrelated provider cannot see or manage legacy '*' or hyphenated providers.
        executeAsRoot("GRANT USAGE ON AI PROVIDER " + other + " TO '" + user + "'");
        Set<String> visible = showProviders("SHOW AI PROVIDERS", caller).stream()
                .map(row -> row.get(0)).collect(Collectors.toSet());
        Assertions.assertEquals(Set.of(other), visible);
        assertDenied("DESC AI PROVIDER '*'", caller, "ANY", "AI PROVIDER *");
        assertDenied("ALTER AI PROVIDER '*' SET ('model' = 'm2')", caller, "ALTER", "AI PROVIDER *");
        assertDenied("DROP AI PROVIDER '*'", caller, "DROP", "AI PROVIDER *");

        // Legacy hyphenated provider can still be granted, shown, described, altered, and dropped.
        executeAsRoot("GRANT ALL ON AI PROVIDER '" + legacyHyphen + "' TO '" + user + "'");
        Assertions.assertFalse(showProviders("SHOW AI PROVIDERS LIKE '" + legacyHyphen + "'", caller).isEmpty());
        Assertions.assertFalse(showProviders("DESC AI PROVIDER '" + legacyHyphen + "'", caller).isEmpty());
        executeAs("ALTER AI PROVIDER '" + legacyHyphen + "' SET ('model' = 'updated-legacy')", caller);
        Assertions.assertEquals("updated-legacy", mgr.getProvider(legacyHyphen).getModel());
        executeAs("DROP AI PROVIDER '" + legacyHyphen + "'", caller);
        Assertions.assertNull(mgr.getProvider(legacyHyphen));

        // Wildcard grant covers legacy '*' provider for management.
        executeAsRoot("GRANT ALL ON ALL AI PROVIDERS TO '" + user + "'");
        Assertions.assertFalse(showProviders("DESC AI PROVIDER '*'", caller).isEmpty());
        executeAs("ALTER AI PROVIDER '*' SET ('model' = 'updated-star')", caller);
        Assertions.assertEquals("updated-star", mgr.getProvider("*").getModel());
        executeAs("DROP AI PROVIDER '*'", caller);
        Assertions.assertNull(mgr.getProvider("*"));

        // Missing provider names pass through authorization so execution handles IF EXISTS / not-found errors.
        String missing = nextProviderName("missing");
        executeAs("ALTER AI PROVIDER IF EXISTS " + missing + " SET ('model' = 'm2')", caller);
        executeAs("DROP AI PROVIDER IF EXISTS " + missing, caller);
        SemanticException error = Assertions.assertThrows(SemanticException.class,
                () -> showProviders("DESC AI PROVIDER " + missing, caller));
        Assertions.assertTrue(error.getMessage().contains("Unknown AI provider"), error.getMessage());
    }

    @Test
    public void testRangerAccessControllerSupportsAIProviderLifecycle() throws Exception {
        List<String> recorded = new ArrayList<>();
        AtomicBoolean allowNonRoot = new AtomicBoolean(true);
        new MockUp<RangerBasePlugin>() {
            @Mock
            void init() {
            }

            @Mock
            RangerAccessResult isAccessAllowed(RangerAccessRequest request) {
                recorded.add(request.getResource().getAsMap() + ":" + request.getAccessType());
                RangerAccessResult result = new RangerAccessResult(1, "starrocks",
                        new RangerServiceDef(), new RangerAccessRequestImpl());
                result.setIsAllowed(allowNonRoot.get());
                return result;
            }
        };

        RangerStarRocksAccessController ranger = new RangerStarRocksAccessController();
        AccessControlProvider acProvider = Authorizer.getInstance();
        AccessController original = acProvider.catalogToAccessControl.put(
                InternalCatalog.DEFAULT_INTERNAL_CATALOG_NAME, ranger);
        try {
            String providerName = nextProviderName("ranger");
            String createSql = "CREATE AI PROVIDER " + providerName + " TYPE chat PROPERTIES ("
                    + "'endpoint' = 'https://models.example.test/v1/chat/completions', "
                    + "'model' = 'm1', 'api_key' = '" + SECRET_KEY + "')";

            // Root bypasses Ranger and can run the full lifecycle.
            createdProviders.add(providerName);
            executeAs(createSql, connectContext);
            AIProvider provider = GlobalStateMgr.getCurrentState().getAIProviderMgr().getProvider(providerName);
            Assertions.assertNotNull(provider);
            Assertions.assertEquals(1, showProviders("SHOW AI PROVIDERS LIKE '" + providerName + "'",
                    connectContext).size());
            Assertions.assertFalse(showProviders("DESC AI PROVIDER " + providerName, connectContext).isEmpty());
            executeAs("ALTER AI PROVIDER " + providerName + " SET ('model' = 'm2')", connectContext);
            Authorizer.checkAIProviderAction(connectContext, provider, PrivilegeType.USAGE);

            // Non-root user dispatches expected Ranger resources and access types when allowed.
            recorded.clear();
            allowNonRoot.set(true);
            authorize(createSql, caller);
            Assertions.assertEquals(1, showProviders("SHOW AI PROVIDERS LIKE '" + providerName + "'", caller).size());
            Assertions.assertFalse(showProviders("DESC AI PROVIDER " + providerName, caller).isEmpty());
            authorize("ALTER AI PROVIDER " + providerName + " SET ('model' = 'm3')", caller);
            authorize("DROP AI PROVIDER " + providerName, caller);
            Authorizer.checkAIProviderAction(caller, provider, PrivilegeType.USAGE);
            Assertions.assertEquals(List.of(
                    "{system=*}:create ai provider",
                    "{ai_provider=" + providerName + "}:" + RangerPolicyEngine.ANY_ACCESS,
                    "{ai_provider=" + providerName + "}:" + RangerPolicyEngine.ANY_ACCESS,
                    "{ai_provider=" + providerName + "}:alter",
                    "{ai_provider=" + providerName + "}:drop",
                    "{ai_provider=" + providerName + "}:usage"), recorded);

            // When Ranger denies, all non-root operations are denied and SHOW filters out the row.
            allowNonRoot.set(false);
            assertDenied(createSql, caller, "CREATE AI PROVIDER", "SYSTEM");
            Assertions.assertTrue(showProviders("SHOW AI PROVIDERS LIKE '" + providerName + "'", caller).isEmpty());
            assertDenied("DESC AI PROVIDER " + providerName, caller, "ANY", "AI PROVIDER " + providerName);
            assertDenied("ALTER AI PROVIDER " + providerName + " SET ('model' = 'm3')",
                    caller, "ALTER", "AI PROVIDER " + providerName);
            assertDenied("DROP AI PROVIDER " + providerName, caller, "DROP", "AI PROVIDER " + providerName);

            // Root can drop the provider.
            executeAs("DROP AI PROVIDER " + providerName, connectContext);
            Assertions.assertNull(GlobalStateMgr.getCurrentState().getAIProviderMgr().getProvider(providerName));
        } finally {
            acProvider.catalogToAccessControl.put(InternalCatalog.DEFAULT_INTERNAL_CATALOG_NAME, original);
        }

        // Verify the shipped Ranger service definition declares ai_provider and create ai provider.
        RangerServiceDef serviceDef = loadShippedRangerServiceDef();
        Assertions.assertTrue(serviceDef.getResources().stream()
                .anyMatch(r -> "ai_provider".equals(r.getName())
                        && "false".equals(r.getMatcherOptions().get("ignoreCase"))
                        && r.getAccessTypeRestrictions().containsAll(List.of("usage", "alter", "drop"))));
        Assertions.assertTrue(serviceDef.getResources().stream()
                .anyMatch(r -> "system".equals(r.getName())
                        && r.getAccessTypeRestrictions().contains("create ai provider")));
        Assertions.assertTrue(serviceDef.getAccessTypes().stream()
                .anyMatch(a -> "create ai provider".equals(a.getName())));
    }

    @Test
    public void testRangerResourceMatcherIsCaseSensitiveForAIProviders() throws Exception {
        String suffix = String.valueOf(NEXT_ID.incrementAndGet());
        String upperName = "ChatProd_" + suffix;
        String lowerName = "chatprod_" + suffix;

        AIProviderMgr mgr = GlobalStateMgr.getCurrentState().getAIProviderMgr();
        mgr.createProvider(upperName, AIProviderType.CHAT, Map.of(
                "endpoint", "https://models.example.test/v1/chat/completions",
                "model", "m1",
                "api_key", SECRET_KEY), "");
        createdProviders.add(upperName);
        mgr.createProvider(lowerName, AIProviderType.CHAT, Map.of(
                "endpoint", "https://models.example.test/v1/chat/completions",
                "model", "m1",
                "api_key", SECRET_KEY), "");
        createdProviders.add(lowerName);

        AIProvider upperProvider = mgr.getProvider(upperName);
        AIProvider lowerProvider = mgr.getProvider(lowerName);
        Assertions.assertNotNull(upperProvider);
        Assertions.assertNotNull(lowerProvider);
        Assertions.assertNotEquals(upperProvider.getId(), lowerProvider.getId());

        RangerServiceDef serviceDef = loadShippedRangerServiceDef();
        RangerServiceDef.RangerResourceDef aiProviderDef = serviceDef.getResources().stream()
                .filter(r -> "ai_provider".equals(r.getName()))
                .findFirst()
                .orElseThrow();

        RangerDefaultResourceMatcher matcher = new RangerDefaultResourceMatcher();
        matcher.setResourceDef(aiProviderDef);
        matcher.setPolicyResource(new RangerPolicy.RangerPolicyResource(upperName));
        matcher.init();

        new MockUp<RangerBasePlugin>() {
            @Mock
            void init() {
            }

            @Mock
            RangerAccessResult isAccessAllowed(RangerAccessRequest request) {
                Object resourceVal = request.getResource().getValue("ai_provider");
                boolean matched = resourceVal != null && matcher.isMatch(
                        resourceVal, RangerAccessRequest.ResourceElementMatchingScope.SELF, Map.of());
                RangerAccessResult result = new RangerAccessResult(1, "starrocks",
                        serviceDef, new RangerAccessRequestImpl());
                result.setIsAllowed(matched);
                return result;
            }
        };

        RangerStarRocksAccessController ranger = new RangerStarRocksAccessController();
        AccessControlProvider acProvider = Authorizer.getInstance();
        AccessController original = acProvider.catalogToAccessControl.put(
                InternalCatalog.DEFAULT_INTERNAL_CATALOG_NAME, ranger);
        try {
            Set<String> visible = showProviders("SHOW AI PROVIDERS", caller).stream()
                    .map(row -> row.get(0))
                    .collect(Collectors.toSet());
            Assertions.assertTrue(visible.contains(upperName), visible.toString());
            Assertions.assertFalse(visible.contains(lowerName), visible.toString());

            Assertions.assertFalse(showProviders("DESC AI PROVIDER " + upperName, caller).isEmpty());
            authorize("ALTER AI PROVIDER " + upperName + " SET ('model' = 'm2')", caller);
            Authorizer.checkAIProviderAction(caller, upperProvider, PrivilegeType.USAGE);
            authorize("DROP AI PROVIDER " + upperName, caller);

            assertDenied("DESC AI PROVIDER " + lowerName, caller, "ANY", "AI PROVIDER " + lowerName);
            assertDenied("ALTER AI PROVIDER " + lowerName + " SET ('model' = 'm2')",
                    caller, "ALTER", "AI PROVIDER " + lowerName);
            assertDenied("DROP AI PROVIDER " + lowerName, caller, "DROP", "AI PROVIDER " + lowerName);
            Assertions.assertThrows(AccessDeniedException.class,
                    () -> Authorizer.checkAIProviderAction(caller, lowerProvider, PrivilegeType.USAGE));
        } finally {
            acProvider.catalogToAccessControl.put(InternalCatalog.DEFAULT_INTERNAL_CATALOG_NAME, original);
        }
    }

    private static RangerServiceDef loadShippedRangerServiceDef() throws IOException {
        Path serviceDefPath = List.of(
                Paths.get("../../conf/ranger/ranger-servicedef-starrocks.json"),
                Paths.get("../conf/ranger/ranger-servicedef-starrocks.json"),
                Paths.get("conf/ranger/ranger-servicedef-starrocks.json"))
                .stream()
                .filter(Files::exists)
                .findFirst()
                .orElseThrow(() -> new AssertionError("ranger-servicedef-starrocks.json not found"));
        return new Gson().fromJson(Files.readString(serviceDefPath), RangerServiceDef.class);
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
