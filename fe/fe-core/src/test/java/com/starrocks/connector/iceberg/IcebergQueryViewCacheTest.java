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

package com.starrocks.connector.iceberg;

import com.starrocks.catalog.Database;
import com.starrocks.catalog.IcebergView;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.UserIdentity;
import com.starrocks.common.profile.Tracers;
import com.starrocks.connector.CatalogConnector;
import com.starrocks.connector.CatalogConnectorMetadata;
import com.starrocks.connector.ConnectorMetadata;
import com.starrocks.connector.ConnectorMgr;
import com.starrocks.connector.ConnectorTblMetaInfoMgr;
import com.starrocks.connector.HdfsEnvironment;
import com.starrocks.connector.informationschema.InformationSchemaMetadata;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.StmtExecutor;
import com.starrocks.server.LocalMetastore;
import com.starrocks.server.MetadataMgr;
import com.starrocks.server.TemporaryTableMgr;
import com.starrocks.sql.ast.CreateTableAsSelectStmt;
import com.starrocks.sql.ast.DropTableStmt;
import com.starrocks.sql.ast.InsertStmt;
import com.starrocks.sql.ast.QueryStatement;
import com.starrocks.sql.ast.StatementBase;
import org.apache.iceberg.Schema;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.exceptions.NoSuchViewException;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.view.SQLViewRepresentation;
import org.apache.iceberg.view.View;
import org.apache.iceberg.view.ViewVersion;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class IcebergQueryViewCacheTest {
    private IcebergCatalog catalog;
    private IcebergMetadata metadata;
    private ConnectContext context;

    @BeforeEach
    void setUp() {
        Tracers.register();
        Tracers.init(Tracers.Mode.TIMING, Tracers.Module.EXTERNAL, true, false);
        catalog = mock(IcebergCatalog.class);
        metadata = newMetadata();
        context = queryContext(UUID.randomUUID());
        when(catalog.getTable(any(), anyString(), anyString())).thenThrow(new NoSuchTableException("view"));
        View initialView = view("SELECT 1 AS id");
        when(catalog.getView(any(), anyString(), anyString())).thenReturn(initialView);
    }

    @AfterEach
    void tearDown() {
        Tracers.close();
    }

    @Test
    void repeatedReferencesSkipBothNativeLookupsButHaveIndependentStatements() {
        IcebergView first = (IcebergView) metadata.getTable(context, "db", "v");
        IcebergView second = (IcebergView) metadata.getTable(context, "db", "v");
        assertNotNull(first);
        assertNotSame(first, second);
        assertEquals(first.getInlineViewDef(), second.getInlineViewDef());
        assertNotSame(first.getQueryStatement(), second.getQueryStatement());
        verify(catalog, times(1)).getTable(context, "db", "v");
        verify(catalog, times(1)).getView(context, "db", "v");
        assertTrue(Tracers.printScopeTimer().contains("ICEBERG.loadTable"));
        assertTrue(Tracers.printScopeTimer().contains("ICEBERG.loadView"));
        assertTrue(Tracers.printScopeTimer().contains("ICEBERG.convertView"));
        assertTrue(Tracers.printVars().contains("ICEBERG.viewMetadataCacheHit"));
    }

    @Test
    void directViewLookupAlsoAvoidsSubsequentTableProbe() {
        assertNotNull(metadata.getView(context, "db", "v"));
        assertNotNull(metadata.getTable(context, "db", "v"));
        verify(catalog, never()).getTable(context, "db", "v");
        verify(catalog, times(1)).getView(context, "db", "v");
    }

    @Test
    void clearAndNewQuerySeeChangedDefinition() {
        assertNotNull(metadata.getTable(context, "db", "v"));
        View updatedView = view("SELECT 2 AS id");
        when(catalog.getView(context, "db", "v")).thenReturn(updatedView);
        metadata.clear();
        IcebergView refreshed = (IcebergView) metadata.getTable(context, "db", "v");
        assertEquals("SELECT 2 AS id", refreshed.getInlineViewDef());
        verify(catalog, times(2)).getView(context, "db", "v");
    }

    @Test
    void normalQueryMetadataRemovalClearsViewDefinitionsThroughCatalogWrapper() {
        MetadataMgr manager = newMetadataManager(() -> metadata);
        ConnectContext previous = ConnectContext.get();
        ConnectContext.set(context);
        try {
            ConnectorMetadata registered = manager.getOptionalMetadata("test_catalog").orElseThrow();
            assertNotNull(registered.getTable(context, "db", "v"));
            View changed = view("SELECT 2 AS id");
            when(catalog.getView(context, "db", "v")).thenReturn(changed);
            assertEquals("SELECT 1 AS id", ((IcebergView) registered.getTable(context, "db", "v")).getInlineViewDef());

            // StatementPlanner and StmtExecutor call this path in their finally blocks.
            manager.removeQueryMetadata();
            assertEquals("SELECT 2 AS id", ((IcebergView) metadata.getView(context, "db", "v")).getInlineViewDef());
            assertNotSame(registered, manager.getOptionalMetadata("test_catalog").orElseThrow());
            verify(catalog, times(2)).getView(context, "db", "v");
        } finally {
            manager.removeQueryMetadata();
            ConnectContext.set(previous);
        }
    }

    @Test
    void metadataManagerIsolatesQueriesWhenTheSessionIsReused() {
        MetadataMgr manager = newMetadataManager(this::newMetadata);
        ConnectContext previous = ConnectContext.get();
        UUID firstQueryId = context.getQueryId();
        ConnectContext.set(context);
        try {
            ConnectorMetadata first = manager.getOptionalMetadata("test_catalog").orElseThrow();
            assertNotNull(first.getTable(context, "db", "v"));
            View updated = view("SELECT 2 AS id");
            when(catalog.getView(context, "db", "v")).thenReturn(updated);
            manager.removeQueryMetadata();

            when(context.getQueryId()).thenReturn(UUID.randomUUID());
            when(context.getCurrentUserIdentity()).thenReturn(new UserIdentity("other-user", "%"));
            when(context.getCurrentRoleIds()).thenReturn(Set.of(2L));
            when(context.getAuthToken()).thenReturn("new-query-token");
            ConnectorMetadata second = manager.getOptionalMetadata("test_catalog").orElseThrow();
            assertNotSame(first, second);
            assertEquals("SELECT 2 AS id", ((IcebergView) second.getTable(context, "db", "v")).getInlineViewDef());
            assertNotNull(second.getTable(context, "db", "v"));
            assertSame(second, manager.getOptionalMetadata("test_catalog").orElseThrow());
            verify(catalog, times(2)).getView(context, "db", "v");
        } finally {
            manager.removeQueryMetadata();
            when(context.getQueryId()).thenReturn(firstQueryId);
            manager.removeQueryMetadata();
            ConnectContext.set(previous);
        }
    }

    @Test
    void metadataManagerIsolatesCatalogsWithinOneQuery() {
        MetadataMgr manager = newMetadataManager(this::newMetadata);
        ConnectContext previous = ConnectContext.get();
        ConnectContext.set(context);
        try {
            ConnectorMetadata first = manager.getOptionalMetadata("catalog_a").orElseThrow();
            ConnectorMetadata second = manager.getOptionalMetadata("catalog_b").orElseThrow();
            assertNotSame(first, second);
            assertNotNull(first.getTable(context, "db", "v"));
            assertNotNull(second.getTable(context, "db", "v"));
            assertNotNull(first.getTable(context, "db", "v"));
            verify(catalog, times(2)).getView(context, "db", "v");
        } finally {
            manager.removeQueryMetadata();
            ConnectContext.set(previous);
        }
    }

    @Test
    void ddlDoesNotReadOrFillMemo() {
        assertNotNull(metadata.getTable(context, "db", "v"));
        List<StatementBase> statements = List.of(mock(DropTableStmt.class), mock(CreateTableAsSelectStmt.class),
                mock(InsertStmt.class));
        for (StatementBase statement : statements) {
            when(context.getExecutor().getParsedStmt()).thenReturn(statement);
            assertNotNull(metadata.getTable(context, "db", "v"));
            assertNotNull(metadata.getTable(context, "db", "v"));
        }
        verify(catalog, times(7)).getTable(context, "db", "v");
        verify(catalog, times(7)).getView(context, "db", "v");
    }

    @Test
    void callersWithoutQueryIdOrExecutorDoNotMemoize() {
        when(context.getQueryId()).thenReturn(null);
        assertNotNull(metadata.getView(context, "db", "v"));
        assertNotNull(metadata.getView(context, "db", "v"));
        when(context.getQueryId()).thenReturn(UUID.randomUUID());
        when(context.getExecutor()).thenReturn(null);
        assertNotNull(metadata.getView(context, "db", "v"));
        assertNotNull(metadata.getView(context, "db", "v"));
        verify(catalog, times(4)).getView(context, "db", "v");
    }

    @Test
    void callersWithoutContextDoNotReadOrFillTheQueryCache() {
        assertNotNull(metadata.getView(context, "db", "v"));
        assertNotNull(metadata.getView(null, "db", "v"));
        assertNotNull(metadata.getView(null, "db", "v"));
        verify(catalog, times(1)).getView(context, "db", "v");
        verify(catalog, times(2)).getView(null, "db", "v");
    }

    @Test
    void missingViewAndConversionFailureAreRetried() {
        View invalid = view("SELECT 1 AS id");
        View valid = view("SELECT 3 AS id");
        when(invalid.sqlFor("starrocks")).thenThrow(new UnsupportedOperationException("unsupported dialect"));
        when(catalog.getView(context, "db", "v"))
                .thenThrow(new NoSuchViewException("missing"))
                .thenReturn(invalid)
                .thenReturn(valid);
        assertNull(metadata.getTable(context, "db", "v"));
        assertNull(metadata.getTable(context, "db", "v"));
        assertNotNull(metadata.getTable(context, "db", "v"));
        assertNotNull(metadata.getTable(context, "db", "v"));
        verify(catalog, times(3)).getTable(context, "db", "v");
        verify(catalog, times(3)).getView(context, "db", "v");
    }

    @Test
    void namespaceAndCaseAreNotCollapsed() {
        for (String database : new String[] {"db", "DB", "other"}) {
            assertNotNull(metadata.getTable(context, database, "v"));
            assertNotNull(metadata.getTable(context, database, "v"));
            verify(catalog, times(1)).getView(context, database, "v");
        }
        assertNotNull(metadata.getTable(context, "db", "V"));
        verify(catalog, times(1)).getView(context, "db", "V");
    }

    @Test
    void separateMetadataInstancesDoNotShareView() {
        assertNotNull(metadata.getTable(context, "db", "v"));
        assertNotNull(newMetadata().getTable(context, "db", "v"));
        verify(catalog, times(2)).getView(context, "db", "v");
    }

    @Test
    void cachingAViewDoesNotTurnOtherNamesIntoViews() {
        assertNotNull(metadata.getTable(context, "db", "v"));
        doThrow(new IllegalArgumentException("table failure")).when(catalog).getTable(context, "db", "native_table");
        org.junit.jupiter.api.Assertions.assertThrows(IllegalArgumentException.class,
                () -> metadata.getTable(context, "db", "native_table"));
        verify(catalog, never()).getView(context, "db", "native_table");
    }

    @Test
    void existingTableCacheRetainsPrecedenceOverDirectViewLookup() {
        org.apache.iceberg.Table nativeTable = mock(org.apache.iceberg.Table.class);
        when(nativeTable.schema()).thenReturn(new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get())));
        when(nativeTable.properties()).thenReturn(Map.of());
        when(catalog.getIcebergCatalogType()).thenReturn(IcebergCatalogType.REST_CATALOG);
        when(catalog.getDB(context, "db")).thenReturn(new Database(1, "db"));
        doReturn(nativeTable).when(catalog).getTable(context, "db", "v");
        assertEquals(Table.TableType.ICEBERG, metadata.getTable(context, "db", "v").getType());
        assertNotNull(metadata.getView(context, "db", "v"));
        assertEquals(Table.TableType.ICEBERG, metadata.getTable(context, "db", "v").getType());
        verify(catalog, times(1)).getTable(context, "db", "v");
        verify(catalog, times(1)).getView(context, "db", "v");
    }

    @Test
    void parallelWarmReferencesHaveIndependentWrappers() throws Exception {
        Table initial = metadata.getTable(context, "db", "v");
        var executor = Executors.newFixedThreadPool(3);
        try {
            var first = executor.submit(() -> metadata.getTable(context, "db", "v"));
            var second = executor.submit(() -> metadata.getTable(context, "db", "v"));
            assertNotSame(initial, first.get());
            assertNotSame(first.get(), second.get());
        } finally {
            executor.shutdownNow();
        }
        verify(catalog, times(1)).getView(context, "db", "v");
    }

    @Test
    void concurrentColdReferencesMayLoadIndependentlyButHaveIndependentStatements() throws Exception {
        AtomicInteger loads = new AtomicInteger();
        CountDownLatch entered = new CountDownLatch(8);
        CountDownLatch release = new CountDownLatch(1);
        View initial = view("SELECT 1 AS id");
        when(catalog.getView(context, "db", "v")).thenAnswer(invocation -> {
            loads.incrementAndGet();
            entered.countDown();
            assertTrue(release.await(5, TimeUnit.SECONDS));
            return initial;
        });
        var pool = Executors.newFixedThreadPool(8);
        CyclicBarrier start = new CyclicBarrier(8);
        try {
            List<java.util.concurrent.Future<Table>> results = new ArrayList<>();
            for (int i = 0; i < 8; i++) {
                results.add(pool.submit(() -> {
                    start.await(5, TimeUnit.SECONDS);
                    return metadata.getView(context, "db", "v");
                }));
            }
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            release.countDown();
            Set<Table> wrappers = Collections.newSetFromMap(new java.util.IdentityHashMap<>());
            Set<QueryStatement> statements = Collections.newSetFromMap(new java.util.IdentityHashMap<>());
            for (var result : results) {
                IcebergView view = (IcebergView) result.get(5, TimeUnit.SECONDS);
                assertNotNull(view);
                assertEquals("SELECT 1 AS id", view.getInlineViewDef());
                wrappers.add(view);
                statements.add(view.getQueryStatement());
            }
            assertEquals(8, loads.get());
            assertEquals(8, wrappers.size());
            assertEquals(8, statements.size());
            assertNotNull(metadata.getView(context, "db", "v"));
            assertEquals(8, loads.get());
        } finally {
            release.countDown();
            pool.shutdownNow();
        }
    }

    @Test
    void differentViewsCanLoadConcurrentlyEvenWhenTheirIdentifiersHashToTheSameBucket() throws Exception {
        assertEquals(TableIdentifier.of("db", "Aa").hashCode(), TableIdentifier.of("db", "BB").hashCode());
        CountDownLatch bothEntered = new CountDownLatch(2);
        CountDownLatch release = new CountDownLatch(1);
        when(catalog.getView(any(), anyString(), anyString())).thenAnswer(invocation -> {
            bothEntered.countDown();
            assertTrue(release.await(5, TimeUnit.SECONDS));
            return view("SELECT 1 AS id");
        });
        var pool = Executors.newFixedThreadPool(2);
        try {
            var first = pool.submit(() -> metadata.getView(context, "db", "Aa"));
            var second = pool.submit(() -> metadata.getView(context, "db", "BB"));
            assertTrue(bothEntered.await(5, TimeUnit.SECONDS));
            release.countDown();
            assertNotNull(first.get(5, TimeUnit.SECONDS));
            assertNotNull(second.get(5, TimeUnit.SECONDS));
        } finally {
            release.countDown();
            pool.shutdownNow();
        }
    }

    @Test
    void cachedSdkViewIsConvertedToIndependentPropertiesAndColumns() {
        View source = view("SELECT 1 AS id");
        Map<String, String> properties = Map.of("comment", "original");
        when(source.properties()).thenReturn(properties);
        when(catalog.getView(context, "db", "v")).thenReturn(source);
        IcebergView first = (IcebergView) metadata.getView(context, "db", "v");
        first.getProperties().put("comment", "wrapper-only");
        first.getFullSchema().get(0).setName("wrapper-only");

        IcebergView repeated = (IcebergView) metadata.getView(context, "db", "v");
        assertEquals("SELECT 1 AS id", repeated.getInlineViewDef());
        assertEquals("id", repeated.getFullSchema().get(0).getName());
        assertEquals("original", repeated.getComment());
        assertEquals("original", repeated.getProperties().get("comment"));
        assertEquals("original", source.properties().get("comment"));
        verify(catalog, times(1)).getView(context, "db", "v");
    }

    @Test
    void missingOrRevokedRemoteViewDoesNotInvalidateAnAlreadyResolvedQueryDefinition() {
        assertNotNull(metadata.getView(context, "db", "v"));
        when(catalog.getView(context, "db", "v")).thenThrow(new NoSuchViewException("dropped"));
        assertNotNull(metadata.getView(context, "db", "v"));
        assertNull(newMetadata().getView(context, "db", "v"));
        verify(catalog, times(2)).getView(context, "db", "v");
    }

    @Test
    void forbiddenLoadIsNotCachedAndCanBeRetriedAfterPermissionChanges() {
        View valid = view("SELECT 1 AS id");
        when(catalog.getView(context, "db", "v"))
                .thenThrow(new org.apache.iceberg.exceptions.ForbiddenException("forbidden"))
                .thenReturn(valid);
        assertNull(metadata.getView(context, "db", "v"));
        assertNotNull(metadata.getView(context, "db", "v"));
        assertNotNull(metadata.getView(context, "db", "v"));
        verify(catalog, times(2)).getView(context, "db", "v");
    }

    @Test
    void completingAnOldQueryLoadCannotPopulateAnotherQueryMetadata() throws Exception {
        MetadataMgr manager = newMetadataManager(this::newMetadata);
        ConnectContext other = queryContext(UUID.randomUUID());
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        View oldView = view("SELECT 1 AS id");
        View newView = view("SELECT 2 AS id");
        when(catalog.getView(context, "db", "v")).thenAnswer(invocation -> {
            entered.countDown();
            assertTrue(release.await(5, TimeUnit.SECONDS));
            return oldView;
        });
        when(catalog.getView(other, "db", "v")).thenReturn(newView);
        var pool = Executors.newSingleThreadExecutor();
        ConnectContext previous = ConnectContext.get();
        try {
            var old = pool.submit(() -> {
                ConnectContext.set(context);
                try {
                    return manager.getOptionalMetadata("test_catalog").orElseThrow().getTable(context, "db", "v");
                } finally {
                    manager.removeQueryMetadata();
                    ConnectContext.remove();
                }
            });
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            ConnectContext.set(context);
            manager.removeQueryMetadata();
            ConnectContext.set(other);
            ConnectorMetadata current = manager.getOptionalMetadata("test_catalog").orElseThrow();
            assertEquals("SELECT 2 AS id", ((IcebergView) current.getTable(other, "db", "v")).getInlineViewDef());
            release.countDown();
            assertEquals("SELECT 1 AS id", ((IcebergView) old.get(5, TimeUnit.SECONDS)).getInlineViewDef());
            assertEquals("SELECT 2 AS id", ((IcebergView) current.getTable(other, "db", "v")).getInlineViewDef());
            verify(catalog, times(1)).getView(context, "db", "v");
            verify(catalog, times(1)).getView(other, "db", "v");
        } finally {
            release.countDown();
            pool.shutdownNow();
            manager.removeQueryMetadata();
            ConnectContext.set(previous);
        }
    }

    @Test
    void columnConversionFailureIsNotPublished() {
        View broken = view("SELECT 1 AS id");
        Schema invalidSchema = mock(Schema.class);
        when(invalidSchema.columns()).thenThrow(new IllegalArgumentException("invalid view schema"));
        when(broken.schema()).thenReturn(invalidSchema);
        View valid = view("SELECT 1 AS id");
        when(catalog.getView(context, "db", "v")).thenReturn(broken, valid);
        assertNull(metadata.getView(context, "db", "v"));
        assertNotNull(metadata.getView(context, "db", "v"));
        assertNotNull(metadata.getView(context, "db", "v"));
        verify(catalog, times(2)).getView(context, "db", "v");
    }

    @Test
    void transientConversionFailureOnCacheHitCanRetryTheLoadedSdkView() {
        View source = view("SELECT 1 AS id");
        when(catalog.getView(context, "db", "v")).thenReturn(source);
        assertNotNull(metadata.getView(context, "db", "v"));
        Schema schema = source.schema();
        when(source.schema()).thenThrow(new IllegalArgumentException("temporary conversion failure")).thenReturn(schema);
        assertNull(metadata.getView(context, "db", "v"));
        assertNotNull(metadata.getView(context, "db", "v"));
        verify(catalog, times(1)).getView(context, "db", "v");
    }

    private MetadataMgr newMetadataManager(Supplier<IcebergMetadata> factory) {
        ConnectorMgr connectors = mock(ConnectorMgr.class);
        CatalogConnector connector = mock(CatalogConnector.class);
        when(connectors.getConnector(anyString())).thenReturn(connector);
        when(connector.getMetadata()).thenAnswer(ignored -> new CatalogConnectorMetadata(factory.get(),
                mock(InformationSchemaMetadata.class), mock(ConnectorMetadata.class)));
        return new MetadataMgr(mock(LocalMetastore.class), mock(TemporaryTableMgr.class), connectors,
                mock(ConnectorTblMetaInfoMgr.class));
    }

    private IcebergMetadata newMetadata() {
        return new IcebergMetadata("catalog", new HdfsEnvironment(), catalog, null, null);
    }

    private static ConnectContext queryContext(UUID queryId) {
        ConnectContext context = mock(ConnectContext.class);
        StmtExecutor executor = mock(StmtExecutor.class);
        when(context.getExecutor()).thenReturn(executor);
        when(context.getQueryId()).thenReturn(queryId);
        when(executor.getParsedStmt()).thenReturn(mock(QueryStatement.class));
        return context;
    }

    private static View view(String sql) {
        View view = mock(View.class);
        ViewVersion version = mock(ViewVersion.class);
        SQLViewRepresentation representation = mock(SQLViewRepresentation.class);
        when(view.name()).thenReturn("v");
        when(view.location()).thenReturn("file:///owned-view-test");
        when(view.properties()).thenReturn(Map.of());
        when(view.schema()).thenReturn(new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get())));
        when(view.currentVersion()).thenReturn(version);
        when(version.defaultCatalog()).thenReturn("catalog");
        when(version.defaultNamespace()).thenReturn(Namespace.of("db"));
        when(view.sqlFor("starrocks")).thenReturn(representation);
        when(representation.sql()).thenReturn(sql);
        return view;
    }
}
