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

package com.starrocks.backup;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import com.starrocks.backup.RestoreJob.RestoreJobState;
import com.starrocks.backup.mv.MvRestoreContext;
import com.starrocks.catalog.Catalog;
import com.starrocks.catalog.ExternalCatalog;
import com.starrocks.common.DdlException;
import com.starrocks.server.CatalogMgr;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.ast.AbstractBackupStmt.BackupObjectType;
import com.starrocks.sql.ast.CatalogRef;
import com.starrocks.sql.ast.DropCatalogStmt;
import com.starrocks.sql.ast.LabelName;
import com.starrocks.sql.ast.RestoreStmt;
import com.starrocks.sql.parser.NodePosition;
import com.starrocks.utframe.UtFrameUtils;
import mockit.Invocation;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

public class RestoreJobExternalCatalogTest {
    private static final String OLD_URI = "thrift://127.0.0.1:9083";
    private static final String SNAPSHOT_URI = "thrift://127.0.0.2:9083";
    private static final String MAPPING_CATALOG = "resource_mapping_inside_catalog_hive_r1";

    private static CatalogMgr catalogMgr;

    @BeforeAll
    public static void beforeClass() throws Exception {
        UtFrameUtils.createMinStarRocksCluster();
        catalogMgr = GlobalStateMgr.getCurrentState().getCatalogMgr();
    }

    @AfterEach
    public void tearDown() {
        for (String name : catalogMgr.getCatalogs().keySet()) {
            if (name.startsWith("ext_")) {
                catalogMgr.dropCatalog(new DropCatalogStmt(name));
            }
        }
    }

    private static Map<String, String> hiveConfig(String uri) {
        Map<String, String> config = new HashMap<>();
        config.put("type", "hive");
        config.put("hive.metastore.uris", uri);
        return config;
    }

    private static Catalog createLocalCatalog(String name) throws DdlException {
        catalogMgr.createCatalog("hive", name, "local", hiveConfig(OLD_URI));
        return catalogMgr.getCatalogByName(name);
    }

    private static Catalog snapshotCatalog(String name) {
        return new ExternalCatalog(1L, name, "snapshot", hiveConfig(SNAPSHOT_URI));
    }

    private static RestoreJob createJob(List<Catalog> catalogs) {
        BackupMeta backupMeta = new BackupMeta(Lists.newArrayList());
        backupMeta.setCatalogs(catalogs);
        RestoreJob job = new RestoreJob("restore_catalogs", "2026-12-09-00-00-00", -1, "", new BackupJobInfo(),
                false, 1, 3600_000L, GlobalStateMgr.getCurrentState(), 1L, backupMeta, new MvRestoreContext());
        job.setRepo(new Repository(1L, "repo", false, "bos://repo", null));
        return job;
    }

    private static void assertLocalDefinition(String name) {
        Catalog catalog = catalogMgr.getCatalogByName(name);
        Assertions.assertNotNull(catalog, name);
        Assertions.assertEquals("local", catalog.getComment());
        Assertions.assertEquals(OLD_URI, catalog.getConfig().get("hive.metastore.uris"));
    }

    @Test
    public void testCancelPendingJobKeepsExistingCatalogs() throws Exception {
        Catalog existing = createLocalCatalog("ext_existing");
        RestoreJob job = createJob(Lists.newArrayList(snapshotCatalog("ext_existing"), snapshotCatalog("ext_new")));

        Assertions.assertTrue(job.cancel().ok());

        Assertions.assertEquals(RestoreJobState.CANCELLED, job.getState());
        Assertions.assertSame(existing, catalogMgr.getCatalogByName("ext_existing"));
        Assertions.assertFalse(catalogMgr.catalogExists("ext_new"));
    }

    @Test
    public void testCancelAfterRestoreRollsBackCatalogs() throws Exception {
        createLocalCatalog("ext_existing");
        Catalog untouched = createLocalCatalog("ext_untouched");
        RestoreJob job = createJob(Lists.newArrayList(snapshotCatalog("ext_existing"), snapshotCatalog("ext_new")));

        job.run();
        Assertions.assertEquals(RestoreJobState.COMMITTING, job.getState());
        Assertions.assertEquals("snapshot", catalogMgr.getCatalogByName("ext_existing").getComment());
        Assertions.assertTrue(catalogMgr.catalogExists("ext_new"));

        Assertions.assertTrue(job.cancel().ok());

        Assertions.assertEquals(RestoreJobState.CANCELLED, job.getState());
        assertLocalDefinition("ext_existing");
        Assertions.assertFalse(catalogMgr.catalogExists("ext_new"));
        Assertions.assertSame(untouched, catalogMgr.getCatalogByName("ext_untouched"));
    }

    @Test
    public void testFailedRestoreRollsBackOnlyTouchedCatalogs() throws Exception {
        createLocalCatalog("ext_a");
        createLocalCatalog("ext_b");
        Catalog notReached = createLocalCatalog("ext_c");
        Catalog broken = new ExternalCatalog(1L, "ext_b", "snapshot", Maps.newHashMap());
        RestoreJob job = createJob(Lists.newArrayList(snapshotCatalog("ext_a"), broken, snapshotCatalog("ext_c")));

        // ext_b has no type, so creating it fails after its local catalog was dropped, and the job cancels itself
        job.run();

        Assertions.assertEquals(RestoreJobState.CANCELLED, job.getState());
        assertLocalDefinition("ext_a");
        assertLocalDefinition("ext_b");
        Assertions.assertSame(notReached, catalogMgr.getCatalogByName("ext_c"));
    }

    @Test
    public void testCancelDuringRestoreRollsBackCatalogs() throws Exception {
        createLocalCatalog("ext_existing");
        RestoreJob job = createJob(Lists.newArrayList(snapshotCatalog("ext_existing")));
        Thread canceller = new Thread(job::cancel);
        new MockUp<CatalogMgr>() {
            @Mock
            public void createCatalogForRestore(Invocation inv, Catalog catalog) throws InterruptedException {
                // the user cancels while the job is replacing the catalog
                canceller.start();
                long deadline = System.currentTimeMillis() + 10_000L;
                while (canceller.getState() != Thread.State.BLOCKED && canceller.getState() != Thread.State.TERMINATED
                        && System.currentTimeMillis() < deadline) {
                    Thread.sleep(10);
                }
                inv.proceed();
            }
        };
        job.run();
        canceller.join();

        Assertions.assertEquals(RestoreJobState.CANCELLED, job.getState());
        assertLocalDefinition("ext_existing");
    }

    @Test
    public void testReplayCancelDoesNotDropCatalogs() throws Exception {
        Catalog existing = createLocalCatalog("ext_existing");
        RestoreJob job = createJob(Lists.newArrayList(snapshotCatalog("ext_existing")));

        job.replayCancel();

        Assertions.assertSame(existing, catalogMgr.getCatalogByName("ext_existing"));
    }

    private static RestoreStmt createRestoreStmt(List<CatalogRef> catalogRefs) {
        Set<BackupObjectType> allMarker = catalogRefs.isEmpty() ?
                Sets.newHashSet(BackupObjectType.EXTERNAL_CATALOG) : Sets.newHashSet();
        return new RestoreStmt(new LabelName(null, "snapshot1"), "repo", List.of(), List.of(), catalogRefs,
                allMarker, false, "", Maps.newHashMap(), NodePosition.ZERO);
    }

    private static List<String> restoredCatalogNames(List<CatalogRef> catalogRefs, List<Catalog> snapshotCatalogs)
            throws DdlException {
        BackupMeta backupMeta = new BackupMeta(Lists.newArrayList());
        backupMeta.setCatalogs(snapshotCatalogs);
        new BackupHandler(GlobalStateMgr.getCurrentState())
                .checkAndFilterRestoreCatalogsInBackupMeta(createRestoreStmt(catalogRefs), backupMeta);
        return backupMeta.getCatalogs().stream().map(Catalog::getName).collect(Collectors.toList());
    }

    @Test
    public void testRestoreSkipsResourceMappingCatalogs() throws Exception {
        Assertions.assertEquals(List.of("ext_c1"),
                restoredCatalogNames(List.of(), Lists.newArrayList(snapshotCatalog("ext_c1"),
                        snapshotCatalog(MAPPING_CATALOG))));

        DdlException e = Assertions.assertThrows(DdlException.class,
                () -> restoredCatalogNames(List.of(), Lists.newArrayList(snapshotCatalog(MAPPING_CATALOG))));
        Assertions.assertTrue(e.getMessage().contains("No external catalog can be restored"), e.getMessage());

        e = Assertions.assertThrows(DdlException.class,
                () -> restoredCatalogNames(List.of(new CatalogRef("ext_c1"), new CatalogRef(MAPPING_CATALOG)),
                        Lists.newArrayList(snapshotCatalog("ext_c1"), snapshotCatalog(MAPPING_CATALOG))));
        Assertions.assertTrue(e.getMessage().contains("belongs to an external resource"), e.getMessage());

        e = Assertions.assertThrows(DdlException.class,
                () -> restoredCatalogNames(List.of(new CatalogRef("ext_c1", MAPPING_CATALOG)),
                        Lists.newArrayList(snapshotCatalog("ext_c1"))));
        Assertions.assertTrue(e.getMessage().contains("belongs to an external resource"), e.getMessage());
    }
}
