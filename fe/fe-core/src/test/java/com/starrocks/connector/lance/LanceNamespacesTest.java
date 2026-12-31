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

package com.starrocks.connector.lance;

import com.starrocks.catalog.LanceTable;
import com.starrocks.common.Config;
import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.credential.CloudConfiguration;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.azurebfs.AbfsConfiguration;
import org.apache.hadoop.fs.azurebfs.services.AuthType;
import org.apache.hadoop.util.functional.RemoteIterators;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;

import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@Execution(ExecutionMode.SAME_THREAD)
class LanceNamespacesTest {
    private static final String WAREHOUSE = "lance.catalog.warehouse";
    private static final String ROOT_DATABASE = "lance.namespace.root_database";
    private static final String MAX_DEPTH = "lance.namespace.max_depth";
    private static final String MAX_COUNT = "lance.namespace.max_count";

    @TempDir
    Path warehouse;

    @Test
    void discoverNestedDirectoriesWithoutDescendingIntoDatasets() throws IOException {
        Files.createDirectories(warehouse.resolve("team/project/events.lance/data"));
        Files.createDirectories(warehouse.resolve("team/other/_versions"));
        Files.createDirectories(warehouse.resolve("__manifest/data"));
        Files.createDirectories(warehouse.resolve("root.lance/_indices"));
        Files.createSymbolicLink(warehouse.resolve("cycle"), warehouse);
        Files.createFile(warehouse.resolve("README"));
        LanceMetadata metadata = new LanceMetadata("lance", Map.of(WAREHOUSE, warehouse.toString(), ROOT_DATABASE, "datasets"));
        assertEquals(List.of("datasets", "team", "team$project"), metadata.listDbNames(null));
        assertSame(metadata.getDb(null, "team$project"), metadata.getDb(null, "TEAM$Project"));
        assertEquals("team$project", metadata.getDb(null, "TEAM$Project").getFullName());
        assertTrue(metadata.dbExists(null, "TEAM"));
        assertFalse(metadata.dbExists(null, "default"));
        assertNull(metadata.getDb(null, "team$project$events.lance"));
        assertTrue(metadata.listTableNames(null, "missing").isEmpty());
        assertNull(metadata.getTable(null, "missing", "events"));
    }

    @Test
    void resolveOnlyDiscoveredComponentsAndKeepLiteralSeparatorsDistinct() throws IOException {
        Files.createDirectories(warehouse.resolve("a/b"));
        Files.createDirectories(warehouse.resolve("a$b"));
        Files.createDirectories(warehouse.resolve("a%24b"));
        Files.createDirectories(warehouse.resolve("中 +"));
        LanceMetadata metadata = new LanceMetadata("lance", Map.of(WAREHOUSE, warehouse.toUri().toString()));
        List<String> names = metadata.listDbNames(null);
        assertTrue(names.containsAll(List.of("a$b", "a%24b", "a%2524b", "%E4%B8%AD%20%2B")));
        assertNotEquals(metadata.getDb(null, "a$b").getId(), metadata.getDb(null, "a%24b").getId());
        for (String invalid : List.of("$a", "a$", "a$$b", "..", "a$..", "a/b", "a%2Fb", "%2E%2E", "a%ZZ")) {
            assertNull(metadata.getDb(null, invalid), invalid);
        }
    }

    @Test
    void keepCatalogSchemeAndEscapeObjectStorePathsExactlyOnce() throws Exception {
        FileSystem fs = mock(FileSystem.class);
        List<FileStatus> entries = List.of("Team$1", "project%20", "events.lance").stream()
                .map(name -> new FileStatus(0, true, 1, 0, 0, new org.apache.hadoop.fs.Path("s3a://bucket/" + name)))
                .toList();
        for (String root : List.of("s3://bucket", "s3://bucket/")) {
            URI uri = URI.create(root);
            when(fs.listStatusIterator(new org.apache.hadoop.fs.Path(uri)))
                    .thenReturn(RemoteIterators.remoteIteratorFromIterable(entries));
            assertEquals(Map.of("Team$1", "s3://bucket/Team$1", "project%20", "s3://bucket/project%2520"),
                    LanceDirectoryCatalog.listRemoteNamespaces(uri, fs, 2).orElseThrow());
        }
        verify(fs, never()).exists(any());
        URI dataset = URI.create("s3://bucket/bare");
        FileStatus versions = new FileStatus(0, true, 1, 0, 0, new org.apache.hadoop.fs.Path("s3a://bucket/bare/_versions"));
        when(fs.listStatusIterator(new org.apache.hadoop.fs.Path(dataset)))
                .thenReturn(RemoteIterators.remoteIteratorFromSingleton(versions));
        assertTrue(LanceDirectoryCatalog.listRemoteNamespaces(dataset, fs, 2).isEmpty());
    }

    @Test
    void measureDatabaseNameAfterEncoding() throws IOException {
        Files.createDirectory(warehouse.resolve("中".repeat(29)));
        LanceMetadata metadata = new LanceMetadata("lance", Map.of(WAREHOUSE, warehouse.toString()));
        StarRocksConnectorException failure = assertThrows(StarRocksConnectorException.class, () -> metadata.listDbNames(null));
        assertTrue(failure.getMessage().contains("256"));
    }

    @Test
    void isolatePinnedTablesAndNameIndexesByNamespace() throws IOException {
        String root = warehouse.toString();
        String nested = Files.createDirectories(warehouse.resolve("Team/Project")).toUri().toASCIIString();
        LanceDirectoryCatalog directory = spy(new LanceDirectoryCatalog());
        doReturn("[\"Events\"]").when(directory).listTables(root, "{}");
        doReturn("[\"Events\"]").when(directory).listTables(nested, "{}");
        doReturn(description("root", 2)).when(directory).describeTable(root, "{}", "Events");
        doReturn(description("nested", 7)).when(directory).describeTable(nested, "{}", "Events");
        LanceMetadata metadata = new LanceMetadata("lance", Map.of(WAREHOUSE, root), directory);

        LanceTable first = (LanceTable) metadata.getTable(null, "default", "events");
        verify(directory, never()).listNamespaces(any(), any(), anyInt(), any());
        LanceTable second = (LanceTable) metadata.getTable(null, "team$project", "EVENTS");
        assertEquals(2, first.getDatasetVersion());
        assertEquals(7, second.getDatasetVersion());
        assertNotEquals(first.getId(), second.getId());
        assertEquals("Team$Project", second.getCatalogDBName());
        assertEquals("Team$Project", second.toThrift(List.of()).getDbName());
        assertEquals("nested", second.getUri());
        assertTrue(metadata.tableExists(null, "Team$Project", "events"));
        assertSame(second, metadata.getTable(null, "Team$Project", "Events"));
        assertSame(first, metadata.getTable(null, "default", "Events"));
        assertEquals(List.of("Events"), metadata.listTableNames(null, "team$project"));
        verify(directory).listTables(nested, "{}");
        verify(directory).describeTable(nested, "{}", "Events");
        verify(directory).listTables(root, "{}");
    }

    private static String description(String location, long version) {
        return """
                {"location":"%s","version":%d,"schema":{"fields":[
                  {"name":"id","nullable":false,"type":{"name":"int","bitWidth":64,"isSigned":true},"children":[]}]}}
                """.formatted(location, version);
    }

    @Test
    void onlyVisitRequestedAncestorsAndRetryIncompleteListings() {
        LanceDirectoryCatalog directory = mock(LanceDirectoryCatalog.class);
        String root = "s3://bucket/warehouse";
        String team = root + "/Team";
        String other = root + "/Other";
        LanceMetadata metadata = new LanceMetadata("lance", Map.of(WAREHOUSE, root, MAX_COUNT, "3"), directory);
        when(directory.listNamespaces(eq(root), any(), eq(3), any()))
                .thenReturn(Optional.of(Map.of("Team", team, "Other", other)));
        when(directory.listNamespaces(eq(team), any(), eq(1), any()))
                .thenThrow(new StarRocksConnectorException("Access denied"))
                .thenReturn(Optional.of(Map.of("Project", team + "/Project")));
        when(directory.listNamespaces(eq(team + "/Project"), any(), eq(0), any())).thenReturn(Optional.of(Map.of()));
        assertThrows(StarRocksConnectorException.class, () -> metadata.getDb(null, "Team$Project"));
        assertTrue(metadata.dbExists(null, "Team$Project"));
        verify(directory).listNamespaces(eq(root), any(), eq(3), any());
        verify(directory, never()).listNamespaces(eq(other), any(), anyInt(), any());
    }

    @Test
    void rejectAmbiguousNamespacesAndRootAliasCollisions() {
        for (Map<String, String> entries : List.of(Map.of("TEAM", "/TEAM", "team", "/team"), Map.of("DATASETS", "/DATASETS"))) {
            LanceDirectoryCatalog directory = mock(LanceDirectoryCatalog.class);
            when(directory.listNamespaces(any(), any(), anyInt(), any())).thenReturn(Optional.of(entries));
            LanceMetadata metadata = new LanceMetadata("lance", Map.of(WAREHOUSE, "/warehouse", ROOT_DATABASE, "datasets"),
                    directory);
            StarRocksConnectorException error = assertThrows(StarRocksConnectorException.class, () -> metadata.listDbNames(null));
            assertTrue(error.getMessage().contains("Ambiguous"));
            assertEquals("datasets", metadata.getDb(null, "datasets").getFullName());
        }
    }

    @Test
    void rejectInformationSchemaAsDatabaseName() throws IOException {
        String root = warehouse.toString();
        assertThrows(StarRocksConnectorException.class, () -> new LanceMetadata("lance",
                Map.of(WAREHOUSE, root, ROOT_DATABASE, "Information_Schema")));
        Files.createDirectories(warehouse.resolve("team/information_schema"));
        assertTrue(new LanceMetadata("lance", Map.of(WAREHOUSE, root)).dbExists(null, "team$information_schema"));
        Files.createDirectory(warehouse.resolve("INFORMATION_SCHEMA"));
        LanceMetadata metadata = new LanceMetadata("lance", Map.of(WAREHOUSE, root));
        var failure = assertThrows(StarRocksConnectorException.class, () -> metadata.listDbNames(null));
        assertTrue(failure.getMessage().contains("Ambiguous Lance namespace"));
    }

    @Test
    void boundDepthAndCountWithoutCountingTheRoot() throws IOException {
        Files.createDirectories(warehouse.resolve("team/project"));
        String root = warehouse.toString();
        assertEquals(3, new LanceMetadata("lance", Map.of(WAREHOUSE, root, MAX_DEPTH, "2", MAX_COUNT, "2"))
                .listDbNames(null).size());
        for (String property : List.of(MAX_DEPTH, MAX_COUNT)) {
            LanceMetadata metadata = new LanceMetadata("lance", Map.of(WAREHOUSE, root, property, "1"));
            assertThrows(StarRocksConnectorException.class, () -> metadata.getDb(null, "team$project"));
            assertThrows(StarRocksConnectorException.class, () -> metadata.listDbNames(null));
            for (String invalid : List.of("0", "-1", "oops", property.equals(MAX_DEPTH) ? "129" : "100001")) {
                assertThrows(StarRocksConnectorException.class,
                        () -> new LanceMetadata("lance", Map.of(WAREHOUSE, root, property, invalid)));
            }
        }
    }

    @Test
    void doNotCacheOrDiscloseFailedDirectoryListing() throws IOException {
        Path missing = warehouse.resolve("missing");
        LanceMetadata metadata = new LanceMetadata("lance", Map.of(WAREHOUSE, missing.toString()));
        StarRocksConnectorException failure = assertThrows(StarRocksConnectorException.class, () -> metadata.listDbNames(null));
        assertFalse(failure.getMessage().contains(missing.toString()));
        Files.createDirectories(missing.resolve("Recovered"));
        assertEquals(List.of("default", "Recovered"), metadata.listDbNames(null));
    }

    @Test
    void buildsHadoopListingConfigForNativeAzureBlobCredentials() throws Exception {
        String root = "wasbs://data@acct.blob.core.windows.net/root/";
        URI catalogUri = URI.create(root);
        boolean originalNativeSdk = Config.azure_use_native_sdk;
        Config.azure_use_native_sdk = true;
        try {
            CloudConfiguration sharedKeyCloud = LanceStorageOptions.buildCloudConfiguration(Map.of(
                    "azure.blob.storage_account", "acct",
                    "azure.blob.shared_key", "secret-key"));
            Configuration sharedKeyConf = LanceStorageOptions.buildHadoopConfiguration(root, sharedKeyCloud);
            assertEquals("secret-key", sharedKeyConf.get("fs.azure.account.key.acct.blob.core.windows.net"));
            assertEquals(catalogUri, LanceStorageOptions.toHadoopListingUri(catalogUri, sharedKeyConf));

            CloudConfiguration sasCloud = LanceStorageOptions.buildCloudConfiguration(Map.of(
                    "azure.blob.storage_account", "acct",
                    "azure.blob.sas_token", "?sv=2022-11-02&sig=abc"));
            Configuration sasConf = LanceStorageOptions.buildHadoopConfiguration(root, sasCloud);
            assertEquals("sv=2022-11-02&sig=abc", sasConf.get("fs.azure.sas.data.acct.blob.core.windows.net"));
            assertEquals(catalogUri, LanceStorageOptions.toHadoopListingUri(catalogUri, sasConf));

            CloudConfiguration spCloud = LanceStorageOptions.buildCloudConfiguration(Map.of(
                    "azure.blob.storage_account", "acct",
                    "azure.blob.oauth2_client_id", "cid",
                    "azure.blob.oauth2_client_secret", "csec",
                    "azure.blob.oauth2_tenant_id", "tid"));
            Configuration spConf = LanceStorageOptions.buildHadoopConfiguration(root, spCloud);
            assertEquals("OAuth", spConf.get("fs.azure.account.auth.type.acct.dfs.core.windows.net"));
            assertEquals("cid", spConf.get("fs.azure.account.oauth2.client.id.acct.dfs.core.windows.net"));
            assertEquals("csec", spConf.get("fs.azure.account.oauth2.client.secret.acct.dfs.core.windows.net"));
            assertEquals("https://login.microsoftonline.com/tid/oauth2/token",
                    spConf.get("fs.azure.account.oauth2.client.endpoint.acct.dfs.core.windows.net"));
            URI spListingUri = LanceStorageOptions.toHadoopListingUri(catalogUri, spConf);
            assertEquals(URI.create("abfss://data@acct.dfs.core.windows.net/root/"), spListingUri);

            CloudConfiguration msiCloud = LanceStorageOptions.buildCloudConfiguration(Map.of(
                    "azure.blob.storage_account", "acct",
                    "azure.blob.oauth2_use_managed_identity", "true",
                    "azure.blob.oauth2_client_id", "cid"));
            Configuration msiConf = LanceStorageOptions.buildHadoopConfiguration(root, msiCloud);
            assertEquals("org.apache.hadoop.fs.azurebfs.oauth2.MsiTokenProvider",
                    msiConf.get("fs.azure.account.oauth.provider.type.acct.dfs.core.windows.net"));
            assertEquals(URI.create("abfss://data@acct.dfs.core.windows.net/root/"),
                    LanceStorageOptions.toHadoopListingUri(catalogUri, msiConf));

            FileSystem fs = mock(FileSystem.class);
            FileStatus team = new FileStatus(0, true, 1, 0, 0,
                    new org.apache.hadoop.fs.Path("abfss://data@acct.dfs.core.windows.net/root/team"));
            when(fs.listStatusIterator(new org.apache.hadoop.fs.Path(spListingUri)))
                    .thenReturn(RemoteIterators.remoteIteratorFromSingleton(team));
            assertEquals(Map.of("team", "wasbs://data@acct.blob.core.windows.net/root/team"),
                    LanceDirectoryCatalog.listRemoteNamespaces(catalogUri, spListingUri, fs, 2, Set.of()).orElseThrow());
        } finally {
            Config.azure_use_native_sdk = originalNativeSdk;
        }
    }

    @Test
    void abfsUsesBlobCredentialsForNamespaceListing() throws Exception {
        String host = "acct.dfs.core.windows.net";
        String root = "abfss://data@" + host + "/root/";
        boolean originalNativeSdk = Config.azure_use_native_sdk;
        Config.azure_use_native_sdk = true;
        try {
            var key = LanceStorageOptions.buildCloudConfiguration(Map.of(
                    "azure.blob.storage_account", "acct", "azure.blob.shared_key", "a2V5"));
            var keyConf = new AbfsConfiguration(LanceStorageOptions.buildHadoopConfiguration(root, key), host);
            assertEquals(AuthType.SharedKey, keyConf.getAuthType(host));
            assertEquals("a2V5", keyConf.getStorageAccountKey());

            var sas = LanceStorageOptions.buildCloudConfiguration(Map.of("azure.blob.sas_token", "?sig=test"));
            var sasConf = new AbfsConfiguration(LanceStorageOptions.buildHadoopConfiguration(root, sas), host);
            assertEquals(AuthType.SAS, sasConf.getAuthType(host));
            assertEquals("sig=test", sasConf.getSASTokenProvider().getSASToken(host, "data", "/root", "list"));

            var identity = LanceStorageOptions.buildCloudConfiguration(Map.of(
                    "azure.blob.oauth2_use_managed_identity", "true", "azure.blob.oauth2_client_id", "cid"));
            var oauth = new AbfsConfiguration(LanceStorageOptions.buildHadoopConfiguration(root, identity), host);
            assertEquals(AuthType.OAuth, oauth.getAuthType(host));
            assertEquals("MsiTokenProvider", oauth.getTokenProvider().getClass().getSimpleName());
        } finally {
            Config.azure_use_native_sdk = originalNativeSdk;
        }
    }

    @Test
    void unvisitedBareSiblingDoesNotBlockNestedNamespace() throws Exception {
        String root = "s3://bucket/warehouse";
        var parent = new org.apache.hadoop.fs.Path(root);
        var bare = new FileStatus(0, true, 1, 0, 0, new org.apache.hadoop.fs.Path(parent, "z"));
        var team = new FileStatus(0, true, 1, 0, 0, new org.apache.hadoop.fs.Path(parent, "team"));
        var project = new FileStatus(0, true, 1, 0, 0, new org.apache.hadoop.fs.Path(team.getPath(), "project"));
        FileSystem fs = mock(FileSystem.class);
        when(fs.listStatusIterator(parent)).thenReturn(RemoteIterators.remoteIteratorFromIterable(List.of(team, bare)));
        when(fs.listStatusIterator(team.getPath())).thenReturn(RemoteIterators.remoteIteratorFromSingleton(project));
        when(fs.listStatusIterator(project.getPath())).thenReturn(RemoteIterators.remoteIteratorFromIterable(List.of()));
        when(fs.exists(new org.apache.hadoop.fs.Path(bare.getPath(), "_versions"))).thenReturn(true);
        try (var filesystems = mockStatic(FileSystem.class)) {
            filesystems.when(() -> FileSystem.get(any(URI.class), any(Configuration.class))).thenReturn(fs);
            var metadata = new LanceMetadata("lance", Map.of(WAREHOUSE, root, MAX_COUNT, "2"));
            assertTrue(metadata.dbExists(null, "team$project"));
        }
    }

    @Test
    void ignoresBareRootNamedDatasetAndRefundsCountBudget() throws Exception {
        Files.createDirectories(warehouse.resolve("default/_versions"));
        Files.createDirectories(warehouse.resolve("team"));
        LanceMetadata localMetadata = new LanceMetadata("lance", Map.of(
                WAREHOUSE, warehouse.toString(),
                ROOT_DATABASE, "default",
                MAX_COUNT, "1"));
        assertEquals(List.of("default", "team"), localMetadata.listDbNames(null));

        URI root = URI.create("s3://bucket/warehouse");
        FileSystem fs = mock(FileSystem.class);
        var parent = new org.apache.hadoop.fs.Path(root);
        var bare = new FileStatus(0, true, 1, 0, 0, new org.apache.hadoop.fs.Path(parent, "default"));
        var team = new FileStatus(0, true, 1, 0, 0, new org.apache.hadoop.fs.Path(parent, "team"));
        when(fs.exists(new org.apache.hadoop.fs.Path(bare.getPath(), "_versions"))).thenReturn(true);
        for (var entries : List.of(List.of(bare, team), List.of(team, bare))) {
            when(fs.listStatusIterator(parent)).thenReturn(RemoteIterators.remoteIteratorFromIterable(entries));
            assertEquals(Map.of("team", root + "/team"),
                    LanceDirectoryCatalog.listRemoteNamespaces(root, fs, 1).orElseThrow());
        }

        when(fs.exists(new org.apache.hadoop.fs.Path(bare.getPath(), "_versions"))).thenReturn(false);
        when(fs.listStatusIterator(parent)).thenReturn(RemoteIterators.remoteIteratorFromIterable(List.of(bare, team)));
        assertThrows(StarRocksConnectorException.class, () -> LanceDirectoryCatalog.listRemoteNamespaces(root, fs, 1));
    }
}
