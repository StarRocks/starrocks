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
import com.starrocks.common.util.PrintableMap;
import com.starrocks.connector.ConnectorContext;
import com.starrocks.connector.ConnectorTableVersion;
import com.starrocks.connector.PointerType;
import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.credential.CredentialUtil;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.startsWith;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;

class LanceRestCatalogTest {
    private static final String ENDPOINT = "lance.rest.uri";
    private static final String TOKEN = "lance.rest.token";
    private static final String WAREHOUSE = "s3://bucket/root/";
    private static final Map<String, String> SETTINGS = Map.of(
            "lance.catalog.type", "rest",
            "lance.catalog.warehouse", WAREHOUSE,
            ENDPOINT, "https://namespace.example.org",
            TOKEN, "example-token",
            "lance.namespace.root", "tenant",
            "lance.namespace.root_database", "datasets");
    private static final String TEAM = "[\"tenant\",\"Team\"]";
    private static final String PROJECT = "[\"tenant\",\"Team\",\"project\"]";

    @Test
    void scopeLookupsAndSnapshotsByNamespace() {
        LanceRestCatalog catalog = spy(new LanceRestCatalog(SETTINGS));
        doReturn("{\"Team\":" + TEAM + "}").when(catalog)
                .invoke(eq(true), eq("listNamespaces"), anyString(), eq("[\"tenant\"]"), anyString());
        doReturn("{\"project\":" + PROJECT + "}").when(catalog)
                .invoke(eq(true), eq("listNamespaces"), anyString(), eq(TEAM), anyString());
        doReturn("{}").when(catalog).invoke(eq(true), eq("listNamespaces"), anyString(), eq(PROJECT), anyString());
        doReturn("[\"Events\"]").when(catalog).invoke(eq(true), eq("listTables"), anyString(), eq(PROJECT));
        doReturn("""
                {"location":"s3://bucket/root/events.lance","version":8,"schema":{"fields":[
                  {"name":"id","nullable":false,"type":{"name":"int","bitWidth":64,"isSigned":true},"children":[]}
                ]}}
                """).when(catalog).invoke(eq(true), eq("describeTable"), anyString(),
                eq(PROJECT), eq("Events"), eq(WAREHOUSE), eq("{}"));
        LanceMetadata metadata = new LanceMetadata("remote", SETTINGS, catalog);
        assertEquals(List.of("datasets", "Team", "Team$project"), metadata.listDbNames(null));
        assertEquals(List.of("Events"), metadata.listTableNames(null, "team$project"));
        LanceTable table = (LanceTable) metadata.getTable(null, "Team$project", "events");
        assertEquals("Team$project", table.getCatalogDBName());
        assertEquals(8, table.getDatasetVersion());
        assertSame(table, metadata.getTable(null, "TEAM$PROJECT", "EVENTS"));
        assertFalse(table.getCloudConfiguration().toString().contains(SETTINGS.get(TOKEN)));
        verify(catalog).invoke(eq(true), eq("describeTable"), startsWith("{"), eq(PROJECT),
                eq("Events"), eq(WAREHOUSE), eq("{}"));
    }

    @Test
    void protectServiceCredentials() {
        assertTrue(PrintableMap.isSensitiveKey("LANCE.REST.TOKEN"));
        assertNotEquals(SETTINGS.get(TOKEN), CredentialUtil.maskedCopy(SETTINGS).get(TOKEN));
        for (String endpoint : List.of("", "file:///tmp/warehouse", "https://secret@host", "https://host?key=secret",
                "http://host", "https://host/#secret")) {
            Map<String, String> properties = new HashMap<>(SETTINGS);
            properties.put(ENDPOINT, endpoint);
            var failure = assertThrows(StarRocksConnectorException.class, () -> new LanceMetadata("remote", properties));
            assertFalse(failure.getMessage().contains("secret"));
            assertFalse(failure.getMessage().contains(SETTINGS.get(TOKEN)));
        }
        Map<String, String> properties = new HashMap<>(SETTINGS);
        properties.put(TOKEN, "invalid\r\nheader");
        assertThrows(StarRocksConnectorException.class, () -> new LanceMetadata("remote", properties));
        properties.remove(TOKEN);
        properties.put(ENDPOINT, "http://localhost:8080");
        properties.put("lance.namespace.root", "tenant$$path");
        assertThrows(StarRocksConnectorException.class, () -> new LanceMetadata("remote", properties));
        properties.remove("lance.namespace.root");
        assertEquals("[]", LanceRestCatalog.rootId(properties));
        assertTrue(new LanceMetadata("remote", properties).dbExists(null, "datasets"));
    }

    @Test
    void rejectTimeTravelAndSnapshotCacheOnRestCatalog() {
        LanceRestCatalog catalog = spy(new LanceRestCatalog(SETTINGS));
        doReturn("{\"Team\":" + TEAM + "}").when(catalog)
                .invoke(eq(true), eq("listNamespaces"), anyString(), eq("[\"tenant\"]"), anyString());
        doReturn("{\"project\":" + PROJECT + "}").when(catalog)
                .invoke(eq(true), eq("listNamespaces"), anyString(), eq(TEAM), anyString());
        doReturn("{}").when(catalog).invoke(eq(true), eq("listNamespaces"), anyString(), eq(PROJECT), anyString());
        doReturn("[\"Events\"]").when(catalog).invoke(eq(true), eq("listTables"), anyString(), eq(PROJECT));
        LanceMetadata metadata = new LanceMetadata("remote", SETTINGS, catalog);

        for (ConstantOperator selector : List.of(
                ConstantOperator.createBigint(3L),
                ConstantOperator.createVarchar("release"),
                ConstantOperator.createVarchar("branch:dev"))) {
            StarRocksConnectorException failure = assertThrows(StarRocksConnectorException.class,
                    () -> metadata.getTableAtVersion(null, "Team$project", "events",
                            new ConnectorTableVersion(PointerType.VERSION, selector)));
            assertTrue(failure.getMessage().contains("FOR VERSION AS OF"));
        }

        Map<String, String> withCache = new HashMap<>(SETTINGS);
        withCache.put("lance.fe.snapshot_cache.enabled", "true");
        StarRocksConnectorException cacheFailure = assertThrows(StarRocksConnectorException.class,
                () -> new LanceConnector(new ConnectorContext("remote", "lance", withCache)));
        assertTrue(cacheFailure.getMessage().contains("directory"));
    }
}
