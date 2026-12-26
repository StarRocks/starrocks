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

package com.starrocks.lance.metadata;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.lance.Dataset;
import org.lance.WriteParams;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.BiFunction;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class LanceRestNamespaceTest {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final String TEAM = "[\"tenant\",\"team\"]";
    private final List<String> paths = new CopyOnWriteArrayList<>();
    private final List<String> headers = new CopyOnWriteArrayList<>();
    private volatile BiFunction<String, String, String> response;
    private HttpServer server;
    private String connection;
    @TempDir
    Path warehouse;

    @BeforeEach
    void start() throws Exception {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            try (exchange) {
                String path = exchange.getRequestURI().getPath();
                paths.add(path);
                headers.add(exchange.getRequestHeaders().getFirst("Authorization"));
                String query = exchange.getRequestURI().getQuery();
                byte[] bytes = response.apply(path, query == null ? "" : query).getBytes(StandardCharsets.UTF_8);
                exchange.getResponseHeaders().set("Content-Type", "application/json");
                exchange.sendResponseHeaders(200, bytes.length);
                exchange.getResponseBody().write(bytes);
            }
        });
        server.start();
        connection = JSON.writeValueAsString(Map.of("uri", "http://127.0.0.1:" + server.getAddress().getPort(),
                "delimiter", "$", "headers.authorization", "Bearer example"));
    }

    @AfterEach
    void stop() {
        server.stop(0);
    }

    @Test
    void discoverPagesAndDescribeRealDataset() throws Exception {
        Path location = warehouse.resolve("events.lance");
        try (RootAllocator allocator = new RootAllocator();
                Dataset ignored = Dataset.create(allocator, location.toString(),
                        new Schema(List.of(Field.nullable("id", new ArrowType.Int(64, true)))),
                        new WriteParams.Builder().build())) {
            String description = JSON.writeValueAsString(Map.of("location", location.toString(), "version", 1));
            response = (path, query) -> {
                boolean next = query.contains("page_token=next");
                return switch (path) {
                    case "/v1/namespace/tenant/list" -> next ? "{\"namespaces\":[\"other\"]}"
                            : "{\"namespaces\":[\"team\"],\"page_token\":\"next\"}";
                    case "/v1/namespace/tenant$team/table/list" -> next ? "{\"tables\":[\"logs\",\"events\"]}"
                            : "{\"tables\":[\"events\"],\"page_token\":\"next\"}";
                    case "/v1/table/tenant$team$events/describe" -> description;
                    default -> "{}";
                };
            };
            var namespaces = JSON.readTree(LanceRestNamespace.listNamespaces(connection, "[\"tenant\"]", "2"));
            assertEquals(JSON.readTree(TEAM), namespaces.get("team"));
            assertEquals(2, namespaces.size());
            assertEquals("[\"events\",\"logs\"]", LanceRestNamespace.listTables(connection, TEAM));
            String result = LanceRestNamespace.describeTable(connection, TEAM, "events", warehouse.toString(), "{}");
            assertEquals("id", JSON.readTree(result).at("/schema/fields/0/name").asText());
            assertEquals(1, JSON.readTree(result).get("version").asLong());
            assertFalse(result.contains("Bearer"));
            assertEquals(5, paths.size());
            assertTrue(headers.stream().allMatch("Bearer example"::equals));
        }
    }

    @Test
    void rejectIncompleteOrAmbiguousListings() {
        response = (path, query) -> "{\"namespaces\":[\"child\"],\"page_token\":\"repeat\"}";
        assertThrows(IllegalStateException.class, () -> LanceRestNamespace.listNamespaces(connection, "[]", "2"));
        assertEquals(2, paths.size());
        assertThrows(IllegalStateException.class, () -> LanceRestNamespace.listNamespaces(connection, "[]", "0"));
        response = (path, query) -> "{\"tables\":[\"invalid$id\"]}";
        assertThrows(IllegalArgumentException.class, () -> LanceRestNamespace.listTables(connection, TEAM));
    }

    @Test
    void rejectUnsupportedMetadataBeforeOpeningStorage() {
        for (String field : List.of("\"managed_versioning\":true", "\"is_only_declared\":true",
                "\"storage_options\":{\"key\":\"value\"}")) {
            response = (path, query) -> "{\"location\":\"s3://bucket/root/missing\"," + field + "}";
            assertThrows(UnsupportedOperationException.class, () -> LanceRestNamespace.describeTable(
                    connection, TEAM, "events", "s3://bucket/root", "{}"));
        }
    }

    @Test
    void confineLocationsToWarehouse() throws Exception {
        String expected = "s3://bucket/root/team/data.lance";
        assertEquals(expected, LanceRestNamespace.checkedLocation("s3://bucket/root/", expected));
        for (String uri : List.of("s3://other/root/events", "s3://bucket/root2/events", "s3://bucket/root/../events",
                "s3://bucket/root/%2e%2e/events", "s3://bucket/root/events?sig=hidden", "file:///tmp/events")) {
            assertThrows(UnsupportedOperationException.class,
                    () -> LanceRestNamespace.checkedLocation("s3://bucket/root", uri));
        }
    }
}
