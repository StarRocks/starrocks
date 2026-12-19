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

package com.starrocks.odps.reader;

import com.starrocks.jni.connector.OffHeapTable;
import com.sun.net.httpserver.HttpServer;
import org.apache.arrow.compression.CommonsCompressionFactory;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.TimeStampMilliVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.compression.CompressionUtil;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.apache.arrow.vector.ipc.message.IpcOption;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.channels.Channels;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.ZoneId;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class OdpsSplitScannerTest {
    private static final Instant SAMPLE = Instant.parse("1990-07-01T00:00:00Z");

    @Test
    void testReadWithAndWithoutLegacyReadSession() throws Exception {
        // Exercise the actual SDK request for each split, without depending on Java session serialization.
        byte[] data = zstdBatch();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        List<String> requests = new CopyOnWriteArrayList<>();
        server.createContext("/projects/p/tables/t", exchange -> {
            byte[] schema = """
                    <Table><Name>t</Name><Project>p</Project><Schema><![CDATA[
                    {"columns":[{"name":"id","type":"bigint"},{"name":"dt","type":"datetime"}],"partitionKeys":[]}
                    ]]></Schema></Table>
                    """.getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, schema.length);
            exchange.getResponseBody().write(schema);
            exchange.close();
        });
        server.createContext("/api/storage/v1/projects/p/schemas/default/tables/t/data", exchange -> {
            requests.add(exchange.getRequestURI().getQuery());
            exchange.sendResponseHeaders(200, data.length);
            exchange.getResponseBody().write(data);
            exchange.close();
        });
        server.start();
        try {
            String endpoint = "http://127.0.0.1:" + server.getAddress().getPort();
            Map<String, String> params = new HashMap<>(Map.of("project_name", "p", "table_name", "t",
                    "access_id", "mock", "access_key", "mock", "endpoint", endpoint, "tunnel_endpoint", endpoint,
                    "required_fields", "id,dt", "session_id", "session1"));
            for (boolean legacy : List.of(false, true)) {
                // Only old FEs send read_session. Ignore its contents and keep the worker's JVM zone.
                if (legacy) {
                    params.put("read_session", "incompatible-legacy-session");
                }
                for (String zone : List.of(legacy ? "CST" : "Asia/Shanghai", "America/Los_Angeles")) {
                    params.put("time_zone", zone);
                    ZoneId expectedZone = legacy ? ZoneId.systemDefault() : ZoneId.of(zone);
                    params.put("split_policy", "size");
                    params.put("split_index", "7");
                    verifyRead(params, expectedZone);
                    params.remove("split_index");
                    params.put("split_policy", "row_offset");
                    params.put("start_index", "8");
                    params.put("num_record", "2");
                    verifyRead(params, expectedZone);
                    params.remove("start_index");
                    params.remove("num_record");
                }
            }
            assertEquals(8, requests.size());
            for (int i = 0; i < requests.size(); i += 2) {
                assertTrue(requests.get(i).contains("session_id=session1"));
                assertTrue(requests.get(i).contains("split_index=7"));
                assertTrue(requests.get(i + 1).contains("session_id=session1"));
                assertTrue(requests.get(i + 1).contains("row_index=8"));
                assertTrue(requests.get(i + 1).contains("row_count=2"));
            }
        } finally {
            server.stop(0);
        }
    }

    private static byte[] zstdBatch() throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try (RootAllocator allocator = new RootAllocator();
                VectorSchemaRoot root = VectorSchemaRoot.of(new BigIntVector("id", allocator),
                        new TimeStampMilliVector("dt", allocator));
                ArrowStreamWriter writer = new ArrowStreamWriter(root, null, Channels.newChannel(out),
                        IpcOption.DEFAULT, CommonsCompressionFactory.INSTANCE, CompressionUtil.CodecType.ZSTD)) {
            BigIntVector ids = (BigIntVector) root.getVector(0);
            ids.setSafe(0, Long.MIN_VALUE);
            ids.setNull(1);
            TimeStampMilliVector times = (TimeStampMilliVector) root.getVector(1);
            times.setSafe(0, SAMPLE.toEpochMilli());
            times.setNull(1);
            root.setRowCount(2);
            writer.start();
            writer.writeBatch();
            writer.end();
        }
        return out.toByteArray();
    }

    private static void verifyRead(Map<String, String> params, ZoneId expectedZone) throws IOException {
        OdpsSplitScanner scanner = new OdpsSplitScanner(4096, params);
        scanner.open();
        try {
            scanner.getNextOffHeapChunk();
            OffHeapTable chunk = scanner.getOffHeapTable();
            try {
                assertEquals(2, chunk.getNumRows());
                assertEquals(Long.MIN_VALUE, chunk.vectors[0].getLong(0));
                assertTrue(chunk.vectors[0].isNullAt(1));
                // SR packs a Julian day and the number of microseconds since midnight.
                var local = SAMPLE.atZone(expectedZone);
                long day = local.toLocalDate().toEpochDay() + 2440588;
                long micros = local.toLocalTime().toNanoOfDay() / 1000;
                assertEquals((day << 40) | micros, chunk.vectors[1].getLong(0));
                assertTrue(chunk.vectors[1].isNullAt(1));
            } finally {
                chunk.close();
            }
            scanner.getNextOffHeapChunk();
            try {
                assertEquals(0, scanner.getOffHeapTable().getNumRows());
            } finally {
                scanner.getOffHeapTable().close();
            }
        } finally {
            scanner.close();
        }
    }
}
