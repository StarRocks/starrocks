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

package com.starrocks.connector.jdbc;

import com.mockrunner.mock.jdbc.MockResultSet;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.JDBCResource;
import com.starrocks.catalog.JDBCTable;
import com.starrocks.catalog.Table;
import com.starrocks.qe.ConnectContext;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.PrintWriter;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.Types;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Logger;
import javax.sql.DataSource;

import static com.starrocks.catalog.JDBCResource.DRIVER_CLASS;

public class JDBCMetaCacheNullLoadTest {

    private Map<String, String> buildMysqlProperties(boolean enableCache) {
        Map<String, String> props = new HashMap<>();
        props.put(DRIVER_CLASS, "org.mariadb.jdbc.Driver");
        props.put(JDBCResource.URI, "jdbc:mariadb://127.0.0.1:3306");
        props.put(JDBCResource.USER, "root");
        props.put(JDBCResource.PASSWORD, "123456");
        props.put(JDBCResource.CHECK_SUM, "xxxx");
        props.put(JDBCResource.DRIVER_URL, "xxxx");
        props.put("jdbc_meta_cache_enable", String.valueOf(enableCache));
        return props;
    }

    private MockResultSet createCatalogsResultSet() {
        MockResultSet rs = new MockResultSet("catalogs");
        // MysqlSchemaResolver only looks for information_schema.partitions when the catalog list has information_schema.
        rs.addColumn("TABLE_CAT", Arrays.asList("information_schema", "test_db"));
        return rs;
    }

    private MockResultSet createColumnsResultSet() {
        MockResultSet rs = new MockResultSet("columns");
        rs.addColumn("DATA_TYPE", Arrays.asList(Types.INTEGER, Types.VARCHAR));
        rs.addColumn("TYPE_NAME", Arrays.asList("INTEGER", "VARCHAR"));
        rs.addColumn("COLUMN_SIZE", Arrays.asList(4, 32));
        rs.addColumn("DECIMAL_DIGITS", Arrays.asList(0, 0));
        rs.addColumn("COLUMN_NAME", Arrays.asList("id", "dt"));
        rs.addColumn("IS_NULLABLE", Arrays.asList("NO", "YES"));
        return rs;
    }

    private MockResultSet createEmptyColumnsResultSet() {
        MockResultSet rs = new MockResultSet("empty_columns");
        rs.addColumn("DATA_TYPE", Collections.emptyList());
        rs.addColumn("TYPE_NAME", Collections.emptyList());
        rs.addColumn("COLUMN_SIZE", Collections.emptyList());
        rs.addColumn("DECIMAL_DIGITS", Collections.emptyList());
        rs.addColumn("COLUMN_NAME", Collections.emptyList());
        rs.addColumn("IS_NULLABLE", Collections.emptyList());
        return rs;
    }

    private MockResultSet createPartitionColumnsResultSet() {
        MockResultSet rs = new MockResultSet("partitions");
        rs.addColumn("PARTITION_EXPRESSION", Collections.singletonList("`dt`"));
        return rs;
    }

    private MockResultSet createPartitionInfoTablesResultSet() {
        MockResultSet rs = new MockResultSet("information_schema_tables");
        rs.addColumn("TABLE_NAME", Collections.singletonList("partitions"));
        return rs;
    }

    @FunctionalInterface
    private interface ColumnResultSupplier {
        ResultSet get(String dbName, String tblName) throws SQLException;
    }

    private DataSource createStubDataSource(ColumnResultSupplier columnSupplier) {
        return new DataSource() {
            @Override
            public Connection getConnection() {
                AtomicBoolean closed = new AtomicBoolean(false);
                DatabaseMetaData metaData = (DatabaseMetaData) Proxy.newProxyInstance(
                        DatabaseMetaData.class.getClassLoader(),
                        new Class<?>[] {DatabaseMetaData.class},
                        (proxy, method, args) -> {
                            switch (method.getName()) {
                                case "getCatalogs":
                                    return createCatalogsResultSet();
                                case "getTables":
                                    return createPartitionInfoTablesResultSet();
                                case "getColumns":
                                    return columnSupplier.get((String) args[0], (String) args[2]);
                                default:
                                    return defaultReturnValue(method.getReturnType());
                            }
                        });
                return (Connection) Proxy.newProxyInstance(
                        Connection.class.getClassLoader(),
                        new Class<?>[] {Connection.class},
                        (proxy, method, args) -> {
                            switch (method.getName()) {
                                case "getMetaData":
                                    return metaData;
                                case "prepareStatement":
                                    return createStubPreparedStatement();
                                case "isValid":
                                    return !closed.get();
                                case "isClosed":
                                    return closed.get();
                                case "close":
                                    closed.set(true);
                                    return null;
                                case "setNetworkTimeout":
                                case "clearWarnings":
                                    return null;
                                default:
                                    return defaultReturnValue(method.getReturnType());
                            }
                        });
            }

            @Override
            public Connection getConnection(String username, String password) {
                return getConnection();
            }

            @Override
            public PrintWriter getLogWriter() {
                return null;
            }

            @Override
            public void setLogWriter(PrintWriter out) {
            }

            @Override
            public void setLoginTimeout(int seconds) {
            }

            @Override
            public int getLoginTimeout() {
                return 0;
            }

            @Override
            public Logger getParentLogger() throws SQLFeatureNotSupportedException {
                throw new SQLFeatureNotSupportedException();
            }

            @Override
            public <T> T unwrap(Class<T> iface) throws SQLException {
                throw new SQLException("Not a wrapper");
            }

            @Override
            public boolean isWrapperFor(Class<?> iface) {
                return false;
            }
        };
    }

    private PreparedStatement createStubPreparedStatement() {
        return (PreparedStatement) Proxy.newProxyInstance(
                PreparedStatement.class.getClassLoader(),
                new Class<?>[] {PreparedStatement.class},
                (proxy, method, args) -> {
                    switch (method.getName()) {
                        case "executeQuery":
                            return createPartitionColumnsResultSet();
                        case "setString":
                        case "setQueryTimeout":
                        case "close":
                            return null;
                        default:
                            return defaultReturnValue(method.getReturnType());
                    }
                });
    }

    private static Object defaultReturnValue(Class<?> returnType) {
        if (returnType == boolean.class) {
            return false;
        } else if (returnType == int.class) {
            return 0;
        } else if (returnType == long.class) {
            return 0L;
        } else if (returnType == double.class) {
            return 0.0;
        } else if (returnType == float.class) {
            return 0.0f;
        } else if (returnType == short.class) {
            return (short) 0;
        } else if (returnType == byte.class) {
            return (byte) 0;
        } else if (returnType == char.class) {
            return '\0';
        }
        return null;
    }

    private HikariDataSource createRealHikariPool(DataSource backingDataSource, int maxPoolSize, long timeoutMs) {
        HikariConfig config = new HikariConfig();
        config.setDataSource(backingDataSource);
        config.setMaximumPoolSize(maxPoolSize);
        config.setMinimumIdle(maxPoolSize);
        config.setConnectionTimeout(timeoutMs);
        return new HikariDataSource(config);
    }

    @Test
    public void testJdbcMetaCacheAllowsNullLoaderReturnWithoutCaching() {
        Map<String, String> props = new HashMap<>();
        props.put("jdbc_meta_cache_enable", "true");
        props.put("jdbc_meta_cache_expire_sec", "60");
        JDBCMetaCache<String, String> cache = new JDBCMetaCache<>(props, false);

        AtomicInteger calls = new AtomicInteger(0);
        // Null return must not throw NPE and must not be cached.
        Assertions.assertNull(cache.get("k1", k -> {
            calls.incrementAndGet();
            return null;
        }));
        Assertions.assertEquals(1, calls.get());

        // Subsequent load succeeds and gets cached.
        Assertions.assertEquals("v1", cache.get("k1", k -> {
            calls.incrementAndGet();
            return "v1";
        }));
        Assertions.assertEquals(2, calls.get());

        // Cached hit does not invoke loader again.
        Assertions.assertEquals("v1", cache.get("k1", k -> {
            calls.incrementAndGet();
            return "v2";
        }));
        Assertions.assertEquals(2, calls.get());
    }

    @Test
    public void testGetTableWithCacheEnabledReturnsNullWithoutNpeAndRetries() {
        AtomicInteger getColumnsCount = new AtomicInteger(0);
        AtomicBoolean tableExists = new AtomicBoolean(false);
        AtomicBoolean throwSqlException = new AtomicBoolean(false);

        DataSource stubDs = createStubDataSource((db, tbl) -> {
            getColumnsCount.incrementAndGet();
            if (throwSqlException.get()) {
                throw new SQLException("transient error");
            }
            return tableExists.get() ? createColumnsResultSet() : createEmptyColumnsResultSet();
        });

        // Use a 2-connection pool to isolate this cache-null test from single-connection pool reuse.
        try (HikariDataSource pool = createRealHikariPool(stubDs, 2, 1000L)) {
            JDBCMetadata metadata = new JDBCMetadata(buildMysqlProperties(true), "jdbc_catalog", pool);

            // Non-existent table must return null (not NPE) and must not be negatively cached.
            Assertions.assertNull(metadata.getTable(new ConnectContext(), "test_db", "missing_tbl"));
            Assertions.assertEquals(1, getColumnsCount.get());

            // Transient SQLException must also return null (not NPE) and must not be negatively cached.
            throwSqlException.set(true);
            Assertions.assertNull(metadata.getTable(new ConnectContext(), "test_db", "missing_tbl"));
            Assertions.assertEquals(2, getColumnsCount.get());

            // Once table becomes available, retry loads and caches it.
            throwSqlException.set(false);
            tableExists.set(true);
            Table loaded = metadata.getTable(new ConnectContext(), "test_db", "missing_tbl");
            Assertions.assertNotNull(loaded);
            Assertions.assertTrue(loaded instanceof JDBCTable);
            Assertions.assertEquals(2, loaded.getColumns().size());
            Assertions.assertEquals(1, loaded.getPartitionColumns().size());
            Assertions.assertEquals(3, getColumnsCount.get());

            // Subsequent lookup hits cache without querying JDBC again.
            Table cached = metadata.getTable(new ConnectContext(), "test_db", "missing_tbl");
            Assertions.assertSame(loaded, cached);
            Assertions.assertEquals(3, getColumnsCount.get());
        }
    }

    @Test
    public void testGetDbDoesNotSerializeTimeoutsWhenPoolExhausted() throws Exception {
        DataSource stubDs = createStubDataSource((db, tbl) -> createColumnsResultSet());

        long timeoutMs = 300L;
        int concurrency = 4;
        try (HikariDataSource pool = createRealHikariPool(stubDs, 1, timeoutMs)) {
            JDBCMetadata metadata = new JDBCMetadata(buildMysqlProperties(true), "jdbc_catalog", pool);

            // Hold the only connection so all concurrent getDb() lookups time out.
            try (Connection held = pool.getConnection()) {
                Assertions.assertNotNull(held);
                ExecutorService executor = Executors.newFixedThreadPool(concurrency);
                CountDownLatch ready = new CountDownLatch(concurrency);
                CountDownLatch start = new CountDownLatch(1);
                List<Future<Database>> futures = new ArrayList<>();
                try {
                    for (int i = 0; i < concurrency; i++) {
                        futures.add(executor.submit(() -> {
                            ConnectContext ctx = new ConnectContext();
                            ready.countDown();
                            start.await();
                            return metadata.getDb(ctx, "test_db");
                        }));
                    }
                    Assertions.assertTrue(ready.await(5, TimeUnit.SECONDS));
                    long startNs = System.nanoTime();
                    start.countDown();
                    for (Future<Database> future : futures) {
                        Assertions.assertNull(future.get(5, TimeUnit.SECONDS));
                    }
                    long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNs);
                    // Parallel timeouts take ~timeoutMs; serialized timeouts would take >= concurrency * timeoutMs.
                    Assertions.assertTrue(elapsedMs < timeoutMs * (concurrency - 1),
                            "Expected concurrent getDb() timeouts not to serialize, elapsedMs=" + elapsedMs);
                } finally {
                    executor.shutdownNow();
                }
            }

            // Once the connection is released, getDb() loads and caches the database.
            Database loaded = metadata.getDb(new ConnectContext(), "test_db");
            Assertions.assertNotNull(loaded);
            Assertions.assertEquals("test_db", loaded.getOriginName());
            Assertions.assertSame(loaded, metadata.getDb(new ConnectContext(), "test_db"));
        }
    }
}
