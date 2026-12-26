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
import com.starrocks.catalog.Column;
import com.starrocks.catalog.JDBCResource;
import com.starrocks.catalog.JDBCTable;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.Type;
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

public class JDBCMetadataConnectionPoolTest {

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

    private MockResultSet createColumnsResultSet(AtomicBoolean closedFlag) {
        MockResultSet rs = new MockResultSet("columns") {
            @Override
            public void close() throws SQLException {
                if (closedFlag != null) {
                    closedFlag.set(true);
                }
                super.close();
            }
        };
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

    private MockResultSet createCatalogsResultSet() {
        MockResultSet rs = new MockResultSet("catalogs");
        rs.addColumn("TABLE_CAT", Collections.singletonList("information_schema"));
        return rs;
    }

    @FunctionalInterface
    private interface ColumnResultSupplier {
        ResultSet get(String dbName, String tblName) throws SQLException;
    }

    @FunctionalInterface
    private interface SqlResultSupplier {
        ResultSet get() throws SQLException;
    }

    private DataSource createStubDataSource(ColumnResultSupplier columnSupplier,
                                            SqlResultSupplier partitionQuerySupplier,
                                            AtomicInteger prepareStatementCount,
                                            AtomicBoolean columnSetClosedBeforePartitionQuery,
                                            AtomicBoolean lastColumnSetClosed,
                                            long partitionQueryDelayMs) {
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
                                    prepareStatementCount.incrementAndGet();
                                    if (lastColumnSetClosed != null && columnSetClosedBeforePartitionQuery != null) {
                                        columnSetClosedBeforePartitionQuery.set(lastColumnSetClosed.get());
                                    }
                                    return createStubPreparedStatement(partitionQueryDelayMs, partitionQuerySupplier);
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

    private PreparedStatement createStubPreparedStatement(long queryDelayMs,
                                                          SqlResultSupplier partitionQuerySupplier) {
        return (PreparedStatement) Proxy.newProxyInstance(
                PreparedStatement.class.getClassLoader(),
                new Class<?>[] {PreparedStatement.class},
                (proxy, method, args) -> {
                    switch (method.getName()) {
                        case "executeQuery":
                            if (queryDelayMs > 0) {
                                Thread.sleep(queryDelayMs);
                            }
                            if (partitionQuerySupplier != null) {
                                return partitionQuerySupplier.get();
                            }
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
    public void testGetTableDoesNotDeadlockWithSingleConnectionPool() {
        AtomicInteger prepareStatementCount = new AtomicInteger(0);
        AtomicBoolean lastColumnSetClosed = new AtomicBoolean(false);
        AtomicBoolean columnSetClosedBeforePartitionQuery = new AtomicBoolean(false);

        DataSource stubDs = createStubDataSource(
                (db, tbl) -> {
                    lastColumnSetClosed.set(false);
                    return createColumnsResultSet(lastColumnSetClosed);
                },
                null,
                prepareStatementCount,
                columnSetClosedBeforePartitionQuery,
                lastColumnSetClosed,
                0);

        try (HikariDataSource pool = createRealHikariPool(stubDs, 1, 1000L)) {
            JDBCMetadata metadata = new JDBCMetadata(buildMysqlProperties(false), "jdbc_catalog", pool);
            Assertions.assertTrue(metadata.schemaResolver.isSupportPartitionInformation());

            Table table = metadata.getTable(new ConnectContext(), "test_db", "tbl1");
            Assertions.assertNotNull(table);
            Assertions.assertTrue(table instanceof JDBCTable);
            Assertions.assertEquals(2, table.getColumns().size());
            Assertions.assertEquals(1, table.getPartitionColumns().size());
            Assertions.assertEquals("dt", table.getPartitionColumns().get(0).getName());
            Assertions.assertEquals(1, prepareStatementCount.get());
            Assertions.assertTrue(columnSetClosedBeforePartitionQuery.get(),
                    "columnSet must be closed before reusing the connection for listPartitionColumns");
        }
    }

    @Test
    public void testConcurrentGetTableDoesNotDeadlockWhenConcurrencyExceedsPoolSize() throws Exception {
        AtomicInteger prepareStatementCount = new AtomicInteger(0);
        DataSource stubDs = createStubDataSource(
                (db, tbl) -> createColumnsResultSet(null),
                null,
                prepareStatementCount,
                null,
                null,
                20);

        int poolSize = 2;
        int concurrency = 8;
        try (HikariDataSource pool = createRealHikariPool(stubDs, poolSize, 2000L)) {
            JDBCMetadata metadata = new JDBCMetadata(buildMysqlProperties(false), "jdbc_catalog", pool);
            Assertions.assertTrue(metadata.schemaResolver.isSupportPartitionInformation());

            ExecutorService executor = Executors.newFixedThreadPool(concurrency);
            CountDownLatch ready = new CountDownLatch(concurrency);
            CountDownLatch start = new CountDownLatch(1);
            List<Future<Table>> futures = new ArrayList<>();
            try {
                for (int i = 0; i < concurrency; i++) {
                    final String tblName = "tbl_" + i;
                    futures.add(executor.submit(() -> {
                        ready.countDown();
                        start.await();
                        return metadata.getTable(new ConnectContext(), "test_db", tblName);
                    }));
                }
                Assertions.assertTrue(ready.await(5, TimeUnit.SECONDS));
                start.countDown();

                for (Future<Table> future : futures) {
                    Table table = future.get(5, TimeUnit.SECONDS);
                    Assertions.assertNotNull(table);
                    Assertions.assertEquals(1, table.getPartitionColumns().size());
                }
            } finally {
                executor.shutdownNow();
            }
            Assertions.assertEquals(concurrency, prepareStatementCount.get());
        }
    }

    @Test
    public void testGetTableEmptySchemaSkipsPartitionQuery() {
        AtomicInteger prepareStatementCount = new AtomicInteger(0);
        DataSource stubDs = createStubDataSource(
                (db, tbl) -> createEmptyColumnsResultSet(),
                null,
                prepareStatementCount,
                null,
                null,
                0);

        // Use a 2-connection pool so an unfixed nested borrow cannot mask the partition query via timeout.
        try (HikariDataSource pool = createRealHikariPool(stubDs, 2, 1000L)) {
            JDBCMetadata metadata = new JDBCMetadata(buildMysqlProperties(false), "jdbc_catalog", pool);
            Assertions.assertTrue(metadata.schemaResolver.isSupportPartitionInformation());

            Assertions.assertNull(metadata.getTable(new ConnectContext(), "test_db", "missing_tbl"));
            Assertions.assertEquals(0, prepareStatementCount.get());
        }
    }

    @Test
    public void testListPartitionColumnsHandlesSqlAndConnectorExceptions() {
        AtomicInteger prepareStatementCount = new AtomicInteger(0);
        DataSource stubDs = createStubDataSource(
                (db, tbl) -> createColumnsResultSet(null),
                () -> {
                    throw new SQLException("simulated partition query failure");
                },
                prepareStatementCount,
                null,
                null,
                0);

        JDBCMetadata metadata;
        try (HikariDataSource pool = createRealHikariPool(stubDs, 1, 1000L)) {
            metadata = new JDBCMetadata(buildMysqlProperties(false), "jdbc_catalog", pool);
            Assertions.assertTrue(metadata.schemaResolver.isSupportPartitionInformation());

            // listPartitionColumns(connection, ...) catches StarRocksConnectorException and falls back to empty list.
            Table table = metadata.getTable(new ConnectContext(), "test_db", "tbl1");
            Assertions.assertNotNull(table);
            Assertions.assertTrue(table.getPartitionColumns().isEmpty());
            Assertions.assertEquals(1, prepareStatementCount.get());
        }

        // After the pool is closed, listPartitionColumns(db, tbl, fullSchema) catches SQLException and returns empty.
        List<Column> fullSchema = Arrays.asList(
                new Column("id", Type.INT),
                new Column("dt", Type.VARCHAR));
        List<Column> partitionCols = metadata.listPartitionColumns("test_db", "tbl1", fullSchema);
        Assertions.assertTrue(partitionCols.isEmpty());
    }
}
