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

import com.github.benmanes.caffeine.cache.AsyncLoadingCache;
import com.starrocks.catalog.JDBCResource;
import com.starrocks.catalog.JDBCTable;
import com.starrocks.common.Config;
import com.starrocks.common.jmockit.Deencapsulation;
import com.starrocks.qe.ConnectContext;
import com.zaxxer.hikari.HikariDataSource;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

// Use instance mocks so a background JDBC call cannot consume another test's JMockit expectations.
public class JDBCRowCountCacheTest {
    private final PreparedStatement statement = mock(PreparedStatement.class);
    private final ResultSet rows = mock(ResultSet.class);
    private JDBCMetadata metadata;
    private JDBCTable table;

    private void init(boolean cacheSchema) throws Exception {
        HikariDataSource dataSource = mock(HikariDataSource.class);
        Connection connection = mock(Connection.class);
        DatabaseMetaData schema = mock(DatabaseMetaData.class);
        ResultSet columns = mock(ResultSet.class);
        when(dataSource.getConnection()).thenReturn(connection);
        when(connection.getMetaData()).thenReturn(schema);
        when(connection.prepareStatement(anyString())).thenReturn(statement);
        when(schema.getColumns("test", null, "tbl1", "%")).thenReturn(columns);
        when(columns.next()).thenReturn(true, false);
        when(columns.getInt("DATA_TYPE")).thenReturn(Types.INTEGER);
        when(columns.getString("COLUMN_NAME")).thenReturn("id");
        when(columns.getString("TYPE_NAME")).thenReturn("INT");
        when(columns.getString("IS_NULLABLE")).thenReturn("NO");

        Map<String, String> props = new HashMap<>();
        props.put(JDBCResource.DRIVER_CLASS, "org.mariadb.jdbc.Driver");
        props.put(JDBCResource.URI, "jdbc:mariadb://localhost:3306");
        props.put(JDBCResource.USER, "test");
        props.put(JDBCResource.PASSWORD, "");
        props.put(JDBCResource.CHECK_SUM, "unused");
        props.put(JDBCResource.DRIVER_URL, "unused");
        props.put("jdbc_meta_cache_enable", Boolean.toString(cacheSchema));
        props.put("jdbc_meta_cache_expire_sec", "600");
        metadata = new JDBCMetadata(props, "catalog", dataSource);
        table = (JDBCTable) metadata.getTable(new ConnectContext(), "test", "tbl1");
        Assertions.assertNotNull(table);
    }

    private long plan() {
        return (long) metadata.getTableStatistics(null, table, Map.of(), List.of(), null, -1, null)
                .getOutputRowCount();
    }

    private void checkLoad(long expected, boolean failQuery) throws Exception {
        CountDownLatch release = new CountDownLatch(1);
        Thread planner = Thread.currentThread();
        doAnswer(invocation -> {
            Assertions.assertNotSame(planner, Thread.currentThread());
            Assertions.assertTrue(release.await(5, TimeUnit.SECONDS), "Planning waited for the JDBC query");
            if (failQuery) {
                throw new SQLException("simulated connection error");
            }
            return rows;
        }).when(statement).executeQuery();

        AsyncLoadingCache<JDBCTableName, Long> cache = Deencapsulation.getField(metadata, "rowCountCache");
        JDBCTableName key = new JDBCTableName(null, table.getCatalogDBName(), table.getName());
        CompletableFuture<Long> load;
        try {
            Assertions.assertNull(cache.getIfPresent(key));
            Assertions.assertEquals(Config.default_statistics_output_row_count, plan());
            load = cache.getIfPresent(key);
            Assertions.assertNotNull(load);
            Assertions.assertFalse(load.isDone());
            Assertions.assertEquals(Config.default_statistics_output_row_count, plan());
            Assertions.assertSame(load, cache.getIfPresent(key));
        } finally {
            release.countDown();
        }
        Assertions.assertEquals(expected, load.get(5, TimeUnit.SECONDS).longValue());
        Assertions.assertEquals(expected, plan());
    }

    @Test
    public void testGetTableStatisticsCacheDisabledReturnsDefault() throws Exception {
        init(false);
        when(rows.next()).thenReturn(true);
        when(rows.getLong(1)).thenReturn(2_000_000L);
        checkLoad(2_000_000L, false);
    }

    @Test
    public void testGetTableStatisticsColdStartReturnsDefault() throws Exception {
        init(true);
        when(rows.next()).thenReturn(true);
        when(rows.getLong(1)).thenReturn(5_000_000L);
        checkLoad(5_000_000L, false);
    }

    @Test
    public void testGetTableStatisticsReturnsCachedRowCount() throws Exception {
        init(true);
        when(rows.next()).thenReturn(true);
        when(rows.getLong(1)).thenReturn(3_000_000L);
        checkLoad(3_000_000L, false);
    }

    @Test
    public void testLoadRowCountFallsBackOnNegativeOne() throws Exception {
        init(true);
        when(rows.next()).thenReturn(false);
        checkLoad(Config.default_statistics_output_row_count, false);
    }

    @Test
    public void testLoadRowCountExceptionFallsBackToDefault() throws Exception {
        init(true);
        checkLoad(Config.default_statistics_output_row_count, true);
    }

    @Test
    public void testRefreshTableInvalidatesRowCountCache() throws Exception {
        init(true);
        when(rows.next()).thenReturn(true);
        when(rows.getLong(1)).thenReturn(7_000_000L);
        checkLoad(7_000_000L, false);
        metadata.refreshTable("test", table, null, false);
        when(rows.getLong(1)).thenReturn(8_000_000L);
        checkLoad(8_000_000L, false);
    }
}
