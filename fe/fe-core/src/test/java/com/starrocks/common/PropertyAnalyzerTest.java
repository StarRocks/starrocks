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

// This file is based on code available under the Apache license here:
//   https://github.com/apache/incubator-doris/blob/master/fe/fe-core/src/test/java/org/apache/doris/common/PropertyAnalyzerTest.java

// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package com.starrocks.common;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.DataProperty;
import com.starrocks.catalog.OlapTable;
import com.starrocks.common.util.DateUtils;
import com.starrocks.common.util.PropertyAnalyzer;
import com.starrocks.common.util.TimeUtils;
import com.starrocks.qe.ConnectContext;
import com.starrocks.server.RunMode;
import com.starrocks.sql.ast.AggregateType;
import com.starrocks.sql.ast.KeysType;
import com.starrocks.sql.ast.expression.DateLiteral;
import com.starrocks.thrift.TCompactionStrategy;
import com.starrocks.thrift.TCompressionType;
import com.starrocks.thrift.TStorageMedium;
import com.starrocks.type.BooleanType;
import com.starrocks.type.DateType;
import com.starrocks.type.HLLType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.JsonType;
import com.starrocks.type.VarcharType;
import com.starrocks.utframe.UtFrameUtils;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.text.SimpleDateFormat;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

public class PropertyAnalyzerTest {

    @Test
    public void testBfColumns() throws AnalysisException {
        List<Column> columns = Lists.newArrayList();
        columns.add(new Column("k1", IntegerType.INT));
        columns.add(new Column("k2", IntegerType.TINYINT));
        columns.add(new Column("v1", VarcharType.VARCHAR, false, AggregateType.REPLACE, "", ""));
        columns.add(new Column("v2", IntegerType.BIGINT, false, AggregateType.SUM, "0", ""));
        columns.get(0).setIsKey(true);
        columns.get(1).setIsKey(true);

        Map<String, String> properties = Maps.newHashMap();
        properties.put(PropertyAnalyzer.PROPERTIES_BF_COLUMNS, "k1");

        Set<String> bfColumns = PropertyAnalyzer.analyzeBloomFilterColumns(properties, columns, false);
        Assertions.assertEquals(Sets.newHashSet("k1"), bfColumns);
    }

    private void assertBloomFilterNotSupport(Map<String, String> properties, List<Column> columns, String columnName) {
        properties.put(PropertyAnalyzer.PROPERTIES_BF_COLUMNS, columnName);
        try {
            PropertyAnalyzer.analyzeBloomFilterColumns(properties, columns, false);
        } catch (AnalysisException e) {
            Assertions.assertTrue(e.getMessage().contains("Invalid bloom filter column '" + columnName + "'"),
                    e.getMessage());
        }
    }

    @Test
    public void testBfColumnsError() {
        List<Column> columns = Lists.newArrayList();
        columns.add(new Column("k1", IntegerType.INT));
        columns.add(new Column("k2", IntegerType.TINYINT));
        columns.add(new Column("k3", BooleanType.BOOLEAN));
        columns.add(new Column("v1", VarcharType.VARCHAR, false, AggregateType.REPLACE, "", ""));
        columns.add(new Column("v2", IntegerType.BIGINT, false, AggregateType.SUM, "0", ""));
        columns.add(new Column("kjson", JsonType.JSON));
        columns.add(new Column("khll", HLLType.HLL));
        columns.get(0).setIsKey(true);
        columns.get(1).setIsKey(true);

        Map<String, String> properties = Maps.newHashMap();

        // no bf columns
        properties.put(PropertyAnalyzer.PROPERTIES_BF_COLUMNS, "");
        try {
            Assertions.assertEquals(Sets.newHashSet(),
                    PropertyAnalyzer.analyzeBloomFilterColumns(properties, columns, false));
        } catch (AnalysisException e) {
            Assertions.fail();
        }

        // k4 not exist
        properties.put(PropertyAnalyzer.PROPERTIES_BF_COLUMNS, "k4");
        try {
            PropertyAnalyzer.analyzeBloomFilterColumns(properties, columns, false);
        } catch (AnalysisException e) {
            Assertions.assertTrue(e.getMessage().contains("Invalid bloom filter column 'k4'"));
        }

        // not supported
        assertBloomFilterNotSupport(properties, columns, "k2");
        assertBloomFilterNotSupport(properties, columns, "k3");
        assertBloomFilterNotSupport(properties, columns, "kjson");
        assertBloomFilterNotSupport(properties, columns, "khll");

        // not replace value
        properties.put(PropertyAnalyzer.PROPERTIES_BF_COLUMNS, "v2");
        try {
            PropertyAnalyzer.analyzeBloomFilterColumns(properties, columns, false);
        } catch (AnalysisException e) {
            Assertions.assertTrue(e.getMessage().contains("Bloom filter index only used in"));
        }

        // reduplicated column
        properties.put(PropertyAnalyzer.PROPERTIES_BF_COLUMNS, "k1,K1");
        try {
            PropertyAnalyzer.analyzeBloomFilterColumns(properties, columns, false);
        } catch (AnalysisException e) {
            Assertions.assertTrue(e.getMessage().contains("Duplicate bloom filter column 'K1'"));
        }
    }

    @Test
    public void testBfFpp() throws AnalysisException {
        Map<String, String> properties = Maps.newHashMap();
        properties.put(PropertyAnalyzer.PROPERTIES_BF_FPP, "0.05");
        Assertions.assertEquals(0.05, PropertyAnalyzer.analyzeBloomFilterFpp(properties), 0.0001);
    }

    @Test
    public void testZstdCompressionColumns() throws AnalysisException {
        List<Column> columns = Lists.newArrayList();
        columns.add(new Column("k1", IntegerType.INT));
        columns.add(new Column("v1", VarcharType.VARCHAR, false, AggregateType.REPLACE, "", ""));
        columns.add(new Column("v2", JsonType.JSON, false, AggregateType.REPLACE, "", ""));
        columns.add(new Column("v3", IntegerType.BIGINT, false, AggregateType.SUM, "0", ""));
        columns.get(0).setIsKey(true);

        // string and json value columns are supported
        Map<String, String> properties = Maps.newHashMap();
        properties.put(PropertyAnalyzer.PROPERTIES_ZSTD_COMPRESSION_COLUMNS, "v1,v2");
        Set<String> zstdCompressionColumns = PropertyAnalyzer.analyzeZstdCompressionColumns(properties, columns);
        Assertions.assertEquals(Sets.newHashSet("v1", "v2"), zstdCompressionColumns);
        // the property key is consumed after analysis
        Assertions.assertFalse(properties.containsKey(PropertyAnalyzer.PROPERTIES_ZSTD_COMPRESSION_COLUMNS));

        // absent property returns null
        Assertions.assertNull(PropertyAnalyzer.analyzeZstdCompressionColumns(Maps.newHashMap(), columns));

        // an empty value means "no columns", and still has to consume the key -- a leftover
        // entry is rejected as an unknown property by the caller.
        Map<String, String> emptyValue = Maps.newHashMap();
        emptyValue.put(PropertyAnalyzer.PROPERTIES_ZSTD_COMPRESSION_COLUMNS, "");
        Assertions.assertTrue(PropertyAnalyzer.analyzeZstdCompressionColumns(emptyValue, columns).isEmpty());
        Assertions.assertFalse(emptyValue.containsKey(PropertyAnalyzer.PROPERTIES_ZSTD_COMPRESSION_COLUMNS));

        Map<String, String> emptyPageSizes = Maps.newHashMap();
        emptyPageSizes.put(PropertyAnalyzer.PROPERTIES_ZSTD_COMPRESSION_COLUMNS, "");
        Assertions.assertTrue(
                PropertyAnalyzer.analyzeZstdCompressionColumnPageSizes(emptyPageSizes, columns).isEmpty());
        Assertions.assertFalse(emptyPageSizes.containsKey(PropertyAnalyzer.PROPERTIES_ZSTD_COMPRESSION_COLUMNS));

        // A column whose own name ends in ":<number>" is resolved as a name before the spec is
        // split, so it is not read as "column v at a 4KB page".
        List<Column> colonColumns = Lists.newArrayList(columns);
        colonColumns.add(new Column("v:4096", VarcharType.VARCHAR, false, AggregateType.REPLACE, "", ""));
        Map<String, String> colonProperties = Maps.newHashMap();
        colonProperties.put(PropertyAnalyzer.PROPERTIES_ZSTD_COMPRESSION_COLUMNS, "v:4096");
        Map<String, Integer> colonPageSizes =
                PropertyAnalyzer.analyzeZstdCompressionColumnPageSizes(colonProperties, colonColumns);
        Assertions.assertEquals(Sets.newHashSet("v:4096"), colonPageSizes.keySet());
        Assertions.assertEquals(Integer.valueOf(0), colonPageSizes.get("v:4096"));

        // The rendered form is "<name>:<bytes>". If THAT is also a column here, SHOW CREATE TABLE
        // would emit text naming the other column, so the pair is refused up front.
        List<Column> clashColumns = Lists.newArrayList(columns);
        clashColumns.add(new Column("v", VarcharType.VARCHAR, false, AggregateType.REPLACE, "", ""));
        clashColumns.add(new Column("v:262144", VarcharType.VARCHAR, false, AggregateType.REPLACE, "", ""));
        Map<String, String> clashProperties = Maps.newHashMap();
        clashProperties.put(PropertyAnalyzer.PROPERTIES_ZSTD_COMPRESSION_COLUMNS, "v:256k");
        try {
            PropertyAnalyzer.analyzeZstdCompressionColumnPageSizes(clashProperties, clashColumns);
            Assertions.fail();
        } catch (AnalysisException e) {
            Assertions.assertTrue(e.getMessage().contains("cannot be told apart"), e.getMessage());
        }

        // The same column set without the colliding name is fine, and so is naming the odd column
        // itself -- it is only the pair that is ambiguous.
        Map<String, String> oddNameProperties = Maps.newHashMap();
        oddNameProperties.put(PropertyAnalyzer.PROPERTIES_ZSTD_COMPRESSION_COLUMNS, "v:262144");
        Assertions.assertEquals(Sets.newHashSet("v:262144"),
                PropertyAnalyzer.analyzeZstdCompressionColumnPageSizes(oddNameProperties, clashColumns).keySet());

        // Without that column, the same text still means "column v at 4KB".
        Map<String, String> splitProperties = Maps.newHashMap();
        splitProperties.put(PropertyAnalyzer.PROPERTIES_ZSTD_COMPRESSION_COLUMNS, "v1:4096");
        Map<String, Integer> splitPageSizes =
                PropertyAnalyzer.analyzeZstdCompressionColumnPageSizes(splitProperties, columns);
        Assertions.assertEquals(Integer.valueOf(4096), splitPageSizes.get("v1"));

        // And a spec whose prefix is no column at all reports that, rather than complaining about
        // the size expression.
        Map<String, String> missingProperties = Maps.newHashMap();
        missingProperties.put(PropertyAnalyzer.PROPERTIES_ZSTD_COMPRESSION_COLUMNS, "nosuch:notasize");
        try {
            PropertyAnalyzer.analyzeZstdCompressionColumns(missingProperties, columns);
            Assertions.fail();
        } catch (AnalysisException e) {
            Assertions.assertTrue(e.getMessage().contains("not exists"), e.getMessage());
        }
    }

    @Test
    public void testZstdCompressionColumnsError() {
        List<Column> columns = Lists.newArrayList();
        columns.add(new Column("k1", VarcharType.VARCHAR));
        columns.add(new Column("v1", VarcharType.VARCHAR, false, AggregateType.REPLACE, "", ""));
        columns.add(new Column("v2", JsonType.JSON, false, AggregateType.REPLACE, "", ""));
        columns.add(new Column("v3", IntegerType.BIGINT, false, AggregateType.SUM, "0", ""));
        columns.get(0).setIsKey(true);

        Map<String, String> properties = Maps.newHashMap();

        // column not exist
        properties.put(PropertyAnalyzer.PROPERTIES_ZSTD_COMPRESSION_COLUMNS, "vx");
        try {
            PropertyAnalyzer.analyzeZstdCompressionColumns(properties, columns);
            Assertions.fail();
        } catch (AnalysisException e) {
            Assertions.assertTrue(e.getMessage().contains("Invalid zstd compression column 'vx'"), e.getMessage());
        }

        // unsupported type (BIGINT)
        properties.put(PropertyAnalyzer.PROPERTIES_ZSTD_COMPRESSION_COLUMNS, "v3");
        try {
            PropertyAnalyzer.analyzeZstdCompressionColumns(properties, columns);
            Assertions.fail();
        } catch (AnalysisException e) {
            Assertions.assertTrue(e.getMessage().contains("unsupported type"), e.getMessage());
        }

        // key column forbidden (string key column, so it passes the type check first)
        properties.put(PropertyAnalyzer.PROPERTIES_ZSTD_COMPRESSION_COLUMNS, "k1");
        try {
            PropertyAnalyzer.analyzeZstdCompressionColumns(properties, columns);
            Assertions.fail();
        } catch (AnalysisException e) {
            Assertions.assertTrue(e.getMessage().contains("value columns"), e.getMessage());
        }

        // duplicate column (case-insensitive)
        properties.put(PropertyAnalyzer.PROPERTIES_ZSTD_COMPRESSION_COLUMNS, "v1,V1");
        try {
            PropertyAnalyzer.analyzeZstdCompressionColumns(properties, columns);
            Assertions.fail();
        } catch (AnalysisException e) {
            Assertions.assertTrue(e.getMessage().contains("Duplicate zstd compression column 'V1'"), e.getMessage());
        }
    }

    @Test
    public void testStorageMedium() throws AnalysisException {
        long tomorrowTs = System.currentTimeMillis() / 1000 + 86400;
        String tomorrowTimeStr = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").format(tomorrowTs * 1000);

        Map<String, String> properties = Maps.newHashMap();
        properties.put(PropertyAnalyzer.PROPERTIES_STORAGE_MEDIUM, "SSD");
        properties.put(PropertyAnalyzer.PROPERTIES_STORAGE_COOLDOWN_TIME, tomorrowTimeStr);
        DataProperty dataProperty =
                PropertyAnalyzer.analyzeDataProperty(properties, new DataProperty(TStorageMedium.SSD), false);
        // avoid UT fail because time zone different
        DateLiteral dateLiteral = new DateLiteral(DateUtils.parseStrictDateTime(tomorrowTimeStr), DateType.DATETIME);
        Assertions.assertEquals(dateLiteral.unixTimestamp(TimeUtils.getTimeZone()), dataProperty.getCooldownTimeMs());

        Map<String, String> properties1 = Maps.newHashMap();
        properties1.put(PropertyAnalyzer.PROPERTIES_STORAGE_MEDIUM, "HDD");
        Config.tablet_sched_storage_cooldown_second = 60;
        dataProperty =
                PropertyAnalyzer.analyzeDataProperty(properties1, new DataProperty(TStorageMedium.SSD), false);
        // Use specified storage medium even if SSD is inferred.
        Assertions.assertEquals(TStorageMedium.HDD, dataProperty.getStorageMedium());

        Map<String, String> properties2 = Maps.newHashMap();
        Config.tablet_sched_storage_cooldown_second = 60;
        DataProperty defaultDP = new DataProperty(TStorageMedium.SSD, DataProperty.getSsdCooldownTimeMs());
        dataProperty =
                PropertyAnalyzer.analyzeDataProperty(properties2, defaultDP, false);
        // If not specified, the default value should be used
        Assertions.assertEquals(dataProperty, defaultDP);
    }

    @Test
    public void testCoolDownTime() throws AnalysisException {
        Map<String, String> properties1 = Maps.newHashMap();
        properties1.put(PropertyAnalyzer.PROPERTIES_STORAGE_MEDIUM, "SSD");
        DataProperty dataProperty =
                PropertyAnalyzer.analyzeDataProperty(properties1, new DataProperty(TStorageMedium.SSD), false);
        // Cooldown is disabled(with maximum cooldown timestamp) by default
        Assertions.assertEquals(DataProperty.MAX_COOLDOWN_TIME_MS, dataProperty.getCooldownTimeMs());

        Config.tablet_sched_storage_cooldown_second = -2;
        Map<String, String> properties2 = Maps.newHashMap();
        properties2.put(PropertyAnalyzer.PROPERTIES_STORAGE_MEDIUM, "SSD");
        dataProperty =
                PropertyAnalyzer.analyzeDataProperty(properties2, new DataProperty(TStorageMedium.SSD), false);
        Assertions.assertEquals(DataProperty.MAX_COOLDOWN_TIME_MS, dataProperty.getCooldownTimeMs());

        Config.tablet_sched_storage_cooldown_second = 253402271999L;
        Map<String, String> properties3 = Maps.newHashMap();
        properties3.put(PropertyAnalyzer.PROPERTIES_STORAGE_MEDIUM, "SSD");
        dataProperty =
                PropertyAnalyzer.analyzeDataProperty(properties3, new DataProperty(TStorageMedium.SSD), false);
        Assertions.assertEquals(DataProperty.MAX_COOLDOWN_TIME_MS, dataProperty.getCooldownTimeMs());

        Map<String, String> properties4 = Maps.newHashMap();
        properties4.put(PropertyAnalyzer.PROPERTIES_STORAGE_MEDIUM, "SSD");
        Config.tablet_sched_storage_cooldown_second = 600;
        long start = System.currentTimeMillis();
        dataProperty =
                PropertyAnalyzer.analyzeDataProperty(properties4, new DataProperty(TStorageMedium.SSD), false);
        long end = System.currentTimeMillis();
        Assertions.assertTrue(dataProperty.getCooldownTimeMs() >= start + 600 * 1000L &&
                dataProperty.getCooldownTimeMs() <= end + 600 * 1000L);
    }

    @Test
    public void testEnablePersistentIndex() throws AnalysisException {
        // empty property
        Map<String, String> property = new HashMap<>();
        boolean enablePeristentIndex = PropertyAnalyzer.analyzeEnablePersistentIndex(property);
        Assertions.assertTrue(enablePeristentIndex);
        // with property
        Map<String, String> property2 = new HashMap<>();
        property2.put(PropertyAnalyzer.PROPERTIES_ENABLE_PERSISTENT_INDEX, "true");
        enablePeristentIndex = PropertyAnalyzer.analyzeEnablePersistentIndex(property2);
        Assertions.assertTrue(enablePeristentIndex);

        Map<String, String> property3 = new HashMap<>();
        property3.put(PropertyAnalyzer.PROPERTIES_ENABLE_PERSISTENT_INDEX, "false");
        enablePeristentIndex = PropertyAnalyzer.analyzeEnablePersistentIndex(property3);
        Assertions.assertFalse(enablePeristentIndex);

        // change config
        Config.enable_persistent_index_by_default = false;

        // empty property
        Map<String, String> property4 = new HashMap<>();
        enablePeristentIndex = PropertyAnalyzer.analyzeEnablePersistentIndex(property4);
        Assertions.assertTrue(enablePeristentIndex);
        // with property
        Map<String, String> property5 = new HashMap<>();
        property5.put(PropertyAnalyzer.PROPERTIES_ENABLE_PERSISTENT_INDEX, "true");
        enablePeristentIndex = PropertyAnalyzer.analyzeEnablePersistentIndex(property5);
        Assertions.assertTrue(enablePeristentIndex);

        Map<String, String> property6 = new HashMap<>();
        property6.put(PropertyAnalyzer.PROPERTIES_ENABLE_PERSISTENT_INDEX, "false");
        enablePeristentIndex = PropertyAnalyzer.analyzeEnablePersistentIndex(property6);
        Assertions.assertFalse(enablePeristentIndex);
        Config.enable_persistent_index_by_default = true;
    }

    @Test
    public void testDefaultTableCompression() throws AnalysisException {
        // No session
        Assertions.assertEquals(TCompressionType.LZ4_FRAME, (PropertyAnalyzer.analyzeCompressionType(ImmutableMap.of()).first));

        // Default in the session
        ConnectContext ctx = UtFrameUtils.createDefaultCtx();
        ctx.setThreadLocalInfo();
        Assertions.assertEquals(TCompressionType.LZ4_FRAME, (PropertyAnalyzer.analyzeCompressionType(ImmutableMap.of()).first));

        // Set in the session
        ctx.getSessionVariable().setDefaultTableCompression("zstd");
        Assertions.assertEquals(TCompressionType.ZSTD, (PropertyAnalyzer.analyzeCompressionType(ImmutableMap.of()).first));

        // Set in the property
        Map<String, String> property = new HashMap<>();
        property.put(PropertyAnalyzer.PROPERTIES_COMPRESSION, "zlib");
        Assertions.assertEquals(TCompressionType.ZLIB, (PropertyAnalyzer.analyzeCompressionType(property).first));
    }

    @Test
    public void testSchemaChangeProperties() throws AnalysisException {
        Map<String, String> props = new HashMap<>();
        props.put(PropertyAnalyzer.PROPERTIES_USE_FAST_SCHEMA_EVOLUTION, "true");
        Assertions.assertEquals(PropertyAnalyzer.analyzeUseFastSchemaEvolution(props), true);
    }

    @Test
    public void testSingleLocationLabel() throws AnalysisException {
        String[] testLocs = {"*", "a:*", "bcd_123:*", "123bcd_:val_123", "invalidFormat",
                ":", "aa_123:*", "*:123", "a:b,c:d", "a: b", "  a  :  b  ", "   ", "a:b*"};
        Boolean[] analyzeSuccess = {true, true, true, true, false, false, true, false, false, true, true, false, false};
        int i = 0;
        for (String loc : testLocs) {
            String regex = PropertyAnalyzer.SINGLE_LOCATION_LABEL_REGEX;
            Assertions.assertEquals(Pattern.compile(regex).matcher(loc).matches(), analyzeSuccess[i++]);
        }
    }

    @Test
    public void testAnalyzeVersionInfo() {
        new MockUp<RunMode>() {
            @Mock
            public RunMode getCurrentRunMode() {
                return RunMode.SHARED_DATA;
            }
        };
        Map<String, String> properties = new HashMap<>();
        properties.put(PropertyAnalyzer.PROPERTIES_VERSION_INFO, "1000");
        ExceptionChecker.expectThrowsWithMsg(AnalysisException.class,
                "Does not support the table property \"version_info\" in share data mode, please remove " +
                        "it from the statement", () ->
                    PropertyAnalyzer.analyzeVersionInfo(properties));
    }

    @Test
    public void testAnalyzeCompactionStrategy() {
        // empty property
        try {
            Map<String, String> property = new HashMap<>();
            Assertions.assertEquals(TCompactionStrategy.DEFAULT, PropertyAnalyzer.analyzecompactionStrategy(property));

            Map<String, String> property2 = new HashMap<>();
            property2.put(PropertyAnalyzer.PROPERTIES_COMPACTION_STRATEGY, "DEFAULT");
            Assertions.assertEquals(TCompactionStrategy.DEFAULT, PropertyAnalyzer.analyzecompactionStrategy(property2));

            Map<String, String> property3 = new HashMap<>();
            property3.put(PropertyAnalyzer.PROPERTIES_COMPACTION_STRATEGY, "REAL_TIME");
            Assertions.assertEquals(TCompactionStrategy.REAL_TIME, PropertyAnalyzer.analyzecompactionStrategy(property3));

            Map<String, String> property4 = new HashMap<>();
            property4.put(PropertyAnalyzer.PROPERTIES_COMPACTION_STRATEGY, "BATCH");
            PropertyAnalyzer.analyzecompactionStrategy(property4);
        } catch (AnalysisException e) {
            Assertions.assertTrue(e.getMessage().contains("Invalid compaction strategy: BATCH"));
        }
    }

    @Test
    public void testAnalyzeEnablePrimaryIndexMemorySaving() throws AnalysisException {
        OlapTable lakePk = mockTable(true, KeysType.PRIMARY_KEYS);
        Assertions.assertFalse(PropertyAnalyzer.analyzeEnablePrimaryIndexMemorySaving(new HashMap<>(), lakePk));
        Assertions.assertFalse(PropertyAnalyzer.analyzeEnablePrimaryIndexMemorySaving(null, lakePk));

        Map<String, String> properties = new HashMap<>();
        properties.put(PropertyAnalyzer.PROPERTIES_ENABLE_PRIMARY_INDEX_MEMORY_SAVING, "TRUE");
        Assertions.assertTrue(PropertyAnalyzer.analyzeEnablePrimaryIndexMemorySaving(properties, lakePk));
        // Consumed, so CREATE TABLE does not report it as unknown.
        Assertions.assertTrue(properties.isEmpty());

        properties.put(PropertyAnalyzer.PROPERTIES_ENABLE_PRIMARY_INDEX_MEMORY_SAVING, "false");
        Assertions.assertFalse(PropertyAnalyzer.analyzeEnablePrimaryIndexMemorySaving(properties, lakePk));

        properties.put(PropertyAnalyzer.PROPERTIES_ENABLE_PRIMARY_INDEX_MEMORY_SAVING, "yes");
        ExceptionChecker.expectThrowsWithMsg(AnalysisException.class, "must be bool type",
                () -> PropertyAnalyzer.analyzeEnablePrimaryIndexMemorySaving(properties, lakePk));

        for (OlapTable table : List.of(mockTable(false, KeysType.PRIMARY_KEYS), mockTable(true, KeysType.DUP_KEYS))) {
            Map<String, String> props = new HashMap<>();
            props.put(PropertyAnalyzer.PROPERTIES_ENABLE_PRIMARY_INDEX_MEMORY_SAVING, "true");
            ExceptionChecker.expectThrowsWithMsg(AnalysisException.class,
                    "can only be set for shared-data primary key tables",
                    () -> PropertyAnalyzer.analyzeEnablePrimaryIndexMemorySaving(props, table));
        }
    }

    private static OlapTable mockTable(boolean cloudNative, KeysType keysType) {
        OlapTable table = Mockito.mock(OlapTable.class);
        Mockito.when(table.isCloudNativeTable()).thenReturn(cloudNative);
        Mockito.when(table.getKeysType()).thenReturn(keysType);
        return table;
    }
}
