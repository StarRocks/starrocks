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

package com.starrocks.catalog;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class CatalogCompatibleUUIDTest {

    private static void assertDbUUID(String expected, String uuid, String catalogName) {
        Assertions.assertEquals(expected, Catalog.getCompatibleDbUUID(uuid, catalogName));
    }

    private static void assertTableUUID(String expected, String uuid, String catalogName, String dbName) {
        Assertions.assertEquals(expected, Catalog.getCompatibleTableUUID(uuid, catalogName, dbName));
    }

    @Test
    public void testOldFormatDbUUID() {
        assertDbUUID("sales", "hive.sales", "hive");
        // the database name itself contains dots
        assertDbUUID("ns1.ns2", "ice.ns1.ns2", "ice");
        assertDbUUID("prod.prod", "ice.prod.prod", "ice");
    }

    @Test
    public void testNewFormatDbUUID() {
        assertDbUUID("sales", "sales", "hive");
        assertDbUUID("ns1.ns2", "ns1.ns2", "ice");
        assertDbUUID("ns1.ns2.ns3", "ns1.ns2.ns3", "ice");
        // the first segment only starts with the catalog name
        assertDbUUID("iceberg.sales", "iceberg.sales", "ice");
    }

    @Test
    public void testDbUUIDKeptAsIs() {
        assertDbUUID(null, null, "ice");
        assertDbUUID("ice.", "ice.", "ice");
        assertDbUUID("ice.ALL_DATABASES_UUID", "ice.ALL_DATABASES_UUID", "ice");
        // the format cannot be decided without the catalog name
        assertDbUUID("ice.sales", "ice.sales", null);
        assertDbUUID("ice.sales", "ice.sales", "");
    }

    @Test
    public void testOldFormatTableUUID() {
        // with creation time or table uuid
        assertTableUUID("orders", "hive.sales.orders.123", "hive", "sales");
        // the Iceberg table uuid is absent
        assertTableUUID("orders", "ice.sales.orders.", "ice", "sales");
        // without suffix, e.g. JDBC
        assertTableUUID("orders", "jdbc.sales.orders", "jdbc", "sales");
        // the database name itself contains dots
        assertTableUUID("orders", "ice.ns1.ns2.orders.0a1b-2c3d", "ice", "ns1.ns2");
        assertTableUUID("orders", "ice.ns1.ns2.orders", "ice", "ns1.ns2");
        // the database name is matched case-insensitively
        assertTableUUID("orders", "hive.Sales.orders.123", "hive", "sales");
    }

    @Test
    public void testNewFormatTableUUID() {
        assertTableUUID("orders", "orders", "hive", "sales");
        assertTableUUID("a.b.c", "a.b.c", "hive", "sales");
        // another catalog, another database, or only a common beginning
        assertTableUUID("hive2.sales.orders.123", "hive2.sales.orders.123", "hive", "sales");
        assertTableUUID("hive.sales2.orders.123", "hive.sales2.orders.123", "hive", "sales");
        assertTableUUID("ice.ns1.ns2.orders.1", "ice.ns1.ns2.orders.1", "ice", "ns1.ns3");
    }

    @Test
    public void testTableUUIDKeptAsIs() {
        assertTableUUID(null, null, "hive", "sales");
        assertTableUUID("hive.sales.", "hive.sales.", "hive", "sales");
        assertTableUUID("hive.sales.ALL_TABLES_UUID", "hive.sales.ALL_TABLES_UUID", "hive", "sales");
        // the format cannot be decided without the catalog name and the database name
        assertTableUUID("hive.sales.orders.123", "hive.sales.orders.123", null, "sales");
        assertTableUUID("hive.sales.orders.123", "hive.sales.orders.123", "hive", null);
    }
}
