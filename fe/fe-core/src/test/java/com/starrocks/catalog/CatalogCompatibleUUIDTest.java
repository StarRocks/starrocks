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
}
