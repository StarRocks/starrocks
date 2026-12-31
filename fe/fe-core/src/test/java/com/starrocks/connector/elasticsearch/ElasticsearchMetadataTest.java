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

package com.starrocks.connector.elasticsearch;

import com.starrocks.catalog.EsTable;
import com.starrocks.qe.ConnectContext;
import mockit.Expectations;
import mockit.Mocked;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

public class ElasticsearchMetadataTest {

    @Test
    public void testGetTable(@Mocked EsRestClient client) {
        ElasticsearchMetadata metadata = new ElasticsearchMetadata(client, new HashMap<>(), "catalog");
        Assertions.assertNull(metadata.getTable(new ConnectContext(), "default_db", "not_exist_index"));
        Assertions.assertNull(metadata.getTable(new ConnectContext(), "aaaa", "tbl"));
    }

    @Test
    public void testGetTablePreservesCatalogProperties(@Mocked EsRestClient client) {
        new Expectations() {
            {
                client.getMapping("table_a");
                result = "{\"table_a\":{\"mappings\":{\"properties\":{\"id\":{\"type\":\"integer\"}}}}}";
                client.version();
                result = EsMajorVersion.V_7_X;
                client.searchShards("table_a");
                result = new EsShardPartitions("table_a");
            }
        };

        Map<String, String> properties = new HashMap<>();
        properties.put(EsTable.KEY_HOSTS, "http://127.0.0.1:9200");
        ElasticsearchMetadata metadata = new ElasticsearchMetadata(client, properties, "catalog");

        EsTable table = (EsTable) metadata.getTable(new ConnectContext(), "default_db", "table_a");
        Assertions.assertNotNull(table);
        Assertions.assertEquals("table_a", table.getIndexName());
        Assertions.assertFalse(properties.containsKey(EsTable.KEY_INDEX));
    }
}
