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

package com.starrocks.connector;

import com.starrocks.common.Config;
import org.apache.iceberg.util.PropertyUtil;

import java.util.Map;

public class ConnectorProperties {
    /**
     * Deprecated: the scans of every catalog take their statistics from the external table metadata. The property is
     * still accepted, so existing catalog definitions keep working, but its value is ignored.
     */
    public static final String ENABLE_GET_STATS_FROM_EXTERNAL_METADATA = "enable_get_stats_from_external_metadata";
    public static final String ENABLE_HMS_PARTITION_FILTER_PUSHDOWN = "enable_hms_partition_filter_pushdown";
    public static final String HMS_PARTITION_FILTER_PUSHDOWN_MAX_PARTITIONS =
            "hms_partition_filter_pushdown_max_partitions";

    private final ConnectorType connectorType;
    private final Map<String, String> properties;

    public ConnectorProperties(ConnectorType connectorType) {
        this.connectorType = connectorType;
        this.properties = Map.of();
    }

    public ConnectorProperties(ConnectorType connectorType, Map<String, String> properties) {
        this.connectorType = connectorType;
        this.properties = properties == null ? Map.of() : properties;
    }

    public boolean enableHmsPartitionFilterPushdown() {
        return PropertyUtil.propertyAsBoolean(
                properties, ENABLE_HMS_PARTITION_FILTER_PUSHDOWN, Config.enable_hms_partition_filter_pushdown);
    }

    public int getHmsPartitionFilterPushdownMaxPartitions() {
        return PropertyUtil.propertyAsInt(
                properties, HMS_PARTITION_FILTER_PUSHDOWN_MAX_PARTITIONS,
                Config.hms_partition_filter_pushdown_max_partitions);
    }
}
