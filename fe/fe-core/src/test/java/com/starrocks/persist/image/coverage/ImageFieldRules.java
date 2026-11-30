// Copyright 2021-present StarRocks, Inc. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package com.starrocks.persist.image.coverage;

import com.starrocks.persist.image.coverage.ClassFiles.Field;
import com.starrocks.persist.image.coverage.ClassFiles.Method;
import com.starrocks.persist.image.coverage.ImageTypes.Property;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

final class ImageFieldRules {
    record Rule(String reason, List<String> representations) {
        Rule {
            representations = List.copyOf(representations);
        }

        Method evidence(Map<String, Method> sites) {
            return representations.stream().allMatch(sites::containsKey) ? sites.get(representations.get(0)) : null;
        }
    }

    private static final Map<String, Rule> RULES = rules();

    static String key(Field field) {
        return field.owner().replace('/', '.') + '#' + field.name();
    }

    static Rule forField(Field field) {
        return RULES.get(key(field));
    }

    static Field reconstructedConstant(Property property) {
        if (property.concrete().getName().equals("com.starrocks.common.tvr.TvrTableSnapshot")
                && key(property.field()).equals("com.starrocks.common.tvr.TvrVersionRange#from")) {
            return new Field("com/starrocks/common/tvr/TvrVersion", "MIN",
                    "Lcom/starrocks/common/tvr/TvrVersion;");
        }
        return null;
    }

    private static Map<String, Rule> rules() {
        Map<String, Rule> rules = new HashMap<>();
        alias(rules, "com.starrocks.persist.ImageHeader", "batchEndId",
                "V3 stores the ID generator watermark directly", "com.starrocks.catalog.CatalogIdGenerator#batchEndId");
        alias(rules, "com.starrocks.persist.AutoIncrementInfo", "tableIdToIncrementId",
                "V3 stores the metastore map directly", "com.starrocks.server.LocalMetastore#tableIdToIncrementId");
        alias(rules, "com.starrocks.catalog.TableName", "fullDb",
                "Legacy prefixed database name is normalized to db", "com.starrocks.catalog.TableName#db");
        alias(rules, "com.starrocks.catalog.RangePartitionInfo", "serializedIdToRange",
                "Gson byte-array bridge for formal ranges", "com.starrocks.catalog.RangePartitionInfo#idToRange");
        alias(rules, "com.starrocks.catalog.RangePartitionInfo", "serializedIdToTempRange",
                "Gson byte-array bridge for temporary ranges", "com.starrocks.catalog.RangePartitionInfo#idToTempRange");
        alias(rules, "com.starrocks.catalog.RecycleRangePartitionInfo", "serializedRange",
                "Gson byte-array bridge for the recycled range", "com.starrocks.catalog.RecycleRangePartitionInfo#range");
        for (String type : List.of("ExpressionRangePartitionInfo", "ExpressionRangePartitionInfoV2")) {
            alias(rules, "com.starrocks.catalog." + type, "serializedPartitionExprs",
                    "Gson SQL bridge for the partition expressions", "com.starrocks.catalog." + type + "#partitionExprs");
        }
        alias(rules, "com.starrocks.catalog.MaterializedView", "serializedPartitionRefTableExprs",
                "Gson expression wrappers replaced by SQL", "MaterializedViewCorePB#partition_ref_table_exprs");
        alias(rules, "com.starrocks.catalog.MaterializedView", "serializedPartitionExprMaps",
                "Gson expression map replaced by SQL entries", "MaterializedViewCorePB#partition_expr_maps");
        alias(rules, "com.starrocks.scheduler.mv.MVMaintenanceJob", "serializedState",
                "V3 persists the current job state directly", "MVMaintenanceJobPB#state");

        for (String field : List.of("shardGroupId", "isImmutable", "visibleVersion", "visibleVersionTime", "nextVersion",
                "dataVersion", "nextDataVersion", "versionEpoch", "versionTxnType", "idToShadowIndex")) {
            alias(rules, "com.starrocks.catalog.Partition", field, "PhysicalPartition owns the legacy partition state",
                    "com.starrocks.catalog.PhysicalPartition#" + field);
        }
        alias(rules, "com.starrocks.catalog.Partition", "idToVisibleRollupIndex",
                "PhysicalPartition owns all visible indexes", "com.starrocks.catalog.PhysicalPartition#idToVisibleIndex");
        for (String type : List.of("Partition", "PhysicalPartition")) {
            alias(rules, "com.starrocks.catalog." + type, "baseIndex", "Base index is reconstructed from visible indexes",
                    "com.starrocks.catalog.PhysicalPartition#idToVisibleIndex",
                    "com.starrocks.catalog.PhysicalPartition#baseIndexMetaId");
        }

        alias(rules, "com.starrocks.catalog.DistributionInfo", "type", "V3 uses the subtype discriminator",
                "DistributionInfoPB#kind");
        alias(rules, "com.starrocks.catalog.DistributionInfo", "typeStr", "V3 rebuilds the label from the discriminator",
                "DistributionInfoPB#kind");
        alias(rules, "com.starrocks.catalog.Resource", "type", "V3 uses the subtype discriminator", "ResourcePB#kind");
        alias(rules, "com.starrocks.backup.AbstractJob", "type", "V3 uses the subtype discriminator", "AbstractJobPB#kind");
        alias(rules, "com.starrocks.alter.reshard.TabletReshardJob", "jobType", "V3 uses the subtype discriminator",
                "TabletReshardJobPB#kind");
        alias(rules, "com.starrocks.load.routineload.RoutineLoadProgress", "loadDataSourceType",
                "V3 uses the subtype discriminator", "RoutineLoadProgressPB#kind");

        for (String task : List.of("StreamLoadTask", "StreamLoadMultiStmtTask")) {
            alias(rules, "com.starrocks.load.streamload." + task, "loadIdHi", "V3 reads the high half from the Thrift ID",
                    task + "PB#load_id_hi");
            alias(rules, "com.starrocks.load.streamload." + task, "loadIdLo", "V3 reads the low half from the Thrift ID",
                    task + "PB#load_id_lo");
        }
        for (String field : List.of("name", "variable")) {
            alias(rules, "com.starrocks.qe.VariableMgr$VariableInfo", field, "V2 name/value records are V3 map entries",
                    "VariableMgrPB#session_variable_defaults", "VariableMgrPB#global_variables");
        }
        for (String field : List.of("id", "pattern")) {
            alias(rules, "com.starrocks.persist.SqlBlackListPersistInfo", field, "V3 writes the blacklist rules directly",
                    "SqlBlackListPB#" + field);
        }
        alias(rules, "com.starrocks.lake.bookmark.BookmarkManager$BookmarkManagerImageHeader", "totalTrackerCount",
                "V3 records the number of tracker entries in the section index", "TableBookmarkTrackerPB#table_id");

        return Map.copyOf(rules);
    }

    private static void alias(Map<String, Rule> rules, String owner, String field, String reason, String... representations) {
        if (rules.putIfAbsent(owner + '#' + field, new Rule(reason, List.of(representations))) != null) {
            throw new IllegalStateException("Duplicate V2 field representation: " + owner + '#' + field);
        }
    }

    private ImageFieldRules() {
    }
}
