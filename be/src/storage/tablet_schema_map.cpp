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

#include "storage/tablet_schema_map.h"

#include <bvar/bvar.h>

#include "base/testutil/sync_point.h"
#include "runtime/mem_tracker.h"
#include "runtime/runtime_env.h"

namespace starrocks {

static void get_stats(std::ostream& os, void*) {
    const TabletSchemaMap::Stats& stats = GlobalTabletSchemaMap::Instance()->stats();
    os << stats.num_items << "/" << stats.memory_usage;
}

// NOLINTNEXTLINE
bvar::PassiveStatus<std::string> g_schema_map_stats("tablet_schema_map", get_stats, NULL);

bool TabletSchemaMap::check_schema_unique_id(const TabletSchemaPB& schema_pb, const TabletSchemaCSPtr& schema_ptr) {
    if (schema_pb.next_column_unique_id() != schema_ptr->next_column_unique_id() ||
        schema_pb.column_size() != schema_ptr->num_columns()) {
        return false;
    }

    const auto& columns = schema_ptr->columns();
    for (size_t i = 0; i < columns.size(); ++i) {
        const auto& pb_column = schema_pb.column(i);
        const auto& column = columns[i];
        if (pb_column.unique_id() != column.unique_id()) {
            return false;
        }
        const auto* geo = column.geo_descriptor();
        if (UNLIKELY(pb_column.has_geo() || geo != nullptr)) {
            if (!pb_column.has_geo() || geo == nullptr) {
                return false;
            }
            const auto& pb_geo = pb_column.geo();
            if (pb_geo.logical_type() != geo->logical_type || pb_geo.edge_algorithm() != geo->edge_algorithm ||
                pb_geo.crs() != geo->crs || pb_geo.has_srid() != geo->srid.has_value() ||
                (pb_geo.has_srid() && pb_geo.srid() != *geo->srid)) {
                return false;
            }
        }
    }

    return true;
}

bool TabletSchemaMap::check_schema_unique_id(const TabletSchemaCSPtr& in_schema, const TabletSchemaCSPtr& ori_schema) {
    if (in_schema->keys_type() != ori_schema->keys_type() || in_schema->num_columns() != ori_schema->num_columns() ||
        in_schema->id() != ori_schema->id() || in_schema->schema_version() != ori_schema->schema_version()) {
        return false;
    }

    const auto& in_columns = in_schema->columns();
    const auto& ori_columns = ori_schema->columns();
    for (size_t i = 0; i < in_columns.size(); ++i) {
        const auto& in_column = in_columns[i];
        const auto& ori_column = ori_columns[i];
        if (in_column.unique_id() != ori_column.unique_id()) {
            return false;
        }
        const auto* in_geo = in_column.geo_descriptor();
        const auto* ori_geo = ori_column.geo_descriptor();
        if (UNLIKELY(in_geo != ori_geo) && (in_geo == nullptr || ori_geo == nullptr || *in_geo != *ori_geo)) {
            return false;
        }
    }
    return true;
}

std::pair<TabletSchemaMap::TabletSchemaPtr, bool> TabletSchemaMap::emplace(const TabletSchemaPB& schema_pb) {
    SchemaId id = schema_pb.id();
    DCHECK_NE(TabletSchema::invalid_id(), id);
    MapShard* shard = get_shard(id);
    // |result|: return value
    // |ptr|: the shared_ptr whose id is equal to `id` in map
    // |insert|: insert into map or not
    // We use shared schema to save mem usage, but the premise is that we need to ensure that no two different
    // TabletSchemaPBs have the same id. But we can't guarantee it after schema change so far, so we should
    // check the consistent of tablet schema.
    // If check failed, we will create a new unsafe_tablet_schema_ref as return value, but we must hold the original schema
    // in map until the shard lock is release. If not, we may be deconstruct the original schema which will cause
    // a dead lock(#issue 5646)
    TabletSchemaPtr result = nullptr;
    TabletSchemaPtr ptr = nullptr; // Do not move this definition inside the lock scope, otherwise it will deadlock
    bool insert = false;
    {
        std::unique_lock l(shard->mtx);
        auto it = shard->map.find(id);
        if (it == shard->map.end()) {
            result = TabletSchema::create(schema_pb, this);

            _insert(*shard, id, result);
            insert = true;
        } else {
            ptr = it->second.tablet_schema.lock();
            if (UNLIKELY(!ptr)) {
                result = TabletSchema::create(schema_pb, this);

                _replace(it, result);
                insert = true;
            }
        }
    }

    if (!insert) {
        // Check the cached schema after releasing the lock. The check reads every column, and the shard is picked by
        // schema id alone, so all tablets of a table share this lock: under the lock, the check made concurrent scans
        // of a wide table queue up behind each other. |ptr| keeps the cached schema alive, and a TabletSchema does
        // not change after it is created.
        TEST_SYNC_POINT_CALLBACK("TabletSchemaMap::emplace:check_unique_id", this);
        // For old version, the unique id of column is generated by be,
        // so maybe not inconsistent for same schema (such as clone),
        // the check is only implemented to compatible with old tables.
        if (UNLIKELY(!check_schema_unique_id(schema_pb, ptr))) {
            result = TabletSchema::create(schema_pb, nullptr);
        } else {
            result = std::move(ptr);
        }
    }

    return std::make_pair(std::move(result), insert);
}

void TabletSchemaMap::_insert(MapShard& shard, SchemaId id, const TabletSchemaPtr& tablet_schema) {
    int64_t mem_usage = tablet_schema->mem_usage();
    _stats.num_items++;
    _stats.memory_usage += mem_usage;
    MEM_TRACKER_SAFE_CONSUME(RuntimeEnv::GetInstance()->tablet_schema_mem_tracker(), mem_usage);

    shard.map.emplace(id, Item{tablet_schema, mem_usage});
}

void TabletSchemaMap::_replace(const ShardMapIter& iter, const TabletSchemaPtr& tablet_schema) {
    int64_t old_mem_usage = iter->second.mem_usage;
    int64_t new_mem_usage = tablet_schema->mem_usage();
    int64_t delta_mem_usage = new_mem_usage - old_mem_usage;
    _stats.memory_usage += delta_mem_usage;
    MEM_TRACKER_SAFE_CONSUME(RuntimeEnv::GetInstance()->tablet_schema_mem_tracker(), delta_mem_usage);

    iter->second = Item{std::weak_ptr<const TabletSchema>(tablet_schema), new_mem_usage};
}

std::pair<TabletSchemaMap::TabletSchemaPtr, bool> TabletSchemaMap::emplace(const TabletSchemaPtr& tablet_schema) {
    DCHECK(tablet_schema != nullptr);
    SchemaId id = tablet_schema->id();
    DCHECK_NE(id, TabletSchema::invalid_id());
    MapShard* shard = get_shard(id);
    bool insert = false;
    TabletSchemaPtr result = nullptr;
    TabletSchemaPtr ptr = nullptr; // Do not move this definition inside the lock scope, otherwise it will deadlock
    {
        std::unique_lock l(shard->mtx);
        auto it = shard->map.find(id);
        if (it == shard->map.end()) {
            result = tablet_schema;

            _insert(*shard, id, result);
            insert = true;
        } else {
            ptr = it->second.tablet_schema.lock();
            if (UNLIKELY(!ptr)) {
                result = tablet_schema;

                // TODO: (BUG) If tablet_schema_map of TabletSchema is null, leak will happens.
                _replace(it, result);
                insert = true;
            }
        }
    }
    if (!insert) {
        // Check after releasing the lock, as in emplace(const TabletSchemaPB&).
        TEST_SYNC_POINT_CALLBACK("TabletSchemaMap::emplace:check_unique_id", this);
        // For old version, the unique id of column is generated by be,
        // so maybe not inconsistent for same schema (such as clone),
        // the check is only implemented to compatible with old tables.
        if (check_schema_unique_id(tablet_schema, ptr)) {
            result = std::move(ptr);
        } else {
            result = tablet_schema;
        }
    }
    return std::make_pair(std::move(result), insert);
}

void TabletSchemaMap::erase(SchemaId id) {
    MapShard* shard = get_shard(id);
    std::lock_guard l(shard->mtx);
    auto iter = shard->map.find(id);
    if (iter != shard->map.end()) {
        int64_t mem_usage = iter->second.mem_usage;
        _stats.num_items--;
        _stats.memory_usage -= mem_usage;
        MEM_TRACKER_SAFE_RELEASE(RuntimeEnv::GetInstance()->tablet_schema_mem_tracker(), mem_usage);
        shard->map.erase(iter);
    }
}

TabletSchemaMap::TabletSchemaPtr TabletSchemaMap::get(SchemaId id) {
    MapShard* shard = get_shard(id);
    TabletSchemaPtr result = nullptr;
    {
        std::lock_guard l(shard->mtx);
        auto iter = shard->map.find(id);
        if (iter != shard->map.end()) {
            result = iter->second.tablet_schema.lock();
        }
    }
    return result;
}

bool TabletSchemaMap::contains(SchemaId id) const {
    const MapShard* shard = get_shard(id);
    std::lock_guard l(shard->mtx);
    return shard->map.contains(id);
}

const TabletSchemaMap::Stats& TabletSchemaMap::stats() const {
    return _stats;
}

} // namespace starrocks
