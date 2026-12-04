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

#pragma once

#include <storage/flat_json_config.h>

#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <set>
#include <string>
#include <string_view>
#include <tuple>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "column/nullable_column.h"
#include "column/vectorized_fwd.h"
#include "common/config.h"
#include "common/object_pool.h"
#include "common/status.h"
#include "common/statusor.h"
#include "exprs/expr.h"
#include "storage/rowset/column_reader.h"
#include "types/logical_type.h"
#include "util/block_split_bloom_filter.h"
#include "util/phmap/phmap.h"
#include "velocypack/vpack.h"

namespace starrocks {
namespace vpack = arangodb::velocypack;
class ColumnReader;
class BloomFilter;

#ifndef NDEBUG
template <typename K, typename V>
using FlatJsonHashMap = std::unordered_map<K, V>;
#else
template <typename K, typename V>
using FlatJsonHashMap = phmap::flat_hash_map<K, V>;
#endif

namespace flat_json {
// What JsonPathDeriver::_visit_json_paths collects for a path, gathered from the values of a JSON-typed
// sub-column. Kept in the segment (JsonValueStatsPB) so a later derivation from metadata can type the path by
// its values instead of leaving it JSON.
struct JsonValueStats {
    uint8_t json_type = 31; // JSON_NULL_TYPE_BITS
    // non-NULL rows
    uint64_t values = 0;
    // values of a base JSON type (JSON_BASE_TYPE)
    uint64_t base_type_count = 0;
    uint64_t max_uint = 0;
    int64_t min_int = 0;

    // `column` is a JSON column, nullable or not.
    void update(const Column& column);
    void merge(const JsonValueStats& other);
};
} // namespace flat_json

class JsonFlatPath {
public:
    using OP = uint8_t;
    static const OP OP_INCLUDE = 0;
    static const OP OP_EXCLUDE = 1;   // for compaction remove extract json
    static const OP OP_IGNORE = 2;    // for merge and read middle json
    static const OP OP_ROOT = 3;      // to mark new root
    static const OP OP_NEW_LEVEL = 4; // for merge flat json use, to mark the path is need

    // for express flat path
    int index = -1; // flat paths array index, only use for leaf, to find column
    LogicalType type = LogicalType::TYPE_JSON;
    bool remain = false;
    OP op = OP_INCLUDE; // merge flat json use, to mark the path is need
    FlatJsonHashMap<std::string_view, std::unique_ptr<JsonFlatPath>> children;

    // derived stats
    // json compatible type
    uint8_t json_type = 31; // JSON_NULL_TYPE_BITS
    // column path hit count, some json may be null or none, so hit use to record the actual value
    // e.g: {"a": 1, "b": 2}, path "$.c" not exist, so hit is 0
    uint32_t hits = 0;
    // for json-uint, json-uint is uint64_t, check the maximum value and downgrade to bigint
    uint64_t max_uint = 0;
    // the most negative integer seen; with max_uint, tells whether a numeric type holds every integer exactly
    int64_t min_int = 0;
    // same key may appear many times in json, so we need avoid duplicate compute hits
    uint32_t last_row = -1;
    uint32_t multi_times = 0;
    uint32_t base_type_count = 0; // for count the base type, e.g: int, double, string
    uint32_t object_count = 0;    // for count the object type
    // hits taken from already-flattened scalar sub-columns (segment metadata or flat chunks). They are
    // base-typed values too, but unlike base_type_count they do not mark the node as also seen as a
    // primitive, which is what the object/primitive conflict check keys on.
    uint32_t flat_base_type_hits = 0;
    // A path created under this node may have missed some of its values: JsonPathDeriver dropped children of this
    // node to bound its trie, and a dropped path that shows up again starts its stats afresh, without the values
    // seen before it was dropped. Such a path is typed JSON, which holds any value. Paths created under it inherit
    // this.
    bool partial_children = false;

    JsonFlatPath() = default;
    JsonFlatPath(JsonFlatPath&&) = default;
    JsonFlatPath(const JsonFlatPath& rhs) = default;
    ~JsonFlatPath() = default;

    // return the leaf node
    // @info: string_view is not safe memory use, must be careful plz
    static JsonFlatPath* normalize_from_path(const std::string_view& path, JsonFlatPath* root);

    // set new root, other path will set to exclude, the node must include the root path
    static void set_root(const std::string_view& new_root_path, JsonFlatPath* node);

    static std::string debug_flat_json(const std::vector<std::string>& paths, const std::vector<LogicalType>& types,
                                       bool has_remain) {
        if (paths.empty()) {
            return "[]";
        }
        DCHECK_EQ(paths.size(), types.size());
        std::ostringstream ss;
        ss << "[";
        size_t i = 0;
        for (; i < paths.size() - 1; i++) {
            ss << paths[i] << "(" << type_to_string(types[i]) << "), ";
        }
        ss << paths[i] << "(" << type_to_string(types[i]) << ")";
        ss << (has_remain ? "]" : "}");
        return ss.str();
    }

    static std::pair<std::string_view, std::string_view> split_path(const std::string_view& path);
};

// to deriver json flatten path
class JsonPathDeriver {
public:
    JsonPathDeriver() = default;
    JsonPathDeriver(const std::vector<std::string>& paths, const std::vector<LogicalType>& types, bool has_remain);
    void init_flat_json_config(const FlatJsonConfig* flat_json_config);

    ~JsonPathDeriver() = default;

    // derive paths
    void derived(const std::vector<const Column*>& json_datas);

    StatusOr<size_t> check_null_factor(const std::vector<const Column*>& json_datas);

    void derived(const std::vector<const ColumnReader*>& json_readers);

    // Why derived() gave up before it looked at the documents, when it gave up on a rule of its own
    // rather than because there was nothing to extract. OK() means no such decision was taken, which
    // covers both a successful derivation and an ordinary empty result.
    //
    // An empty flat_paths() alone cannot tell the two apart, and the difference matters: "these
    // documents have no common structure" is the expected outcome for a column of unstructured
    // documents and is deliberately silent, while "I refused to look because of a configured
    // threshold" is a decision the user asked for flattening and did not get, with a knob behind it.
    // Before this existed the reason survived only as a VLOG(8), i.e. only reachable by editing
    // be.conf and restarting the BE.
    //
    // The message is meant to be logged verbatim, so a reason must be composed out of row counts and
    // configuration values only -- never out of document content.
    const Status& declined_reason() const { return _declined_reason; }

    bool has_remain_json() const { return _has_remain; }

    void set_generate_filter(bool generate_filter) { _generate_filter = generate_filter; }

    std::shared_ptr<BloomFilter>& remain_fitler() { return _remain_filter; }

    std::shared_ptr<JsonFlatPath>& flat_path_root() { return _path_root; }

    const std::vector<std::string>& flat_paths() const { return _paths; }

    const std::vector<LogicalType>& flat_types() const { return _types; }

private:
    void _derived(const Column* json_data, size_t mark_row);

    JsonFlatPath* _normalize_exists_path(const std::string_view& path, JsonFlatPath* root, uint64_t hits);

    void _finalize();
    uint32_t _dfs_finalize(JsonFlatPath* node, const std::string& absolute_path,
                           std::vector<std::pair<JsonFlatPath*, std::string>>* hit_leaf);

    void _derived_on_flat_json(const std::vector<const Column*>& json_datas);

    void _visit_json_paths(const vpack::Slice& value, JsonFlatPath* root, size_t mark_row);

    // clean sparsity path, to save memory
    void _clean_sparsity_path(const std::string_view& name, JsonFlatPath* root, size_t check_hits_min);

    // Keeps the trie within _max_nodes between rows. See _derived().
    void _shrink_path_tree(size_t current_row);
    size_t _drop_singleton_paths(JsonFlatPath* node, size_t current_row);

    // After a derivation: drops the paths an input cannot be read into and, from metadata, types JSON the paths
    // some input may hold in its remain. Each input is given as its sub-column paths and whether it has a remain.
    // With `type_from_remain` false the types stay as derived (the remain values were visited).
    void _keep_readable_paths(const std::vector<std::pair<std::set<std::string>, bool>>& input_layouts,
                              bool type_from_remain);
    static size_t _count_nodes(const JsonFlatPath* node);
    // A key left out of the trie ends up in the remain column, so the remain filter must report it.
    void _add_remain_key(const std::string_view& key);
    // Readers test only the last component of a path against the remain filter, so a subtree that goes
    // to the remain column must report every key in it, not just its root.
    void _add_remain_keys_in(const vpack::Slice& value);
    void _add_remain_subtree(const JsonFlatPath* node);

private:
    bool _has_remain = false;
    std::vector<std::string> _paths;
    std::vector<LogicalType> _types;

    double _min_json_sparsity_factory = config::json_flat_sparsity_factor;
    double _max_json_null_factor = config::json_flat_null_factor;
    int _max_column = config::json_flat_column_max;

    size_t _total_rows;
    std::shared_ptr<JsonFlatPath> _path_root;

    // Bound on the derivation trie. Keys named by data (ids, timestamps) would otherwise grow it by one
    // node per distinct name, and none of those can ever reach the sparsity threshold.
    size_t _max_nodes = 0;
    size_t _num_nodes = 0;
    // Set once shrinking cannot bring the trie back under _max_nodes; from then on unseen keys are
    // left out of the trie (and so out of the flat columns) instead of being added.
    bool _path_tree_full = false;

    bool _generate_filter = false;
    std::shared_ptr<BloomFilter> _remain_filter = nullptr;
    std::unordered_set<std::string_view> _remain_keys;

    // see declined_reason()
    Status _declined_reason;
};

// flattern JsonColumn to flat json A,B,C
class JsonFlattener {
public:
    JsonFlattener(JsonPathDeriver& deriver);

    JsonFlattener(const std::vector<std::string>& paths, const std::vector<LogicalType>& types, bool has_remain);

    ~JsonFlattener() = default;

    // flatten without flat json, input must not flat json
    void flatten(const Column* json_column);

    Columns mutable_result();

private:
    template <bool HAS_REMAIN>
    void _flatten(const Column* json_column, const JsonColumn* json_data);

    template <bool REMAIN>
    bool _flatten_json(const vpack::Slice& value, const JsonFlatPath* root, vpack::Builder* builder,
                       uint32_t* hit_count);

    // Fill one row that repeats a key of the layout, see _flatten().
    void _flatten_duplicate_row(const vpack::Slice& value, const JsonFlatPath* root);

private:
    bool _has_remain = false;
    // note: paths may be less 1 than flat columns
    std::vector<std::string> _dst_paths;
    std::shared_ptr<JsonFlatPath> _dst_root;

    Columns _flat_columns;
    JsonColumn* _remain;

    // Stamp of the row being flattened, kept in JsonFlatPath::last_row of the layout nodes it reaches.
    uint32_t _row_stamp = 0;
    // The current row repeats a key of the layout.
    bool _duplicate = false;
};

// merge flat json A,B,C to JsonColumn
class JsonMerger {
public:
    ~JsonMerger() = default;

    JsonMerger(const std::vector<std::string>& paths, const std::vector<LogicalType>& types, bool has_remain = false);

    // For reads, reconstruct a parent path from its descendants.
    void set_root_path(const std::string& base_path);

    // for read, must return nullable column
    void set_output_nullable(bool output_nullable) { _output_nullable = output_nullable; }

    // for compaction, set exclude paths, to remove the path
    void set_exclude_paths(const std::vector<std::string>& exclude_paths);
    // for compaction, set level paths, to generate the level in json
    void add_level_paths(const std::vector<std::string>& level_paths);

    bool has_exclude_paths() const { return !_exclude_paths.empty(); }

    // input nullable-json, output none null json
    ColumnPtr merge(const Columns& columns);

private:
    void _merge_impl(size_t rows, JsonColumn& json_result, NullColumn& null_result);

    // `keep_excluded`: `remain` is a copy of an object its row repeats, which keeps the excluded paths below it.
    template <bool IN_TREE>
    void _merge_json_with_remain(const JsonFlatPath* root, const vpack::Slice* remain, vpack::Builder* builder,
                                 size_t index, bool keep_excluded = false);

    void _merge_json(const JsonFlatPath* root, vpack::Builder* builder, size_t index);

    void _add_level_paths_impl(const std::string_view& path, JsonFlatPath* root);

    void _check_has_non_null_values(const JsonFlatPath* root, size_t index, bool* has_non_null_values);

private:
    std::vector<std::string> _src_paths;
    bool _has_remain = false;

    std::shared_ptr<JsonFlatPath> _src_root;
    // The nodes with an excluded path below them.
    phmap::flat_hash_set<const JsonFlatPath*> _above_excluded;
    const JsonFlatPath* _merge_root = nullptr;
    std::vector<std::string> _root_path;
    std::vector<const Column*> _src_columns;
    std::vector<std::string> _exclude_paths;
    std::vector<std::string> _level_paths;
    bool _output_nullable = false;
};

// use read or compaction flat json
//
// to handle input flat json, and output different schema flat json
// e.g:
// COMPACTION: INPUT (A, B(int), C, F, REMAIN), OUTPUT (A, B(JSON), C, D, E, REMAIN)
// - D/E need extract from REMAIN
// - B need cast to JSON type
// - REMAIN need remove D/E, and merge F into REMAIN
//
// READ: STORAGE (A.A1, A.A2, B(int), C(JSON), REMAIN), READ (A, B(string), C.C1, D)
// - A need merge A.A1, A.A2, and other A.subfiled which from remain
// - B need cast to string type
// - C.C1 need extract from C
// - D need extract from remain
class HyperJsonTransformer {
public:
    HyperJsonTransformer(const std::vector<std::string>& paths, const std::vector<LogicalType>& types, bool has_remain);

    ~HyperJsonTransformer() = default;

    // init for read process
    void init_read_task(const std::vector<std::string>& paths, const std::vector<LogicalType>& types, bool has_remain);

    // init for compaction
    void init_compaction_task(const std::vector<std::string>& paths, const std::vector<LogicalType>& types,
                              bool has_remain);

    Status trans(const Columns& columns);

    Columns& result() { return _dst_columns; }

    Columns mutable_result();

    std::vector<std::string> cast_paths() const;

    std::vector<std::string> merge_paths() const;

    std::vector<std::string> flat_paths() const;

    // cast, merge, flat
    std::tuple<int64_t, int64_t, int64_t> cost_ms() const { return {_cast_ms, _merge_ms, _flat_ms}; };

private:
    // equals or merge, dst-src: 1-N/1-1
    struct MergeTask {
        // to avoid create column with find type
        Expr* cast_expr = nullptr;

        bool is_merge = false;
        bool need_cast = false;
        // Convert a scalar sub-column of src_type to JSON value by value (see _to_json).
        bool to_json = false;
        // Extract the destination type from a JSON sub-column value by value (see _from_json).
        bool from_json = false;
        LogicalType src_type = TYPE_UNKNOWN;

        int dst_index = -1;
        std::vector<int> src_index;

        std::unique_ptr<JsonMerger> merger;
    };

    // flat, dst-src: N-1
    struct FlatTask {
        std::vector<int> dst_index;
        int src_index = -1;

        std::unique_ptr<JsonFlattener> flattener;
    };

    // Sets up the conversion of a source sub-column of src_type to the destination type at dst_index.
    // `compaction`: the destination is written to a segment, see _from_json.
    void _init_conversion(MergeTask* task, int dst_index, LogicalType src_type, bool compaction);
    Status _equals(const MergeTask& task, const Columns& columns);
    Status _cast(const MergeTask& task, const ColumnPtr& columns);
    Status _to_json(const MergeTask& task, const ColumnPtr& col);
    Status _from_json(const MergeTask& task, const ColumnPtr& col);
    Status _merge(const MergeTask& task, const Columns& columns);
    void _flat(const FlatTask& task, const Columns& columns);

private:
    bool _dst_remain = false;
    std::vector<std::string> _dst_paths;
    std::vector<LogicalType> _dst_types;
    Columns _dst_columns;

    std::vector<std::string> _src_paths;
    std::vector<LogicalType> _src_types;
    std::vector<MergeTask> _merge_tasks;
    std::vector<FlatTask> _flat_tasks;
    ObjectPool _pool;

    int64_t _cast_ms = 0;
    int64_t _flat_ms = 0;
    int64_t _merge_ms = 0;
};

} // namespace starrocks
