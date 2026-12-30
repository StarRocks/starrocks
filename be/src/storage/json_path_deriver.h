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

#pragma once

#include <velocypack/vpack.h>

#include <cstddef>
#include <cstdint>
#include <memory>
#include <set>
#include <string>
#include <string_view>
#include <unordered_set>
#include <utility>
#include <vector>

#include "column/flat_json/json_flat_path.h"
#include "column/vectorized_fwd.h"
#include "common/status.h"
#include "common/statusor.h"
#include "types/logical_type.h"

namespace starrocks {

class BloomFilter;
class ColumnReader;
class FlatJsonConfig;

// to deriver json flatten path
class JsonPathDeriver {
public:
    JsonPathDeriver();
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

    double _min_json_sparsity_factory = 0;
    double _max_json_null_factor = 0;
    int _max_column = 0;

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

} // namespace starrocks
