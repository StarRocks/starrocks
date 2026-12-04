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

#include "util/json_flattener.h"

#include <glog/logging.h>
#include <storage/flat_json_config.h>
#include <sys/types.h>
#include <velocypack/StringRef.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "column/column_helper.h"
#include "column/json_column.h"
#include "column/nullable_column.h"
#include "column/type_traits.h"
#include "column/vectorized_fwd.h"
#include "common/compiler_util.h"
#include "common/config.h"
#include "common/status.h"
#include "common/statusor.h"
#include "exprs/cast_expr.h"
#include "exprs/column_ref.h"
#include "exprs/expr_context.h"
#include "gen_cpp/segment.pb.h"
#include "gutil/casts.h"
#include "runtime/types.h"
#include "storage/rowset/column_reader.h"
#include "types/logical_type.h"
#include "util/bloom_filter.h"
#include "util/json.h"
#include "util/json_converter.h"
#include "util/phmap/phmap.h"
#include "util/runtime_profile.h"
#include "util/string_parser.hpp"

namespace starrocks {

namespace flat_json {
template <LogicalType TYPE>
void extract_number(const vpack::Slice* json, NullableColumn* result) {
    // NOTE: this function catch all vpack exceptions, so it must be exception-safe, instead of modifying the result into
    // an inconsistence state where null_column and data_column have different sizes.
    using CppType = RunTimeCppType<TYPE>;
    Datum datum;
    try {
        if (LIKELY(json->isNumber() || json->isString())) {
            auto st = get_number_from_vpjson<TYPE>(*json);
            if (st.ok()) {
                datum.set<CppType>(st.value());
            }
        } else if (json->isNone() || json->isNull()) {
            datum.set_null();
        } else if (json->isBool()) {
            datum.set<CppType>(static_cast<CppType>(json->getBool()));
        } else {
            datum.set_null();
        }
    } catch (const vpack::Exception& e) {
        LOG(INFO) << "vpack::Exception in extract_number: " << e.what();
        datum.set_null();
    }

    if (datum.is_null()) {
        result->append_nulls(1);
    } else {
        result->append_datum(datum);
    }
}

void extract_bool(const vpack::Slice* json, NullableColumn* result) {
    // NOTE: this function catch all vpack exceptions, so it must be exception-safe, instead of modifying the result into
    // an inconsistence state where null_column and data_column have different sizes.
    using CppType = RunTimeCppType<TYPE_BOOLEAN>;
    Datum datum;
    try {
        if (json->isNone() || json->isNull()) {
            datum.set_null();
        } else if (json->isBool()) {
            auto res = json->getBool();
            datum.set<CppType>(res);
        } else if (json->isString()) {
            vpack::ValueLength len;
            const char* str = json->getStringUnchecked(len);
            StringParser::ParseResult parseResult;
            auto r = StringParser::string_to_int<int32_t>(str, len, &parseResult);
            if (parseResult != StringParser::PARSE_SUCCESS || std::isnan(r) || std::isinf(r)) {
                bool b = StringParser::string_to_bool(str, len, &parseResult);
                if (parseResult != StringParser::PARSE_SUCCESS) {
                    datum.set_null();
                } else {
                    datum.set<CppType>(b);
                }
            } else {
                datum.set<CppType>(r != 0);
            }
        } else if (json->isNumber()) {
            auto res = json->getNumber<double>();
            datum.set<CppType>(res != 0);
        } else {
            datum.set_null();
        }
    } catch (const vpack::Exception& e) {
        LOG(INFO) << "vpack::Exception in extract_bool: " << e.what();
        datum.set_null();
    }

    if (datum.is_null()) {
        result->append_nulls(1);
    } else {
        result->append_datum(datum);
    }
}

void extract_string(const vpack::Slice* json, NullableColumn* result) {
    // NOTE: this function catch all vpack exceptions, so it must be exception-safe, instead of modifying the result into
    // an inconsistence state where null_column and data_column have different sizes.
    try {
        if (json->isNone() || json->isNull()) {
            result->append_nulls(1);
        } else if (json->isString()) {
            vpack::ValueLength len;
            const char* str = json->getStringUnchecked(len);
            result->append_datum(Datum(Slice(str, len)));
        } else {
            vpack::Options options = vpack::Options::Defaults;
            options.singleLinePrettyPrint = true;
            options.dumpAttributesInIndexOrder = false;
            std::string str = json->toJson(&options);
            result->append_datum(Datum(Slice(str)));
        }
    } catch (const vpack::Exception& e) {
        LOG(INFO) << "vpack::Exception in extract_string: " << e.what();
        result->append_nulls(1);
    }
}

void extract_json(const vpack::Slice* json, NullableColumn* result) {
    if (json->isNone()) {
        result->append_nulls(1);
    } else {
        down_cast<JsonColumn*>(result->data_column_raw_ptr())->append(JsonValue(*json));
        result->null_column_raw_ptr()->append(0);
    }
}

template <LogicalType TYPE>
void merge_number(vpack::Builder* builder, const std::string_view& name, const Column* src, size_t idx) {
    DCHECK(src->is_nullable());
    auto* nullable_column = down_cast<const NullableColumn*>(src);
    auto* col = down_cast<const RunTimeColumnType<TYPE>*>(nullable_column->data_column().get());
    const auto data = col->immutable_data().data();

    if constexpr (TYPE == LogicalType::TYPE_LARGEINT) {
        // The value is a JSON integer: unsigned past INT64_MAX, or negative where an older deriver met negative
        // integers with such values at LARGEINT. Writing a negative one as uint64_t would change it.
        if (data[idx] < 0) {
            builder->addUnchecked(name.data(), name.size(), vpack::Value(static_cast<int64_t>(data[idx])));
        } else {
            builder->addUnchecked(name.data(), name.size(), vpack::Value(static_cast<uint64_t>(data[idx])));
        }
    } else {
        builder->addUnchecked(name.data(), name.size(), vpack::Value(data[idx]));
    }
}

void merge_string(vpack::Builder* builder, const std::string_view& name, const Column* src, size_t idx) {
    DCHECK(src->is_nullable());
    auto* nullable_column = down_cast<const NullableColumn*>(src);
    auto* col = down_cast<const BinaryColumn*>(nullable_column->data_column().get());
    builder->addUnchecked(name.data(), name.size(), vpack::Value(col->get_slice(idx).to_string()));
}

void merge_json(vpack::Builder* builder, const std::string_view& name, const Column* src, size_t idx) {
    DCHECK(src->is_nullable());
    auto* nullable_column = down_cast<const NullableColumn*>(src);
    auto* col = down_cast<const JsonColumn*>(nullable_column->data_column().get());
    builder->addUnchecked(name.data(), name.size(), col->get_object(idx)->to_vslice());
}

// clang-format off
using JsonFlatExtractFunc = void (*)(const vpack::Slice* json, NullableColumn* result);
using JsonFlatMergeFunc = void (*)(vpack::Builder* builder, const std::string_view& name, const Column* src, size_t idx);
static const uint8_t JSON_BASE_TYPE_BITS = 0;   // least flat to JSON type
static const uint8_t JSON_BIGINT_TYPE_BITS = 7; // bigint compatible type
// static const uint8_t JSON_NULL_TYPE_BITS = 31;  // JSON_NULL_TYPE_BITS, initial value for JsonFlatDesc::type

// bool will flatting as string, because it's need save string-literal(true/false)
// int & string compatible type is json, because int cast to string will add double quote, it's different with json
static const FlatJsonHashMap<vpack::ValueType, uint8_t> JSON_TYPE_BITS {
        {vpack::ValueType::None, 31},      //  00011111, 31
        {vpack::ValueType::SmallInt, 15},  //  00001111, 15
        {vpack::ValueType::Int, 7},        //  00000111, 7
        {vpack::ValueType::UInt, 3},       //  00000011, 3
        {vpack::ValueType::Double, 1},     //  00000001, 1
        {vpack::ValueType::String, 16},    //  00010000, 16
};

// json base type
static const phmap::flat_hash_set<vpack::ValueType> JSON_BASE_TYPE {
        vpack::ValueType::None,
        vpack::ValueType::Null,
        vpack::ValueType::Bool,
        vpack::ValueType::SmallInt,
        vpack::ValueType::Int,
        vpack::ValueType::UInt,
        vpack::ValueType::Double,
        vpack::ValueType::String,
        vpack::ValueType::Binary,
};

// starrocks json fucntio only support read as bigint/string/bool/double, smallint will cast to bigint, so we save as bigint directly
static const FlatJsonHashMap<uint8_t, LogicalType> JSON_BITS_TO_LOGICAL_TYPE {
    {JSON_TYPE_BITS.at(vpack::ValueType::None),        LogicalType::TYPE_TINYINT},
    {JSON_TYPE_BITS.at(vpack::ValueType::SmallInt),    LogicalType::TYPE_BIGINT},
    {JSON_TYPE_BITS.at(vpack::ValueType::Int),         LogicalType::TYPE_BIGINT},
    {JSON_TYPE_BITS.at(vpack::ValueType::UInt),        LogicalType::TYPE_LARGEINT},
    {JSON_TYPE_BITS.at(vpack::ValueType::Double),      LogicalType::TYPE_DOUBLE},
    {JSON_TYPE_BITS.at(vpack::ValueType::String),      LogicalType::TYPE_VARCHAR},
    {JSON_BASE_TYPE_BITS,                                LogicalType::TYPE_JSON},
};

static FlatJsonHashMap<LogicalType, uint8_t> LOGICAL_TYPE_TO_JSON_BITS {
    {LogicalType::TYPE_TINYINT,         JSON_TYPE_BITS.at(vpack::ValueType::None)},
    {LogicalType::TYPE_BIGINT,          JSON_TYPE_BITS.at(vpack::ValueType::Int)},
    {LogicalType::TYPE_LARGEINT,        JSON_TYPE_BITS.at(vpack::ValueType::UInt)},
    {LogicalType::TYPE_DOUBLE,          JSON_TYPE_BITS.at(vpack::ValueType::Double)},
    {LogicalType::TYPE_VARCHAR,         JSON_TYPE_BITS.at(vpack::ValueType::String)},
    {LogicalType::TYPE_JSON,            JSON_BASE_TYPE_BITS},
};

static const FlatJsonHashMap<LogicalType, JsonFlatExtractFunc> JSON_EXTRACT_FUNC {
    {LogicalType::TYPE_TINYINT,         &extract_number<LogicalType::TYPE_TINYINT>},
    {LogicalType::TYPE_BIGINT,          &extract_number<LogicalType::TYPE_BIGINT>},
    {LogicalType::TYPE_LARGEINT,        &extract_number<LogicalType::TYPE_LARGEINT>},
    {LogicalType::TYPE_DOUBLE,          &extract_number<LogicalType::TYPE_DOUBLE>},
    {LogicalType::TYPE_BOOLEAN,         &extract_bool},
    {LogicalType::TYPE_VARCHAR,         &extract_string},
    {LogicalType::TYPE_CHAR,            &extract_string},
    {LogicalType::TYPE_JSON,            &extract_json},
};

// should match with extract function
static const FlatJsonHashMap<LogicalType, JsonFlatMergeFunc> JSON_MERGE_FUNC {
    {LogicalType::TYPE_TINYINT,       &merge_number<LogicalType::TYPE_TINYINT>},
    {LogicalType::TYPE_BIGINT,        &merge_number<LogicalType::TYPE_BIGINT>},
    {LogicalType::TYPE_LARGEINT,      &merge_number<LogicalType::TYPE_LARGEINT>},
    {LogicalType::TYPE_DOUBLE,        &merge_number<LogicalType::TYPE_DOUBLE>},
    {LogicalType::TYPE_VARCHAR,       &merge_string},
    {LogicalType::TYPE_JSON,          &merge_json},
};
// clang-format on

inline uint8_t get_compatibility_type(vpack::ValueType type1, uint8_t type2) {
    auto iter = JSON_TYPE_BITS.find(type1);
    return iter != JSON_TYPE_BITS.end() ? type2 & iter->second : JSON_BASE_TYPE_BITS;
}

void JsonValueStats::update(const Column& column) {
    if (column.only_null()) {
        return;
    }
    const auto* json = down_cast<const JsonColumn*>(ColumnHelper::get_data_column(&column));
    for (size_t i = 0; i < column.size(); i++) {
        if (column.is_null(i)) {
            continue;
        }
        // Same as JsonPathDeriver::_visit_json_paths for a value at a path.
        const auto v = json->get_object(column.is_constant() ? 0 : i)->to_vslice();
        const auto type = v.type();
        values++;
        json_type = get_compatibility_type(type, json_type);
        base_type_count += JSON_BASE_TYPE.count(type);
        if (type == vpack::ValueType::UInt) {
            max_uint = std::max(max_uint, v.getUIntUnchecked());
        } else if (type == vpack::ValueType::Int || type == vpack::ValueType::SmallInt) {
            const int64_t value = v.getInt();
            if (value < 0) {
                min_int = std::min(min_int, value);
            } else {
                max_uint = std::max(max_uint, static_cast<uint64_t>(value));
            }
        }
    }
}

void JsonValueStats::merge(const JsonValueStats& other) {
    json_type &= other.json_type;
    values += other.values;
    base_type_count += other.base_type_count;
    max_uint = std::max(max_uint, other.max_uint);
    min_int = std::min(min_int, other.min_int);
}

} // namespace flat_json

static const double FILTER_TEST_FPP[]{0.05, 0.1, 0.15, 0.2, 0.25, 0.3};
static const uint64_t FILTER_MAX_ELEMNT_NUMS = 1024;
// The trie keeps at most kNodesPerFlatColumn nodes per column json_flat_column_max allows to extract
// (and never budgets for fewer than kMinColumnBudget columns): plenty for nested documents whose
// keys repeat, while bounding documents whose key names are data.
static constexpr int kMinColumnBudget = 100;
static constexpr size_t kNodesPerFlatColumn = 64;

// Hits of an already-flattened path that the complex-type check may count as base-typed values
// (JsonFlatPath::flat_base_type_hits). Values only reach a non-JSON sub-column after being flattened
// as a base type; a JSON sub-column holds complex values, so it stays subject to
// enable_json_flat_complex_type exactly as when deriving from data.
static uint64_t base_type_hits(LogicalType sub_column_type, uint64_t hits) {
    return sub_column_type == LogicalType::TYPE_JSON ? 0 : hits;
}

// Value range of a BIGINT sub-column; nullopt when unknown.
using BigintRange = std::optional<std::pair<int64_t, int64_t>>;

static BigintRange bigint_range_of(const ColumnReader* sub) {
    const ZoneMapPB* zm = sub->segment_zone_map();
    if (zm == nullptr) {
        return std::nullopt;
    }
    if (!zm->has_not_null()) {
        return std::make_pair(int64_t{0}, int64_t{0});
    }
    if (!zm->has_min() || !zm->has_max()) {
        return std::nullopt;
    }
    StringParser::ParseResult min_result;
    StringParser::ParseResult max_result;
    auto min = StringParser::string_to_int<int64_t>(zm->min().data(), zm->min().size(), &min_result);
    auto max = StringParser::string_to_int<int64_t>(zm->max().data(), zm->max().size(), &max_result);
    if (min_result != StringParser::PARSE_SUCCESS || max_result != StringParser::PARSE_SUCCESS) {
        return std::nullopt;
    }
    return std::make_pair(min, max);
}

static BigintRange bigint_range_of(const Column& sub) {
    if (sub.is_nullable()) {
        const auto& nullable = down_cast<const NullableColumn&>(sub);
        const auto* data = down_cast<const Int64Column*>(nullable.data_column().get());
        int64_t min = 0;
        int64_t max = 0;
        for (size_t i = 0; i < sub.size(); i++) {
            if (!nullable.is_null(i)) {
                min = std::min(min, data->get_data()[i]);
                max = std::max(max, data->get_data()[i]);
            }
        }
        return std::make_pair(min, max);
    }
    return std::nullopt;
}

// Accounts an already-flattened sub-column of type `type` holding `hits` values to `leaf`.
//
// The layout derived from sub-columns is read by casting each source sub-column to the derived type, so the
// derived type must hold every source value exactly; dfs_keep_numbers_exact() checks that from the value range
// of the path. A LARGEINT sub-column only exists for values past INT64_MAX; a BIGINT sub-column contributes its
// value range, or the whole BIGINT range when it is unknown. A JSON sub-column with value stats contributes
// what deriving from its values would have found; without them it leaves the path JSON.
static void add_flat_sub_column(JsonFlatPath* leaf, LogicalType type, uint64_t hits, const BigintRange& range,
                                const flat_json::JsonValueStats* stats) {
    if (type == LogicalType::TYPE_JSON && stats != nullptr) {
        leaf->json_type &= stats->json_type;
        leaf->max_uint = std::max(leaf->max_uint, stats->max_uint);
        leaf->min_int = std::min(leaf->min_int, stats->min_int);
        leaf->hits += hits;
        // A NULL row holds no value at the path, as a row without it in a typed sub-column.
        const uint64_t non_base = stats->values - std::min(stats->values, stats->base_type_count);
        leaf->flat_base_type_hits += hits - std::min(hits, non_base);
        return;
    }
    leaf->json_type &= flat_json::LOGICAL_TYPE_TO_JSON_BITS.at(type);
    if (type == LogicalType::TYPE_LARGEINT) {
        leaf->max_uint = std::numeric_limits<uint64_t>::max();
    } else if (type == LogicalType::TYPE_BIGINT) {
        const auto [min, max] = range.value_or(
                std::make_pair(std::numeric_limits<int64_t>::min(), std::numeric_limits<int64_t>::max()));
        leaf->min_int = std::min(leaf->min_int, min);
        if (max > 0) {
            leaf->max_uint = std::max(leaf->max_uint, static_cast<uint64_t>(max));
        }
    }
    leaf->hits += hits;
    leaf->flat_base_type_hits += base_type_hits(type, hits);
}

double estimate_filter_fpp(uint64_t element_nums) {
    uint32_t bytes[6];
    int min_idx = 7;
    double min = config::json_flat_remain_filter_max_bytes + 1;
    for (int i = 0; i < 6; i++) {
        bytes[i] = BloomFilter::estimate_bytes(element_nums, FILTER_TEST_FPP[i]);
        double d = bytes[i] + FILTER_TEST_FPP[i];
        if (d < min) {
            min = d;
            min_idx = i;
        }
    }
    return min_idx < 6 ? FILTER_TEST_FPP[min_idx] : -1;
}

std::pair<std::string_view, std::string_view> JsonFlatPath::split_path(const std::string_view& path) {
    // A quoted level like "a.b" is a single key whose interior '.' is part of the name (the FE wraps a
    // key containing the '.' separator in quotes, see SubfieldAccessPathNormalizer.formatJsonPath);
    // resume the separator search after the closing quote, then strip the wrapping quotes so the level
    // key equals the raw vpack object key, which carries none.
    size_t scan = (!path.empty() && path.front() == '"') ? path.find('"', 1) : 0;
    size_t dot = path.find('.', scan);
    std::string_view key = path.substr(0, dot);
    std::string_view next = (dot == std::string_view::npos) ? std::string_view{} : path.substr(dot + 1);
    if (key.size() >= 2 && key.front() == '"' && key.back() == '"') {
        key = key.substr(1, key.size() - 2); // strip the wrapping quotes
    }
    return {key, next};
}

JsonFlatPath* JsonFlatPath::normalize_from_path(const std::string_view& path, JsonFlatPath* root) {
    if (path.empty()) {
        return root;
    }
    auto [key, next] = split_path(path);
    auto [iter, inserted] = root->children.try_emplace(key);
    if (inserted) {
        iter->second = std::make_unique<JsonFlatPath>();
    }
    return normalize_from_path(next, iter->second.get());
}

/*
* to mark new root
*              root(Ig)
*           /       |       \
*        a(Ex)     b(Ig)    c(Ex)
*        /         /    \      \   
*      any     b1(Ex) b2(N)     any
*                    /    \
*                b3(IN)   b4(IN)
*/
void JsonFlatPath::set_root(const std::string_view& new_root_path, JsonFlatPath* node) {
    node->op = OP_IGNORE;
    if (new_root_path.empty()) {
        node->op = OP_ROOT;
        return;
    }
    auto [key, next] = split_path(new_root_path);

    auto iter = node->children.begin();
    for (; iter != node->children.end(); iter++) {
        iter->second->op = OP_EXCLUDE;
        if (iter->first == key) {
            set_root(next, iter->second.get());
        }
    }
}

StatusOr<size_t> JsonPathDeriver::check_null_factor(const std::vector<const Column*>& json_datas) {
    size_t total_rows = 0;
    size_t null_count = 0;

    for (auto& column : json_datas) {
        total_rows += column->size();
        if (column->only_null() || column->empty()) {
            null_count += column->size();
            continue;
        } else if (column->is_nullable()) {
            auto* nullable_column = down_cast<const NullableColumn*>(column);
            null_count += nullable_column->null_count();
        }
    }

    // more than half of null
    if (null_count > total_rows * _max_json_null_factor) {
        VLOG(8) << "flat json, null_count[" << null_count << "], row[" << total_rows
                << "], null_factor: " << _max_json_null_factor;
        // Record WHY, so that the caller can report it: the returned status is swallowed by
        // derived(), and what the caller used to see -- an empty path list -- is indistinguishable
        // from "these documents had nothing worth extracting", which is deliberately silent.
        //
        // But only when the decision is worth reporting. A column in which EVERY row is NULL has
        // genuinely nothing to flatten, so declining it is not a decision the user would want to
        // hear about; reporting it would put a line in the log on every flush of any JSON column
        // that is simply not populated yet. The interesting case is the one in between: real
        // documents are there, and the threshold is the only thing keeping them from being
        // flattened.
        //
        // Counts and a config value only -- see JsonPathDeriver::declined_reason(): this message is
        // logged verbatim and must never carry document content.
        if (null_count < total_rows) {
            _declined_reason = Status::InternalError(
                    fmt::format("too many NULL rows to flatten: {} of {} rows are NULL, which is above "
                                "json_flat_null_factor {}",
                                null_count, total_rows, _max_json_null_factor));
        }
        return Status::InternalError("json flat null factor too high");
    }

    return total_rows - null_count;
}

JsonPathDeriver::JsonPathDeriver(const std::vector<std::string>& paths, const std::vector<LogicalType>& types,
                                 bool has_remain)
        : _has_remain(has_remain), _paths(std::move(paths)), _types(types) {
    for (size_t i = 0; i < _paths.size(); i++) {
        auto* leaf = JsonFlatPath::normalize_from_path(_paths[i], _path_root.get());
        leaf->type = types[i];
        leaf->index = i;
    }
}

void JsonPathDeriver::init_flat_json_config(const FlatJsonConfig* flat_json_config) {
    if (flat_json_config != nullptr) {
        _max_json_null_factor = flat_json_config->get_flat_json_null_factor();
        _min_json_sparsity_factory = flat_json_config->get_flat_json_sparsity_factor();
        _max_column = flat_json_config->get_flat_json_max_column_max();
    } else {
        _max_json_null_factor = config::json_flat_null_factor;
        _min_json_sparsity_factory = config::json_flat_sparsity_factor;
        _max_column = config::json_flat_column_max;
    }
}

void JsonPathDeriver::derived(const std::vector<const Column*>& json_datas) {
    DCHECK(_paths.empty());
    DCHECK(_types.empty());
    // DCHECK(_derived_maps.empty());
    DCHECK(_path_root == nullptr);

    if (json_datas.empty()) {
        // No input at all, so there is nothing to say about it: leave _declined_reason OK.
        return;
    }

    // check_null_factor() has already recorded the reason in _declined_reason when the decision it
    // took is one the caller should report; the status itself only says whether to stop here.
    auto res = check_null_factor(json_datas);
    if (!res.ok()) {
        return;
    }
    _total_rows = res.value();

    _path_root = std::make_shared<JsonFlatPath>();
    // init path by flat JSON
    _derived_on_flat_json(json_datas);
    _max_nodes = static_cast<size_t>(std::max(_max_column, kMinColumnBudget)) * kNodesPerFlatColumn;
    _num_nodes = _count_nodes(_path_root.get());

    // extract common keys, type
    size_t mark_row = 0;
    for (size_t k = 0; k < json_datas.size(); k++) {
        _derived(json_datas[k], mark_row);
        mark_row += json_datas[k]->size();
    }

    _finalize();
    // Flat inputs (a compaction's chunks) are read into the layout by whole sub-columns: leave a path that one of them
    // holds a prefix of, or a path below, to the remain. Whole-JSON inputs fit any layout.
    std::vector<std::pair<std::set<std::string>, bool>> flat_layouts;
    for (const auto* col : json_datas) {
        const auto* json_col = down_cast<const JsonColumn*>(ColumnHelper::get_data_column(col));
        if (json_col->is_flat_json()) {
            const auto& paths = json_col->flat_column_paths();
            flat_layouts.emplace_back(std::set<std::string>(paths.begin(), paths.end()), json_col->has_remain());
        }
    }
    if (!flat_layouts.empty()) {
        _keep_readable_paths(flat_layouts, false);
    }
}

JsonFlatPath* JsonPathDeriver::_normalize_exists_path(const std::string_view& path, JsonFlatPath* root, uint64_t hits) {
    if (path.empty()) {
        return root;
    }

    root->hits += hits;
    root->json_type = flat_json::JSON_BASE_TYPE_BITS;

    auto [key, next] = JsonFlatPath::split_path(path);
    auto [iter, inserted] = root->children.try_emplace(key);
    if (inserted) {
        iter->second = std::make_unique<JsonFlatPath>();
    }

    return _normalize_exists_path(next, iter->second.get(), hits);
}

void JsonPathDeriver::derived(const std::vector<const ColumnReader*>& json_readers) {
    DCHECK(_paths.empty());
    DCHECK(_types.empty());
    // DCHECK(_derived_maps.empty());
    DCHECK(_path_root == nullptr);

    if (json_readers.empty()) {
        return;
    }

    _path_root = std::make_shared<JsonFlatPath>();
    _total_rows = 0;
    // The sub-column paths of each input, and whether it has a remain column.
    std::vector<std::pair<std::set<std::string>, bool>> input_layouts;

    // extract flat paths
    for (const auto& reader : json_readers) {
        DCHECK_EQ(LogicalType::TYPE_JSON, reader->column_type());
        DCHECK(!reader->sub_readers()->empty());
        _total_rows += reader->num_rows();

        auto [start, end] = reader->user_sub_reader_range();
        _has_remain |= reader->has_remain_json();
        auto& [input_paths, input_remain] = input_layouts.emplace_back();
        input_remain = reader->has_remain_json();
        for (size_t i = start; i < end; i++) {
            const auto& sub = (*reader->sub_readers())[i];
            input_paths.emplace(sub->name());
            // compaction only extract common leaf, extract parent node need more compute on remain, it's bad performance
            auto leaf = _normalize_exists_path(sub->name(), _path_root.get(), 0);
            std::optional<flat_json::JsonValueStats> stats;
            if (const auto* pb = sub->json_value_stats(); pb != nullptr) {
                stats.emplace();
                // Bits a writer of another version stored may not be a value of the type lattice; read those as JSON.
                const uint32_t bits = pb->json_type();
                stats->json_type =
                        bits <= 31 && flat_json::JSON_BITS_TO_LOGICAL_TYPE.contains(static_cast<uint8_t>(bits))
                                ? static_cast<uint8_t>(bits)
                                : flat_json::JSON_BASE_TYPE_BITS;
                stats->values = pb->values();
                stats->base_type_count = pb->base_type_count();
                stats->max_uint = pb->max_uint();
                stats->min_int = pb->min_int();
            }
            add_flat_sub_column(
                    leaf, sub->column_type(), reader->num_rows(),
                    sub->column_type() == LogicalType::TYPE_BIGINT ? bigint_range_of(sub.get()) : std::nullopt,
                    stats.has_value() ? &*stats : nullptr);
        }
    }

    if (!config::enable_compaction_flat_json_partial_paths) {
        _min_json_sparsity_factory = 1; // only extract common schema
        _finalize();
        return;
    }
    // Keep a path that enough rows hold as a sub-column, as a load does, not only the paths every input holds as
    // one: a key that one input keeps in its remain, or lacks (a key added later), would otherwise go to the
    // remain of the output, and no later compaction derived from metadata could flatten it again.
    _finalize();
    _keep_readable_paths(input_layouts, true);
}

void JsonPathDeriver::_keep_readable_paths(const std::vector<std::pair<std::set<std::string>, bool>>& input_layouts,
                                           bool type_from_remain) {
    std::vector<std::string> paths;
    std::vector<LogicalType> types;
    bool dropped = false;
    for (size_t i = 0; i < _paths.size(); i++) {
        const std::string& path = _paths[i];
        bool readable = true;
        bool from_remain = false;
        for (const auto& [input_paths, input_remain] : input_layouts) {
            if (input_paths.contains(path)) {
                continue;
            }
            // An input that holds a prefix of the path, or a path below it, as a sub-column cannot be read into
            // this path (HyperJsonTransformer maps whole sub-columns); leave the path to the remain.
            auto below = input_paths.lower_bound(path + ".");
            if (below != input_paths.end() && below->starts_with(path + ".")) {
                readable = false;
                break;
            }
            for (size_t dot = path.find('.'); dot != std::string::npos; dot = path.find('.', dot + 1)) {
                if (input_paths.contains(path.substr(0, dot))) {
                    readable = false;
                    break;
                }
            }
            if (!readable) {
                break;
            }
            // Otherwise the input's value is in its remain, of any type, or absent.
            from_remain |= input_remain;
        }
        if (!readable) {
            _has_remain = true;
            dropped = true;
            continue;
        }
        paths.emplace_back(path);
        types.emplace_back(type_from_remain && from_remain ? LogicalType::TYPE_JSON : _types[i]);
    }
    _paths = std::move(paths);
    _types = std::move(types);
    if (dropped) {
        // The remain filter was built for the paths before; without it a reader always reads the remain.
        _remain_filter.reset();
    }
}

void JsonPathDeriver::_derived_on_flat_json(const std::vector<const Column*>& json_datas) {
    // extract flat paths
    for (size_t k = 0; k < json_datas.size(); k++) {
        auto col = json_datas[k];
        const JsonColumn* json_col;
        size_t hits = 0;
        if (col->is_nullable()) {
            auto nullable = down_cast<const NullableColumn*>(col);
            hits = col->size() - nullable->null_count();
            json_col = down_cast<const JsonColumn*>(nullable->data_column().get());
        } else {
            hits = col->size();
            json_col = down_cast<const JsonColumn*>(col);
        }

        if (!json_col->is_flat_json()) {
            continue;
        }

        const auto& paths = json_col->flat_column_paths();
        const auto& types = json_col->flat_column_types();

        for (size_t i = 0; i < paths.size(); i++) {
            auto leaf = _normalize_exists_path(paths[i], _path_root.get(), hits);
            std::optional<flat_json::JsonValueStats> stats;
            if (types[i] == LogicalType::TYPE_JSON) {
                stats.emplace();
                stats->update(*json_col->get_flat_field(i));
            }
            add_flat_sub_column(
                    leaf, types[i], hits,
                    types[i] == LogicalType::TYPE_BIGINT ? bigint_range_of(*json_col->get_flat_field(i)) : std::nullopt,
                    stats.has_value() ? &*stats : nullptr);
        }
    }
}

void JsonPathDeriver::_derived(const Column* col, size_t mark_row) {
    size_t row_count = col->size();
    const JsonColumn* json_col;

    if (col->is_nullable()) {
        auto nullable = down_cast<const NullableColumn*>(col);
        json_col = down_cast<const JsonColumn*>(nullable->data_column().get());
    } else {
        json_col = down_cast<const JsonColumn*>(col);
    }

    if (json_col->is_flat_json()) {
        if (json_col->has_remain()) {
            json_col = down_cast<const JsonColumn*>(json_col->get_remain().get());
        } else {
            return;
        }
    }

    size_t ignore_max = _total_rows * _min_json_sparsity_factory;
    ignore_max = _total_rows > ignore_max ? _total_rows - ignore_max : 0;
    const size_t check_batch = std::max<size_t>(1, config::vector_chunk_size);
    for (size_t i = 0; i < row_count; ++i) {
        if (col->is_null(i)) {
            continue;
        }

        JsonValue* json = json_col->get_object(i);
        auto vslice = json->to_vslice();

        if (vslice.isNone()) {
            continue;
        }

        // A top-level JSON null has no extractable keys, but still needs remain to preserve its
        // value. SQL NULL rows and internal None placeholders are handled separately above.
        if (vslice.isEmptyObject() || !vslice.isObject()) {
            _has_remain = true;
            continue;
        }

        _visit_json_paths(vslice, _path_root.get(), mark_row + i);

        // we required the hit-rate of the path >= _min_json_sparsity_factor, so the max number of missed rows is (1 - _min_json_sparsity_factor) * total_rows.
        // if the number of missed rows exceeds (1 - _min_json_sparsity_factor) * total_rows, then the path must not be extracted.
        // Nothing can be ruled out that way before ignore_max rows, so start checking there.
        const size_t row = mark_row + i;
        if (row > ignore_max && (row % check_batch) == 0) {
            _clean_sparsity_path("", _path_root.get(), row - ignore_max);
            _num_nodes = _count_nodes(_path_root.get());
        }
        if (!_path_tree_full && _max_nodes > 0 && _num_nodes >= _max_nodes) {
            _shrink_path_tree(row);
        }
    }
}

void JsonPathDeriver::_clean_sparsity_path(const std::string_view& name, JsonFlatPath* node, size_t check_hits_min) {
    for (auto& [key, child] : node->children) {
        _clean_sparsity_path(key, child.get(), check_hits_min);
    }
    auto iter = node->children.begin();
    while (iter != node->children.end()) {
        auto child = iter->second.get();
        if (child->hits < check_hits_min) {
            if (_generate_filter) {
                _remain_keys.insert(iter->first);
                _add_remain_subtree(child);
            }
            node->remain = true;
            iter = node->children.erase(iter);
        } else {
            iter++;
        }
    }
    if (_generate_filter && node->remain) {
        _remain_keys.insert(name);
    }
    if (_remain_keys.size() > FILTER_MAX_ELEMNT_NUMS) {
        _generate_filter = false;
        _remain_keys.clear();
    }
}

size_t JsonPathDeriver::_count_nodes(const JsonFlatPath* node) {
    size_t n = node->children.size();
    for (const auto& [_, child] : node->children) {
        n += _count_nodes(child.get());
    }
    return n;
}

void JsonPathDeriver::_add_remain_key(const std::string_view& key) {
    if (!_generate_filter) {
        return;
    }
    _remain_keys.insert(key);
    if (_remain_keys.size() > FILTER_MAX_ELEMNT_NUMS) {
        _generate_filter = false;
        _remain_keys.clear();
    }
}

void JsonPathDeriver::_add_remain_keys_in(const vpack::Slice& value) {
    if (!value.isObject()) {
        return;
    }
    for (vpack::ObjectIterator it(value, true); _generate_filter && it.valid(); it.next()) {
        auto current = (*it);
        _add_remain_key(current.key.stringView());
        _add_remain_keys_in(current.value);
    }
}

void JsonPathDeriver::_add_remain_subtree(const JsonFlatPath* node) {
    for (auto iter = node->children.begin(); _generate_filter && iter != node->children.end(); ++iter) {
        _add_remain_key(iter->first);
        _add_remain_subtree(iter->second.get());
    }
}

// Drops paths seen in a single row so far (other than the current one), like _clean_sparsity_path
// drops the ones that can no longer reach the sparsity threshold.
size_t JsonPathDeriver::_drop_singleton_paths(JsonFlatPath* node, size_t current_row) {
    size_t dropped = 0;
    for (auto& [_, child] : node->children) {
        dropped += _drop_singleton_paths(child.get(), current_row);
    }
    auto iter = node->children.begin();
    while (iter != node->children.end()) {
        const auto* child = iter->second.get();
        if (child->hits < 2 && child->last_row != current_row) {
            _add_remain_key(iter->first);
            _add_remain_subtree(child);
            node->remain = true;
            // Unlike a path _clean_sparsity_path drops, this one can still reach the sparsity threshold if it
            // shows up again; it then comes back without the values seen so far. See _visit_json_paths().
            node->partial_children = true;
            iter = node->children.erase(iter);
            dropped++;
        } else {
            ++iter;
        }
    }
    return dropped;
}

void JsonPathDeriver::_shrink_path_tree(size_t current_row) {
    _drop_singleton_paths(_path_root.get(), current_row);
    _num_nodes = _count_nodes(_path_root.get());
    if (_num_nodes >= _max_nodes) {
        _path_tree_full = true;
        VLOG(2) << "flat json path tree full at row " << current_row << ", nodes: " << _num_nodes;
    }
}

void JsonPathDeriver::_visit_json_paths(const vpack::Slice& value, JsonFlatPath* root, size_t mark_row) {
    vpack::ObjectIterator it(value, true);

    for (; it.valid(); it.next()) {
        auto current = (*it);
        // sub-object?
        auto v = current.value;
        auto k = current.key.stringView();

        auto iter = root->children.find(k);
        if (iter == root->children.end()) {
            // The budget also holds within a row: a single row can carry more paths than the whole
            // trie may have, so stop adding as soon as it is reached, not only between rows.
            if (_path_tree_full || (_max_nodes > 0 && _num_nodes >= _max_nodes)) {
                // Never flattened, so it stays in this node's remain.
                root->remain = true;
                _add_remain_key(k);
                _add_remain_keys_in(v);
                continue;
            }
            iter = root->children.emplace(k, std::make_unique<JsonFlatPath>()).first;
            _num_nodes++;
            if (root->partial_children) {
                // This may be a path _drop_singleton_paths() dropped. Its stats miss the values seen before, and
                // JsonFlattener writes a value its column type cannot hold as NULL without keeping it in the
                // remain, so a type taken from the later values alone would lose the earlier ones: type it JSON.
                iter->second->partial_children = true;
                iter->second->json_type = flat_json::JSON_BASE_TYPE_BITS;
            }
        }
        auto child = iter->second.get();
        child->hits++;
        child->multi_times += (child->last_row == mark_row);
        child->last_row = mark_row;

        if (v.isObject()) {
            // If we have seen any non-object value on the same key before, keep parent as remain.
            // This covers array<->object and primitive<->object conflicts and preserves the original structure.
            if (child->hits > child->object_count + 1) {
                root->remain = true;
            }
            child->object_count++;
            // Accumulate remain status: if node is ever empty in any row, mark as remain
            child->remain |= v.isEmptyObject();
            child->json_type = flat_json::JSON_BASE_TYPE_BITS;
            _visit_json_paths(v, child, mark_row);
        } else { // NOTE that array is also treated as primitive here.
            // If this node was previously visited as object, but now we see a primitive,
            // this indicates a type mismatch: path tree expects object but actual data has primitive.
            // Mark the parent node as remain to preserve the actual data structure.
            if (!child->children.empty()) {
                root->remain = true;
            }
            vpack::ValueType json_type = v.type();
            child->json_type = flat_json::get_compatibility_type(json_type, child->json_type);
            child->base_type_count += flat_json::JSON_BASE_TYPE.count(json_type);
            if (json_type == vpack::ValueType::UInt) {
                child->max_uint = std::max(child->max_uint, v.getUIntUnchecked());
            } else if (json_type == vpack::ValueType::Int || json_type == vpack::ValueType::SmallInt) {
                const int64_t value = v.getInt();
                if (value < 0) {
                    child->min_int = std::min(child->min_int, value);
                } else {
                    child->max_uint = std::max(child->max_uint, static_cast<uint64_t>(value));
                }
            }
        }
    }
}

// A numeric type the bits meet at must hold every value of the path exactly, or the value read back differs from
// the one loaded. Integers and doubles meet at DOUBLE, which rounds integers past 2^53; negative and unsigned
// integers meet at LARGEINT, which is rebuilt as uint64 (JsonMerger). Such a path is flattened as JSON instead,
// which keeps each value as it was.
void dfs_keep_numbers_exact(JsonFlatPath* node) {
    constexpr int64_t kMaxExactDoubleInt = int64_t{1} << 53;
    const bool past_double =
            node->max_uint > static_cast<uint64_t>(kMaxExactDoubleInt) || node->min_int < -kMaxExactDoubleInt;
    const bool past_bigint = node->max_uint > static_cast<uint64_t>(RunTimeTypeLimits<TYPE_BIGINT>::max_value());
    if ((node->json_type == flat_json::JSON_TYPE_BITS.at(vpack::ValueType::Double) && past_double) ||
        (node->json_type == flat_json::JSON_TYPE_BITS.at(vpack::ValueType::UInt) && node->min_int < 0 && past_bigint)) {
        node->json_type = flat_json::JSON_BASE_TYPE_BITS;
    }
    for (auto& [_, child] : node->children) {
        dfs_keep_numbers_exact(child.get());
    }
}

// Helper to check and update uint to bigint recursively
void dfs_downgrade_uint(JsonFlatPath* node) {
    int128_t max = RunTimeTypeLimits<TYPE_BIGINT>::max_value();
    if (node->json_type == flat_json::JSON_TYPE_BITS.at(vpack::ValueType::UInt) && node->max_uint <= max) {
        node->json_type = flat_json::JSON_BIGINT_TYPE_BITS;
    }
    for (auto& [_, child] : node->children) {
        dfs_downgrade_uint(child.get());
    }
}

static void dfs_mark_remain(JsonFlatPath* node) {
    node->remain = true;
    for (auto& [_, child] : node->children) {
        dfs_mark_remain(child.get());
    }
}

// A flat JSON sub-column is addressed by a PATH STRING whose levels are joined with '.', and a key
// that carries the separator itself is wrapped in quotes (the FE wraps it, see
// SubfieldAccessPathNormalizer.formatJsonPath) and unwrapped again by JsonFlatPath::split_path().
// A key whose own text is already quote-wrapped, or that opens a quote it never closes, therefore
// builds a path string that split_path() reads back as a DIFFERENT key: the tree the flattener walks
// would be keyed by that other name, the raw key would never be found in it, and its value would be
// dropped on write. So extract a key only if its path string survives the round trip, in both the
// positions a level can take: alone as the last level, and followed by the separator of a descendant.
static bool key_survives_path_round_trip(const std::string_view& key) {
    auto [leaf_key, leaf_next] = JsonFlatPath::split_path(key);
    if (leaf_key != key || !leaf_next.empty()) {
        return false;
    }
    // the descendant name is arbitrary, split_path() only has to find the separator in front of it
    const std::string as_level = std::string(key) + ".probe";
    auto [level_key, level_next] = JsonFlatPath::split_path(as_level);
    return level_key == key && level_next == "probe";
}

// why dfs? because need compute parent isn't extract base on bottom-up, stack is not suitable
uint32_t JsonPathDeriver::_dfs_finalize(JsonFlatPath* node, const std::string& absolute_path,
                                        std::vector<std::pair<JsonFlatPath*, std::string>>* hit_leaf) {
    // A key repeated within one row has more than one value there, and a sub-column holds one value per row, so
    // neither the key nor anything below it can be flattened: keep the subtree in the remain, which stores the
    // document as it is. The leaf check below has always refused such a key; an object was still flattened, and
    // the copies of a repeated object then shared one set of sub-columns.
    if (!absolute_path.empty() && node->multi_times > 0) {
        dfs_mark_remain(node);
        return 0;
    }
    // Type conflict: node has both object and primitive values, flatten as TYPE_JSON
    if (!absolute_path.empty() && !node->children.empty()) {
        if (node->base_type_count > 0) {
            for (auto& [key, child] : node->children) {
                child->remain = true;
            }
            hit_leaf->emplace_back(node, absolute_path);
            node->type = LogicalType::TYPE_JSON;
            node->remain = false;
            return 1;
        }
    }

    uint32_t flat_count = 0;
    for (auto& [key, child] : node->children) {
        if (!key.empty() && key.find('.') == std::string::npos && key_survives_path_round_trip(key)) {
            // ignore empty key/quote key, it's can't handle in SQL
            // why not support `.` in key?
            // FE will add `"`. e.g: `a.b` -> `"a.b"`, in binary `\"a.b\"`
            // but BE is hard to handle `"`, because vpackjson don't add escape for `"` and `\`
            // input string `a\"b` -> in binary `a\\\"b` -> vpack json binary `a\"b`
            // it's take us can't identify `"` and `\` corrently
            // the quote half of that is key_survives_path_round_trip(): a key that split_path() hands
            // back as another key can't be addressed by the path string built from it here
            std::string abs_path = fmt::format("{}.{}", absolute_path, key);
            flat_count += _dfs_finalize(child.get(), abs_path, hit_leaf);
        } else {
            child->remain = true;
        }
    }
    if (flat_count == 0 && !absolute_path.empty()) {
        // leaf node or all children is remain
        // check sparsity, same key may appear many times in json, so we need avoid duplicate compute hits

        bool is_base_type = node->base_type_count + node->flat_base_type_hits >=
                            node->hits - (node->hits * config::json_flat_complex_type_factor);
        bool type_check = config::enable_json_flat_complex_type || is_base_type;
        if (type_check && node->multi_times <= 0 && node->hits >= _total_rows * _min_json_sparsity_factory) {
            hit_leaf->emplace_back(node, absolute_path);
            node->type = flat_json::JSON_BITS_TO_LOGICAL_TYPE.at(node->json_type);
            node->remain = false;
            return 1;
        } else {
            node->remain = true;
            return 0;
        }
    } else {
        // For intermediate nodes: mark as remain if not all children are flattened,
        // or if the node itself was ever empty in any row (to preserve structures like {"100": {}})
        if (flat_count != node->children.size()) {
            node->remain = true;
        } else if (!absolute_path.empty() && node->remain) {
            // Node was marked as remain because it was empty in some row(s)
            // Keep it as remain even if all children are flattened
        }
        return 1;
    }
}
void dfs_add_remain_keys(JsonFlatPath* node, std::unordered_set<std::string_view>* remain_keys) {
    auto iter = node->children.begin();
    while (iter != node->children.end()) {
        auto child = iter->second.get();
        dfs_add_remain_keys(child, remain_keys);
        if (child->remain) {
            node->remain |= true;
            remain_keys->insert(iter->first);
        }
        iter++;
    }
}

void JsonPathDeriver::_finalize() {
    dfs_keep_numbers_exact(_path_root.get());
    // try downgrade json-uint to bigint
    dfs_downgrade_uint(_path_root.get());

    std::vector<std::pair<JsonFlatPath*, std::string>> hit_leaf;
    _dfs_finalize(_path_root.get(), "", &hit_leaf);

    // sort by name, just for stable order
    std::sort(hit_leaf.begin(), hit_leaf.end(),
              [&](const auto& a, const auto& b) { return a.first->hits > b.first->hits; });
    size_t limit = _max_column > 0 ? _max_column : std::numeric_limits<size_t>::max();
    for (size_t i = limit; i < hit_leaf.size(); i++) {
        if (!hit_leaf[i].first->remain && hit_leaf[i].first->hits >= _total_rows) {
            limit++;
            continue;
        }
        hit_leaf[i].first->remain = true;
    }
    if (hit_leaf.size() > limit) {
        _has_remain |= true;
        hit_leaf.resize(limit);
    }
    std::sort(hit_leaf.begin(), hit_leaf.end(), [](const auto& a, const auto& b) { return a.second < b.second; });
    for (auto& [node, path] : hit_leaf) {
        node->index = _paths.size();
        _paths.emplace_back(path.substr(1));
        _types.emplace_back(node->type);
    }

    dfs_add_remain_keys(_path_root.get(), &_remain_keys);
    _has_remain |= _path_root->remain;
    if (_has_remain && _generate_filter) {
        if (_remain_keys.size() > FILTER_MAX_ELEMNT_NUMS) {
            _generate_filter = false;
            _remain_keys.clear();
            return;
        }
        double fpp = estimate_filter_fpp(_remain_keys.size());
        if (fpp < 0) {
            _remain_keys.clear();
            return;
        }
        std::unique_ptr<BloomFilter> bf;
        Status st = BloomFilter::create(BLOCK_BLOOM_FILTER, &bf);
        DCHECK(st.ok());
        st = bf->init(_remain_keys.size(), fpp, HASH_MURMUR3_X64_64);
        DCHECK(st.ok());
        for (const auto& key : _remain_keys) {
            bf->add_bytes(key.data(), key.size());
        }
        _remain_filter = std::move(bf);
        _remain_keys.clear();
    }
}

JsonFlattener::JsonFlattener(JsonPathDeriver& deriver) {
    DCHECK(deriver.flat_path_root() != nullptr);
    _dst_paths = deriver.flat_paths();
    _has_remain = deriver.has_remain_json();
    auto types = deriver.flat_types();

    _dst_root = std::make_shared<JsonFlatPath>();
    for (size_t i = 0; i < _dst_paths.size(); i++) {
        auto* leaf = JsonFlatPath::normalize_from_path(_dst_paths[i], _dst_root.get());
        leaf->type = types[i];
        leaf->index = i;

        _flat_columns.emplace_back(ColumnHelper::create_column(TypeDescriptor(types[i]), true));
    }

    if (_has_remain) {
        _flat_columns.emplace_back(ColumnHelper::create_column(TypeDescriptor(LogicalType::TYPE_JSON), false));
        _remain = down_cast<JsonColumn*>(_flat_columns.back().get());
    }
}

JsonFlattener::JsonFlattener(const std::vector<std::string>& paths, const std::vector<LogicalType>& types,
                             bool has_remain)
        : _has_remain(has_remain), _dst_paths(std::move(paths)) {
    _dst_root = std::make_shared<JsonFlatPath>();

    for (size_t i = 0; i < _dst_paths.size(); i++) {
        auto* leaf = JsonFlatPath::normalize_from_path(_dst_paths[i], _dst_root.get());
        leaf->type = types[i];
        leaf->index = i;

        _flat_columns.emplace_back(ColumnHelper::create_column(TypeDescriptor(types[i]), true));
    }

    if (_has_remain) {
        _flat_columns.emplace_back(ColumnHelper::create_column(TypeDescriptor(LogicalType::TYPE_JSON), false));
        _remain = down_cast<JsonColumn*>(_flat_columns.back().get());
    }
}
void JsonFlattener::flatten(const Column* json_column) {
    for (auto& col : _flat_columns) {
        DCHECK_EQ(col->size(), 0);
        col->reserve(json_column->size());
    }
    // input
    const JsonColumn* json_data = nullptr;
    if (json_column->is_nullable()) {
        // append null column
        auto* nullable_column = down_cast<const NullableColumn*>(json_column);
        json_data = down_cast<const JsonColumn*>(nullable_column->data_column().get());
    } else {
        json_data = down_cast<const JsonColumn*>(json_column);
    }

    // output
    if (_has_remain) {
        _flatten<true>(json_column, json_data);
        for (size_t i = 0; i < _flat_columns.size() - 1; i++) {
            down_cast<NullableColumn*>(_flat_columns[i].get())->update_has_null();
        }
    } else {
        _flatten<false>(json_column, json_data);
        for (size_t i = 0; i < _flat_columns.size(); i++) {
            down_cast<NullableColumn*>(_flat_columns[i].get())->update_has_null();
        }
    }

    for (auto& col : _flat_columns) {
        DCHECK_EQ(col->size(), json_column->size());
    }

    // IMPORTANT: Check column integrity to prevent NullableColumn inconsistency
    for (auto& col : _flat_columns) {
        col->check_or_die();
    }
}

template <bool REMAIN>
bool JsonFlattener::_flatten_json(const vpack::Slice& value, const JsonFlatPath* root, vpack::Builder* builder,
                                  uint32_t* hit_count) {
    vpack::ObjectIterator it(value, true);
    for (; it.valid(); it.next()) {
        auto current = (*it);
        // sub-object
        auto v = current.value;
        auto k = current.key.stringView();

        auto child = root->children.find(k);
        if constexpr (REMAIN) {
            if (child == root->children.end()) {
                builder->addUnchecked(k.data(), k.size(), v);
                continue;
            }
        } else {
            if (*hit_count == _dst_paths.size()) {
                return false;
            }
            if (child == root->children.end()) {
                continue;
            }
        }
        // A key may repeat in stored JSON. Flattening it twice would add two values to one row of a column.
        if (UNLIKELY(child->second->last_row == _row_stamp)) {
            _duplicate = true;
            return false;
        }
        child->second->last_row = _row_stamp;

        if (child->second->children.empty()) {
            // leaf node
            auto index = child->second->index;
            DCHECK(_flat_columns.size() > index);
            DCHECK(_flat_columns[index]->is_nullable());
            auto* c = down_cast<NullableColumn*>(_flat_columns[index].get());
            DCHECK(flat_json::JSON_EXTRACT_FUNC.contains(child->second->type))
                    << "unsupported json type: " << child->second->type;
            auto func = flat_json::JSON_EXTRACT_FUNC.at(child->second->type);
            func(&v, c);
            *hit_count += 1;
            // not leaf node, should goto deep
        } else if (v.isObject()) {
            if constexpr (REMAIN) {
                builder->addUnchecked(k.data(), k.size(), vpack::Value(vpack::ValueType::Object));
                _flatten_json<REMAIN>(v, child->second.get(), builder, hit_count);
                if (_duplicate) {
                    return false;
                }
                builder->close();
            } else {
                if (!_flatten_json<REMAIN>(v, child->second.get(), builder, hit_count)) {
                    return false;
                }
            }
        } else {
            if constexpr (REMAIN) {
                builder->addUnchecked(k.data(), k.size(), v);
            }
        }
    }
    return true;
}

template <bool HAS_REMAIN>
void JsonFlattener::_flatten(const Column* json_column, const JsonColumn* json_data) {
    DCHECK(!_dst_paths.empty());
    // output
    DCHECK_LE(_dst_paths.size(), std::numeric_limits<int>::max());
    for (size_t row = 0; row < json_column->size(); row++) {
        if (json_column->is_null(row)) {
            for (size_t k = 0; k < _flat_columns.size(); k++) { // all is null
                _flat_columns[k]->append_default(1);
            }
            continue;
        }

        auto* obj = json_data->get_object(row);
        auto vslice = obj->to_vslice();
        // Without a remain output (e.g. field extraction), JSON null only contributes null leaves.
        // Keep that existing fast path; HAS_REMAIN is a compile-time constant.
        if (vslice.isNone() || (!HAS_REMAIN && vslice.isNull())) {
            for (size_t k = 0; k < _flat_columns.size(); k++) { // all is null
                _flat_columns[k]->append_default(1);
            }
            continue;
        }

        // JSON null is a real value, unlike SQL NULL or the None placeholder above. Keep it in
        // remain just like other non-object roots, otherwise merging the empty leaves yields {}.
        if (vslice.isEmptyObject() || !vslice.isObject()) {
            for (size_t k = 0; k < _dst_paths.size(); k++) { // remain push object
                _flat_columns[k]->append_default(1);
            }
            if constexpr (HAS_REMAIN) {
                _remain->append(obj);
            }
            continue;
        }
        // to count how many columns hit in json, for append default value
        uint32_t hit_count = 0;
        _row_stamp++;
        _duplicate = false;
        if constexpr (HAS_REMAIN) {
            vpack::Builder builder;
            builder.add(vpack::Value(vpack::ValueType::Object));
            _flatten_json<HAS_REMAIN>(vslice, _dst_root.get(), &builder, &hit_count);
            if (LIKELY(!_duplicate)) {
                builder.close();
                _remain->append(JsonValue(builder.slice()));
            }
        } else {
            _flatten_json<HAS_REMAIN>(vslice, _dst_root.get(), nullptr, &hit_count);
        }

        if (UNLIKELY(_duplicate)) {
            // Drop what the row added so far and fill it again by looking each path up the way a read of the
            // whole JSON does. The remain keeps the whole row, so rebuilding the JSON gives back every key, except
            // that a copy of a repeated object lacking a key the looked-up copy has gains that key's value.
            for (size_t k = 0; k < _dst_paths.size(); k++) {
                if (_flat_columns[k]->size() > row) {
                    _flat_columns[k]->resize(row);
                }
            }
            _flatten_duplicate_row(vslice, _dst_root.get());
            if constexpr (HAS_REMAIN) {
                _remain->append(obj);
            }
        } else if (UNLIKELY(hit_count < _dst_paths.size())) {
            for (auto& col : _flat_columns) {
                if (col->size() != row + 1) {
                    DCHECK_EQ(col->size(), row);
                    col->append_default(1);
                }
            }
        }

        for (auto& col : _flat_columns) {
            DCHECK_EQ(col->size(), row + 1);
        }
        if constexpr (HAS_REMAIN) {
            DCHECK_EQ(row + 1, _remain->size());
        }
    }
}

void JsonFlattener::_flatten_duplicate_row(const vpack::Slice& value, const JsonFlatPath* root) {
    for (auto& [name, child] : root->children) {
        auto v = value.isObject() ? value.get(vpack::StringRef(name.data(), name.size())) : vpack::Slice::noneSlice();
        if (child->children.empty()) {
            auto* c = down_cast<NullableColumn*>(_flat_columns[child->index].get());
            if (v.isNone()) {
                c->append_nulls(1);
            } else {
                flat_json::JSON_EXTRACT_FUNC.at(child->type)(&v, c);
            }
        } else {
            _flatten_duplicate_row(v, child.get());
        }
    }
}

MutableColumns JsonFlattener::mutable_result() {
    MutableColumns res;
    for (size_t i = 0; i < _flat_columns.size(); i++) {
        auto cloned = _flat_columns[i]->clone_empty();
        res.emplace_back(std::move(_flat_columns[i]));
        _flat_columns[i] = std::move(cloned);
    }
    if (_has_remain) {
        _remain = down_cast<JsonColumn*>(_flat_columns.back().get());
    }
    return res;
}

namespace {
// The keys that occur more than once in the object `obj`; stored JSON keeps repeated keys. Most objects have none,
// and a sorted object keeps its index in key order, where a repeated key is adjacent: that case costs one pass over
// the index and allocates nothing.
phmap::flat_hash_set<std::string_view> repeated_keys(const vpack::Slice& obj) {
    phmap::flat_hash_set<std::string_view> repeated;
    if (obj.isSorted()) {
        const vpack::ValueLength n = obj.length();
        for (vpack::ValueLength i = 1; i < n; i++) {
            auto key = obj.keyAt(i).stringView();
            if (key == obj.keyAt(i - 1).stringView()) {
                repeated.insert(key);
            }
        }
        return repeated;
    }
    phmap::flat_hash_set<std::string_view> seen;
    for (vpack::ObjectIterator it(obj, true); it.valid(); it.next()) {
        auto key = it.key().stringView();
        if (!seen.insert(key).second) {
            repeated.insert(key);
        }
    }
    return repeated;
}

// JSON_MERGE_FUNC is keyed by the storage types a flat subcolumn can actually hold, while the leaf
// type reaching the merger comes from the query's ColumnAccessPath and so is whatever the FE asked
// to read the subfield as. The two key sets have drifted before -- JSON_EXTRACT_FUNC accepts
// TYPE_CHAR and TYPE_BOOLEAN, JSON_MERGE_FUNC accepts neither -- and a DCHECK is a no-op in
// release, so `.at()` used to throw std::out_of_range out of a void function and take the whole BE
// process down with std::terminate. Degrade the one value to JSON null instead: a wrong-typed leaf
// must not be an availability event, and merging it through the wrong reader would be worse than
// losing it (merge_json down_casts its column, so a mismatched type there is undefined behaviour).
void merge_leaf_or_null(vpack::Builder* builder, const std::string_view& name, LogicalType type, const Column* src,
                        size_t idx) {
    auto it = flat_json::JSON_MERGE_FUNC.find(type);
    if (it != flat_json::JSON_MERGE_FUNC.end()) {
        it->second(builder, name, src, idx);
        return;
    }
    LOG_EVERY_N(WARNING, 100) << "no flat json merge function for leaf type " << type_to_string(type)
                              << " (path: " << name << "), the value is returned as JSON null";
    builder->addUnchecked(name.data(), name.size(), vpack::Value(vpack::ValueType::Null));
}

} // namespace

JsonMerger::JsonMerger(const std::vector<std::string>& paths, const std::vector<LogicalType>& types, bool has_remain)
        : _src_paths(std::move(paths)), _has_remain(has_remain) {
    _src_root = std::make_shared<JsonFlatPath>();

    for (size_t i = 0; i < _src_paths.size(); i++) {
        auto* leaf = JsonFlatPath::normalize_from_path(_src_paths[i], _src_root.get());
        leaf->type = types[i];
        leaf->index = i;
    }
}

void JsonMerger::set_exclude_paths(const std::vector<std::string>& exclude_paths) {
    this->_exclude_paths = exclude_paths;
    for (auto& path : _exclude_paths) {
        auto* leaf = JsonFlatPath::normalize_from_path(path, _src_root.get());
        leaf->op = JsonFlatPath::OP_EXCLUDE;
        const JsonFlatPath* node = _src_root.get();
        for (std::string_view rest = path; !rest.empty();) {
            auto [key, next] = JsonFlatPath::split_path(rest);
            node = node->children.at(key).get();
            if (!next.empty()) {
                _above_excluded.insert(node);
            }
            rest = next;
        }
    }
}

// add all level paths, e.g: a.b.c, level path: a.b, leaf path: c
void JsonMerger::_add_level_paths_impl(const std::string_view& path, JsonFlatPath* root) {
    if (path.empty()) {
        return;
    }

    auto [key, next] = JsonFlatPath::split_path(path);
    if (next.empty()) {
        // don't add leaf node
        return;
    }

    auto [iter, inserted] = root->children.try_emplace(key);
    if (inserted) {
        iter->second = std::make_unique<JsonFlatPath>();
        iter->second->op = JsonFlatPath::OP_NEW_LEVEL;
    }
    _add_level_paths_impl(next, iter->second.get());
}

void JsonMerger::add_level_paths(const std::vector<std::string>& level_paths) {
    this->_level_paths = level_paths;
    for (auto& path : _level_paths) {
        _add_level_paths_impl(path, _src_root.get());
    }
}

void JsonMerger::set_root_path(const std::string& base_path) {
    _merge_root = JsonFlatPath::normalize_from_path(base_path, _src_root.get());
    _root_path.clear();
    for (std::string_view rest = base_path; !rest.empty();) {
        auto [key, next] = JsonFlatPath::split_path(rest);
        _root_path.emplace_back(key);
        rest = next;
    }
    JsonFlatPath::set_root(base_path, _src_root.get());
}

ColumnPtr JsonMerger::merge(const Columns& columns) {
    DCHECK_GE(columns.size(), 1);
    DCHECK(_src_columns.empty());

    auto result = NullableColumn::create(JsonColumn::create(), NullColumn::create());
    auto* nullable_result = down_cast<NullableColumn*>(result.get());
    auto* json_result = down_cast<JsonColumn*>(nullable_result->data_column_raw_ptr());
    auto* null_result = down_cast<NullColumn*>(nullable_result->null_column_raw_ptr());
    size_t rows = columns[0]->size();
    result->reserve(rows);

    for (auto& col : columns) {
        _src_columns.emplace_back(col.get());
    }

    _merge_impl(rows, *json_result, *null_result);

    _src_columns.clear();
    if (_output_nullable) {
        nullable_result->update_has_null();
        // IMPORTANT: Check column integrity to prevent NullableColumn inconsistency
        result->check_or_die();
        return result;
    } else {
        auto data_column = nullable_result->data_column();
        // IMPORTANT: Check column integrity to prevent NullableColumn inconsistency
        data_column->check_or_die();
        return data_column;
    }
}

void JsonMerger::_merge_impl(size_t rows, JsonColumn& json_result, NullColumn& null_result) {
    const auto* root = _merge_root == nullptr ? _src_root.get() : _merge_root;
    if (_has_remain) {
        auto remain = down_cast<const JsonColumn*>(_src_columns.back());
        for (size_t i = 0; i < rows; i++) {
            auto obj = remain->get_object(i);
            auto vs = obj->to_vslice();
            // Start at the requested value: it can be an array/scalar, and {} is distinct from a missing path.
            for (const auto& key : _root_path) {
                if (!vs.isObject()) {
                    vs = vpack::Slice::noneSlice();
                    break;
                }
                vs = vs.get(vpack::StringRef(key.data(), key.size()));
            }
            if (obj->is_invalid() || (!_root_path.empty() && vs.isNone())) {
                vpack::Builder builder;
                builder.add(vpack::Value(vpack::ValueType::Object));
                _merge_json(root, &builder, i);
                builder.close();
                auto slice = builder.slice();
                json_result.append(JsonValue(slice));
                null_result.append(slice.isEmptyObject());
            } else if (!vs.isObject()) {
                if (_root_path.empty()) {
                    for (int k = 0; k < _src_paths.size(); k++) {
                        DCHECK(_src_columns[k]->is_null(i));
                    }
                }
                json_result.append(JsonValue(vs));
                null_result.append(0);
            } else {
                vpack::Builder builder;
                builder.add(vpack::Value(vpack::ValueType::Object));
                _merge_json_with_remain<true>(root, &vs, &builder, i);
                builder.close();
                auto slice = builder.slice();
                json_result.append(JsonValue(slice));
                null_result.append(slice.isEmptyObject() && _root_path.empty());
            }
        }
    } else {
        for (size_t i = 0; i < rows; i++) {
            vpack::Builder builder;
            builder.add(vpack::Value(vpack::ValueType::Object));
            _merge_json(root, &builder, i);
            builder.close();
            auto json = builder.slice();
            json_result.append(JsonValue(json));
            null_result.append(json.isEmptyObject());
        }
    }
}

template <bool IN_TREE>
void JsonMerger::_merge_json_with_remain(const JsonFlatPath* root, const vpack::Slice* remain, vpack::Builder* builder,
                                         size_t index, bool keep_excluded) {
    // The keys this object repeats, collected once, on its first key at or above an excluded path.
    std::optional<phmap::flat_hash_set<std::string_view>> repeated;
    auto is_repeated = [&](std::string_view key) {
        if (!repeated.has_value()) {
            repeated = repeated_keys(*remain);
        }
        return repeated->contains(key);
    };
    vpack::ObjectIterator it(*remain, true);
    for (; it.valid(); it.next()) {
        auto k = it.key().stringView();
        auto v = it.value();

        auto iter = root->children.find(k);
        if (iter == root->children.end()) {
            if constexpr (IN_TREE) {
                // only remain contains
                builder->addUnchecked(k.data(), k.size(), v);
            }
            continue;
        }
        auto* child = iter->second.get();
        if (child->op == JsonFlatPath::OP_EXCLUDE) {
            // An excluded path moves to a sub-column, which holds a single value (JsonFlattener takes the one a
            // read of the whole JSON finds). Keep every copy of a repeated key here instead, and the path in every
            // copy of a repeated object above it, so rebuilding the JSON, which prefers the remain, still gives
            // back each of them.
            if (keep_excluded || is_repeated(k)) {
                builder->addUnchecked(k.data(), k.size(), v);
            }
            continue;
        }
        if (v.isObject()) {
            const bool keep = keep_excluded || (_above_excluded.contains(child) && is_repeated(k));
            if (child->op == JsonFlatPath::OP_IGNORE) {
                _merge_json_with_remain<false>(child, &v, builder, index, keep);
            } else if (child->op == JsonFlatPath::OP_ROOT) {
                _merge_json_with_remain<true>(child, &v, builder, index, keep);
            } else {
                DCHECK(child->op == JsonFlatPath::OP_INCLUDE || child->op == JsonFlatPath::OP_NEW_LEVEL);
                bool has_value = false;
                _check_has_non_null_values(child, index, &has_value);
                // When IN_TREE=false, skip empty remain objects that have no flat column values
                if constexpr (!IN_TREE) {
                    if (v.isEmptyObject() && !has_value) {
                        continue;
                    }
                }
                vpack::Builder temp_builder;
                temp_builder.add(vpack::Value(vpack::ValueType::Object));
                // Use IN_TREE=false for empty remain to build from flat columns only,
                // IN_TREE=true otherwise to merge remain and flat columns
                if (v.isEmptyObject()) {
                    _merge_json_with_remain<false>(child, &v, &temp_builder, index, keep);
                } else {
                    _merge_json_with_remain<true>(child, &v, &temp_builder, index, keep);
                }
                temp_builder.close();
                auto temp_slice = temp_builder.slice();
                // When IN_TREE=true, preserve remain keys even if empty to maintain original structure
                if constexpr (IN_TREE) {
                    builder->addUnchecked(k.data(), k.size(), temp_slice);
                } else if (!temp_slice.isEmptyObject()) {
                    builder->addUnchecked(k.data(), k.size(), temp_slice);
                }
            }
            continue;
        }
        // leaf node
        DCHECK(child->op == JsonFlatPath::OP_INCLUDE || child->op == JsonFlatPath::OP_ROOT ||
               child->op == JsonFlatPath::OP_NEW_LEVEL);
        builder->addUnchecked(k.data(), k.size(), v);
    }
    for (auto& [child_name, child] : root->children) {
        if (child->op == JsonFlatPath::OP_EXCLUDE) {
            continue;
        }

        // Skip keys already processed from remain in the first loop when IN_TREE=true
        bool key_processed_from_remain = remain->hasKey(vpack::StringRef(child_name.data(), child_name.size()));
        if (key_processed_from_remain) {
            continue;
        }

        // e.g. flat path: b.b2.b3}
        // json: {"b": {}}
        // we can't output: {"b": {}} to {"b": {"b2": {}}}
        // must direct relation when has REMAIN
        if (child->children.empty() && child->op != JsonFlatPath::OP_NEW_LEVEL) {
            DCHECK(child->op == JsonFlatPath::OP_INCLUDE);
            auto col = _src_columns[child->index];
            if (!col->is_null(index)) {
                merge_leaf_or_null(builder, child_name, child->type, col, index);
            }
            continue;
        }

        // For intermediate nodes not in remain, only create if we have flat values for descendants
        bool has_value = false;
        _check_has_non_null_values(child.get(), index, &has_value);
        if (has_value) {
            builder->addUnchecked(child_name.data(), child_name.size(), vpack::Value(vpack::ValueType::Object));
            _merge_json(child.get(), builder, index);
            builder->close();
        }
    }
}

void JsonMerger::_merge_json(const JsonFlatPath* root, vpack::Builder* builder, size_t index) {
    for (auto& [child_name, child] : root->children) {
        if (child->op == JsonFlatPath::OP_EXCLUDE) {
            continue;
        }

        if (child->children.empty() && child->op != JsonFlatPath::OP_NEW_LEVEL) {
            DCHECK(child->op == JsonFlatPath::OP_INCLUDE || child->op == JsonFlatPath::OP_ROOT);
            auto col = _src_columns[child->index];
            if (!col->is_null(index)) {
                merge_leaf_or_null(builder, child_name, child->type, col, index);
            }
            continue;
        }

        if (child->op == JsonFlatPath::OP_IGNORE) {
            // don't add level
            _merge_json(child.get(), builder, index);
        } else if (child->op == JsonFlatPath::OP_ROOT) {
            _merge_json(child.get(), builder, index);
        } else {
            // Check if any leaf descendant has value in this row
            // If yes, create the object structure; if no, skip to avoid creating empty objects
            bool has_value = false;
            _check_has_non_null_values(child.get(), index, &has_value);

            if (has_value) {
                builder->addUnchecked(child_name.data(), child_name.size(), vpack::Value(vpack::ValueType::Object));
                _merge_json(child.get(), builder, index);
                builder->close();
            }
        }
    }
}

void JsonMerger::_check_has_non_null_values(const JsonFlatPath* root, size_t index, bool* has_non_null_values) {
    for (auto& [child_name, child] : root->children) {
        if (child->op == JsonFlatPath::OP_EXCLUDE) {
            continue;
        }

        if (child->children.empty() && child->op != JsonFlatPath::OP_NEW_LEVEL) {
            // Leaf node - check if the value is not null
            auto col = _src_columns[child->index];
            if (!col->is_null(index)) {
                *has_non_null_values = true;
                return;
            }
        } else {
            // Non-leaf node - recursively check children
            _check_has_non_null_values(child.get(), index, has_non_null_values);
            if (*has_non_null_values) {
                return;
            }
        }
    }
}

HyperJsonTransformer::HyperJsonTransformer(const std::vector<std::string>& paths, const std::vector<LogicalType>& types,
                                           bool has_remain)
        : _dst_remain(has_remain), _dst_paths(std::move(paths)), _dst_types(types) {
    for (size_t i = 0; i < _dst_paths.size(); i++) {
        _dst_columns.emplace_back(ColumnHelper::create_column(TypeDescriptor(types[i]), true));
    }

    if (_dst_remain) {
        _dst_columns.emplace_back(JsonColumn::create());
    }
}

void HyperJsonTransformer::init_read_task(const std::vector<std::string>& paths, const std::vector<LogicalType>& types,
                                          bool has_remain) {
    _src_paths = paths;
    _src_types = types;

    _merge_tasks.clear();
    _flat_tasks.clear();
    _pool.clear();

    std::vector<int> equals;
    std::vector<int> merges;
    std::unordered_set<int> check_dst;
    DCHECK(!_dst_remain);
    // equals & merge
    for (size_t i = 0; i < _dst_paths.size(); i++) {
        equals.clear();
        merges.clear();
        for (size_t j = 0; j < _src_paths.size(); j++) {
            if (_dst_paths[i] == _src_paths[j]) {
                equals.emplace_back(j); // equals
#ifdef NDEBUG
                break; // must only one
#endif
            } else if (_dst_paths[i].empty() || _src_paths[j].starts_with(_dst_paths[i] + ".")) {
                // the root ("$") contains every flat path
                merges.emplace_back(j);
            }
        }

        DCHECK(equals.empty() || merges.empty());
        if (!equals.empty()) {
            DCHECK_EQ(equals.size(), 1);
            check_dst.emplace(i);
            auto& mk = _merge_tasks.emplace_back();
            mk.is_merge = false;
            mk.src_index.emplace_back(equals[0]);
            mk.dst_index = i;
            if (_dst_types[i] != _src_types[equals[0]]) {
                _init_conversion(&mk, i, _src_types[equals[0]], false);
            }
        } else if (!merges.empty() || (_dst_paths[i].empty() && has_remain)) {
            // the root is rebuilt from every flat path and the remain, even when only the remain was read
            if (_dst_types[i] != TYPE_JSON && !is_string_type(_dst_types[i])) {
                // The paths below hold objects, which read as NULL in this type. The path can hold a value of
                // another kind in other rows, which the remain keeps (a compaction can flatten the paths below
                // a key that another input kept in its remain): extract it from the remain below.
                if (!has_remain || _dst_paths[i].empty()) {
                    check_dst.emplace(i);
                }
                continue;
            }
            check_dst.emplace(i);
            auto& mk = _merge_tasks.emplace_back();
            mk.is_merge = true;
            mk.src_index = merges;
            mk.dst_index = i;
            if (_dst_types[i] != TYPE_JSON) {
                // must be to string, merge result must be string
                mk.need_cast = true;
                SlotDescriptor source_slot(i, "mock_solt", TypeDescriptor(TYPE_JSON));
                ColumnRef* col_ref = _pool.add(new ColumnRef(&source_slot));
                mk.cast_expr = VectorizedCastExprFactory::from_type(TypeDescriptor(TYPE_JSON),
                                                                    TypeDescriptor(_dst_types[i]), col_ref, &_pool);
            }
        }
    }

    std::vector<int> flats;
    for (size_t j = 0; j < _src_paths.size(); j++) {
        flats.clear();
        for (size_t i = 0; i < _dst_paths.size(); i++) {
#ifdef NDEBUG
            if (!check_dst.contains(i) && _dst_paths[i].starts_with(_src_paths[j] + ".")) {
#else
            if (_dst_paths[i].starts_with(_src_paths[j] + ".")) {
#endif
                flats.emplace_back(i);
                DCHECK(!check_dst.contains(i));
                check_dst.emplace(i);
            }
        }
        if (!flats.empty()) {
            auto& fk = _flat_tasks.emplace_back();
            fk.src_index = j;
            fk.dst_index = flats;
        }
    }

    if (has_remain && _dst_paths.size() != check_dst.size()) {
        // must from remain
        flats.clear();
        for (size_t i = 0; i < _dst_paths.size(); i++) {
            if (!check_dst.contains(i)) {
                flats.emplace_back(i);
                DCHECK(!check_dst.contains(i));
                check_dst.emplace(i);
            }
        }

        auto& fk = _flat_tasks.emplace_back();
        fk.src_index = _src_paths.size();
        fk.dst_index = flats;
    }

    for (auto& fk : _flat_tasks) {
        std::vector<std::string> p;
        std::vector<LogicalType> t;
        if (fk.src_index == _src_paths.size()) {
            DCHECK(has_remain);
            for (auto& index : fk.dst_index) {
                p.emplace_back(_dst_paths[index]);
                t.emplace_back(_dst_types[index]);
            }
        } else {
            for (auto& index : fk.dst_index) {
                // compute flatten path
                auto dp = _dst_paths[index].substr(_src_paths[fk.src_index].size() + 1);
                p.emplace_back(dp);
                t.emplace_back(_dst_types[index]);
            }
        }
        fk.flattener = std::make_unique<JsonFlattener>(p, t, false);
    }

    for (auto& mk : _merge_tasks) {
        if (mk.is_merge) {
            std::vector<std::string> p;
            std::vector<LogicalType> t;
            for (auto& index : mk.src_index) {
                p.emplace_back(_src_paths[index]);
                t.emplace_back(_src_types[index]);
            }
            if (has_remain) {
                mk.src_index.emplace_back(paths.size());
            }
            mk.merger = std::make_unique<JsonMerger>(p, t, has_remain);
            if (!_dst_paths[mk.dst_index].empty()) {
                mk.merger->set_root_path(_dst_paths[mk.dst_index]);
            }
            mk.merger->set_output_nullable(true);
        }
    }
}

void HyperJsonTransformer::init_compaction_task(const std::vector<std::string>& paths,
                                                const std::vector<LogicalType>& types, bool has_remain) {
    _src_paths = paths;
    _src_types = types;

    _merge_tasks.clear();
    _flat_tasks.clear();
    _pool.clear();

    std::unordered_set<std::string> _src_set(_src_paths.begin(), _src_paths.end());

    // output remain, must put merge task at first
    if (_dst_remain) {
        _merge_tasks.emplace_back();
        _merge_tasks.back().dst_index = _dst_paths.size();
        _merge_tasks.back().is_merge = true;
    }

    for (size_t j = 0; j < _src_paths.size(); j++) {
        size_t i = 0;
        for (; i < _dst_paths.size(); i++) {
            DCHECK(!_src_paths[j].starts_with(_dst_paths[i] + "."));
            DCHECK(!_dst_paths[i].starts_with(_src_paths[j] + "."));
            if (_dst_paths[i] == _src_paths[j]) {
                auto& mk = _merge_tasks.emplace_back();
                mk.is_merge = false;
                mk.is_merge = false;
                mk.src_index.emplace_back(j);
                mk.dst_index = i;
                if (_dst_types[i] != _src_types[j]) {
                    _init_conversion(&mk, i, _src_types[j], true);
                }
                break;
            }
        }

        if (i >= _dst_paths.size() && _dst_remain) {
            _merge_tasks[0].src_index.emplace_back(j);
        }
    }

    std::vector<std::string> all_flat_paths; // for remove from remain
    if (has_remain) {
        for (size_t i = 0; i < _dst_paths.size(); i++) {
            if (_src_set.find(_dst_paths[i]) == _src_set.end()) {
                // merge to remain
                if (_flat_tasks.empty()) {
                    _flat_tasks.emplace_back();
                    _flat_tasks.back().src_index = _src_paths.size();
                }
                _flat_tasks.back().dst_index.emplace_back(i);
            }
        }

        for (size_t i = 0; i < _flat_tasks.size(); i++) {
            auto& fk = _flat_tasks[i];
            std::vector<std::string> p;
            std::vector<LogicalType> t;
            for (auto& index : fk.dst_index) {
                all_flat_paths.emplace_back(_dst_paths[index]);
                p.emplace_back(_dst_paths[index]);
                t.emplace_back(_dst_types[index]);
            }
            fk.flattener = std::make_unique<JsonFlattener>(p, t, false);
        }
    }

    if (_dst_remain) {
        auto& mk = _merge_tasks[0];
        DCHECK(mk.is_merge);
        std::vector<std::string> p;
        std::vector<LogicalType> t;

        for (auto& index : mk.src_index) {
            p.emplace_back(_src_paths[index]);
            t.emplace_back(_src_types[index]);
        }
        mk.merger = std::make_unique<JsonMerger>(p, t, has_remain);
        mk.merger->add_level_paths(_dst_paths);
        mk.merger->set_exclude_paths(all_flat_paths);
        if (has_remain) {
            _merge_tasks[0].src_index.emplace_back(_src_paths.size());
        }
    }

    for (size_t i = 1; i < _merge_tasks.size(); i++) {
        DCHECK(!_merge_tasks[i].is_merge);
    }
}

Status HyperJsonTransformer::trans(const Columns& columns) {
    DCHECK(_dst_remain ? _dst_columns.size() == _dst_paths.size() + 1 : _dst_columns.size() == _dst_paths.size());
    for (auto& col : _dst_columns) {
        DCHECK_EQ(col->size(), 0);
    }
    {
        SCOPED_RAW_TIMER(&_cast_ms);
        for (auto& task : _merge_tasks) {
            if (!task.is_merge) {
                RETURN_IF_ERROR(_equals(task, columns));
            }
        }
    }
    {
        SCOPED_RAW_TIMER(&_merge_ms);
        for (auto& task : _merge_tasks) {
            if (task.is_merge) {
                RETURN_IF_ERROR(_merge(task, columns));
            }
        }
    }
    {
        SCOPED_RAW_TIMER(&_flat_ms);
        for (auto& task : _flat_tasks) {
            _flat(task, columns);
        }
    }

    size_t rows = columns[0]->size();
    for (size_t i = 0; i < _dst_columns.size(); i++) {
        if (_dst_columns[i]->size() == 0) {
            _dst_columns[i]->append_default(rows);
        } else {
            DCHECK_EQ(rows, _dst_columns[i]->size());
        }
    }

    // IMPORTANT: Check column integrity to prevent NullableColumn inconsistency
    for (auto& col : _dst_columns) {
        col->check_or_die();
    }

    return Status::OK();
}

void HyperJsonTransformer::_init_conversion(MergeTask* task, int dst_index, LogicalType src_type, bool compaction) {
    task->need_cast = true;
    if (compaction && src_type == TYPE_JSON && flat_json::JSON_EXTRACT_FUNC.contains(_dst_types[dst_index])) {
        // A compaction types a JSON sub-column by the value stats of its values (JsonValueStatsPB); extract each
        // value as loading it would have, which the stats guarantee to be exact, rather than casting it.
        task->from_json = true;
        return;
    }
    if (_dst_types[dst_index] == TYPE_JSON && flat_json::JSON_MERGE_FUNC.contains(src_type)) {
        // A cast to JSON parses a VARCHAR that looks like JSON text ("[1,2]" becomes an array) and renders
        // LARGEINT differently; rebuild each value the way JsonMerger does instead.
        task->to_json = true;
        task->src_type = src_type;
        return;
    }
    SlotDescriptor source_slot(dst_index, "mock_solt", TypeDescriptor(src_type));
    ColumnRef* col_ref = _pool.add(new ColumnRef(&source_slot));
    task->cast_expr = VectorizedCastExprFactory::from_type(TypeDescriptor(src_type),
                                                           TypeDescriptor(_dst_types[dst_index]), col_ref, &_pool);
}

Status HyperJsonTransformer::_equals(const MergeTask& task, const Columns& columns) {
    DCHECK(task.src_index.size() == 1);
    if (task.to_json) {
        return _to_json(task, columns[task.src_index[0]]);
    }
    if (task.from_json) {
        return _from_json(task, columns[task.src_index[0]]);
    }
    if (task.need_cast) {
        auto& col = columns[task.src_index[0]];
        return _cast(task, col);
    }
    _dst_columns[task.dst_index] = columns[task.src_index[0]]->as_mutable_ptr();
    return Status::OK();
}

Status HyperJsonTransformer::_cast(const MergeTask& task, const ColumnPtr& col) {
    DCHECK(task.need_cast);
    Chunk chunk;
    chunk.append_column(col, task.dst_index);
    ASSIGN_OR_RETURN(auto res_col, task.cast_expr->evaluate_checked(nullptr, &chunk));
    auto res = res_col->as_mutable_ptr();
    res->set_delete_state(col->delete_state());

    if (res->only_null()) {
        auto check = _dst_columns[task.dst_index]->append_nulls(col->size());
        DCHECK(check);
    } else if (res->is_constant()) {
        auto data = down_cast<ConstColumn*>(res.get())->data_column();
        _dst_columns[task.dst_index]->append_value_multiple_times(*data, 0, col->size());
    } else if (_dst_columns[task.dst_index]->is_nullable() && !res->is_nullable()) {
        auto nl = NullColumn::create(col->size(), 0);
        _dst_columns[task.dst_index] = NullableColumn::create(std::move(res), std::move(nl));
    } else {
        DCHECK_EQ(_dst_columns[task.dst_index]->is_nullable(), res->is_nullable());
        _dst_columns[task.dst_index].swap(res);
    }
    return Status::OK();
}

Status HyperJsonTransformer::_to_json(const MergeTask& task, const ColumnPtr& col) {
    DCHECK(task.to_json);
    const auto merge_func = flat_json::JSON_MERGE_FUNC.at(task.src_type);
    // The merge functions take a nullable source and add a keyed value to an open object.
    ColumnPtr src = NullableColumn::wrap_if_necessary(col);
    auto json = JsonColumn::create();
    auto nulls = NullColumn::create();
    json->reserve(src->size());
    nulls->reserve(src->size());
    constexpr const char* kKey = "v";
    vpack::Builder builder;
    for (size_t row = 0; row < src->size(); row++) {
        if (src->is_null(row)) {
            json->append_default();
            nulls->append(1);
            continue;
        }
        builder.clear();
        builder.openObject();
        merge_func(&builder, kKey, src.get(), row);
        builder.close();
        json->append(JsonValue(builder.slice().get(kKey)));
        nulls->append(0);
    }
    auto res = NullableColumn::create(std::move(json), std::move(nulls));
    res->set_delete_state(col->delete_state());
    _dst_columns[task.dst_index] = std::move(res);
    return Status::OK();
}

Status HyperJsonTransformer::_from_json(const MergeTask& task, const ColumnPtr& col) {
    DCHECK(task.from_json);
    const auto extract = flat_json::JSON_EXTRACT_FUNC.at(_dst_types[task.dst_index]);
    auto res = ColumnHelper::create_column(TypeDescriptor(_dst_types[task.dst_index]), true);
    auto* dst = down_cast<NullableColumn*>(res.get());
    dst->reserve(col->size());
    if (!col->only_null()) {
        const auto* json = down_cast<const JsonColumn*>(ColumnHelper::get_data_column(col.get()));
        for (size_t row = 0; row < col->size(); row++) {
            if (col->is_null(row)) {
                dst->append_nulls(1);
                continue;
            }
            auto v = json->get_object(col->is_constant() ? 0 : row)->to_vslice();
            extract(&v, dst);
        }
    } else {
        dst->append_nulls(col->size());
    }
    dst->update_has_null();
    res->set_delete_state(col->delete_state());
    _dst_columns[task.dst_index] = std::move(res);
    return Status::OK();
}

Status HyperJsonTransformer::_merge(const MergeTask& task, const Columns& columns) {
    if (task.dst_index == _dst_paths.size()) {
        DCHECK(_dst_remain);
        // output to remain
        if (task.src_index.size() == 1 && task.src_index[0] == _src_paths.size() && !task.merger->has_exclude_paths()) {
            // only use remain
            _dst_columns[task.dst_index] = columns[task.src_index[0]]->as_mutable_ptr();
            return Status::OK();
        }
    }

    if (task.src_index.empty()) {
        // input has no remain and hit columns, but need output remain...
        DCHECK(_dst_remain);
        _dst_columns[task.dst_index]->append_default(columns[0]->size());
        return Status::OK();
    }

    Columns cols;
    for (auto& index : task.src_index) {
        cols.emplace_back(columns[index]);
    }
    auto result = task.merger->merge(cols);
    if (task.need_cast) {
        return _cast(task, result);
    } else {
        _dst_columns[task.dst_index] = result->as_mutable_ptr();
    }
    return Status::OK();
}

void HyperJsonTransformer::_flat(const FlatTask& task, const Columns& columns) {
    if (task.dst_index.empty()) {
        return;
    }

    if (task.src_index != _src_types.size() && _src_types[task.src_index] != LogicalType::TYPE_JSON) {
        // not json column, don't need to flatten
        for (size_t i = 0; i < task.dst_index.size(); i++) {
            auto check = _dst_columns[task.dst_index[i]]->append_nulls(columns[0]->size());
            DCHECK(check);
        }
        return;
    }

    task.flattener->flatten(columns[task.src_index].get());
    auto result = task.flattener->mutable_result();

    for (size_t i = 0; i < task.dst_index.size(); i++) {
        _dst_columns[task.dst_index[i]] = std::move(result[i]);
    }
}

MutableColumns HyperJsonTransformer::mutable_result() {
    MutableColumns res;
    for (size_t i = 0; i < _dst_columns.size(); i++) {
        auto cloned = _dst_columns[i]->clone_empty();
        res.emplace_back(std::move(_dst_columns[i]));
        _dst_columns[i] = std::move(cloned);
    }
    return res;
}

std::vector<std::string> HyperJsonTransformer::cast_paths() const {
    std::vector<std::string> res;
    for (auto& task : _merge_tasks) {
        if (task.is_merge) {
            continue;
        }
        for (auto& index : task.src_index) {
            if (index == _src_paths.size()) {
                res.emplace_back("remain");
            } else {
                res.emplace_back(_src_paths[index]);
            }
        }
    }
    return res;
}

std::vector<std::string> HyperJsonTransformer::merge_paths() const {
    std::vector<std::string> res;
    for (auto& task : _merge_tasks) {
        if (!task.is_merge) {
            continue;
        }
        for (auto& index : task.src_index) {
            if (index == _src_paths.size()) {
                res.emplace_back("remain");
            } else {
                res.emplace_back(_src_paths[index]);
            }
        }
    }
    return res;
}

std::vector<std::string> HyperJsonTransformer::flat_paths() const {
    std::vector<std::string> res;
    for (auto& task : _flat_tasks) {
        if (task.src_index == _src_paths.size()) {
            res.emplace_back("remain");
        } else {
            res.emplace_back(_src_paths[task.src_index]);
        }
    }
    return res;
}

} // namespace starrocks
