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

#include "storage/lake/replication_schema_utils.h"

#include <fmt/format.h>
#include <google/protobuf/util/message_differencer.h>

#include <algorithm>
#include <array>
#include <climits>
#include <map>
#include <set>
#include <string_view>
#include <unordered_set>
#include <vector>

namespace starrocks::lake {
namespace {
using google::protobuf::util::MessageDifferencer;
using Columns = std::map<int32_t, const ColumnPB*>;

Status unsupported(std::string_view reason) {
    return Status::NotSupported(fmt::format("LAKE_REPLICATION_UNSUPPORTED_LIGHT_SCHEMA_CHANGE: {}", reason));
}

bool has_unknown_fields(const google::protobuf::Message& message) {
    const auto* reflection = message.GetReflection();
    if (reflection->GetUnknownFields(message).field_count() != 0) return true;
    std::vector<const google::protobuf::FieldDescriptor*> fields;
    reflection->ListFields(message, &fields);
    for (const auto* field : fields) {
        if (field->cpp_type() != google::protobuf::FieldDescriptor::CPPTYPE_MESSAGE) continue;
        if (field->is_repeated()) {
            for (int i = 0; i < reflection->FieldSize(message, field); ++i) {
                if (has_unknown_fields(reflection->GetRepeatedMessage(message, field, i))) return true;
            }
        } else if (has_unknown_fields(reflection->GetMessage(message, field))) {
            return true;
        }
    }
    return false;
}

Status collect_columns(const TabletSchemaPB& schema, Columns* columns) {
    if (!schema.has_id() || !schema.IsInitialized() || schema.column_size() == 0) {
        return Status::Corruption("Invalid light schema change tablet schema");
    }
    if (has_unknown_fields(schema)) return unsupported("unknown schema fields");
    if (!schema.dropped_table_indices().empty()) return unsupported("dropped index definitions");
    std::unordered_set<std::string> names;
    for (const auto& column : schema.column()) {
        if (column.unique_id() < 0 || column.unique_id() == INT_MAX || column.name().empty() || column.type().empty() ||
            !columns->emplace(column.unique_id(), &column).second || !names.insert(column.name()).second) {
            return Status::Corruption(fmt::format("Invalid/duplicate column identity: schema_id={} column_uid={}",
                                                  schema.id(), column.unique_id()));
        }
    }
    return Status::OK();
}

// Diagnostics deliberately do not participate in equivalence. In particular, absent scalar
// fields and explicit protobuf defaults must retain MessageDifferencer::Equivalent semantics.
class ColumnDifferenceSummary {
public:
    std::string summarize(const ColumnPB& column, const ColumnPB& peer) {
        compare(column, peer, "", 0);
        if (_truncated) _text += _text.empty() ? "truncated=true" : ";truncated=true";
        // This is called only after equivalence failed. Never dump the protobuf for unclassified fields.
        if (_text.empty()) return "unclassified_difference=true";
        return _text;
    }

private:
    void add(const std::string& path, const std::string& value) {
        if (_fields >= 16 || _text.size() + path.size() + value.size() + 2 > 1100 - sizeof(";truncated=true")) {
            _truncated = true;
            return;
        }
        if (!_text.empty()) _text += ";";
        _text += path + "=" + value;
        ++_fields;
    }

    // Only exact known structural tokens are printable. No arbitrary string, even in a
    // nominally structural field, is trusted. Preserve case rather than normalize values.
    static std::string string_value(const std::string& value, bool present, bool structural) {
        static constexpr std::array<std::string_view, 51> tokens = {"AGG_STATE",    "ARRAY",
                                                                    "BIGINT",       "BITMAP_UNION",
                                                                    "BOOL",         "BOOLEAN",
                                                                    "CHAR",         "DATE",
                                                                    "DATETIME",     "DATE_V2",
                                                                    "DECIMAL",      "DECIMAL128",
                                                                    "DECIMAL256",   "DECIMAL32",
                                                                    "DECIMAL64",    "DECIMALV2",
                                                                    "DECIMAL_V2",   "DOUBLE",
                                                                    "FLOAT",        "HLL",
                                                                    "HLL_UNION",    "INT",
                                                                    "INT256",       "JSON",
                                                                    "LARGEINT",     "MAP",
                                                                    "MAX",          "MIN",
                                                                    "NONE",         "OBJECT",
                                                                    "PERCENTILE",   "PERCENTILE_UNION",
                                                                    "REPLACE",      "REPLACE_IF_NOT_NULL",
                                                                    "SMALLINT",     "STRUCT",
                                                                    "SUM",          "TIMESTAMP",
                                                                    "TINYINT",      "UNKNOWN",
                                                                    "VARBINARY",    "VARCHAR",
                                                                    "bitmap_union", "hll_union",
                                                                    "max",          "min",
                                                                    "none",         "percentile_union",
                                                                    "replace",      "replace_if_not_null",
                                                                    "sum"};
        static_assert(std::is_sorted(tokens.begin(), tokens.end()));
        if (!present) return "absent";
        if (structural && value.size() <= 32 && std::binary_search(tokens.begin(), tokens.end(), value)) {
            return "present:" + value;
        }
        return fmt::format("present:redacted(bytes={})", value.size());
    }

    template <typename T>
    static std::string scalar_value(T value, bool present) {
        return fmt::format("{}:{}", present ? "present" : "absent", value);
    }

    void compare(const ColumnPB& a, const ColumnPB& b, const std::string& path, int depth) {
        if (_visited >= 128) {
            _truncated = true;
            return;
        }
        ++_visited;
        // The top-level UID is intentionally ignored by the existing acceptance guard.
        if (depth != 0 && a.unique_id() != b.unique_id()) {
            add(path + "unique_id", fmt::format("{}->{}", a.unique_id(), b.unique_id()));
        }
#define STRING_DIFFERENCE(field, structural)                                                          \
    if (a.field() != b.field()) {                                                                     \
        add(path + #field, "changed(" + string_value(a.field(), a.has_##field(), structural) + "->" + \
                                   string_value(b.field(), b.has_##field(), structural) + ")");       \
    }
        STRING_DIFFERENCE(name, false)
        STRING_DIFFERENCE(type, true)
        STRING_DIFFERENCE(aggregation, true)
        STRING_DIFFERENCE(default_value, false)
        STRING_DIFFERENCE(referenced_column, false)
#undef STRING_DIFFERENCE
#define SCALAR_DIFFERENCE(field)                                                                         \
    if (a.field() != b.field()) {                                                                        \
        add(path + #field,                                                                               \
            scalar_value(a.field(), a.has_##field()) + "->" + scalar_value(b.field(), b.has_##field())); \
    }
        SCALAR_DIFFERENCE(is_key)
        SCALAR_DIFFERENCE(is_nullable)
        SCALAR_DIFFERENCE(precision)
        SCALAR_DIFFERENCE(frac)
        SCALAR_DIFFERENCE(length)
        SCALAR_DIFFERENCE(index_length)
        SCALAR_DIFFERENCE(is_bf_column)
        SCALAR_DIFFERENCE(referenced_column_id)
        SCALAR_DIFFERENCE(has_bitmap_index)
        SCALAR_DIFFERENCE(visible)
        SCALAR_DIFFERENCE(is_auto_increment)
        SCALAR_DIFFERENCE(use_zstd_compression)
        SCALAR_DIFFERENCE(zstd_compression_page_size)
#undef SCALAR_DIFFERENCE
        if ((a.has_agg_state_desc() || b.has_agg_state_desc()) &&
            !MessageDifferencer::Equivalent(a.agg_state_desc(), b.agg_state_desc())) {
            add(path + "agg_state_desc",
                fmt::format("changed({}->{};redacted)", a.has_agg_state_desc() ? "present" : "absent",
                            b.has_agg_state_desc() ? "present" : "absent"));
        }
        if ((a.has_geo() || b.has_geo()) && !MessageDifferencer::Equivalent(a.geo(), b.geo())) {
            add(path + "geo", fmt::format("changed({}->{};redacted)", a.has_geo() ? "present" : "absent",
                                          b.has_geo() ? "present" : "absent"));
        }
        if (a.children_columns_size() != b.children_columns_size()) {
            add(path + "children_columns.size",
                fmt::format("{}->{}", a.children_columns_size(), b.children_columns_size()));
        }
        const int children = std::min(a.children_columns_size(), b.children_columns_size());
        if (children == 0) return;
        if (depth >= 4 || _fields >= 16) {
            _truncated = true;
            return;
        }
        if (children > 8) _truncated = true;
        for (int i = 0; i < std::min(children, 8); ++i) {
            compare(a.children_columns(i), b.children_columns(i), path + fmt::format("children_columns[{}].", i),
                    depth + 1);
            if (_fields >= 16 || _visited >= 128) {
                _truncated = true;
                break;
            }
        }
    }

    std::string _text;
    int _fields = 0;
    int _visited = 0;
    bool _truncated = false;
};

bool equivalent_column(const ColumnPB& a, const ColumnPB& b) {
    auto lhs = a;
    auto rhs = b;
    lhs.clear_unique_id();
    rhs.clear_unique_id();
    // Child UIDs deliberately remain significant: nested UID conversion is not supported.
    return MessageDifferencer::Equivalent(lhs, rhs);
}

bool ordinary_value_column_attrs(const ColumnPB& column) {
    return !column.is_key() && !column.is_auto_increment() && !column.has_referenced_column_id() &&
           !column.has_referenced_column() && !column.has_agg_state_desc();
}

bool ordinary_value_column(const ColumnPB& column) {
    static constexpr std::array<std::string_view, 22> scalar_types = {
            "BIGINT",     "BOOL",      "BOOLEAN",   "CHAR",      "DATE",       "DATETIME", "DATE_V2", "DECIMAL",
            "DECIMAL128", "DECIMAL32", "DECIMAL64", "DECIMALV2", "DECIMAL_V2", "DOUBLE",   "FLOAT",   "INT",
            "LARGEINT",   "SMALLINT",  "TIMESTAMP", "TINYINT",   "VARBINARY",  "VARCHAR"};
    static_assert(std::is_sorted(scalar_types.begin(), scalar_types.end()));
    return ordinary_value_column_attrs(column) && column.children_columns().empty() &&
           std::binary_search(scalar_types.begin(), scalar_types.end(), column.type());
}

bool json_or_array_value_column(const ColumnPB& column) {
    if (!ordinary_value_column_attrs(column)) return false;
    if (column.type() == "JSON") return column.children_columns().empty();
    if (column.type() == "ARRAY") return column.children_columns_size() == 1;
    return false;
}

bool can_drop_value_column(const ColumnPB& column) {
    return ordinary_value_column(column) || json_or_array_value_column(column);
}

Status validate_added_value_column(int64_t schema_id, int32_t column_uid, const ColumnPB& column,
                                   std::string_view definition_origin) {
    if (ordinary_value_column(column)) {
        if (column.is_nullable() || column.has_default_value()) return Status::OK();
        return unsupported(
                fmt::format("added scalar column requires nullable or default value: schema_id={} "
                            "column_uid={} definition={}",
                            schema_id, column_uid, definition_origin));
    }
    // Drops remove the entire footer entry. Additions must also support reads from older segments,
    // including offsets-only scans. Do not synthesize missing arrays with complex elements.
    if (!json_or_array_value_column(column)) {
        return unsupported(
                fmt::format("unsupported added column type/attributes: schema_id={} column_uid={} "
                            "definition={}",
                            schema_id, column_uid, definition_origin));
    }
    if (column.type() == "ARRAY" && !ordinary_value_column(column.children_columns(0))) {
        return unsupported(
                fmt::format("unsupported added ARRAY element type: schema_id={} column_uid={} "
                            "definition={}",
                            schema_id, column_uid, definition_origin));
    }
    if (!column.is_nullable()) {
        return unsupported(
                fmt::format("added JSON/ARRAY column must be nullable: schema_id={} column_uid={} "
                            "definition={}",
                            schema_id, column_uid, definition_origin));
    }
    if (column.has_default_value() && column.default_value() != "NULL") {
        return unsupported(
                fmt::format("added JSON/ARRAY column has non-NULL default: schema_id={} column_uid={} "
                            "definition={}",
                            schema_id, column_uid, definition_origin));
    }
    return Status::OK();
}

Status sort_columns(const TabletSchemaPB& schema, const Columns& columns, std::vector<int32_t>* uids) {
    std::vector<int32_t> by_position;
    for (auto index : schema.sort_key_idxes()) {
        if (index >= schema.column_size()) return Status::Corruption("Invalid sort key index");
        by_position.push_back(schema.column(index).unique_id());
    }
    for (auto uid : schema.sort_key_unique_ids()) {
        if (columns.count(uid) == 0) return Status::Corruption("Invalid sort key UID");
        uids->push_back(uid);
    }
    if (!uids->empty() && !by_position.empty() && *uids != by_position) {
        return Status::Corruption("Inconsistent sort key indexes and UIDs");
    }
    if (uids->empty()) *uids = std::move(by_position);
    if (uids->empty()) {
        for (const auto& column : schema.column()) {
            if (column.is_key()) uids->push_back(column.unique_id());
        }
    }
    return Status::OK();
}

// Embedded indexes are addressed by their column. External index files require a separate conversion.
Status comparable_indexes(const TabletSchemaPB& schema, const Columns& columns,
                          const std::set<std::string>& common_names, std::map<std::string, std::string>* indexes) {
    for (const auto& index : schema.table_indices()) {
        if (index.index_type() != BITMAP && index.index_type() != NGRAMBF) {
            return unsupported("external or unknown tablet index");
        }
        auto canonical = index;
        canonical.clear_index_id();
        canonical.clear_col_unique_id();
        std::string key = index.index_name();
        bool common = true;
        if (index.col_unique_id().empty()) return Status::Corruption("Index without columns");
        for (auto uid : index.col_unique_id()) {
            auto it = columns.find(uid);
            if (it == columns.end()) return Status::Corruption("Index references missing column");
            const auto& name = it->second->name();
            common &= common_names.count(name) > 0;
            key += fmt::format("/{}:{}", name.size(), name);
        }
        if (common && !indexes->emplace(key, canonical.SerializeAsString()).second) {
            return Status::Corruption("Duplicate tablet index definition");
        }
    }
    return Status::OK();
}

Status compatible_schema_properties(const TabletSchemaPB& a, const Columns& ac, const TabletSchemaPB& b,
                                    const Columns& bc) {
    auto properties = [](TabletSchemaPB schema) {
        schema.clear_id();
        schema.clear_deprecated_id();
        schema.clear_schema_version();
        schema.clear_next_column_unique_id();
        schema.clear_column();
        schema.clear_sort_key_idxes();
        schema.clear_sort_key_unique_ids();
        schema.clear_table_indices();
        // Physical write options are not a different read schema.
        schema.clear_compression_type();
        schema.clear_compression_level();
        schema.clear_num_rows_per_row_block();
        schema.clear_deprecated_is_in_memory();
        return schema;
    };
    if (!MessageDifferencer::Equivalent(properties(a), properties(b))) {
        return unsupported("table/key/short-key properties changed");
    }
    std::vector<int32_t> au, bu;
    RETURN_IF_ERROR(sort_columns(a, ac, &au));
    RETURN_IF_ERROR(sort_columns(b, bc, &bu));
    std::vector<std::string> an, bn, ak, bk;
    for (auto uid : au) an.push_back(ac.at(uid)->name());
    for (auto uid : bu) bn.push_back(bc.at(uid)->name());
    for (const auto& c : a.column())
        if (c.is_key()) ak.push_back(c.name());
    for (const auto& c : b.column())
        if (c.is_key()) bk.push_back(c.name());
    if (an != bn || ak != bk) return unsupported("key or sort column order changed");
    std::set<std::string> common_names;
    std::unordered_set<std::string_view> other_names;
    for (const auto& [_, column] : bc) other_names.insert(column->name());
    for (const auto& [_, column] : ac) {
        if (other_names.count(column->name())) common_names.insert(column->name());
    }
    std::map<std::string, std::string> ai, bi;
    RETURN_IF_ERROR(comparable_indexes(a, ac, common_names, &ai));
    RETURN_IF_ERROR(comparable_indexes(b, bc, common_names, &bi));
    if (ai != bi) return unsupported("embedded index definition changed");
    return Status::OK();
}
} // namespace

Status build_light_schema_change_uid_map(const TabletMetadataPB& source, const TabletMetadataPB& target,
                                         std::unordered_map<uint32_t, uint32_t>* uid_map,
                                         std::unordered_set<uint32_t>* dropped_column_uids) {
    uid_map->clear();
    dropped_column_uids->clear();
    // Shared/range files may already have been converted by a sibling tablet using a
    // different UID map. UUID-based reuse cannot prove that their footers match ours.
    if (source.has_range() || target.has_range()) return unsupported("range tablets");
    if (!source.idg_meta().idgs().empty()) return unsupported("external index delta group files");
    Columns current, destination;
    RETURN_IF_ERROR(collect_columns(source.schema(), &current));
    RETURN_IF_ERROR(collect_columns(target.schema(), &destination));
    RETURN_IF_ERROR(compatible_schema_properties(source.schema(), current, target.schema(), destination));
    if (current.size() != destination.size()) return unsupported("source/target current column count differs");
    std::unordered_map<std::string, const ColumnPB*> target_by_name;
    for (const auto& [uid, column] : destination) {
        target_by_name.emplace(column->name(), column);
    }
    for (const auto& [uid, column] : current) {
        auto it = target_by_name.find(column->name());
        if (it == target_by_name.end() || !equivalent_column(*column, *it->second)) {
            return unsupported(fmt::format("source/target column mismatch: column_uid={}", uid));
        }
        uid_map->emplace(uid, it->second->unique_id());
    }

    std::map<int64_t, const TabletSchemaPB*> referenced;
    std::unordered_set<uint32_t> rowset_ids;
    for (const auto& rowset : source.rowsets()) {
        if (!rowset.has_id() || !rowset_ids.insert(rowset.id()).second) {
            return Status::Corruption("Missing/duplicate live rowset ID");
        }
        if (rowset.has_range()) return unsupported("range rowsets");
        for (const auto& segment : rowset.segment_metas()) {
            if (segment.has_bundle_file_offset()) return unsupported("bundled segment files");
            if (segment.shared()) return unsupported("shared segment files");
            if (!segment.vector_index_ids().empty()) return unsupported("external segment index files");
        }
        auto it = source.rowset_to_schema().find(rowset.id());
        const auto schema_id = it == source.rowset_to_schema().end() ? source.schema().id() : it->second;
        const auto history = source.historical_schemas().find(schema_id);
        if (schema_id == source.schema().id()) {
            if (history != source.historical_schemas().end() &&
                !MessageDifferencer::Equivalent(history->second, source.schema())) {
                return Status::Corruption("Current schema conflicts with historical schema entry");
            }
            continue;
        }
        if (history == source.historical_schemas().end() || history->second.id() != schema_id) {
            return Status::Corruption(fmt::format("Missing/mismatched historical schema: rowset_id={} schema_id={}",
                                                  rowset.id(), schema_id));
        }
        referenced.emplace(schema_id, &history->second);
    }

    Columns all_columns = current;
    // Only retired UIDs need extra provenance. Current definitions always come from source.schema().
    std::map<int32_t, int64_t> retired_origins;
    std::set<std::string> stable_names;
    for (const auto& [_, c] : current) stable_names.insert(c->name());
    for (const auto& [schema_id, schema] : referenced) {
        Columns historical;
        RETURN_IF_ERROR(collect_columns(*schema, &historical));
        RETURN_IF_ERROR(compatible_schema_properties(*schema, historical, source.schema(), current));
        std::vector<int32_t> sort_uids;
        RETURN_IF_ERROR(sort_columns(*schema, historical, &sort_uids));
        std::unordered_set<int32_t> sort_set(sort_uids.begin(), sort_uids.end());
        for (const auto& [uid, column] : historical) {
            auto old = all_columns.find(uid);
            if (old != all_columns.end() && !equivalent_column(*column, *old->second)) {
                const bool is_current = current.contains(uid);
                const auto peer_id = is_current ? source.schema().id() : retired_origins.at(uid);
                return unsupported(
                        fmt::format("column identity/definition changed: schema_id={} column_uid={} peer_schema_id={} "
                                    "peer_origin={} source_current_schema_id={} differences(column->peer)=[{}]",
                                    schema_id, uid, peer_id, is_current ? "current" : "historical",
                                    source.schema().id(), ColumnDifferenceSummary().summarize(*column, *old->second)));
            }
            if (old == all_columns.end()) retired_origins.emplace(uid, schema_id);
            all_columns.emplace(uid, column);
            if (current.count(uid) == 0 && (!can_drop_value_column(*column) || sort_set.count(uid))) {
                return unsupported(fmt::format("unsupported/key/sort/generated column dropped: column_uid={}", uid));
            }
        }
        for (const auto& [uid, column] : current) {
            if (historical.count(uid)) continue;
            stable_names.erase(column->name());
            RETURN_IF_ERROR(validate_added_value_column(schema_id, uid, *column, "source"));
            // Protobuf Equivalent treats an absent default and an explicit empty bytes default ("")
            // as equal, but normalized historical segments are read under the target schema where a
            // present empty JSON default is parsed as "" rather than SQL NULL.
            RETURN_IF_ERROR(validate_added_value_column(schema_id, uid, *target_by_name.at(column->name()), "target"));
        }
    }
    // Predicates are name-addressed. Never reinterpret a predicate on a dropped/re-added column.
    for (const auto& rowset : source.rowsets()) {
        if (!rowset.has_delete_predicate()) continue;
        const auto& predicate = rowset.delete_predicate();
        if (!predicate.IsInitialized() || has_unknown_fields(predicate) || !predicate.sub_predicates().empty()) {
            return unsupported("unrecognized delete predicate");
        }
        auto stable = [&](const auto& predicates) {
            for (const auto& p : predicates)
                if (!stable_names.count(p.column_name())) return false;
            return true;
        };
        if (!stable(predicate.binary_predicates()) || !stable(predicate.in_predicates()) ||
            !stable(predicate.is_null_predicates()))
            return unsupported("delete predicate references changed column");
    }
    // These columns were explicitly validated as dropped ordinary value columns.
    // Remove their footer metadata, not just their schema history: keeping an
    // invented retired UID would make a subsequent light-schema replication unable
    // to prove the identity of that physical column after normalization.
    for (const auto& [uid, _] : all_columns) {
        if (!uid_map->contains(uid)) dropped_column_uids->insert(uid);
    }
    return Status::OK();
}

void normalize_replication_rowset_schemas(TabletMetadataPB* metadata) {
    metadata->clear_rowset_to_schema();
    metadata->clear_historical_schemas();
    if (metadata->rowsets().empty()) return;
    const auto schema_id = metadata->schema().id();
    (*metadata->mutable_historical_schemas())[schema_id].CopyFrom(metadata->schema());
    for (const auto& rowset : metadata->rowsets()) (*metadata->mutable_rowset_to_schema())[rowset.id()] = schema_id;
}

Status validate_normalized_replication_schema(const TxnLogPB::OpReplication& op, const TabletMetadataPB& target) {
    if (!op.normalize_rowset_schema()) return Status::OK();
    if (!op.has_tablet_metadata() || op.txn_meta().incremental_snapshot() || !op.tablet_metadata().has_schema()) {
        return Status::Corruption("Invalid normalized lake replication log");
    }
    const auto& copied = op.tablet_metadata();
    if (!MessageDifferencer::Equals(copied.schema(), target.schema())) {
        return unsupported("target schema changed before publish; do not publish this snapshot");
    }
    if (copied.rowset_to_schema_size() != copied.rowsets_size() ||
        copied.historical_schemas_size() != (copied.rowsets().empty() ? 0 : 1)) {
        return Status::Corruption("Invalid normalized lake replication schema tracking");
    }
    for (const auto& rowset : copied.rowsets()) {
        auto mapping = copied.rowset_to_schema().find(rowset.id());
        auto schema = copied.historical_schemas().find(copied.schema().id());
        if (mapping == copied.rowset_to_schema().end() || mapping->second != copied.schema().id() ||
            schema == copied.historical_schemas().end() ||
            !MessageDifferencer::Equals(schema->second, copied.schema())) {
            return Status::Corruption("Dangling/conflicting normalized lake replication schema");
        }
    }
    return Status::OK();
}
} // namespace starrocks::lake
