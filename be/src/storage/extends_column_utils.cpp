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

#include "storage/extends_column_utils.h"

<<<<<<< HEAD
#include <algorithm>

#include "exprs/jsonpath.h"
#include "util/json.h"
#include "util/string_parser.hpp"
=======
#include <limits>

#include "column/column_builder.h"
#include "column/datum_convert.h"
#include "column/json_converter.h"
#include "exprs/jsonpath.h"
#include "storage/types.h"
#include "types/date_value.h"
#include "types/datum.h"
#include "types/json_value.h"
#include "types/timestamp_value.h"
>>>>>>> cd75b7d ([BugFix] Keep a string default of 'NULL' a string when BE fills defaults (#88752))

namespace starrocks {

namespace {

template <LogicalType LT>
bool casts_to_null(const vpack::Slice& value) {
    ColumnBuilder<LT> result(1);
    if (!cast_vpjson_to<LT, false>(value, result).ok()) {
        return true;
    }
    return result.build(false)->is_null(0);
}

// The date a JSON number reads as through a DATE or DATETIME extended column. Only a flat JSON sub-column can serve
// such a column (the JSON extract path does not support the type). Follow a numeric one (BIGINT, LARGEINT or DOUBLE):
// its cast to the date type (cast_to_date_fn, cast_to_timestamp_fn) reads the value, truncated to an integer, as a
// date literal, so 20240102 is 2024-01-02. False where that cast gives NULL, as the value is no valid literal, and for
// anything but a number: flat JSON keeps a boolean, like a field of mixed types, in a JSON sub-column, which has no
// cast to a date. `text`, if given, gets the date written out.
bool json_value_as_date_literal(const vpack::Slice& value, LogicalType type, std::string* text) {
    int64_t literal;
    if (value.isBool()) {
        literal = value.getBool() ? 1 : 0; // neither is a valid literal
    } else if (value.isInt() || value.isSmallInt()) {
        literal = value.getIntUnchecked();
    } else if (value.isUInt()) {
        uint64_t v = value.getUIntUnchecked();
        if (v > static_cast<uint64_t>(std::numeric_limits<int64_t>::max())) {
            return false;
        }
        literal = static_cast<int64_t>(v);
    } else if (value.isDouble()) {
        double v = value.getDouble();
        // Truncate as the cast does, within the range where that is defined; no valid literal lies outside it.
        // v != v is a NaN, which compares false against every bound.
        constexpr double lower_bound = static_cast<double>(std::numeric_limits<int64_t>::min());
        if (v != v || v < lower_bound || v >= -lower_bound) {
            return false;
        }
        literal = static_cast<int64_t>(v);
    } else {
        return false;
    }
    if (type == TYPE_DATE) {
        DateValue date;
        if (!date.from_date_literal_with_check(literal)) {
            return false;
        }
        if (text != nullptr) {
            *text = date.to_string();
        }
        return true;
    }
    TimestampValue timestamp;
    if (literal <= 0 || !timestamp.from_timestamp_literal_with_check(static_cast<uint64_t>(literal))) {
        return false;
    }
    if (text != nullptr) {
        *text = timestamp.to_string();
    }
    return true;
}

} // namespace

bool json_value_casts_to_null(const vpack::Slice& value, LogicalType type) {
    switch (type) {
    case TYPE_BOOLEAN:
        return casts_to_null<TYPE_BOOLEAN>(value);
    case TYPE_TINYINT:
        return casts_to_null<TYPE_TINYINT>(value);
    case TYPE_SMALLINT:
        return casts_to_null<TYPE_SMALLINT>(value);
    case TYPE_INT:
        return casts_to_null<TYPE_INT>(value);
    case TYPE_BIGINT:
        return casts_to_null<TYPE_BIGINT>(value);
    case TYPE_LARGEINT:
        return casts_to_null<TYPE_LARGEINT>(value);
    case TYPE_FLOAT:
        return casts_to_null<TYPE_FLOAT>(value);
    case TYPE_DOUBLE:
        return casts_to_null<TYPE_DOUBLE>(value);
    case TYPE_DATE:
    case TYPE_DATETIME: {
        // cast_vpjson_to() gives NULL for every DATE or DATETIME, but no scan reads such a subfield through it: only
        // a flat JSON sub-column serves one. Follow that sub-column's cast instead. A string is a VARCHAR
        // sub-column, which the date parser reads; unlike TypeInfo::from_string(), it reports text it cannot parse
        // instead of falling back to 1400-01-01. A number reads as a date literal, and anything else as NULL.
        if (!value.isString()) {
            return !json_value_as_date_literal(value, type, nullptr);
        }
        vpack::ValueLength len;
        const char* str = value.getStringUnchecked(len);
        if (type == TYPE_DATE) {
            DateValue date;
            return !date.from_string(str, len);
        }
        TimestampValue timestamp;
        return !timestamp.from_string(str, len);
    }
    default:
        return false;
    }
}

// Inherit default value from JSON parent column for extended subcolumn.
// This method extracts the default value of a JSON subfield based on the access path
// and sets it to the column if extraction succeeds.

void inherit_default_value_from_json(TabletColumn* column, const TabletColumn& root_column,
                                     const ColumnAccessPath* path) {
    if (!root_column.has_default_value() || root_column.type() != TYPE_JSON) {
        return;
    }

    const std::string& json_default = root_column.default_value();
    auto json_value_or = JsonValue::parse_json_or_string(Slice(json_default));
    if (!json_value_or.ok()) {
        LOG(WARNING) << "Failed to parse JSON default value: " << json_value_or.status();
        return;
    }

    // Extract the sub path from linear path, e.g. "profile.level" -> "$.level"
    const std::string& linear = path->linear_path();
    const std::string& parent = path->path();
    std::string json_path_str;
    if (linear.size() > parent.size() && linear.compare(0, parent.size(), parent) == 0) {
        // linear = "profile.level", parent = "profile" -> sub = ".level" -> "$level"
        json_path_str = "$" + linear.substr(parent.size());
    } else {
        json_path_str = "$";
    }

    auto json_path_or = JsonPath::parse(Slice(json_path_str));
    if (!json_path_or.ok()) {
        LOG(WARNING) << "Failed to parse JSON path: " << json_path_str;
        return;
    }

    vpack::Builder builder;
    vpack::Slice extracted = JsonPath::extract(&json_value_or.value(), json_path_or.value(), &builder);
    if (extracted.isNone() || extracted.isNull()) {
        return;
    }

    const LogicalType value_type = column->type();
    std::string default_value_str;

    if (value_type == TYPE_VARCHAR || value_type == TYPE_CHAR) {
        if (extracted.isString()) {
            default_value_str = extracted.copyString();
        } else {
            vpack::Options options = vpack::Options::Defaults;
            options.singleLinePrettyPrint = true;
            default_value_str = extracted.toJson(&options);
        }
        column->set_default_value(default_value_str);
        return;
    }

    if (value_type == TYPE_BOOLEAN) {
        if (extracted.isString()) {
            vpack::ValueLength len;
            const char* str = extracted.getStringUnchecked(len);
            StringParser::ParseResult parse_result;
            auto as_int = StringParser::string_to_int<int32_t>(str, len, &parse_result);
            if (parse_result == StringParser::PARSE_SUCCESS) {
                default_value_str = (as_int != 0) ? "1" : "0";
            } else {
                bool b = StringParser::string_to_bool(str, len, &parse_result);
                if (parse_result != StringParser::PARSE_SUCCESS) {
                    return;
                }
                default_value_str = b ? "1" : "0";
            }
        } else if (extracted.isBool()) {
            default_value_str = extracted.getBool() ? "1" : "0";
        } else if (extracted.isNumber()) {
            vpack::Options options = vpack::Options::Defaults;
            options.singleLinePrettyPrint = true;
            default_value_str = extracted.toJson(&options);
        } else {
            return;
        }
        column->set_default_value(default_value_str);
        return;
    }

    // Through a DATE or DATETIME subfield a number reads as a date literal, and any other value but a string is no date
    // and gets no default (json_value_as_date_literal()). Write out the date the number reads as:
    // TypeInfo::from_string() would read its JSON text by other rules, and fall back to 1400-01-01 where it cannot.
    if ((value_type == TYPE_DATE || value_type == TYPE_DATETIME) && !extracted.isString()) {
        if (json_value_as_date_literal(extracted, value_type, &default_value_str)) {
            column->set_default_value(default_value_str);
        }
        return;
    }

    // Casting a stored JSON value to the subfield's type turns some values into NULL: the string "NULL" or
    // "abc" as BIGINT or DATE, a number BIGINT cannot hold. Give such a value no default, so rows of segments
    // without the JSON column read NULL like rows that store the same JSON. Its text would not do that:
    // DefaultValueColumnIterator parses it with TypeInfo::from_string(), which reads "NULL" as 0 for an
    // integer and as 1400-01-01 for a date.
    if (json_value_casts_to_null(extracted, value_type)) {
        return;
    }

    if (extracted.isString()) {
        default_value_str = extracted.copyString();
    } else if (extracted.isBool()) {
        default_value_str = extracted.getBool() ? "1" : "0";
    } else if (extracted.isNumber()) {
        vpack::Options options = vpack::Options::Defaults;
        options.singleLinePrettyPrint = true;
        default_value_str = extracted.toJson(&options);
    } else {
        return;
    }

    // A type that cast does not cover, such as DECIMAL, fails the scan in from_string() on text it cannot
    // parse: give such text no default either.
    Datum datum;
    if (value_type != TYPE_JSON &&
        !datum_from_string(get_type_info(*column).get(), &datum, default_value_str, nullptr).ok()) {
        return;
    }

    column->set_default_value(default_value_str);
}

StatusOr<TabletSchemaCSPtr> extend_schema_by_access_paths(const TabletSchemaCSPtr& tablet_schema, size_t next_unique_id,
                                                          const std::vector<ColumnAccessPathPtr>& access_paths) {
    bool need_extend =
            std::any_of(access_paths.begin(), access_paths.end(), [](const auto& path) { return path->is_extended(); });
    if (!need_extend) {
        return tablet_schema;
    }

    auto tmp_schema = TabletSchema::copy(*tablet_schema);
    for (auto& path : access_paths) {
        if (!path->is_extended()) {
            continue;
        }
        int root_column_index = tablet_schema->field_index(path->path());
        RETURN_IF(root_column_index < 0, Status::RuntimeError("unknown access path: " + path->path()));

        LogicalType value_type = path->value_type().type;
        TabletColumn column;
        column.set_name(path->linear_path());
        column.set_unique_id(++next_unique_id);
        column.set_type(value_type);
        column.set_length(path->value_type().len);
        column.set_is_nullable(true);
        // Record root column unique id to make it robust across schema changes
        int32_t root_uid = tablet_schema->column(static_cast<size_t>(root_column_index)).unique_id();
        column.set_extended_info(std::make_unique<ExtendedColumnInfo>(path.get(), root_uid));

        // Inherit default value from parent column if exists
        const auto& root_column = tablet_schema->column(static_cast<size_t>(root_column_index));
        inherit_default_value_from_json(&column, root_column, path.get());

        // For UNIQUE/AGG tables the synthetic subcolumn is a value column, so the merge needs an
        // aggregation for it, and REPLACE is the only one that means the same thing on a subfield as
        // on the JSON it was cut from: the newest row wins whatever it holds. Every UNIQUE value
        // column carries it. It is not a guess about the rest -- FE (JsonPathRewriteRule) declines to
        // build an extended column over any other aggregation, because none of them can be executed
        // one column at a time: REPLACE_IF_NOT_NULL has to tell "the JSON is NULL" apart from "the
        // JSON has no such key", and both reach this column as the same NULL. Refusing here instead
        // is not an option -- the slot FE already planned for would have no field to bind to, and the
        // scan fails with "invalid field name".
        auto keys_type = tablet_schema->keys_type();
        if (keys_type == KeysType::UNIQUE_KEYS || keys_type == KeysType::AGG_KEYS) {
            column.set_aggregation(StorageAggregateType::STORAGE_AGGREGATE_REPLACE);
        }

        tmp_schema->append_column(column);
        VLOG(2) << "extend the access path column: " << path->linear_path();
    }
    return tmp_schema;
}

} // namespace starrocks