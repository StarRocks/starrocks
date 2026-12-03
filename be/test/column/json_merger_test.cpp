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

#include "column/flat_json/json_merger.h"

#include <gtest/gtest.h>

#include <cstdint>
#include <utility>
#include <vector>

#include "column/fixed_length_column.h"
#include "column/flat_json/json_flattener.h"
#include "column/json_column.h"
#include "column/nullable_column.h"
#include "types/json_value.h"
#include "types/logical_type.h"

namespace starrocks {

namespace {

Columns make_flat_columns() {
    auto k1 = NullableColumn::create(Int64Column::create(), NullColumn::create());
    auto k2 = NullableColumn::create(Int64Column::create(), NullColumn::create());
    k1->append_datum(Datum(int64_t{1}));
    k1->append_datum(Datum(int64_t{3}));
    k2->append_datum(Datum(int64_t{2}));
    k2->append_datum(Datum(int64_t{4}));

    Columns columns;
    columns.emplace_back(std::move(k1));
    columns.emplace_back(std::move(k2));
    return columns;
}

} // namespace

TEST(JsonMergerTest, DoesNotRetainNonNullableResult) {
    JsonMerger merger({"k1", "k2"}, {TYPE_BIGINT, TYPE_BIGINT});

    auto result = merger.merge(make_flat_columns());

    ASSERT_EQ(2, result->size());
    EXPECT_EQ(JsonValue::parse(R"({"k1": 1, "k2": 2})").value(), *result->get(0).get_json());
    EXPECT_EQ(JsonValue::parse(R"({"k1": 3, "k2": 4})").value(), *result->get(1).get_json());
    EXPECT_EQ(1, result->use_count());
}

TEST(JsonMergerTest, DoesNotRetainNullableResult) {
    JsonMerger merger({"k1", "k2"}, {TYPE_BIGINT, TYPE_BIGINT});
    merger.set_output_nullable(true);

    auto result = merger.merge(make_flat_columns());

    ASSERT_TRUE(result->is_nullable());
    ASSERT_EQ(2, result->size());
    EXPECT_EQ(JsonValue::parse(R"({"k1": 1, "k2": 2})").value(), *result->get(0).get_json());
    EXPECT_EQ(JsonValue::parse(R"({"k1": 3, "k2": 4})").value(), *result->get(1).get_json());
    EXPECT_EQ(1, result->use_count());
}

<<<<<<< HEAD
TEST(JsonMergerTest, NonObjectRootDoesNotMatchParentPath) {
    const std::vector<std::string> values = {"null", "[]", "[1,2]", "1", "1.5", R"("text")", "true", "false"};
    for (const auto& path : {"o", "o.n", "\"o.x\""}) {
        auto leaf = NullableColumn::create(Int64Column::create(), NullColumn::create());
        auto remain = JsonColumn::create();
        for (const auto& value : values) {
            leaf->append_nulls(1);
            auto wrapped = JsonValue::parse(R"({"value":)" + value + "}").value();
            remain->append(JsonValue(wrapped.to_vslice().get("value")));
        }
        JsonMerger merger({std::string(path) + ".v"}, {TYPE_BIGINT}, true);
        merger.set_root_path(path);
        merger.set_output_nullable(true);
        auto result = merger.merge({leaf, remain});
        ASSERT_EQ(values.size(), result->size());
        for (size_t i = 0; i < values.size(); ++i) {
            EXPECT_TRUE(result->is_null(i)) << path << ": " << values[i];
        }
    }
}
=======
TEST(JsonMergerTest, FlattenPreservesJsonNullSeparatelyFromSqlNullAndNone) {
    for (bool nullable_input : {false, true}) {
        auto data = JsonColumn::create();
        const std::vector<JsonValue> values = {JsonValue::parse(R"({"a":1})").value(),
                                               JsonValue::from_null(),
                                               JsonValue::parse("{}").value(),
                                               JsonValue::parse(R"("null")").value(),
                                               JsonValue::parse("[1,null]").value(),
                                               JsonValue::from_int(7),
                                               JsonValue::from_none()};
        for (const auto& value : values) {
            data->append(value);
        }
        ColumnPtr input;
        if (nullable_input) {
            auto nulls = NullColumn::create();
            nulls->append_default(values.size());
            auto nullable = NullableColumn::create(std::move(data), std::move(nulls));
            nullable->append_nulls(1);
            input = std::move(nullable);
        } else {
            input = std::move(data);
        }

        JsonFlattener flattener({"a"}, {TYPE_BIGINT}, true);
        flattener.flatten(input.get());
        Columns flat;
        for (auto& column : flattener.mutable_result()) {
            flat.emplace_back(std::move(column));
        }
        const auto* remain = down_cast<const JsonColumn*>(flat.back().get());
        ASSERT_EQ(input->size(), remain->size());
        // None and SQL NULL must retain the old empty placeholder; JSON null must not use it.
        EXPECT_TRUE(remain->get_object(1)->to_vslice().isNull());
        EXPECT_FALSE(remain->get_object(1)->is_invalid());
        EXPECT_TRUE(remain->get_object(6)->is_invalid());
        if (nullable_input) {
            EXPECT_TRUE(remain->get_object(7)->is_invalid());
        }

        JsonMerger merger({"a"}, {TYPE_BIGINT}, true);
        auto merged = merger.merge(flat);
        for (size_t row = 0; row < 6; ++row) {
            EXPECT_EQ(values[row], *merged->get(row).get_json()) << "row=" << row;
        }
        // Requesting a nullable result must not turn the JSON null payload into a SQL NULL flag.
        merger.set_output_nullable(true);
        auto nullable_merged = merger.merge(flat);
        EXPECT_FALSE(nullable_merged->is_null(1));
        EXPECT_TRUE(value_at(nullable_merged, 1).to_vslice().isNull());

        // Read-side extraction has no remain output and must still produce null child values.
        JsonFlattener field_only({"a"}, {TYPE_BIGINT}, false);
        field_only.flatten(input.get());
        auto fields = field_only.mutable_result();
        ASSERT_EQ(1, fields.size());
        EXPECT_EQ(1, fields[0]->get(0).get_int64());
        EXPECT_TRUE(fields[0]->is_null(1));
        EXPECT_TRUE(fields[0]->is_null(6));
        if (nullable_input) EXPECT_TRUE(fields[0]->is_null(7));
    }
}

// A row whose value AT the requested path is {} was reported as SQL NULL. Once `o.x` is a
// sub-column, the merge of $.o for such a row adds nothing -- o.x is null for it and the remain
// only holds the skeleton -- and the empty result was read as "this row has no `o`".
TEST(JsonMergerTest, EmptyObjectAtRootPathIsAValueNotNull) {
    const int64_t one = 1;
    // documents, in order: {"o":{"x":1}} / {"o":{}} -- the defect / {"p":1}, no `o` at all, which
    // must stay NULL / {"o":{"z":9}}, answerable from the remain alone
    auto columns = make_subtree_columns({
            {&one, R"({"o":{}})"},
            {nullptr, R"({"o":{}})"},
            {nullptr, R"({"p":1})"},
            {nullptr, R"({"o":{"z":9}})"},
    });

    JsonMerger merger({"o.x"}, {TYPE_BIGINT}, true);
    merger.set_root_path("o");
    merger.set_output_nullable(true);

    auto result = merger.merge(columns);
>>>>>>> 547dedf3153... [BugFix] Preserve top-level JSON null when flattening JSON (#62556)

TEST(JsonMergerTest, WholeDocumentPreservesNonObjectRoots) {
    const std::vector<std::string> values = {"null", "[]", "[1,2]", "1", "1.5", R"("text")", "true", "false"};
    auto leaf = NullableColumn::create(Int64Column::create(), NullColumn::create());
    auto remain = JsonColumn::create();
    for (const auto& value : values) {
        leaf->append_nulls(1);
        auto wrapped = JsonValue::parse(R"({"value":)" + value + "}").value();
        remain->append(JsonValue(wrapped.to_vslice().get("value")));
    }
    for (bool nullable : {false, true}) {
        JsonMerger merger({"o.v"}, {TYPE_BIGINT}, true);
        merger.set_output_nullable(nullable);
        auto result = merger.merge({leaf, remain});
        ASSERT_EQ(values.size(), result->size());
        for (size_t i = 0; i < values.size(); ++i) {
            ASSERT_FALSE(result->is_null(i));
            EXPECT_EQ(*remain->get_object(i), *result->get(i).get_json());
        }
    }
}

TEST(JsonMergerTest, ParentObjectMergesFlatAndRemainingFields) {
    auto leaf = NullableColumn::create(Int64Column::create(), NullColumn::create());
    auto remain = JsonColumn::create();
    leaf->append_datum(Datum(int64_t{10}));
    remain->append(JsonValue::parse(R"({"o":{"s":"x"},"other":1})").value());
    leaf->append_nulls(1);
    remain->append(JsonValue::parse(R"({"other":2})").value());
    JsonMerger merger({"o.v"}, {TYPE_BIGINT}, true);
    merger.set_root_path("o");
    merger.set_output_nullable(true);
    auto result = merger.merge({leaf, remain});
    ASSERT_EQ(2, result->size());
    ASSERT_FALSE(result->is_null(0));
    EXPECT_EQ(JsonValue::parse(R"({"v":10,"s":"x"})").value(), *result->get(0).get_json());
    EXPECT_TRUE(result->is_null(1));
}

TEST(JsonMergerTest, ParentPathPreservesRemainingValue) {
    const std::vector<std::string> values = {"{}",        "[]",   "[1,2]", R"([{"v":1},null])", "null", "123", "1.5",
                                             R"("text")", "true", "false", R"({"s":"x"})"};
    for (const auto& path : {"o", "o.n", "\"o.x\""}) {
        auto leaf = NullableColumn::create(Int64Column::create(), NullColumn::create());
        auto other = NullableColumn::create(Int64Column::create(), NullColumn::create());
        auto remain = JsonColumn::create();
        for (const auto& value : values) {
            leaf->append_nulls(1);
            other->append_datum(Datum(int64_t{99}));
            std::string json;
            if (std::string_view(path) == "o.n") {
                json = R"({"o":{"n":)" + value + "}}";
            } else if (std::string_view(path) == "\"o.x\"") {
                json = R"({"o.x":)" + value + "}";
            } else {
                json = R"({"o":)" + value + "}";
            }
            remain->append(JsonValue::parse(json).value());
        }
        JsonMerger merger({std::string(path) + ".v", "other"}, {TYPE_BIGINT, TYPE_BIGINT}, true);
        merger.set_root_path(path);
        merger.set_output_nullable(true);
        auto result = merger.merge({leaf, other, remain});
        ASSERT_EQ(values.size(), result->size());
        for (size_t i = 0; i < values.size(); ++i) {
            SCOPED_TRACE(std::string(path) + ": " + values[i]);
            EXPECT_FALSE(result->is_null(i));
            if (!result->is_null(i)) {
                auto expected = JsonValue::parse(R"({"value":)" + values[i] + "}").value();
                EXPECT_EQ(JsonValue(expected.to_vslice().get("value")), *result->get(i).get_json());
            }
        }
    }
}

TEST(JsonMergerTest, ParentPathMergesValuesWithoutRemainingParent) {
    auto leaf = NullableColumn::create(Int64Column::create(), NullColumn::create());
    auto remain = JsonColumn::create();
    leaf->append_datum(Datum(int64_t{10}));
    remain->append(JsonValue::parse(R"({"other":1})").value());
    leaf->append_nulls(1);
    remain->append(JsonValue::parse(R"({"other":2})").value());
    leaf->append_datum(Datum(int64_t{20}));
    remain->append(JsonValue::parse(R"({"o":{}})").value());
    leaf->append_datum(Datum(int64_t{30}));
    remain->append_default();
    JsonMerger merger({"o.v"}, {TYPE_BIGINT}, true);
    merger.set_root_path("o");
    merger.set_output_nullable(true);
    auto result = merger.merge({leaf, remain});
    ASSERT_EQ(4, result->size());
    ASSERT_FALSE(result->is_null(0));
    EXPECT_EQ(JsonValue::parse(R"({"v":10})").value(), *result->get(0).get_json());
    EXPECT_TRUE(result->is_null(1));
    ASSERT_FALSE(result->is_null(2));
    EXPECT_EQ(JsonValue::parse(R"({"v":20})").value(), *result->get(2).get_json());
    ASSERT_FALSE(result->is_null(3));
    EXPECT_EQ(JsonValue::parse(R"({"v":30})").value(), *result->get(3).get_json());
}

TEST(JsonMergerTest, ParentPathDoesNotCrossNonObjectPrefix) {
    const std::vector<std::string> values = {"[]", "[1,2]", "null", "123", R"("text")", "true", "{}"};
    auto leaf = NullableColumn::create(Int64Column::create(), NullColumn::create());
    auto remain = JsonColumn::create();
    for (const auto& value : values) {
        leaf->append_nulls(1);
        remain->append(JsonValue::parse(R"({"o":)" + value + "}").value());
    }
    JsonMerger merger({"o.n.v"}, {TYPE_BIGINT}, true);
    merger.set_root_path("o.n");
    merger.set_output_nullable(true);
    auto result = merger.merge({leaf, remain});
    ASSERT_EQ(values.size(), result->size());
    for (size_t i = 0; i < values.size(); ++i) {
        EXPECT_TRUE(result->is_null(i)) << values[i];
    }
}

TEST(JsonMergerTest, ParentPathWithoutRemainPreservesMissingValues) {
    for (const auto& path : {"o", "o.n", "\"o.x\""}) {
        auto leaf = NullableColumn::create(Int64Column::create(), NullColumn::create());
        leaf->append_datum(Datum(int64_t{10}));
        leaf->append_nulls(1);
        JsonMerger merger({std::string(path) + ".v"}, {TYPE_BIGINT}, false);
        merger.set_root_path(path);
        merger.set_output_nullable(true);
        auto result = merger.merge({leaf});
        ASSERT_EQ(2, result->size());
        ASSERT_FALSE(result->is_null(0));
        EXPECT_EQ(JsonValue::parse(R"({"v":10})").value(), *result->get(0).get_json());
        EXPECT_TRUE(result->is_null(1));
    }
}

TEST(JsonMergerTest, ParentPathUsesSameRepeatedKeyAsWholeJson) {
    auto leaf = NullableColumn::create(Int64Column::create(), NullColumn::create());
    leaf->append_nulls(1);
    auto remain = JsonColumn::create();
    auto json = JsonValue::parse(R"({"o":{"s":"x"},"o":{"s":"y"}})").value();
    remain->append(json);
    JsonMerger merger({"o.v"}, {TYPE_BIGINT}, true);
    merger.set_root_path("o");
    merger.set_output_nullable(true);
    auto result = merger.merge({leaf, remain});
    ASSERT_FALSE(result->is_null(0));
    EXPECT_EQ(JsonValue(json.to_vslice().get("o")), *result->get(0).get_json());
}

TEST(JsonMergerTest, WholeDocumentPreservesNoneMarker) {
    auto leaf = NullableColumn::create(Int64Column::create(), NullColumn::create());
    leaf->append_nulls(1);
    auto remain = JsonColumn::create();
    remain->append(JsonValue::from_none());
    JsonMerger merger({"o.v"}, {TYPE_BIGINT}, true);
    merger.set_output_nullable(true);
    auto result = merger.merge({leaf, remain});
    ASSERT_FALSE(result->is_null(0));
    EXPECT_TRUE(result->get(0).get_json()->is_none());
}

TEST(JsonMergerTest, EmptyRootPathPreservesWholeDocument) {
    auto leaf = NullableColumn::create(Int64Column::create(), NullColumn::create());
    leaf->append_datum(Datum(int64_t{10}));
    auto remain = JsonColumn::create();
    remain->append(JsonValue::parse(R"({"o":{"s":"x"},"other":[1,2]})").value());
    JsonMerger merger({"o.v"}, {TYPE_BIGINT}, true);
    merger.set_root_path("");
    merger.set_output_nullable(true);
    auto result = merger.merge({leaf, remain});
    ASSERT_FALSE(result->is_null(0));
    EXPECT_EQ(JsonValue::parse(R"({"o":{"v":10,"s":"x"},"other":[1,2]})").value(), *result->get(0).get_json());
}

} // namespace starrocks
