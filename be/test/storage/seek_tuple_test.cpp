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

#include "storage/seek_tuple.h"

#include <gtest/gtest.h>

#include "column/field.h"
#include "storage/seek_range.h"

namespace starrocks {

static Schema make_key_schema() {
    Fields fields;
    fields.emplace_back(std::make_shared<Field>(0, "k0", TYPE_INT, false));
    fields.emplace_back(std::make_shared<Field>(1, "k1", TYPE_BIGINT, true));
    return Schema(std::move(fields));
}

TEST(SeekTupleTest, default_is_empty) {
    SeekTuple tuple;
    EXPECT_TRUE(tuple.empty());
    EXPECT_EQ(0, tuple.columns());
    EXPECT_EQ(0, tuple.schema().num_fields());
    EXPECT_EQ("()", tuple.debug_string());

    SeekRange range;
    EXPECT_TRUE(range.all_range());
}

TEST(SeekTupleTest, schema_without_values_is_empty) {
    SeekTuple tuple(make_key_schema(), {});
    EXPECT_TRUE(tuple.empty());
    EXPECT_EQ(0, tuple.columns());
    EXPECT_EQ(2, tuple.schema().num_fields());
}

TEST(SeekTupleTest, copies_share_schema_and_values) {
    std::vector<Datum> values;
    values.emplace_back(int32_t{7});
    values.emplace_back(Datum());
    SeekTuple tuple(make_key_schema(), std::move(values));

    SeekRange range(tuple, SeekTuple());
    range.set_inclusive_lower(true);
    std::vector<SeekRange> ranges{range};
    std::vector<SeekRange> copied = ranges;
    ranges.clear();

    const SeekTuple& lower = copied[0].lower();
    EXPECT_FALSE(lower.empty());
    EXPECT_EQ(2, lower.columns());
    EXPECT_EQ(7, lower.get(0).get_int32());
    EXPECT_TRUE(lower.get(1).is_null());
    EXPECT_EQ("k1", lower.schema().field(1)->name());
    EXPECT_TRUE(copied[0].inclusive_lower());
    EXPECT_TRUE(copied[0].upper().empty());
    // A copy refers to the same immutable schema rather than a deep copy of it.
    EXPECT_EQ(&tuple.schema(), &lower.schema());
    EXPECT_EQ(&tuple.get(0), &lower.get(0));
}

} // namespace starrocks
