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

#include "column/object_column.h"

#include <gtest/gtest.h>

<<<<<<< HEAD:be/test/column/object_column_test.cpp
#include "column/column_helper.h"
#include "column/const_column.h"
=======
#include <cmath>
#include <cstring>
#include <limits>
#include <string>
#include <vector>

#include "column/object_column.h"
>>>>>>> 2e048a6 ([BugFix] Fix negative weights, unchecked digest bytes and memory accounting in percentile_approx (#89250)):be/test/column/object_column_core_test.cpp
#include "column/vectorized_fwd.h"
#include "exprs/percentile_functions.h"
#include "runtime/types.h"
#include "types/hll.h"
<<<<<<< HEAD:be/test/column/object_column_test.cpp
#include "util/percentile_value.h"
=======
#include "types/percentile_value.h"
>>>>>>> 2e048a6 ([BugFix] Fix negative weights, unchecked digest bytes and memory accounting in percentile_approx (#89250)):be/test/column/object_column_core_test.cpp

namespace starrocks {

// NOLINTNEXTLINE
TEST(ObjectColumnTest, HLL_test_filter) {
    // keep all.
    {
        ColumnPtr c = ColumnHelper::create_column(TypeDescriptor::create_hll_type(), false);
        c->resize(100);
        ASSERT_EQ(100, c->size());

        Filter filter(100, 1);
        c->filter(filter);
        ASSERT_EQ(100, c->size());
    }
    // filter all.
    {
        HyperLogLogColumn::Ptr c = HyperLogLogColumn::create();
        c->resize(100);

        Filter filter(100, 0);
        c->filter(filter);
        ASSERT_EQ(0, c->size());
    }
    // filter out the last 10 elements.
    {
        HyperLogLogColumn::Ptr c = HyperLogLogColumn::create();
        c->resize(100);
        ASSERT_EQ(100, c->size());

        Filter filter(100, 1);
        for (int i = 90; i < 100; i++) {
            filter[i] = 0;
        }
        c->filter(filter);
        ASSERT_EQ(90, c->size());
    }
    // filter out the first 10 elements.
    {
        HyperLogLogColumn::Ptr c = HyperLogLogColumn::create();
        c->resize(100);
        ASSERT_EQ(100, c->size());

        Filter filter(100, 1);
        for (int i = 0; i < 10; i++) {
            filter[i] = 0;
        }
        c->filter(filter);
        ASSERT_EQ(90, c->size());
    }
    // filter out half elements.
    {
        HyperLogLogColumn::Ptr c = HyperLogLogColumn::create();
        c->resize(100);
        ASSERT_EQ(100, c->size());

        Filter filter(100, 1);
        for (int i = 0; i < 100; i++) {
            filter[i] = i % 2;
        }
        c->filter(filter);
        ASSERT_EQ(50, c->size());
    }
}

// NOLINTNEXTLINE
TEST(ObjectColumnTest, HLL_test_filter_range) {
    // keep all.
    {
        HyperLogLogColumn::Ptr c = HyperLogLogColumn::create();
        c->resize(100);
        ASSERT_EQ(100, c->size());

        Filter filter(100, 1);
        c->filter_range(filter, 0, 100);
        ASSERT_EQ(100, c->size());
    }
    // filter all.
    {
        HyperLogLogColumn::Ptr c = HyperLogLogColumn::create();
        c->resize(100);

        Filter filter(100, 0);
        c->filter_range(filter, 0, 100);
        ASSERT_EQ(0, c->size());
    }
    // filter out the last 10 elements.
    {
        HyperLogLogColumn::Ptr c = HyperLogLogColumn::create();
        c->resize(100);
        ASSERT_EQ(100, c->size());

        Filter filter(100, 0);
        c->filter_range(filter, 90, 100);
        ASSERT_EQ(90, c->size());
    }
    // filter out the first 10 elements.
    {
        HyperLogLogColumn::Ptr c = HyperLogLogColumn::create();
        c->resize(100);
        ASSERT_EQ(100, c->size());

        Filter filter(100, 0);
        c->filter_range(filter, 0, 10);
        ASSERT_EQ(90, c->size());
    }
    // filter 12 elements in the middle
    {
        HyperLogLogColumn::Ptr c = HyperLogLogColumn::create();
        c->resize(100);
        ASSERT_EQ(100, c->size());

        Filter filter(100, 0);
        c->filter_range(filter, 20, 32);
        ASSERT_EQ(88, c->size());
    }
}

// NOLINTNEXTLINE
TEST(ObjectColumnTest, test_object_column_upgrade_if_overflow) {
    HyperLogLogColumn::Ptr c = HyperLogLogColumn::create();
    c->append(HyperLogLog());

    auto ret = c->upgrade_if_overflow();
    ASSERT_TRUE(ret.ok());
    ASSERT_TRUE(ret.value() == nullptr);
}

// NOLINTNEXTLINE
TEST(ObjectColumnTest, test_append_value_multiple_times) {
    BitmapColumn::Ptr src_col = BitmapColumn::create();
    BitmapColumn::Ptr copy_col = BitmapColumn::create();

    BitmapValue bitmap;
    for (size_t i = 0; i < 64; i++) {
        bitmap.add(i);
    }
    src_col->append(&bitmap);

    copy_col->append_value_multiple_times(*src_col, 0, 4);
    src_col->get_object(0)->add(64);

    ASSERT_EQ(src_col->get_object(0)->cardinality(), 65);
    for (size_t i = 0; i < 4; i++) {
        ASSERT_EQ(copy_col->get_object(0)->cardinality(), 64);
    }
}

// NOLINTNEXTLINE
TEST(ObjectColumnTest, test_object_column_downgrade) {
    HyperLogLogColumn::Ptr c = HyperLogLogColumn::create();
    c->append(HyperLogLog());

    auto ret = c->downgrade();
    ASSERT_TRUE(ret.ok());
    ASSERT_TRUE(ret.value() == nullptr);
    ASSERT_FALSE(c->has_large_column());
}

// NOLINTNEXTLINE
TEST(ObjectColumnTest, HLL_test_reset_column) {
    HyperLogLogColumn::Ptr c = HyperLogLogColumn::create();

    c->append(HyperLogLog());
    c->append(HyperLogLog());
    c->append(HyperLogLog());
    const auto& data = c->get_data();
    ASSERT_EQ(3, data.size());
    c->set_delete_state(DEL_PARTIAL_SATISFIED);

    ASSERT_EQ(DEL_PARTIAL_SATISFIED, c->delete_state());

    c->reset_column();
    ASSERT_EQ(0, c->size());
    ASSERT_EQ(DEL_NOT_SATISFIED, c->delete_state());
    ASSERT_EQ(0, c->get_data().size());
}

// NOLINTNEXTLINE
TEST(ObjectColumnTest, HLL_test_swap_column) {
    HyperLogLogColumn::Ptr c1 = HyperLogLogColumn::create();
    HyperLogLogColumn::Ptr c2 = HyperLogLogColumn::create();

    c1->append(HyperLogLog());
    c1->append(HyperLogLog());
    c1->append(HyperLogLog());

    c2->append(HyperLogLog());

    c1->swap_column(*c2);

    ASSERT_EQ(1, c1->size());
    ASSERT_EQ(1, c1->get_data().size());
    ASSERT_EQ(3, c2->size());
    ASSERT_EQ(3, c2->get_data().size());

    c2->swap_column(*c1);
    ASSERT_EQ(1, c2->size());
    ASSERT_EQ(1, c2->get_data().size());
    ASSERT_EQ(3, c1->size());
    ASSERT_EQ(3, c1->get_data().size());
}

TEST(ObjectColumnTest, Percentile_test_swap_column) {
    Columns columns;
    FunctionContext* ctx = FunctionContext::create_test_context();
    DoubleColumn::Ptr s = DoubleColumn::create();
    s->append(1);
    s->append(2);
    s->append(3);
    columns.push_back(s);

    auto column = PercentileFunctions::percentile_hash(ctx, columns).value();
    ASSERT_TRUE(column->is_object());

    auto percentile = ColumnHelper::cast_to<TYPE_PERCENTILE>(column);
    ASSERT_EQ(1, percentile->get_object(0)->quantile(1));
    ASSERT_EQ(2, percentile->get_object(1)->quantile(1));
    ASSERT_EQ(3, percentile->get_object(2)->quantile(1));

    DoubleColumn::Ptr s1 = DoubleColumn::create();
    s1->append(4);
    columns.clear();
    columns.push_back(s1);
    auto column1 = PercentileFunctions::percentile_hash(ctx, columns).value();
    ASSERT_TRUE(column1->is_object());

    std::vector<uint32_t> idx = {1};
    column->update_rows(*column1.get(), idx.data());

    percentile = ColumnHelper::cast_to<TYPE_PERCENTILE>(column);
    ASSERT_EQ(1, percentile->get_object(0)->quantile(1));
    ASSERT_EQ(4, percentile->get_object(1)->quantile(1));
    ASSERT_EQ(3, percentile->get_object(2)->quantile(1));

    delete ctx;
}

// NOLINTNEXTLINE
TEST(ObjectColumnTest, percentile_rejects_corrupted_slice) {
    PercentileValue value(2048);
    // Digests with infinite values are already on disk and must stay readable.
    value.add(-std::numeric_limits<float>::infinity());
    value.add(1);
    value.add(2);
    value.add(std::numeric_limits<float>::infinity());
    ASSERT_FLOAT_EQ(1.5, value.quantile(0.5));
    value.add(3);

    auto src = PercentileColumn::create();
    src->append(&value);
    Buffer<uint8_t> buffer;
    Buffer<Slice> slices;
    src->build_slices(buffer, slices);
    const std::string bytes = slices[0].to_string();

    auto dst = PercentileColumn::create();
    ASSERT_TRUE(dst->append_strings(slices.data(), 1));
    ASSERT_TRUE(dst->deserialize_and_append(slices[0]));
    ASSERT_EQ(2, dst->size());
    EXPECT_FLOAT_EQ(2, dst->get_object(0)->quantile(0.5));
    EXPECT_FLOAT_EQ(2, dst->get_object(1)->quantile(0.5));

    // serialize() pads the digest with 12 bytes, and the slice written by build_slices() leaves out the last one.
    constexpr size_t kPadding = 11;
    for (size_t size = 1; size < bytes.size() - kPadding; ++size) {
        // An exact heap copy, for ASAN to catch a read past the end.
        std::vector<char> truncated(bytes.begin(), bytes.begin() + size);
        Slice slice(truncated.data(), size);
        ASSERT_FALSE(dst->append_strings(&slice, 1)) << size;
        ASSERT_FALSE(dst->deserialize_and_append(slice)) << size;
    }
    ASSERT_EQ(2, dst->size());

    // A length that would ask for 32 GB.
    std::string huge = bytes;
    const size_t processed_size_offset = 1 + 5 * sizeof(float) + 2 * sizeof(size_t);
    memset(huge.data() + processed_size_offset, 0xFF, sizeof(uint32_t));
    ASSERT_FALSE(dst->deserialize_and_append(Slice(huge)));

    std::string unknown_type = bytes;
    unknown_type[0] = 7;
    ASSERT_FALSE(dst->deserialize_and_append(Slice(unknown_type)));

    // The empty string is the default value of an opaque sketch column: an empty digest.
    Slice empty("", 0);
    ASSERT_TRUE(dst->append_strings(&empty, 1));
    ASSERT_EQ(3, dst->size());
    EXPECT_TRUE(std::isnan(dst->get_object(2)->quantile(0.5)));
}

} // namespace starrocks
