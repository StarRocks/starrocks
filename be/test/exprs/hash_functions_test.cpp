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

#include "exprs/hash_functions.h"

#include <glog/logging.h>
#include <gtest/gtest.h>

#include "base/hash/hash_util.hpp"
#include "base/hash/xxh3.h"
#include "column/array_column.h"
#include "column/column_viewer.h"
#include "exprs/mock_vectorized_expr.h"
#include "testutil/column_test_helper.h"

namespace starrocks {
class HashFunctionsTest : public ::testing::Test {
public:
    void SetUp() override {}
};

TEST_F(HashFunctionsTest, hashTest) {
    {
        Columns columns;
        auto tc1 = ColumnTestHelper::build_column<Slice>({"test1234567"});

        columns.emplace_back(std::move(tc1));

        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        ColumnPtr result = HashFunctions::murmur_hash3_32(ctx.get(), columns).value();

        auto v = ColumnHelper::cast_to<TYPE_INT>(result);

        ASSERT_EQ(-1948194659, v->immutable_data()[0]);
    }

    {
        Columns columns;
        auto tc1 = ColumnTestHelper::build_column<Slice>({"test1234567"});
        auto tc2 = ColumnTestHelper::build_column<Slice>({"asdf213"});

        columns.emplace_back(std::move(tc1));
        columns.emplace_back(std::move(tc2));

        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        ColumnPtr result = HashFunctions::murmur_hash3_32(ctx.get(), columns).value();

        auto v = ColumnHelper::cast_to<TYPE_INT>(result);

        ASSERT_EQ(-500290079, v->immutable_data()[0]);
    }

    {
        Columns columns;
        auto tc1 = ColumnTestHelper::build_column<Slice>({"test1234567"});
        auto tc2 = ColumnTestHelper::build_column<Slice>({"asdf213"});

        auto tc3 = ColumnHelper::create_const_null_column(1);

        columns.emplace_back(std::move(tc1));
        columns.emplace_back(std::move(tc2));
        columns.emplace_back(std::move(tc3));

        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        ColumnPtr result = HashFunctions::murmur_hash3_32(ctx.get(), columns).value();

        ASSERT_TRUE(result->is_null(0));
    }
}

TEST_F(HashFunctionsTest, test_xx_hash3_64) {
    {
        Columns columns;
        auto tc1 = ColumnTestHelper::build_column<Slice>({"hello", "starrocks"});
        columns.emplace_back(std::move(tc1));

        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        ColumnPtr result = HashFunctions::xx_hash3_64(ctx.get(), columns).value();

        auto v = ColumnHelper::cast_to<TYPE_BIGINT>(result);
        ASSERT_EQ(-7685981735718036227, v->immutable_data()[0]);
        ASSERT_EQ(6573472450560322992, v->immutable_data()[1]);
    }

    {
        Columns columns;
        auto tc1 = ColumnTestHelper::build_column<Slice>({"hello", "hello"});
        auto tc2 = ColumnTestHelper::build_column<Slice>({"world", "starrocks"});

        columns.emplace_back(std::move(tc1));
        columns.emplace_back(std::move(tc2));

        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        ColumnPtr result = HashFunctions::xx_hash3_64(ctx.get(), columns).value();

        auto v = ColumnHelper::cast_to<TYPE_BIGINT>(result);
        ASSERT_EQ(7001965798170371843, v->immutable_data()[0]);
        ASSERT_EQ(2803320466222626098, v->immutable_data()[1]);
    }

    {
        Columns columns;
        auto tc1 = ColumnTestHelper::build_column<Slice>({"hello"});

        auto tc2 = ColumnHelper::create_const_null_column(1);

        auto tc3 = ColumnTestHelper::build_column<Slice>({"world"});

        columns.emplace_back(std::move(tc1));
        columns.emplace_back(std::move(tc2));
        columns.emplace_back(std::move(tc3));

        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        ColumnPtr result = HashFunctions::xx_hash3_64(ctx.get(), columns).value();

        ASSERT_TRUE(result->is_null(0));
    }
}

TEST_F(HashFunctionsTest, test_xx_hash32) {
    {
        Columns columns;
        auto tc1 = ColumnTestHelper::build_column<Slice>({"hello", "starrocks"});
        columns.emplace_back(std::move(tc1));

        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        ColumnPtr result = HashFunctions::xx_hash32(ctx.get(), columns).value();

        auto v = ColumnHelper::cast_to<TYPE_INT>(result);
        ASSERT_EQ(-83855367, v->immutable_data()[0]);
        ASSERT_EQ(96518622, v->immutable_data()[1]);
    }

    {
        Columns columns;
        auto tc1 = ColumnTestHelper::build_column<Slice>({"hello", "hello"});
        auto tc2 = ColumnTestHelper::build_column<Slice>({"world", "starrocks"});

        columns.emplace_back(std::move(tc1));
        columns.emplace_back(std::move(tc2));

        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        ColumnPtr result = HashFunctions::xx_hash32(ctx.get(), columns).value();

        auto v = ColumnHelper::cast_to<TYPE_INT>(result);
        ASSERT_EQ(-920844969, v->immutable_data()[0]);
        ASSERT_EQ(-2119282653, v->immutable_data()[1]);
    }

    {
        Columns columns;
        auto tc1 = ColumnTestHelper::build_column<Slice>({"hello"});

        auto tc2 = ColumnHelper::create_const_null_column(1);

        auto tc3 = ColumnTestHelper::build_column<Slice>({"world"});

        columns.emplace_back(std::move(tc1));
        columns.emplace_back(std::move(tc2));
        columns.emplace_back(std::move(tc3));

        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        ColumnPtr result = HashFunctions::xx_hash32(ctx.get(), columns).value();

        ASSERT_TRUE(result->is_null(0));
    }
}

TEST_F(HashFunctionsTest, test_xx_hash64) {
    {
        Columns columns;
        auto tc1 = ColumnTestHelper::build_column<Slice>({"hello", "starrocks"});
        columns.emplace_back(std::move(tc1));

        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        ColumnPtr result = HashFunctions::xx_hash64(ctx.get(), columns).value();

        auto v = ColumnHelper::cast_to<TYPE_BIGINT>(result);
        ASSERT_EQ(2794345569481354659, v->immutable_data()[0]);
        ASSERT_EQ(-4658618225489912820, v->immutable_data()[1]);
    }

    {
        Columns columns;
        auto tc1 = ColumnTestHelper::build_column<Slice>({"hello", "hello"});
        auto tc2 = ColumnTestHelper::build_column<Slice>({"world", "starrocks"});

        columns.emplace_back(std::move(tc1));
        columns.emplace_back(std::move(tc2));

        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        ColumnPtr result = HashFunctions::xx_hash64(ctx.get(), columns).value();

        auto v = ColumnHelper::cast_to<TYPE_BIGINT>(result);
        ASSERT_EQ(8004569595807101537, v->immutable_data()[0]);
        ASSERT_EQ(-3510511488127534002, v->immutable_data()[1]);
    }

    {
        Columns columns;
        auto tc1 = ColumnTestHelper::build_column<Slice>({"hello"});

        auto tc2 = ColumnHelper::create_const_null_column(1);

        auto tc3 = ColumnTestHelper::build_column<Slice>({"world"});

        columns.emplace_back(std::move(tc1));
        columns.emplace_back(std::move(tc2));
        columns.emplace_back(std::move(tc3));

        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        ColumnPtr result = HashFunctions::xx_hash64(ctx.get(), columns).value();

        ASSERT_TRUE(result->is_null(0));
    }
}

#define INT128_LITERAL(high, low) (((int128_t)high << 64) | (uint64_t)low)

TEST_F(HashFunctionsTest, test_xx_hash3_128) {
    {
        Columns columns;
        auto tc1 = ColumnTestHelper::build_column<Slice>({"hello", "starrocks"});
        columns.emplace_back(std::move(tc1));

        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        ColumnPtr result = HashFunctions::xx_hash3_128(ctx.get(), columns).value();

        auto v = ColumnHelper::cast_to<TYPE_LARGEINT>(result);
        ASSERT_EQ(INT128_LITERAL(-5338522934378283393, -4072996057346066408), v->immutable_data()[0]);
        ASSERT_EQ(INT128_LITERAL(3846997910503780466, 1697546255957561686), v->immutable_data()[1]);
    }

    {
        Columns columns;
        auto tc1 = ColumnTestHelper::build_column<Slice>({"hello", "hello"});
        auto tc2 = ColumnTestHelper::build_column<Slice>({"world", "starrocks"});

        columns.emplace_back(std::move(tc1));
        columns.emplace_back(std::move(tc2));

        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        ColumnPtr result = HashFunctions::xx_hash3_128(ctx.get(), columns).value();

        auto v = ColumnHelper::cast_to<TYPE_LARGEINT>(result);
        ASSERT_EQ(INT128_LITERAL(-2452210651042717451, 1087493910761260911), v->immutable_data()[0]);
        ASSERT_EQ(INT128_LITERAL(1559307639436096304, 8859976453967563600), v->immutable_data()[1]);
    }

    {
        Columns columns;
        auto tc1 = ColumnTestHelper::build_column<Slice>({"hello"});

        auto tc2 = ColumnHelper::create_const_null_column(1);

        auto tc3 = ColumnTestHelper::build_column<Slice>({"world"});

        columns.emplace_back(std::move(tc1));
        columns.emplace_back(std::move(tc2));
        columns.emplace_back(std::move(tc3));

        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        ColumnPtr result = HashFunctions::xx_hash3_128(ctx.get(), columns).value();

        ASSERT_TRUE(result->is_null(0));
    }
}

// The streaming XXH3 API over the concatenated values, which xx_hash3_128 used for every row before.
static int128_t xxh3_128_streaming(const std::vector<Slice>& values) {
    XXH3_state_t state;
    XXH3_INITSTATE(&state);
    XXH3_128bits_reset_withSeed(&state, HashUtil::XXHASH3_64_SEED);
    for (const auto& v : values) {
        XXH3_128bits_update(&state, v.data, v.size);
    }
    XXH128_hash_t h = XXH3_128bits_digest(&state);
    return INT128_LITERAL(h.high64, h.low64);
}

TEST_F(HashFunctionsTest, test_xx_hash3_128_same_as_streaming) {
    // Lengths cover each input-size branch of XXH3: 0, 1-3, 4-8, 9-16, 17-128, 129-240 and > 240 bytes.
    std::vector<std::string> strs;
    for (size_t len : {0, 1, 3, 4, 8, 9, 16, 17, 128, 129, 240, 241, 1000}) {
        std::string s(len, ' ');
        for (size_t i = 0; i < len; ++i) {
            s[i] = static_cast<char>('a' + (i * 7 + len) % 26);
        }
        strs.push_back(std::move(s));
    }
    const size_t n = strs.size();
    std::vector<Slice> a;
    std::vector<Slice> b;
    for (size_t i = 0; i < n; ++i) {
        a.emplace_back(strs[i]);
        b.emplace_back(strs[n - 1 - i]);
    }
    std::vector<uint8_t> a_null(n, 0);
    std::vector<uint8_t> b_null(n, 0);
    a_null[2] = 1;
    b_null[5] = 1;

    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    {
        Columns columns;
        columns.emplace_back(ColumnTestHelper::build_nullable_column<Slice>(a, a_null));
        ColumnPtr result = HashFunctions::xx_hash3_128(ctx.get(), columns).value();
        ASSERT_EQ(n, result->size());
        ColumnViewer<TYPE_LARGEINT> viewer(result);
        for (size_t i = 0; i < n; ++i) {
            ASSERT_EQ(a_null[i] != 0, viewer.is_null(i)) << "row " << i;
            if (!a_null[i]) {
                ASSERT_EQ(xxh3_128_streaming({a[i]}), viewer.value(i)) << "row " << i;
            }
        }
    }
    {
        Columns columns;
        columns.emplace_back(ColumnTestHelper::build_nullable_column<Slice>(a, a_null));
        columns.emplace_back(ColumnTestHelper::build_nullable_column<Slice>(b, b_null));
        ColumnPtr result = HashFunctions::xx_hash3_128(ctx.get(), columns).value();
        ASSERT_EQ(n, result->size());
        ColumnViewer<TYPE_LARGEINT> viewer(result);
        for (size_t i = 0; i < n; ++i) {
            bool is_null = a_null[i] || b_null[i];
            ASSERT_EQ(is_null, viewer.is_null(i)) << "row " << i;
            if (!is_null) {
                ASSERT_EQ(xxh3_128_streaming({a[i], b[i]}), viewer.value(i)) << "row " << i;
            }
        }
    }
}

TEST_F(HashFunctionsTest, emptyTest) {
    uint32_t h3 = 123456;

    BinaryColumn b;
    b.crc32_hash(&h3, 0, 1);
    ASSERT_EQ(123456, h3);
}

TEST_F(HashFunctionsTest, test_crc32_hash_array) {
    {
        Columns columns;
        auto data_column = Int32Column::create();
        auto offsets = UInt32Column::create();
        auto elements = NullableColumn::create(data_column, NullColumn::create());
        auto arr = ArrayColumn::create(elements, offsets);

        data_column->append(1);
        data_column->append(2);
        data_column->append(3);
        offsets->append(3);

        data_column->append(4);
        data_column->append(5);
        data_column->append(6);
        offsets->append(6);

        columns.emplace_back(arr);

        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        ColumnPtr result = HashFunctions::crc32_hash(ctx.get(), columns).value();
        auto v = ColumnHelper::cast_to<TYPE_BIGINT>(result);
        ASSERT_EQ(2, result->size());
        ASSERT_EQ(1799959227, v->immutable_data()[0]);
        ASSERT_EQ(3471948928, v->immutable_data()[1]);
    }

    {
        Columns columns;
        ColumnPtr only_null_column = ColumnHelper::create_const_null_column(5);
        columns.emplace_back(only_null_column);
        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        ColumnPtr result = HashFunctions::crc32_hash(ctx.get(), columns).value();
        ASSERT_EQ(5, result->size());
        ASSERT_TRUE(result->only_null());
    }
}

} // namespace starrocks
