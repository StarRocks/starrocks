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

#include "types/hll.h"

#include <gtest/gtest.h>

#include <cstdlib>

#include "base/hash/hash_util.hpp"
#include "base/string/slice.h"

namespace starrocks {

namespace {

constexpr size_t kHllRegisterAlignment = 4096;
bool g_hll_allocate_fail = false;

bool test_register_allocate(size_t size, void* /*ctx*/, MemChunk* chunk) {
    if (g_hll_allocate_fail) {
        chunk->data = nullptr;
        chunk->size = 0;
        chunk->core_id = -1;
        return false;
    }
    void* ptr = nullptr;
    if (posix_memalign(&ptr, kHllRegisterAlignment, size) != 0) {
        return false;
    }
    chunk->data = static_cast<uint8_t*>(ptr);
    chunk->size = size;
    chunk->core_id = -1;
    return true;
}

void free_with_stdlib(const MemChunk& chunk, void* /*ctx*/) {
    std::free(chunk.data);
}

class ScopedHllAllocateFail {
public:
    ScopedHllAllocateFail() { g_hll_allocate_fail = true; }
    ~ScopedHllAllocateFail() { g_hll_allocate_fail = false; }
};

} // namespace

class TestHll : public testing::Test {
public:
    static void SetUpTestSuite() {
        HyperLogLog::RegistersAllocator allocator;
        allocator.allocate = test_register_allocate;
        allocator.free = free_with_stdlib;
        Status st = HyperLogLog::set_registers_allocator(allocator);
        ASSERT_TRUE(st.ok()) << st.to_string();
    }

    ~TestHll() override = default;
};

static uint64_t hash(uint64_t value) {
    return HashUtil::murmur_hash64A(&value, 8, 0);
}
//  keep logic same with java version in fe when you change hll_test.cpp,see HllTest.java
TEST_F(TestHll, Normal) {
    uint8_t buf[HLL_REGISTERS_COUNT + 1] = {0};

    // empty
    {
        Slice str((char*)buf, 0);
        ASSERT_FALSE(HyperLogLog::is_valid(str));
    }
    // check unknown type
    {
        buf[0] = 60;
        Slice str((char*)buf, 1);
        ASSERT_FALSE(HyperLogLog::is_valid(str));
    }

    // empty
    {
        HyperLogLog empty_hll;
        int len = empty_hll.serialize(buf);
        ASSERT_EQ(1, len);
        HyperLogLog test_hll(Slice((char*)buf, len));
        ASSERT_EQ(0, test_hll.estimate_cardinality());

        // check serialize
        {
            Slice str((char*)buf, len);
            ASSERT_TRUE(HyperLogLog::is_valid(str));
        }
        {
            Slice str((char*)buf, len + 1);
            ASSERT_FALSE(HyperLogLog::is_valid(str));
        }
    }
    // explicit [0. 100)
    HyperLogLog explicit_hll;
    {
        for (int i = 0; i < 100; ++i) {
            explicit_hll.update(hash(i));
        }
        int len = explicit_hll.serialize(buf);
        ASSERT_EQ(1 + 1 + 100 * 8, len);

        // check serialize
        {
            Slice str((char*)buf, len);
            ASSERT_TRUE(HyperLogLog::is_valid(str));
        }
        {
            Slice str((char*)buf, 1);
            ASSERT_FALSE(HyperLogLog::is_valid(str));
        }

        HyperLogLog test_hll(Slice((char*)buf, len));
        test_hll.update(hash(0));
        {
            HyperLogLog other_hll;
            for (int i = 0; i < 100; ++i) {
                other_hll.update(hash(i));
            }
            test_hll.merge(other_hll);
        }
        ASSERT_EQ(100, test_hll.estimate_cardinality());
    }
    // sparse [1024, 2048)
    HyperLogLog sparse_hll;
    {
        for (int i = 0; i < 1024; ++i) {
            sparse_hll.update(hash(i + 1024));
        }
        int len = sparse_hll.serialize(buf);
        ASSERT_TRUE(len < HLL_REGISTERS_COUNT + 1);

        // check serialize
        {
            Slice str((char*)buf, len);
            ASSERT_TRUE(HyperLogLog::is_valid(str));
        }
        {
            Slice str((char*)buf, 1 + 3);
            ASSERT_FALSE(HyperLogLog::is_valid(str));
        }

        HyperLogLog test_hll(Slice((char*)buf, len));
        test_hll.update(hash(1024));
        {
            HyperLogLog other_hll;
            for (int i = 0; i < 1024; ++i) {
                other_hll.update(hash(i + 1024));
            }
            test_hll.merge(other_hll);
        }
        auto cardinality = test_hll.estimate_cardinality();
        ASSERT_EQ(sparse_hll.estimate_cardinality(), cardinality);
        // 2% error rate
        ASSERT_TRUE(cardinality > 1000 && cardinality < 1045);
    }
    // full [64 * 1024, 128 * 1024)
    HyperLogLog full_hll;
    {
        for (int i = 0; i < 64 * 1024; ++i) {
            full_hll.update(hash(64 * 1024 + i));
        }
        int len = full_hll.serialize(buf);
        ASSERT_EQ(HLL_REGISTERS_COUNT + 1, len);

        // check serialize
        {
            Slice str((char*)buf, len);
            ASSERT_TRUE(HyperLogLog::is_valid(str));
        }
        {
            Slice str((char*)buf, len + 1);
            ASSERT_FALSE(HyperLogLog::is_valid(str));
        }

        HyperLogLog test_hll(Slice((char*)buf, len));
        auto cardinality = test_hll.estimate_cardinality();
        ASSERT_EQ(full_hll.estimate_cardinality(), cardinality);
        // 2% error rate
        ASSERT_TRUE(cardinality > 62 * 1024 && cardinality < 66 * 1024);
    }
    // merge explicit to empty_hll
    {
        HyperLogLog new_explicit_hll;
        new_explicit_hll.merge(explicit_hll);
        ASSERT_EQ(100, new_explicit_hll.estimate_cardinality());

        // merge another explicit
        {
            HyperLogLog other_hll;
            for (int i = 100; i < 200; ++i) {
                other_hll.update(hash(i));
            }
            // this is converted to full
            other_hll.merge(new_explicit_hll);
            ASSERT_TRUE(other_hll.estimate_cardinality() > 190);
        }
        // merge full
        {
            new_explicit_hll.merge(full_hll);
            ASSERT_TRUE(new_explicit_hll.estimate_cardinality() > full_hll.estimate_cardinality());
        }
    }
    // merge sparse to empty_hll
    {
        HyperLogLog new_sparse_hll;
        new_sparse_hll.merge(sparse_hll);
        ASSERT_EQ(sparse_hll.estimate_cardinality(), new_sparse_hll.estimate_cardinality());

        // merge explicit
        new_sparse_hll.merge(explicit_hll);
        ASSERT_TRUE(new_sparse_hll.estimate_cardinality() > sparse_hll.estimate_cardinality());

        // merge full
        new_sparse_hll.merge(full_hll);
        ASSERT_TRUE(new_sparse_hll.estimate_cardinality() > full_hll.estimate_cardinality());
    }
}

TEST_F(TestHll, DuplicateAtExplicitCapacity) {
    HyperLogLog hll;
    for (int value = 0; value < HLL_EXPLICLIT_INT64_NUM; ++value) {
        hll.update(hash(value));
    }

    uint8_t buffer[HLL_REGISTERS_COUNT + 1];
    hll.update(hash(0));
    hll.serialize(buffer);
    EXPECT_EQ(HLL_DATA_EXPLICIT, buffer[0]);
    EXPECT_EQ(HLL_EXPLICLIT_INT64_NUM, hll.estimate_cardinality());

    hll.update(hash(HLL_EXPLICLIT_INT64_NUM));
    hll.serialize(buffer);
    EXPECT_EQ(HLL_DATA_SPARSE, buffer[0]);
}

TEST_F(TestHll, InvalidPtr) {
    {
        HyperLogLog hll(Slice((char*)nullptr, 0));
        ASSERT_EQ(0, hll.estimate_cardinality());
    }
    {
        uint8_t buf[64] = {60};
        HyperLogLog hll(Slice(buf, 1));
        ASSERT_EQ(0, hll.estimate_cardinality());
    }
}

TEST_F(TestHll, AllocateFail) {
    // prepare a FULL HLL with test allocator first.
    HyperLogLog full_hll;
    for (int i = 0; i < 64 * 1024; ++i) {
        full_hll.update(hash(64 * 1024 + i));
    }
    uint8_t buf[HLL_REGISTERS_COUNT + 1] = {0};
    int len = full_hll.serialize(buf);
    ASSERT_EQ(HLL_REGISTERS_COUNT + 1, len);

    ScopedHllAllocateFail scoped_fail;

    // copy construction should throw when allocation fails
    ASSERT_THROW(static_cast<void>(HyperLogLog(full_hll)), std::bad_alloc);

    // update() will allocate when converting explicit -> registers, expect throw
    {
        HyperLogLog hll;
        for (int i = 0; i <= HLL_EXPLICLIT_INT64_NUM; ++i) {
            if (i == HLL_EXPLICLIT_INT64_NUM) {
                ASSERT_THROW(hll.update(hash(i)), std::bad_alloc);
            } else {
                hll.update(hash(i));
            }
        }
    }

    // merge() will allocate registers when self is empty and other is full, expect throw
    {
        HyperLogLog empty_hll;
        ASSERT_THROW(empty_hll.merge(full_hll), std::bad_alloc);
    }

    // deserialize should fail gracefully and leave object empty
    HyperLogLog hll_after_fail(Slice((char*)buf, len));
    EXPECT_EQ(0, hll_after_fail.estimate_cardinality());
}

TEST_F(TestHll, UpdateAfterExplicitMergeAllocationFailure) {
    HyperLogLog hll;
    for (int value = 0; value < HLL_EXPLICLIT_INT64_NUM; ++value) {
        hll.update(hash(value));
    }

    HyperLogLog other(hash(HLL_EXPLICLIT_INT64_NUM));
    {
        ScopedHllAllocateFail scoped_fail;
        ASSERT_THROW(hll.merge(other), std::bad_alloc);
    }

    hll.update(hash(0));
    EXPECT_EQ(HLL_REGISTERS_COUNT + 1, hll.max_serialized_size());
}

TEST_F(TestHll, MergeAndSerializeRegisterPopulations) {
    std::vector<uint8_t> buf_a(HLL_REGISTERS_COUNT + 1, 0);
    std::vector<uint8_t> buf_b(HLL_REGISTERS_COUNT + 1, 0);
    std::vector<uint8_t> buf_merged(HLL_REGISTERS_COUNT + 1, 0);

    // 1. Sparse register population (> 160 explicit threshold, <= 4096 sparse threshold)
    {
        HyperLogLog sparse_a;
        HyperLogLog sparse_b;
        for (uint64_t i = 0; i < 600; ++i) {
            sparse_a.update(hash(i));
            sparse_b.update(hash(i + 300));
        }
        size_t len_a = sparse_a.serialize(buf_a.data());
        ASSERT_EQ(buf_a[0], HLL_DATA_SPARSE);
        ASSERT_LT(len_a, static_cast<size_t>(HLL_REGISTERS_COUNT + 1));

        HyperLogLog roundtrip_a(Slice(reinterpret_cast<const char*>(buf_a.data()), len_a));
        ASSERT_EQ(sparse_a.estimate_cardinality(), roundtrip_a.estimate_cardinality());

        HyperLogLog expected_union;
        for (uint64_t i = 0; i < 900; ++i) {
            expected_union.update(hash(i));
        }
        sparse_a.merge(sparse_b);
        ASSERT_EQ(expected_union.estimate_cardinality(), sparse_a.estimate_cardinality());
    }

    // 2. Medium register population (> 4096 non-zero registers, triggers HLL_DATA_FULL in serialize)
    {
        HyperLogLog med_a;
        HyperLogLog med_b;
        for (uint64_t i = 0; i < 6000; ++i) {
            med_a.update(hash(i + 10000));
            med_b.update(hash(i + 13000));
        }
        size_t len_a = med_a.serialize(buf_a.data());
        size_t len_b = med_b.serialize(buf_b.data());
        ASSERT_EQ(buf_a[0], HLL_DATA_FULL);
        ASSERT_EQ(len_a, static_cast<size_t>(HLL_REGISTERS_COUNT + 1));
        ASSERT_EQ(buf_b[0], HLL_DATA_FULL);
        ASSERT_EQ(len_b, static_cast<size_t>(HLL_REGISTERS_COUNT + 1));

        HyperLogLog roundtrip_a(Slice(reinterpret_cast<const char*>(buf_a.data()), len_a));
        ASSERT_EQ(med_a.estimate_cardinality(), roundtrip_a.estimate_cardinality());

        med_a.merge(med_b);
        size_t len_merged = med_a.serialize(buf_merged.data());
        ASSERT_EQ(len_merged, static_cast<size_t>(HLL_REGISTERS_COUNT + 1));
        for (int i = 0; i < HLL_REGISTERS_COUNT; ++i) {
            ASSERT_EQ(buf_merged[1 + i], std::max(buf_a[1 + i], buf_b[1 + i])) << "register index=" << i;
        }
    }

    // 3. Full register population (all or nearly all 16384 registers non-zero)
    {
        // Construct two HLL_DATA_FULL payloads with known register values across all 16384 registers
        buf_a[0] = HLL_DATA_FULL;
        buf_b[0] = HLL_DATA_FULL;
        for (int i = 0; i < HLL_REGISTERS_COUNT; ++i) {
            buf_a[1 + i] = static_cast<uint8_t>((i * 7 + 1) % 32 + 1);
            buf_b[1 + i] = static_cast<uint8_t>((i * 13 + 5) % 32 + 1);
        }
        HyperLogLog full_a(Slice(reinterpret_cast<const char*>(buf_a.data()), HLL_REGISTERS_COUNT + 1));
        HyperLogLog full_b(Slice(reinterpret_cast<const char*>(buf_b.data()), HLL_REGISTERS_COUNT + 1));

        full_a.merge(full_b);
        size_t len_merged = full_a.serialize(buf_merged.data());
        ASSERT_EQ(buf_merged[0], HLL_DATA_FULL);
        ASSERT_EQ(len_merged, static_cast<size_t>(HLL_REGISTERS_COUNT + 1));
        for (int i = 0; i < HLL_REGISTERS_COUNT; ++i) {
            ASSERT_EQ(buf_merged[1 + i], std::max(buf_a[1 + i], buf_b[1 + i])) << "register index=" << i;
        }

        HyperLogLog roundtrip_merged(Slice(reinterpret_cast<const char*>(buf_merged.data()), len_merged));
        ASSERT_EQ(full_a.estimate_cardinality(), roundtrip_merged.estimate_cardinality());
    }
}

TEST_F(TestHll, SparseThresholdBoundaryAndSelfMerge) {
    std::vector<uint8_t> payload(HLL_REGISTERS_COUNT + 1, 0);
    std::vector<uint8_t> serialized(HLL_REGISTERS_COUNT + 1, 0);
    payload[0] = HLL_DATA_FULL;

    // Exactly HLL_SPARSE_THRESHOLD (4096) non-zero registers spread across the entire register array
    for (int i = 0; i < HLL_SPARSE_THRESHOLD; ++i) {
        payload[1 + i * 4] = static_cast<uint8_t>((i % 31) + 1);
    }
    {
        HyperLogLog hll(Slice(reinterpret_cast<const char*>(payload.data()), payload.size()));
        size_t len = hll.serialize(serialized.data());
        ASSERT_EQ(serialized[0], HLL_DATA_SPARSE);
        ASSERT_EQ(len, static_cast<size_t>(1 + 4 + HLL_SPARSE_THRESHOLD * 3));

        HyperLogLog roundtrip(Slice(reinterpret_cast<const char*>(serialized.data()), len));
        ASSERT_EQ(hll.estimate_cardinality(), roundtrip.estimate_cardinality());
    }

    // Exactly HLL_SPARSE_THRESHOLD + 1 (4097) non-zero registers switches to HLL_DATA_FULL
    payload[1 + HLL_REGISTERS_COUNT - 1] = 17;
    {
        HyperLogLog hll(Slice(reinterpret_cast<const char*>(payload.data()), payload.size()));
        size_t len = hll.serialize(serialized.data());
        ASSERT_EQ(serialized[0], HLL_DATA_FULL);
        ASSERT_EQ(len, static_cast<size_t>(HLL_REGISTERS_COUNT + 1));

        // Self-merge must be idempotent and preserve every register
        hll.merge(hll);
        std::vector<uint8_t> after_self_merge(HLL_REGISTERS_COUNT + 1, 0);
        size_t len_after = hll.serialize(after_self_merge.data());
        ASSERT_EQ(len_after, len);
        ASSERT_EQ(after_self_merge, serialized);
    }
}

} // namespace starrocks
