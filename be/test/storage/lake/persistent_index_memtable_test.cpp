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

#include "storage/lake/persistent_index_memtable.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <random>

#include "base/testutil/assert.h"
#include "storage/lake/persistent_index_sstable.h"

namespace starrocks::lake {

TEST(PersistentIndexMemtableTest, test_basic_api) {
    using Key = uint64_t;
    const int N = 1000;
    vector<Key> keys;
    vector<Slice> key_slices;
    vector<IndexValue> values;
    vector<size_t> idxes;
    keys.reserve(N);
    key_slices.reserve(N);
    for (int i = 0; i < N; i++) {
        keys.emplace_back(i);
        values.emplace_back(i * 2);
        key_slices.emplace_back((uint8_t*)(&keys[i]), sizeof(Key));
    }
    auto memtable = std::make_unique<PersistentIndexMemtable>();
    ASSERT_OK(memtable->insert(N, key_slices.data(), values.data(), -1));
    // insert duplicate should return error
    ASSERT_FALSE(memtable->insert(N, key_slices.data(), values.data(), -1).ok());

    // test get
    vector<IndexValue> get_values(keys.size());
    KeyIndexSet get_not_found;
    ASSERT_TRUE(memtable->get(N, key_slices.data(), get_values.data(), &get_not_found, -1).ok());
    ASSERT_EQ(get_not_found.size(), 0);
    for (int i = 0; i < values.size(); i++) {
        ASSERT_EQ(values[i], get_values[i]);
    }
    vector<Key> get2_keys;
    vector<Slice> get2_key_slices;
    get2_keys.reserve(N);
    get2_key_slices.reserve(N);
    for (int i = 0; i < N; i++) {
        get2_keys.emplace_back(i * 2);
        get2_key_slices.emplace_back((uint8_t*)(&get2_keys[i]), sizeof(Key));
    }
    vector<IndexValue> get2_values(get2_keys.size());
    KeyIndexSet get2_not_found;
    // should only find 0,2,..N-2, not found: N,N+2, .. N*2-2
    ASSERT_TRUE(memtable->get(N, get2_key_slices.data(), get2_values.data(), &get2_not_found, -1).ok());
    ASSERT_EQ(N / 2, get2_not_found.size());

    // test erase
    vector<Key> erase_keys;
    vector<Slice> erase_key_slices;
    erase_keys.reserve(N);
    erase_key_slices.reserve(N);
    size_t num = 0;
    for (int i = 0; i < N + 3; i += 3) {
        erase_keys.emplace_back(i);
        erase_key_slices.emplace_back((uint8_t*)(&erase_keys[num]), sizeof(Key));
        num++;
    }
    vector<IndexValue> erase_old_values(erase_keys.size());
    KeyIndexSet erase_not_found;
    size_t erase_num_found = 0;
    ASSERT_TRUE(memtable->erase(num, erase_key_slices.data(), erase_old_values.data(), &erase_not_found,
                                &erase_num_found, -1, 1)
                        .ok());
    ASSERT_EQ(erase_num_found, (N + 2) / 3);
    // N+2 not found
    ASSERT_EQ(erase_not_found.size(), 1);

    // test upsert
    vector<Key> upsert_keys(N, 0);
    vector<Slice> upsert_key_slices;
    vector<IndexValue> upsert_values(upsert_keys.size());
    upsert_key_slices.reserve(N);
    size_t expect_exists = 0;
    size_t expect_not_found = 0;
    idxes.clear();
    for (int i = 0; i < N; i++) {
        upsert_keys[i] = i * 2;
        if (i % 3 != 0 && i * 2 < N) {
            expect_exists++;
        }
        upsert_key_slices.emplace_back((uint8_t*)(&upsert_keys[i]), sizeof(Key));
        if (i * 2 >= N && i * 2 != N + 2) {
            expect_not_found++;
        }
        upsert_values[i] = i * 3;
        idxes.emplace_back(i);
    }
    vector<IndexValue> upsert_old_values(upsert_keys.size());
    KeyIndexSet upsert_not_found;
    size_t upsert_num_found = 0;
    ASSERT_TRUE(memtable->upsert(N, upsert_key_slices.data(), upsert_values.data(), upsert_old_values.data(),
                                 &upsert_not_found, &upsert_num_found, -1)
                        .ok());
    ASSERT_EQ(upsert_num_found, expect_exists);
    ASSERT_EQ(upsert_not_found.size(), expect_not_found);
}

TEST(PersistentIndexMemtableTest, test_replace) {
    using Key = uint64_t;
    vector<Key> keys;
    vector<Slice> key_slices;
    vector<IndexValue> values;
    vector<IndexValue> replace_values;
    const int N = 10000;
    keys.reserve(N);
    key_slices.reserve(N);
    vector<size_t> replace_idxes;
    for (int i = 0; i < N; i++) {
        keys.emplace_back(i);
        key_slices.emplace_back((uint8_t*)(&keys[i]), sizeof(Key));
        values.emplace_back(i * 2);
        replace_values.emplace_back(i * 3);
        replace_idxes.emplace_back(i);
    }

    auto memtable = std::make_unique<PersistentIndexMemtable>();
    ASSERT_OK(memtable->insert(N, key_slices.data(), values.data(), -1));

    //replace
    Status st = memtable->replace(key_slices.data(), replace_values.data(), replace_idxes, -1);
    ASSERT_TRUE(st.ok());
    std::vector<IndexValue> new_get_values(keys.size());
    KeyIndexSet get_not_found;
    ASSERT_TRUE(memtable->get(keys.size(), key_slices.data(), new_get_values.data(), &get_not_found, -1).ok());
    ASSERT_EQ(keys.size(), new_get_values.size());
    for (int i = 0; i < N; i++) {
        ASSERT_EQ(replace_values[i], new_get_values[i]);
    }
}

TEST(PersistentIndexMemtableTest, test_memory_usage) {
    auto memtable = std::make_unique<PersistentIndexMemtable>();
    {
        using Key = uint64_t;
        const int N = 1000;
        vector<Key> keys;
        vector<Slice> key_slices;
        vector<IndexValue> values;
        vector<size_t> idxes;
        keys.reserve(N);
        key_slices.reserve(N);
        for (int i = 0; i < N; i++) {
            keys.emplace_back(i);
            values.emplace_back(i * 2);
            key_slices.emplace_back((uint8_t*)(&keys[i]), sizeof(Key));
        }
        ASSERT_OK(memtable->insert(N, key_slices.data(), values.data(), -1));
    }
    ASSERT_TRUE(memtable->memory_usage() < 100000 && memtable->memory_usage() > 0);
}

// memory_usage() takes the btree's node bytes from the counter its allocator keeps instead of walking the tree with
// bytes_used(). Check that both agree exactly after every batch, for every mutating path and for key orders that
// pack leaves (ascending, descending), half-fill them (random), and split packed leaves (ascending even keys, then
// odd keys in random order), and after clear().
TEST(PersistentIndexMemtableTest, test_memory_usage_matches_bytes_used) {
    const size_t N = 100000;
    const size_t kBatch = 4096;
    auto make_key = [](size_t i) {
        // 20 bytes, so the keys are heap allocated and _keys_heap_size is exercised as well.
        char buf[32];
        snprintf(buf, sizeof(buf), "%020zu", i);
        return std::string(buf);
    };
    for (int order = 0; order < 4; order++) {
        std::vector<std::string> keys;
        if (order == 3) {
            for (size_t i = 0; i < N; i++) {
                keys.emplace_back(make_key(2 * i));
            }
            std::vector<std::string> odd;
            for (size_t i = 0; i < N; i++) {
                odd.emplace_back(make_key(2 * i + 1));
            }
            std::mt19937_64 rng(1);
            std::shuffle(odd.begin(), odd.end(), rng);
            keys.insert(keys.end(), odd.begin(), odd.end());
        } else {
            for (size_t i = 0; i < N; i++) {
                keys.emplace_back(make_key(i));
            }
            if (order == 1) {
                std::reverse(keys.begin(), keys.end());
            } else if (order == 2) {
                std::mt19937_64 rng(42);
                std::shuffle(keys.begin(), keys.end(), rng);
            }
        }
        std::vector<Slice> key_slices;
        std::vector<IndexValue> values;
        key_slices.reserve(keys.size());
        values.reserve(keys.size());
        for (size_t i = 0; i < keys.size(); i++) {
            key_slices.emplace_back(keys[i]);
            values.emplace_back(i);
        }

        auto memtable = std::make_unique<PersistentIndexMemtable>();
        auto exact = [&]() -> size_t { return memtable->_keys_heap_size + memtable->_map.bytes_used(); };
        ASSERT_EQ(exact(), memtable->memory_usage());
        int64_t batch = 0;
        for (size_t start = 0; start < keys.size(); start += kBatch, batch++) {
            const size_t n = std::min(kBatch, keys.size() - start);
            std::vector<IndexValue> old_values(n);
            KeyIndexSet not_founds;
            size_t num_found = 0;
            if (batch % 5 == 4) {
                ASSERT_OK(memtable->upsert(n, key_slices.data() + start, values.data() + start, old_values.data(),
                                           &not_founds, &num_found, 1));
            } else if (batch % 5 == 3) {
                ASSERT_OK(memtable->erase(n, key_slices.data() + start, old_values.data(), &not_founds, &num_found, 1,
                                          0));
            } else if (batch % 5 == 2) {
                ASSERT_OK(memtable->erase_with_filter(n, key_slices.data() + start, std::vector<bool>(n, false), 1, 0));
            } else if (batch % 5 == 1) {
                std::vector<size_t> idxes(n);
                for (size_t i = 0; i < n; i++) {
                    idxes[i] = start + i;
                }
                ASSERT_OK(memtable->replace(key_slices.data(), values.data(), idxes, 1));
            } else {
                ASSERT_OK(memtable->insert(n, key_slices.data() + start, values.data() + start, 1));
            }
            ASSERT_EQ(exact(), memtable->memory_usage()) << "order " << order << " batch " << batch;
        }

        memtable->clear();
        ASSERT_EQ(exact(), memtable->memory_usage());
        ASSERT_EQ(0, memtable->_node_bytes);
        ASSERT_OK(memtable->insert(10, key_slices.data(), values.data(), 2));
        ASSERT_EQ(exact(), memtable->memory_usage());
    }
}

} // namespace starrocks::lake
