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

#include <gtest/gtest.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <deque>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

#include "base/coding.h"
#include "base/testutil/assert.h"
#include "storage/persistent_index.h"

namespace starrocks {
namespace {

#ifndef NDEBUG
class ScopedDeathTestStyle {
public:
    ScopedDeathTestStyle() : _previous(::testing::FLAGS_gtest_death_test_style) {
        ::testing::FLAGS_gtest_death_test_style = "threadsafe";
    }
    ~ScopedDeathTestStyle() { ::testing::FLAGS_gtest_death_test_style = _previous; }

private:
    std::string _previous;
};
#endif

class MergeShardKVArena {
public:
    KVRef add(std::string_view key, uint64_t val, uint64_t hash) {
        std::vector<uint8_t> buf(key.size() + kIndexValueSize);
        if (!key.empty()) {
            memcpy(buf.data(), key.data(), key.size());
        }
        UNALIGNED_STORE64(buf.data() + key.size(), val);
        _entries.emplace_back(std::move(buf));
        const auto& stored = _entries.back();
        return KVRef(stored.data(), hash, static_cast<uint16_t>(stored.size()));
    }

    KVRef add(std::string_view key, uint64_t val) { return add(key, val, key_index_hash(key.data(), key.size())); }

private:
    std::deque<std::vector<uint8_t>> _entries;
};

using ExpectedMap = std::unordered_map<std::string, std::pair<const uint8_t*, uint64_t>>;

std::string make_key(size_t key_size, uint64_t id) {
    if (key_size == 0) {
        return "var_key_" + std::to_string(id) + "_" + std::string(id % 17, 'x');
    }
    if (key_size == 1) {
        return std::string(1, static_cast<char>(id & 0xff));
    }
    std::string key(key_size, static_cast<char>((id & 0x7f) ^ 0x5a));
    UNALIGNED_STORE64(key.data(), id);
    if (key_size >= 16) {
        UNALIGNED_STORE64(key.data() + 8, id ^ 0x9e3779b97f4a7c15ULL);
    }
    if (key_size >= 24) {
        UNALIGNED_STORE64(key.data() + key_size - 8, id ^ 0xbf58476d1ce4e5b9ULL);
    }
    return key;
}

std::string kv_key(const KVRef& kv, size_t key_size) {
    size_t len = key_size > 0 ? key_size : (kv.size - kIndexValueSize);
    return std::string(reinterpret_cast<const char*>(kv.kv_pos), len);
}

uint64_t kv_val(const KVRef& kv, size_t key_size) {
    size_t len = key_size > 0 ? key_size : (kv.size - kIndexValueSize);
    return UNALIGNED_LOAD64(kv.kv_pos + len);
}

Status run_merge(size_t key_size, bool with_delete, std::vector<KVRef>& l0_kvs, std::vector<std::vector<KVRef>>& l1_kvs,
                 size_t estimated_size, std::vector<KVRef>& ret) {
    return with_delete ? merge_shard_kvs_with_delete(key_size, l0_kvs, l1_kvs, estimated_size, ret)
                       : merge_shard_kvs(key_size, l0_kvs, l1_kvs, estimated_size, ret);
}

struct MergeScenario {
    size_t key_size;
    bool with_delete;
    MergeShardKVArena arena;
    std::vector<std::vector<KVRef>> l1_kvs;
    std::vector<KVRef> l0_kvs;
    ExpectedMap expected;

    MergeScenario(size_t ks, bool wd, size_t num_l1_layers, size_t reserve_hint = 0)
            : key_size(ks), with_delete(wd), l1_kvs(num_l1_layers) {
        if (reserve_hint > 0) {
            expected.reserve(reserve_hint);
        }
    }

    KVRef add_to(std::vector<KVRef>& dst, const std::string& key, uint64_t val,
                 std::optional<uint64_t> hash = std::nullopt) {
        KVRef ref = hash.has_value() ? arena.add(key, val, *hash) : arena.add(key, val);
        dst.push_back(ref);
        if (!with_delete && val == NullIndexValue) {
            expected.erase(key);
        } else {
            expected[key] = std::make_pair(ref.kv_pos, val);
        }
        return ref;
    }

    KVRef add_l1(size_t layer, const std::string& key, uint64_t val, std::optional<uint64_t> hash = std::nullopt) {
        return add_to(l1_kvs[layer], key, val, hash);
    }

    KVRef add_l0(const std::string& key, uint64_t val, std::optional<uint64_t> hash = std::nullopt) {
        return add_to(l0_kvs, key, val, hash);
    }

    void run_and_verify(size_t estimated_size, std::optional<size_t> expected_count = std::nullopt) {
        std::vector<KVRef> ret;
        ASSERT_OK(run_merge(key_size, with_delete, l0_kvs, l1_kvs, estimated_size, ret));
        if (expected_count.has_value()) {
            ASSERT_EQ(ret.size(), *expected_count);
        }
        ASSERT_EQ(ret.size(), expected.size());
        for (const auto& kv : ret) {
            if (key_size > 0) {
                ASSERT_EQ(kv.size, key_size + kIndexValueSize);
            } else {
                ASSERT_GE(kv.size, kIndexValueSize);
            }
            auto it = expected.find(kv_key(kv, key_size));
            ASSERT_NE(it, expected.end());
            ASSERT_EQ(kv.kv_pos, it->second.first);
            ASSERT_EQ(kv_val(kv, key_size), it->second.second);
            expected.erase(it);
        }
        ASSERT_TRUE(expected.empty());
    }
};

} // namespace

TEST(PersistentIndexMergeShardKvsTest, FixedAndVarLenUpsertDeleteReinsertAndCollisions) {
    struct ModeCase {
        size_t key_size;
        uint64_t shared_hash;
        std::string k_tombstone_l1_0;
        std::string k_multi_upsert;
        std::string k_deleted_l1;
        std::string k_deleted_reinsert;
        std::string k_deleted_l0;
        std::string k_long_survive;
        std::string k_collide_a;
        std::string k_collide_b;
        std::string k_collide_long;
    };

    const std::vector<ModeCase> cases = {
            {16, 0xdeadbeefcafebabeULL, make_key(16, 1), make_key(16, 2), make_key(16, 3), make_key(16, 4),
             make_key(16, 5), make_key(16, 6), make_key(16, 7), make_key(16, 8), make_key(16, 9)},
            {0, 0x123456789abcdef0ULL, "tombstone_base", "alpha", "alpha_0123456789", "reinsert_var_key",
             "delete_in_l0", "alpha_0123456789_0123456789_012345678", "col_a", "col_b", "col_a_longer_key"},
    };

    for (const auto& tc : cases) {
        MergeScenario s(tc.key_size, false, 2);
        // l1_kvs[0]: base layer with tombstone skip and same/different-length hash collisions
        s.add_l1(0, tc.k_tombstone_l1_0, NullIndexValue);
        s.add_l1(0, tc.k_multi_upsert, 100);
        s.add_l1(0, tc.k_deleted_l1, 200);
        s.add_l1(0, tc.k_deleted_reinsert, 300);
        s.add_l1(0, tc.k_deleted_l0, 350);
        s.add_l1(0, tc.k_long_survive, 360);
        s.add_l1(0, tc.k_collide_a, 400, tc.shared_hash);
        s.add_l1(0, tc.k_collide_b, 500, tc.shared_hash);
        s.add_l1(0, tc.k_collide_long, 600, tc.shared_hash);

        // l1_kvs[1]: intermediate layer upserts and deletes
        s.add_l1(1, tc.k_multi_upsert, 101);
        s.add_l1(1, tc.k_deleted_l1, NullIndexValue);
        s.add_l1(1, tc.k_deleted_reinsert, NullIndexValue);
        s.add_l1(1, tc.k_collide_a, 401, tc.shared_hash);

        // l0_kvs: newest layer upserts, reinserts, and deletes (including colliding key delete)
        s.add_l0(tc.k_multi_upsert, 102);
        s.add_l0(tc.k_deleted_reinsert, 302);
        s.add_l0(tc.k_deleted_l0, NullIndexValue);
        s.add_l0(tc.k_collide_b, NullIndexValue, tc.shared_hash);

        s.run_and_verify(16);
    }
}

TEST(PersistentIndexMergeShardKvsTest, WithDeleteRetainsTombstonesFixedAndVarLen) {
    for (size_t key_size : {size_t{16}, size_t{0}}) {
        MergeScenario s(key_size, true, 2);
        const std::string k_live_to_del = key_size == 16 ? make_key(16, 1) : "live_to_del";
        const std::string k_del_to_live = key_size == 16 ? make_key(16, 2) : "del_to_live_key_16";
        const std::string k_keep_del = key_size == 16 ? make_key(16, 3) : "stay_deleted";
        const std::string k_l1_del = key_size == 16 ? make_key(16, 4) : "l1_del_tombstone";

        s.add_l1(0, k_live_to_del, 111);
        s.add_l1(0, k_del_to_live, NullIndexValue);
        s.add_l1(0, k_keep_del, NullIndexValue);
        s.add_l1(0, k_l1_del, 333);
        s.add_l1(1, k_l1_del, NullIndexValue);
        s.add_l0(k_live_to_del, NullIndexValue);
        s.add_l0(k_del_to_live, 222);

        s.run_and_verify(8, 4);
    }
}

TEST(PersistentIndexMergeShardKvsTest, ShortEmptyAndHighLoadBoundary) {
    // Empty l0_kvs (L2 major compaction path) around prefetch distance boundary (0, 1, 15, 16, 17)
    for (size_t key_size : {size_t{16}, size_t{0}}) {
        for (bool with_delete : {false, true}) {
            for (size_t count : {size_t{0}, size_t{1}, size_t{15}, size_t{16}, size_t{17}}) {
                MergeScenario s(key_size, with_delete, 1);
                for (size_t i = 0; i < count; ++i) {
                    s.add_l1(0, make_key(key_size, i + 1), 1000 + i);
                }
                s.run_and_verify(count);
            }
        }
    }

    // Dispatch sweep across all fixed key-size buckets (17..121 step 8)
    for (size_t key_size = 17; key_size <= 121; key_size += 8) {
        for (bool with_delete : {false, true}) {
            MergeScenario s(key_size, with_delete, 1);
            s.add_l1(0, make_key(key_size, 1), 10);
            s.add_l0(make_key(key_size, 1), 20);
            s.run_and_verify(4);
        }
    }

    // Underestimated (0) and severely overestimated (500000) reserve size with 50 entries
    for (size_t estimated_size : {size_t{0}, size_t{500000}}) {
        MergeScenario s(16, false, 1);
        for (size_t i = 0; i < 50; ++i) {
            s.add_l1(0, make_key(16, i + 100), 2000 + i);
        }
        s.run_and_verify(estimated_size);
    }

    // High-load shard: 20,000 fixed-len keys (~85% load), 40% upserts, 5% deletes
    constexpr size_t kNumKeys = 20000;
    constexpr size_t kNumUpserts = 8000;
    constexpr size_t kNumDeletes = 1000;
    MergeScenario s(16, false, 1, kNumKeys);
    s.l1_kvs[0].reserve(kNumKeys);
    s.l0_kvs.reserve(kNumUpserts + kNumDeletes);
    for (size_t i = 0; i < kNumKeys; ++i) {
        s.add_l1(0, make_key(16, i), i + 1);
    }
    for (size_t i = 0; i < kNumUpserts; ++i) {
        s.add_l0(make_key(16, i), 100000 + i);
    }
    for (size_t i = kNumUpserts; i < kNumUpserts + kNumDeletes; ++i) {
        s.add_l0(make_key(16, i), NullIndexValue);
    }
    s.run_and_verify(kNumKeys, kNumKeys - kNumDeletes);
}

TEST(PersistentIndexMergeShardKvsTest, RepeatedUpsertsAtHighLoadPreserveLatestPos) {
    constexpr size_t kNumKeys = 14000;
    constexpr size_t kNumUpdated = 10000;
    constexpr size_t kNumExtraL1Layers = 4;

    for (size_t key_size : {size_t{16}, size_t{0}}) {
        for (bool with_delete : {false, true}) {
            MergeScenario s(key_size, with_delete, 1 + kNumExtraL1Layers, kNumKeys);
            s.l1_kvs[0].reserve(kNumKeys);
            for (size_t layer = 1; layer <= kNumExtraL1Layers; ++layer) {
                s.l1_kvs[layer].reserve(kNumUpdated);
            }
            s.l0_kvs.reserve(kNumUpdated);

            for (size_t i = 0; i < kNumKeys; ++i) {
                s.add_l1(0, make_key(key_size, i), i + 1);
            }
            for (size_t layer = 1; layer <= kNumExtraL1Layers; ++layer) {
                for (size_t i = 0; i < kNumUpdated; ++i) {
                    s.add_l1(layer, make_key(key_size, i), layer * 100000ULL + i + 1);
                }
            }
            for (size_t i = 0; i < kNumUpdated; ++i) {
                s.add_l0(make_key(key_size, i), (kNumExtraL1Layers + 1) * 100000ULL + i + 1);
            }
            s.run_and_verify(kNumKeys, kNumKeys);
        }
    }
}

TEST(PersistentIndexMergeShardKvsTest, LargeKeysAndSkewedReserveMatrix) {
    struct ReserveCase {
        size_t num_keys;
        size_t estimated_size;
    };
    const std::vector<ReserveCase> reserve_cases = {
            {2000, 10},   // underestimated
            {50, 500000}, // overestimated
    };

    // Exercises KeySize >= 64 second-cacheline prefetch branch and max fixed key size (128).
    for (size_t key_size : {size_t{64}, size_t{96}, size_t{128}}) {
        for (bool with_delete : {false, true}) {
            for (const auto& tc : reserve_cases) {
                MergeScenario s(key_size, with_delete, 2, tc.num_keys + 16);
                for (size_t i = 0; i < tc.num_keys; ++i) {
                    uint64_t v = (i % 10 == 9) ? NullIndexValue : (1000ULL + i);
                    s.add_l1(0, make_key(key_size, i), v);
                }
                const size_t l1_upsert_end = tc.num_keys / 3;
                const size_t l1_delete_end = l1_upsert_end + tc.num_keys / 5;
                for (size_t i = 0; i < l1_upsert_end; ++i) {
                    s.add_l1(1, make_key(key_size, i), 100000ULL + i);
                }
                for (size_t i = l1_upsert_end; i < l1_delete_end; ++i) {
                    s.add_l1(1, make_key(key_size, i), NullIndexValue);
                }
                for (size_t i = 0; i < tc.num_keys / 5; ++i) {
                    s.add_l0(make_key(key_size, i), 200000ULL + i);
                }
                for (size_t i = l1_upsert_end; i < l1_upsert_end + (l1_delete_end - l1_upsert_end) / 2; ++i) {
                    s.add_l0(make_key(key_size, i), 300000ULL + i);
                }
                const size_t l0_delete_end = std::min(tc.num_keys, l1_delete_end + tc.num_keys / 10);
                for (size_t i = l1_delete_end; i < l0_delete_end; ++i) {
                    s.add_l0(make_key(key_size, i), NullIndexValue);
                }
                for (size_t i = 0; i < 8; ++i) {
                    s.add_l0(make_key(key_size, tc.num_keys + i), 400000ULL + i);
                }
                s.run_and_verify(tc.estimated_size);
            }
        }
    }
}

TEST(PersistentIndexMergeShardKvsTest, ComputeMergeReserveSizeAndSkewedLayers) {
    struct ReserveExpectCase {
        size_t l0_size;
        std::vector<size_t> l1_sizes;
        size_t estimated_size;
        size_t expected_reserve;
    };
    const std::vector<ReserveExpectCase> reserve_table = {
            {0, {0, 500}, 0, 500},
            {50, {10, 500, 120}, 200, 500},
            {50, {10, 500, 120}, 520, 520},
            {50, {10, 500, 120}, 10000, 680},
            {0, {0}, 100, 0},
            {10, {20}, 25, 25},
    };
    for (const auto& tc : reserve_table) {
        std::vector<KVRef> l0_kvs(tc.l0_size);
        std::vector<std::vector<KVRef>> l1_kvs(tc.l1_sizes.size());
        for (size_t i = 0; i < tc.l1_sizes.size(); ++i) {
            l1_kvs[i].resize(tc.l1_sizes[i]);
        }
        ASSERT_EQ(compute_merge_reserve_size(l0_kvs, l1_kvs, tc.estimated_size), tc.expected_reserve);
    }

    // Skewed layers (empty l1_kvs[0], populated l1_kvs[1], estimated_size == 0) across boundary sizes 1, 8, and 0
    // (var-len includes empty key at exact kv.size == kIndexValueSize == 8).
    for (size_t key_size : {size_t{1}, size_t{8}, size_t{0}}) {
        const size_t num_keys = key_size == 1 ? 256 : 500;
        for (bool with_delete : {false, true}) {
            MergeScenario s(key_size, with_delete, 2, num_keys);
            auto key_at = [key_size](size_t idx) {
                return (key_size == 0 && idx == 0) ? std::string() : make_key(key_size, idx);
            };
            for (size_t i = 0; i < num_keys; ++i) {
                KVRef ref = s.add_l1(1, key_at(i), 1000ULL + i);
                if (key_size == 0 && i == 0) {
                    ASSERT_EQ(ref.size, kIndexValueSize);
                }
            }
            for (size_t i = 0; i < 32; ++i) {
                s.add_l0(key_at(i), 50000ULL + i);
            }
            for (size_t i = 32; i < 48; ++i) {
                s.add_l0(key_at(i), NullIndexValue);
            }
            s.run_and_verify(0);
        }
    }
}

TEST(PersistentIndexMergeShardKvsTest, ErrorHandlingAndInvalidInputs) {
    auto expect_internal_error = [](size_t key_size, std::vector<KVRef> l0_kvs,
                                    std::vector<std::vector<KVRef>> l1_kvs) {
        for (bool with_delete : {false, true}) {
            std::vector<KVRef> ret;
            Status st = run_merge(key_size, with_delete, l0_kvs, l1_kvs, 8, ret);
            ASSERT_FALSE(st.ok());
            ASSERT_TRUE(st.is_internal_error()) << st.to_string();
        }
    };

    // 1. Unsupported key_size (> 128)
    for (size_t unsupported_key_size : {size_t{129}, size_t{256}}) {
        expect_internal_error(unsupported_key_size, {}, std::vector<std::vector<KVRef>>(1));
    }

    // 2. Empty l1_kvs across fixed-len and var-len paths
    for (size_t key_size : {size_t{1}, size_t{16}, size_t{64}, size_t{0}}) {
        expect_internal_error(key_size, {}, {});
    }

    // 3. Invalid var-len kv.size < kIndexValueSize in l1_kvs[0], l1_kvs[1], and l0_kvs
    uint8_t buf[kIndexValueSize] = {};
    for (uint16_t bad_size : {uint16_t{0}, uint16_t{4}}) {
        const KVRef bad_kv(buf, 0x12345678ULL, bad_size);
        expect_internal_error(0, {}, {{bad_kv}});
        expect_internal_error(0, {}, {{}, {bad_kv}});
        expect_internal_error(0, {bad_kv}, {{}});
    }

    // 4. Duplicate key in l1_kvs[0] for fixed-len and var-len
    for (size_t key_size : {size_t{16}, size_t{0}}) {
        MergeShardKVArena arena;
        const std::string dup_key = key_size == 16 ? make_key(16, 42) : "dup_var_key_42";
        std::vector<std::vector<KVRef>> l1_kvs = {{arena.add(dup_key, 10), arena.add(dup_key, 20)}};
        std::vector<KVRef> l0_kvs;
        std::vector<KVRef> ret;

#ifdef NDEBUG
        Status st = merge_shard_kvs(key_size, l0_kvs, l1_kvs, 8, ret);
        ASSERT_FALSE(st.ok());
        ASSERT_TRUE(st.is_internal_error()) << st.to_string();
#else
        ScopedDeathTestStyle death_test_style;
        ASSERT_DEATH({ (void)merge_shard_kvs(key_size, l0_kvs, l1_kvs, 8, ret); }, "duplicate key found");
#endif
    }
}

} // namespace starrocks
