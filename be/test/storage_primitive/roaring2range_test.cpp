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

#include "storage_primitive/roaring2range.h"

#include <gtest/gtest.h>

#include <random>

#include "common/config_rowset_fwd.h"

namespace starrocks {

class Roaring2rangeTest : public testing::Test {
protected:
    void TearDown() override { config::enable_roaring_container_walk = _saved_walk; }

private:
    const bool _saved_walk = config::enable_roaring_container_walk;
};

namespace {

// Rows below |n| in every container shape: sparse values (array), dense chunks (bitset), spans that cross
// container and word boundaries (run after runOptimize), and values at the edges of containers and words.
Roaring random_bitmap(std::mt19937_64& rng, uint32_t n) {
    Roaring r;
    std::uniform_int_distribution<uint32_t> any(0, n - 1);
    const uint32_t chunks = (n + 65535) / 65536;
    const int shapes = rng() % 16;
    if (shapes & 1) {
        for (int i = 0, k = rng() % 3000; i < k; ++i) {
            r.add(any(rng));
        }
    }
    if (shapes & 2) {
        for (int i = 0, k = 1 + rng() % 3; i < k; ++i) {
            const uint32_t base = (rng() % chunks) * 65536;
            std::bernoulli_distribution set(0.1 + (rng() % 80) / 100.0);
            for (uint64_t v = base; v < std::min<uint64_t>(n, base + 65536ULL); ++v) {
                if (set(rng)) {
                    r.add(static_cast<uint32_t>(v));
                }
            }
        }
    }
    if (shapes & 4) {
        for (int i = 0, k = 1 + rng() % 100; i < k; ++i) {
            const uint32_t s = rng() % 3 == 0 ? (rng() % chunks) * 65536 + 65536 - rng() % 64 : any(rng);
            const uint64_t e = std::min<uint64_t>(n, uint64_t(s) + 1 + rng() % (rng() % 4 == 0 ? 200000 : 300));
            if (s < e) {
                r.addRange(s, e);
            }
        }
    }
    if (shapes & 8) {
        for (uint32_t v : {0u, 63u, 64u, 65535u, 65536u, 131071u, 131072u, n / 2, n - 1}) {
            if (v < n) {
                r.add(v);
            }
        }
    }
    if (rng() % 2) {
        r.runOptimize();
    }
    return r;
}

} // namespace

// Each container type on its own, and ranges that continue across a container or a 64-bit word boundary.
TEST_F(Roaring2rangeTest, test_roaring2range_container_types) {
    config::enable_roaring_container_walk = true;
    // array container
    Roaring array;
    for (uint32_t v : {5, 6, 7, 9, 65539, 65540}) {
        array.add(v);
    }
    ASSERT_EQ("([5,8), [9,10), [65539,65541))", roaring2range(array).to_string());

    // run container, and a run ending where the next container starts
    Roaring run;
    run.addRange(10, 20);
    run.addRange(65530, 65536);
    run.addRange(65536, 65540);
    run.runOptimize();
    ASSERT_EQ("([10,20), [65530,65540))", roaring2range(run).to_string());

    // bitset container: runs inside a word, across words, up to the last bit of the container, and on into the
    // next container
    Roaring bitset;
    for (uint32_t v = 0; v < 65536; v += 2) {
        bitset.add(v);
    }
    bitset.addRange(60, 70);
    bitset.addRange(65500, 65536);
    bitset.add(65536);
    ASSERT_EQ(roaring2range_general(bitset).to_string(), roaring2range(bitset).to_string());
    ASSERT_EQ(Range<>(65500, 65537), roaring2range(bitset)[roaring2range(bitset).size() - 1]);

    // a full bitset container followed by a run container
    Roaring full;
    for (uint32_t v = 0; v < 65536; ++v) {
        full.add(v);
    }
    full.addRange(65536, 70000);
    ASSERT_EQ("([0,70000))", roaring2range(full).to_string());
    ASSERT_EQ("([100,150))", roaring2range(full, 100, 50).to_string());
    ASSERT_EQ("([65530,65546))", roaring2range(full, 65530, 16).to_string());
}

// Copy-on-write copies share their containers; the conversion must unwrap them.
TEST_F(Roaring2rangeTest, test_roaring2range_shared_containers) {
    config::enable_roaring_container_walk = true;
    Roaring src;
    src.addRange(1, 1000);
    for (uint32_t v = 70000; v < 130000; v += 3) {
        src.add(v);
    }
    src.add(200000);
    src.setCopyOnWrite(true);
    Roaring copy(src);
    ASSERT_EQ(roaring2range_general(src).to_string(), roaring2range(copy).to_string());
    ASSERT_EQ(roaring2range_general(src, 70000, 77).to_string(), roaring2range(copy, 70000, 77).to_string());
}

// Random bitmaps of every container mix: the container walk against roaring2range_general, both overloads.
TEST_F(Roaring2rangeTest, test_roaring2range_random_against_general) {
    config::enable_roaring_container_walk = true;
    std::mt19937_64 rng(20261201);
    for (int it = 0; it < 300; ++it) {
        const uint32_t n = 1 + rng() % 1000000;
        Roaring bitmap = random_bitmap(rng, n);
        ASSERT_EQ(roaring2range_general(bitmap), roaring2range(bitmap)) << "iteration " << it;
        for (int k = 0; k < 8; ++k) {
            const uint32_t start = rng() % (n + 10);
            const uint32_t size = rng() % 4 == 0 ? rng() % 10 : rng() % (n + 10);
            ASSERT_EQ(roaring2range_general(bitmap, start, size), roaring2range(bitmap, start, size))
                    << "iteration " << it << " start " << start << " size " << size;
        }
    }
}

TEST_F(Roaring2rangeTest, test_roaring2range) {
    // the same output with the container walk on and off
    for (bool walk : {true, false}) {
        config::enable_roaring_container_walk = walk;
        Roaring roaring_1;
        auto ret_1 = roaring2range(roaring_1);
        ASSERT_EQ(ret_1.to_string(), "()");

        Roaring roaring_2;
        roaring_2.addRange(1, 10);
        auto ret_2 = roaring2range(roaring_2);
        ASSERT_EQ(ret_2.to_string(), "([1,10))");

        Roaring roaring_3;
        roaring_3.addRange(1, 10);
        roaring_3.addRange(15, 20);
        auto ret_3 = roaring2range(roaring_3);
        ASSERT_EQ(ret_3.to_string(), "([1,10), [15,20))");

        Roaring roaring_4;
        roaring_4.addRange(1, 300);
        roaring_4.addRange(400, 500);
        roaring_4.addRange(600, 1000);
        auto ret_4 = roaring2range(roaring_4);
        ASSERT_EQ(ret_4.to_string(), "([1,300), [400,500), [600,1000))");

        Roaring roaring_5;
        roaring_5.addRange(1, 257);
        auto ret_5 = roaring2range(roaring_5);
        ASSERT_EQ(ret_5.to_string(), "([1,257))");
    }
}

TEST_F(Roaring2rangeTest, test_roaring2range_with_start) {
    // the same output with the container walk on and off
    for (bool walk : {true, false}) {
        config::enable_roaring_container_walk = walk;
        Roaring roaring_1;
        auto ret_1 = roaring2range(roaring_1, 1, 10);
        ASSERT_EQ(ret_1.to_string(), "()");

        Roaring roaring_2;
        roaring_2.addRange(1, 10);
        auto ret_2_1 = roaring2range(roaring_2, 1, 20);
        ASSERT_EQ(ret_2_1.to_string(), "([1,10))");
        auto ret_2_2 = roaring2range(roaring_2, 1, 5);
        ASSERT_EQ(ret_2_2.to_string(), "([1,6))");
        auto ret_2_3 = roaring2range(roaring_2, 3, 5);
        ASSERT_EQ(ret_2_3.to_string(), "([3,8))");

        Roaring roaring_3;
        roaring_3.addRange(1, 10);
        roaring_3.addRange(15, 20);
        auto ret_3_1 = roaring2range(roaring_3, 1, 80);
        ASSERT_EQ(ret_3_1.to_string(), "([1,10), [15,20))");
        auto ret_3_2 = roaring2range(roaring_3, 1, 12);
        ASSERT_EQ(ret_3_2.to_string(), "([1,10), [15,18))");
        auto ret_3_3 = roaring2range(roaring_3, 16, 2);
        ASSERT_EQ(ret_3_3.to_string(), "([16,18))");

        Roaring roaring_4;
        roaring_4.addRange(1, 300);
        roaring_4.addRange(400, 500);
        roaring_4.addRange(600, 1000);
        auto ret_4_1 = roaring2range(roaring_4, 1, 2000);
        ASSERT_EQ(ret_4_1.to_string(), "([1,300), [400,500), [600,1000))");
        auto ret_4_2 = roaring2range(roaring_4, 450, 30);
        ASSERT_EQ(ret_4_2.to_string(), "([450,480))");
        auto ret_4_3 = roaring2range(roaring_4, 450, 200);
        ASSERT_EQ(ret_4_3.to_string(), "([450,500), [600,750))");
        auto ret_4_4 = roaring2range(roaring_4, 2000, 200);
        ASSERT_EQ(ret_4_4.to_string(), "()");

        Roaring roaring_5;
        roaring_5.addRange(1, 257);
        auto ret_5 = roaring2range(roaring_5, 1, 300);
        ASSERT_EQ(ret_5.to_string(), "([1,257))");
    }
}

} // namespace starrocks
