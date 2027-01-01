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

// This file is based on code available under the Apache license here:
//   https://github.com/apache/incubator-doris/blob/master/be/test/util/tdigest_test.cpp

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

#include "util/tdigest.h"

#include <gtest/gtest.h>

#include <cmath>
#include <cstring>
#include <random>

#include "common/logging.h"

namespace starrocks {

class TDigestTest : public ::testing::Test {
protected:
    // You can remove any or all of the following functions if its body
    // is empty.
    TDigestTest() {
        // You can do set-up work for each test here.
    }

    ~TDigestTest() override {
        // You can do clean-up work that doesn't throw exceptions here.
    }

    // If the constructor and destructor are not enough for setting up
    // and cleaning up each test, you can define the following methods:

    void SetUp() override {
        // Code here will be called immediately after the constructor (right
        // before each test).
    }

    void TearDown() override {
        // Code here will be called immediately after each test (right
        // before the destructor).
    }

    static void SetUpTestCase() {}

    // Objects declared here can be used by all tests in the test case for Foo.
};

static double quantile(const double q, const std::vector<double>& values) {
    double q1;
    if (values.size() == 0) {
        q1 = NAN;
    } else if (q == 1 || values.size() == 1) {
        q1 = values[values.size() - 1];
    } else {
        auto index = q * values.size();
        if (index < 0.5) {
            q1 = values[0];
        } else if (values.size() - index < 0.5) {
            q1 = values[values.size() - 1];
        } else {
            index -= 0.5;
            const int intIndex = static_cast<int>(index);
            q1 = values[intIndex + 1] * (index - intIndex) + values[intIndex] * (intIndex + 1 - index);
        }
    }
    return q1;
}

TEST_F(TDigestTest, CrashAfterMerge) {
    TDigest digest(1000);
    std::uniform_real_distribution<> reals(0.0, 1.0);
    std::random_device gen;
    for (int i = 0; i < 100000; i++) {
        digest.add(reals(gen));
    }
    digest.compress();

    TDigest digest2(1000);
    digest2.merge(&digest);
    digest2.quantile(0.5);
}

TEST_F(TDigestTest, EmptyDigest) {
    TDigest digest(100);
    EXPECT_EQ(0, digest.processed().size());
}

TEST_F(TDigestTest, SingleValue) {
    TDigest digest(100);
    std::random_device gen;
    std::uniform_real_distribution<> dist(0, 1000);
    const auto value = dist(gen);
    digest.add(value);
    std::uniform_real_distribution<> dist2(0, 1.0);
    const double q = dist2(gen);
    EXPECT_NEAR(value, digest.quantile(0.0), 0.001f);
    EXPECT_NEAR(value, digest.quantile(q), 0.001f);
    EXPECT_NEAR(value, digest.quantile(1.0), 0.001f);
}

TEST_F(TDigestTest, FewValues) {
    // When there are few values in the tree, quantiles should be exact
    TDigest digest(1000);

    std::random_device gen;
    std::uniform_real_distribution<> reals(0.0, 100.0);
    std::uniform_int_distribution<> dist(0, 10);
    std::uniform_int_distribution<> bools(0, 1);
    std::uniform_real_distribution<> qvalue(0.0, 1.0);

    const auto length = 10; //dist(gen);

    std::vector<double> values;
    values.reserve(length);
    for (int i = 0; i < length; ++i) {
        auto const value = (i == 0 || bools(gen)) ? reals(gen) : values[i - 1];
        digest.add(value);
        values.push_back(value);
    }
    std::sort(values.begin(), values.end());
    digest.compress();

    EXPECT_EQ(digest.processed().size(), values.size());

    std::vector<double> testValues{0.0, 1.0e-10, qvalue(gen), 0.5, 1.0 - 1e-10, 1.0};
    for (auto q : testValues) {
        double q1 = quantile(q, values);
        auto q2 = digest.quantile(q);
        if (std::isnan(q1)) {
            EXPECT_TRUE(std::isnan(q2));
        } else {
            EXPECT_NEAR(q1, q2, 0.03) << "q = " << q;
        }
    }
}

TEST_F(TDigestTest, MoreThan2BValues) {
    TDigest digest(1000);

    std::random_device gen;
    std::uniform_real_distribution<> reals(0.0, 1.0);
    for (int i = 0; i < 1000; ++i) {
        const double next = reals(gen);
        digest.add(next);
    }
    for (int i = 0; i < 10; ++i) {
        const double next = reals(gen);
        const auto count = 1L << 28;
        digest.add(next, count);
    }
    EXPECT_EQ(static_cast<long>(1000 + float(10L * (1 << 28))), digest.totalWeight());
    EXPECT_GT(digest.totalWeight(), std::numeric_limits<int32_t>::max());
    std::vector<double> quantiles{0, 0.1, 0.5, 0.9, 1, reals(gen)};
    std::sort(quantiles.begin(), quantiles.end());
    auto prev = std::numeric_limits<double>::lowest();
    for (double q : quantiles) {
        const double v = digest.quantile(q);
        EXPECT_GE(v, prev) << "q = " << q;
        prev = v;
    }
}

TEST_F(TDigestTest, MergeTest) {
    TDigest digest1(1000);
    TDigest digest2(1000);

    digest2.add(std::vector<const TDigest*>{&digest1});
}

<<<<<<< HEAD:be/test/util/tdigest_test.cpp
=======
TEST_F(TDigestTest, RepeatedUnprocessedMergesAndSerialization) {
    TDigest merged(1000);
    TDigest direct(1000);
    // Cross the unprocessed limit twice, leaving both processed and unprocessed centroids.
    for (int i = 0; i < 20001; ++i) {
        const Value value = (i * 7919) % 100003;
        const Weight weight = i % 3 + 1;
        TDigest input;
        input.add(value, weight);
        merged.merge(&input);
        direct.add(value, weight);
    }
    ASSERT_FALSE(merged.processed().empty());
    ASSERT_FALSE(merged.unprocessed().empty());
    EXPECT_EQ(direct.totalWeight(), merged.totalWeight());

    std::vector<uint8_t> bytes(merged.serialize_size());
    merged.serialize(bytes.data());
    TDigest restored(Slice(bytes.data(), bytes.size()));
    EXPECT_EQ(merged.totalWeight(), restored.totalWeight());
    for (Value q : {0.0f, 0.1f, 0.5f, 0.9f, 1.0f}) {
        EXPECT_FLOAT_EQ(direct.quantile(q), merged.quantile(q));
        EXPECT_FLOAT_EQ(direct.quantile(q), restored.quantile(q));
    }
    for (Value x : {0.0f, 10000.0f, 50000.0f, 90000.0f, 100003.0f}) {
        EXPECT_FLOAT_EQ(direct.cdf(x), merged.cdf(x));
        EXPECT_FLOAT_EQ(direct.cdf(x), restored.cdf(x));
    }
}

TEST_F(TDigestTest, UnprocessedMergePreservesProcessedQueries) {
    TDigest digest(1000);
    for (Value value : {0.0f, 10.0f, 20.0f}) {
        digest.add(value);
    }
    digest.compress();
    const Value median = digest.quantileProcessed(0.5);
    const Value cdf = digest.cdfProcessed(10);

    TDigest input;
    input.add(30);
    input.add(40);
    digest.merge(&input);
    EXPECT_FLOAT_EQ(median, digest.quantileProcessed(0.5));
    EXPECT_FLOAT_EQ(cdf, digest.cdfProcessed(10));
    EXPECT_EQ(5, digest.totalWeight());
    EXPECT_FLOAT_EQ(20, digest.quantile(0.5));

    TDigest empty;
    digest.merge(&empty);
    EXPECT_FLOAT_EQ(20, digest.quantileProcessed(0.5));
    EXPECT_EQ(5, digest.totalWeight());
}

TEST_F(TDigestTest, MixedProcessedAndUnprocessedMerges) {
    std::vector<TDigest> inputs(3);
    inputs[0].add(10);
    inputs[0].compress();
    inputs[1].add(20);
    inputs[1].add(30);
    inputs[2].add(40);
    inputs[2].compress();
    inputs[2].add(50);

    TDigest merged;
    TDigest batched;
    for (const auto& input : inputs) {
        merged.merge(&input);
        batched.add(std::vector<const TDigest*>{&input});
        EXPECT_EQ(batched.totalWeight(), merged.totalWeight());
        EXPECT_FLOAT_EQ(batched.quantileProcessed(0.5), merged.quantileProcessed(0.5));
        EXPECT_FLOAT_EQ(batched.cdfProcessed(25), merged.cdfProcessed(25));
    }
    EXPECT_EQ(5, merged.totalWeight());
    for (Value q : {0.0f, 0.1f, 0.5f, 0.9f, 1.0f}) {
        EXPECT_FLOAT_EQ(batched.quantile(q), merged.quantile(q));
    }
}

// Every byte of serialize_size() is written: the result does not depend on what the buffer held before.
TEST_F(TDigestTest, SerializeWritesEveryByte) {
    TDigest digest(100);
    for (int i = 0; i < 50; ++i) {
        digest.add(static_cast<Value>(i));
    }
    for (bool processed : {false, true}) {
        if (processed) {
            digest.compress();
        }
        std::vector<uint8_t> zeros(digest.serialize_size(), 0);
        std::vector<uint8_t> garbage(digest.serialize_size(), 0xAB);
        EXPECT_EQ(digest.serialize_size(), digest.serialize(zeros.data()));
        EXPECT_EQ(digest.serialize_size(), digest.serialize(garbage.data()));
        EXPECT_EQ(zeros, garbage) << "processed=" << processed;
    }
}

static std::vector<uint8_t> serialize_digest(const TDigest& digest) {
    std::vector<uint8_t> bytes(digest.serialize_size());
    digest.serialize(bytes.data());
    return bytes;
}

TEST_F(TDigestTest, QuantileStaysInBoundsWhenWeightsDisagree) {
    TDigest digest(1000);
    for (int i = 1; i <= 10; ++i) {
        digest.add(static_cast<Value>(i));
    }
    digest.compress();
    const std::vector<uint8_t> bytes = serialize_digest(digest);
    const size_t processed_weight_offset = 3 * sizeof(Value) + 2 * sizeof(Index);

    const auto quantile_with_weight = [&](Value weight) {
        std::vector<uint8_t> corrupted = bytes;
        memcpy(corrupted.data() + processed_weight_offset, &weight, sizeof(weight));
        TDigest restored;
        EXPECT_TRUE(restored.deserialize(reinterpret_cast<const char*>(corrupted.data()), corrupted.size()));
        return restored.quantile(0.5);
    };
    EXPECT_FLOAT_EQ(5.5, quantile_with_weight(10));
    EXPECT_FLOAT_EQ(10, quantile_with_weight(1e9));
    EXPECT_FLOAT_EQ(1, quantile_with_weight(NAN));
}

TEST_F(TDigestTest, UnprocessedMergeSerializesLikeBatchedAdd) {
    // Merging an empty digest into a fresh one must still initialize cumulative weights.
    {
        TDigest merged;
        TDigest batched;
        TDigest empty;
        merged.merge(&empty);
        batched.add(std::vector<const TDigest*>{&empty});
        EXPECT_EQ(batched.serialize_size(), merged.serialize_size());
        EXPECT_EQ(serialize_digest(batched), serialize_digest(merged));
    }

    std::vector<TDigest> inputs(4);
    inputs[0].add(10);
    inputs[1].add(20);
    inputs[1].add(30);
    inputs[2].add(40);
    inputs[2].compress();
    inputs[2].add(50);
    inputs[3].add(60);

    TDigest merged;
    TDigest batched;
    for (const auto& input : inputs) {
        merged.merge(&input);
        batched.add(std::vector<const TDigest*>{&input});
        EXPECT_EQ(batched.serialize_size(), merged.serialize_size());
        EXPECT_EQ(serialize_digest(batched), serialize_digest(merged));
    }
}

TEST_F(TDigestTest, UnprocessedMergeBoundsReallocation) {
    TDigest digest(10000);
    TDigest input;
    input.add(1);

    size_t reallocations = 0;
    const Centroid* data = digest.unprocessed().data();
    for (int i = 0; i < 5000; ++i) {
        digest.merge(&input);
        if (digest.unprocessed().data() != data) {
            ++reallocations;
            data = digest.unprocessed().data();
        }
    }
    EXPECT_EQ(5000, digest.unprocessed().size());
    EXPECT_LT(reallocations, 50);
}

>>>>>>> 2e048a6 ([BugFix] Fix negative weights, unchecked digest bytes and memory accounting in percentile_approx (#89250)):be/test/types/tdigest_test.cpp
TEST_F(TDigestTest, TestSorted) {
    TDigest digest(1000);
    std::uniform_real_distribution<> reals(0.0, 1.0);
    std::uniform_int_distribution<> ints(0, 10);

    std::random_device gen;
    for (int i = 0; i < 10000; ++i) {
        digest.add(reals(gen), 1 + ints(gen));
    }
    digest.compress();
    Centroid previous(0, 0);
    for (auto centroid : digest.processed()) {
        if (previous.weight() != 0) {
            CHECK_LE(previous.mean(), centroid.mean());
        }
        previous = centroid;
    }
}

TEST_F(TDigestTest, ExtremeQuantiles) {
    TDigest digest(1000);
    // t-digest shouldn't merge extreme nodes, but let's still test how it would
    // answer to extreme quantiles in that case ('extreme' in the sense that the
    // quantile is either before the first node or after the last one)

    digest.add(10, 3);
    digest.add(20, 1);
    digest.add(40, 5);
    // this group tree is roughly equivalent to the following sorted array:
    // [ ?, 10, ?, 20, ?, ?, 50, ?, ? ]
    // and we expect it to compute approximate missing values:
    // [ 5, 10, 15, 20, 30, 40, 50, 60, 70]
    std::vector<double> values{5.0, 10.0, 15.0, 20.0, 30.0, 35.0, 40.0, 45.0, 50.0};
    std::vector<double> quantiles{1.5 / 9.0, 3.5 / 9.0, 6.5 / 9.0};
    for (auto q : quantiles) {
        EXPECT_NEAR(quantile(q, values), digest.quantile(q), 0.01) << "q = " << q;
    }
}

TEST_F(TDigestTest, Montonicity) {
    TDigest digest(1000);
    std::uniform_real_distribution<> reals(0.0, 1.0);
    std::random_device gen;
    for (int i = 0; i < 100000; i++) {
        digest.add(reals(gen));
    }

    double lastQuantile = -1;
    double lastX = -1;
    for (double z = 0; z <= 1; z += 1e-5) {
        double x = digest.quantile(z);
        EXPECT_GE(x, lastX);
        lastX = x;

        double q = digest.cdf(z);
        EXPECT_GE(q, lastQuantile);
        lastQuantile = q;
    }
}

} // namespace starrocks
