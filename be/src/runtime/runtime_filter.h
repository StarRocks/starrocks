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

#pragma once

#include <cmath>
#include <limits>
#include <mutex>
#include <numeric>
#include <sstream>
#include <type_traits>

#include "base/hash/hash_std.hpp"
#include "column/chunk.h"
#include "column/column_hash.h"
#include "column/column_helper.h"
#include "column/column_sorter_comparator.h"
#include "column/const_column.h"
#include "column/nullable_column.h"
#include "column/runtime_type_traits.h"
#include "column/vectorized_fwd.h"
#include "common/global_types.h"
#include "common/object_pool.h"
#include "gen_cpp/PlanNodes_types.h"
#include "gen_cpp/Types_types.h"
#include "runtime/bucket_aware_partition.h"
#include "runtime/runtime_filter_layout.h"
#include "types/logical_type.h"

namespace starrocks {
// 0x1. initial global runtime filter impl
// 0x2. change simd-block-filter hash function.
// 0x3. Fix serialize problem
// 0x4. Support multiple different filters.
inline const constexpr uint8_t RF_VERSION = 0x2; // deprecated
// Serialize format: RF_VERSION (1B) | RuntimeFilter(LogicalType | other content)
inline const constexpr uint8_t RF_VERSION_V2 = 0x3;
// Serialize format: RF_VERSION (1B) | RuntimeFilterType (1B) | RuntimeFilter(LogicalType | other content)
inline const constexpr uint8_t RF_VERSION_V3 = 0x4;
enum class RuntimeFilterSerializeType : uint8_t {
    NONE = 0,
    EMPTY_FILTER = 1,
    BLOOM_FILTER = 2,
    BITSET_FILTER = 3,
    IN_FILTER = 4,
    UNKNOWN_FILTER,
};
static_assert(sizeof(RF_VERSION_V3) == sizeof(RF_VERSION));
static_assert(sizeof(RF_VERSION_V3) == sizeof(RF_VERSION_V2));
inline const constexpr int32_t RF_VERSION_SZ = sizeof(RF_VERSION_V3);

static constexpr uint32_t SALT[8] = {0x47b6137b, 0x44974d91, 0x8824ad5b, 0xa2b7289d,
                                     0x705495c7, 0x2df1424b, 0x9efc4947, 0x5c6bfb31};

inline std::string to_string(RuntimeFilterSerializeType type) {
    switch (type) {
    case RuntimeFilterSerializeType::EMPTY_FILTER:
        return "EmptyFilter";
    case RuntimeFilterSerializeType::BLOOM_FILTER:
        return "BloomFilter";
    case RuntimeFilterSerializeType::BITSET_FILTER:
        return "BitsetFilter";
    case RuntimeFilterSerializeType::IN_FILTER:
        return "InFilter";
    case RuntimeFilterSerializeType::NONE:
    default:
        return "None";
    }
}

// Modify from https://github.com/FastFilter/fastfilter_cpp/blob/master/src/bloom/simd-block.h
// This is avx2 simd implementation for paper <<Cache-, Hash- and Space-Efficient Bloom Filters>>
class SimdBlockFilter {
public:
    // The filter is divided up into Buckets:
    static constexpr int BITS_SET_PER_BLOCK = 8;
    using Bucket = uint32_t[BITS_SET_PER_BLOCK];
    static constexpr size_t MINIMUM_ELEMENT_NUM = 1UL;

    SimdBlockFilter() = default;

    ~SimdBlockFilter() noexcept {
        if (_directory) free(_directory);
    }

    SimdBlockFilter(const SimdBlockFilter& bf) = delete;
    SimdBlockFilter(SimdBlockFilter&& bf) noexcept;

    void init(size_t nums);

    void insert_hash(const uint64_t hash) noexcept {
        const uint32_t bucket_idx = hash & _directory_mask;
#ifdef __AVX2__
        const __m256i mask = make_mask(hash >> _log_num_buckets);
        __m256i* const bucket = &reinterpret_cast<__m256i*>(_directory)[bucket_idx];
        _mm256_store_si256(bucket, _mm256_or_si256(*bucket, mask));
#elif defined(__ARM_NEON)
        uint32x4_t masks[2];
        make_mask(hash >> _log_num_buckets, masks);
        uint32x4_t directory_1 = vld1q_u32(&_directory[bucket_idx][0]);
        uint32x4_t directory_2 = vld1q_u32(&_directory[bucket_idx][4]);
        directory_1 = vorrq_u32(directory_1, masks[0]);
        directory_2 = vorrq_u32(directory_2, masks[1]);
        vst1q_u32(&_directory[bucket_idx][0], directory_1);
        vst1q_u32(&_directory[bucket_idx][4], directory_2);
#else
        uint32_t masks[BITS_SET_PER_BLOCK];
        make_mask(hash >> _log_num_buckets, masks);
        for (int i = 0; i < BITS_SET_PER_BLOCK; ++i) {
            _directory[bucket_idx][i] |= masks[i];
        }
#endif
    }

    bool test_hash(const uint64_t hash) const noexcept {
        if (UNLIKELY(_directory == nullptr)) {
            DCHECK(false) << "unexpected test_hash on cleared bf";
            return true;
        }

        const uint32_t bucket_idx = hash & _directory_mask;
#ifdef __AVX2__
        const __m256i mask = make_mask(hash >> _log_num_buckets);
        const __m256i bucket = reinterpret_cast<__m256i*>(_directory)[bucket_idx];
        // We should return true if 'bucket' has a one wherever 'mask' does. _mm256_testc_si256
        // takes the negation of its first argument and ands that with its second argument. In
        // our case, the result is zero everywhere iff there is a one in 'bucket' wherever
        // 'mask' is one. testc returns 1 if the result is 0 everywhere and returns 0 otherwise.
        return _mm256_testc_si256(bucket, mask);
#elif defined(__ARM_NEON)
        uint32x4_t masks[2];

        uint32x4_t directory_1 = vld1q_u32(&_directory[bucket_idx][0]);
        uint32x4_t directory_2 = vld1q_u32(&_directory[bucket_idx][4]);

        make_mask(hash >> _log_num_buckets, masks);
        uint32x4_t out_1 = vbicq_u32(masks[0], directory_1);
        uint32x4_t out_2 = vbicq_u32(masks[1], directory_2);
        out_1 = vorrq_u32(out_1, out_2);
        uint32x2_t low_1 = vget_low_u32(out_1);
        uint32x2_t high_1 = vget_high_u32(out_1);
        low_1 = vorr_u32(low_1, high_1);
        uint32_t res = vget_lane_u32(low_1, 0) | vget_lane_u32(low_1, 1);
        return !(res);
#else
        uint32_t masks[BITS_SET_PER_BLOCK];
        make_mask(hash >> _log_num_buckets, masks);
        for (int i = 0; i < BITS_SET_PER_BLOCK; ++i) {
            if ((_directory[bucket_idx][i] & masks[i]) == 0) {
                return false;
            }
        }
        return true;
#endif
    }

    size_t max_serialized_size() const;
    size_t serialize(uint8_t* data) const;
    size_t deserialize(const uint8_t* data);
    void merge(const SimdBlockFilter& bf);
    bool check_equal(const SimdBlockFilter& bf) const;
    uint32_t directory_mask() const { return _directory_mask; }

    void clear();
    // whether this bloom filter can be used
    // if the bloom filter's size of partial rf has exceed the size limit of global rf,
    // we still send this rf but ignore bloom filter and only keep min/max filter,
    // in this case, we will use clear() to release the memory of bloom filter,
    // we can use can_use() to check if this bloom filter can be used
    bool can_use() const { return _directory != nullptr; }

    size_t get_alloc_size() const {
        return _log_num_buckets == 0 ? 0 : (1ull << (_log_num_buckets + LOG_BUCKET_BYTE_SIZE));
    }

private:
    // The number of bits to set in a tiny Bloom filter block

    // For scalar version:
    void make_mask(uint32_t key, uint32_t* masks) const;

#ifdef __ARM_NEON
    // For Neon version:
    void make_mask(uint32_t key, uint32x4_t* masks) const noexcept {
        uint32x4_t hash_data_1 = vdupq_n_u32(key);
        uint32x4_t hash_data_2 = vdupq_n_u32(key);
        uint32x4_t rehash_1 = vld1q_u32(&SALT[0]);
        uint32x4_t rehash_2 = vld1q_u32(&SALT[4]);
        hash_data_1 = vmulq_u32(rehash_1, hash_data_1);
        hash_data_2 = vmulq_u32(rehash_2, hash_data_2);
        hash_data_1 = vshrq_n_u32(hash_data_1, 27);
        hash_data_2 = vshrq_n_u32(hash_data_2, 27);
        const uint32x4_t ones = vdupq_n_u32(1);
        masks[0] = vshlq_u32(ones, reinterpret_cast<int32x4_t>(hash_data_1));
        masks[1] = vshlq_u32(ones, reinterpret_cast<int32x4_t>(hash_data_2));
    }
#endif

#ifdef __AVX2__
    // For simd version:
    __m256i make_mask(const uint32_t hash) const noexcept {
        // Load hash into a YMM register, repeated eight times
        __m256i hash_data = _mm256_set1_epi32(hash);
        // Multiply-shift hashing ala Dietzfelbinger et al.: multiply 'hash' by eight different
        // odd constants, then keep the 5 most significant bits from each product.
        const __m256i rehash = _mm256_setr_epi32(0x47b6137bU, 0x44974d91U, 0x8824ad5bU, 0xa2b7289dU, 0x705495c7U,
                                                 0x2df1424bU, 0x9efc4947U, 0x5c6bfb31U);
        hash_data = _mm256_mullo_epi32(rehash, hash_data);
        hash_data = _mm256_srli_epi32(hash_data, 27);
        const __m256i ones = _mm256_set1_epi32(1);
        // Use these 5 bits to shift a single bit to a location in each 32-bit lane
        return _mm256_sllv_epi32(ones, hash_data);
    }
#endif
    // log2(number of bytes in a bucket):
    static constexpr int LOG_BUCKET_BYTE_SIZE = 5;

    // Common:
    // log_num_buckets_ is the log (base 2) of the number of buckets in the directory:
    int _log_num_buckets = 0;
    // directory_mask_ is (1 << log_num_buckets_) - 1
    uint32_t _directory_mask = 0;
    Bucket* _directory = nullptr;
};

// The runtime filter generated by join right small table
class RuntimeFilter;
class RuntimeMembershipFilter;
using RuntimeFilterPtr = std::shared_ptr<const RuntimeFilter>;
using MutableRuntimeFilterPtr = std::shared_ptr<RuntimeFilter>;

class RuntimeFilter {
public:
    virtual ~RuntimeFilter() = default;

    class RunningContext {
    public:
        Filter selection;
        Filter merged_selection;
        // false = read/write `selection`; the callers that want `merged_selection` set it
        // themselves. Defaulted so a context that never assigns it is deterministic --
        // every other member here already has an initializer.
        bool use_merged_selection = false;
        bool compatibility = true;
        std::vector<uint32_t> hash_values;
        std::vector<uint32_t> round_hashes;
        std::vector<uint32_t> bucket_ids;
        std::vector<uint32_t> round_ids;
        int32_t exchange_hash_function_version = 0; // 0: FNV, 1: XXH3
    };

    virtual RuntimeFilterSerializeType type() const { return RuntimeFilterSerializeType::NONE; }

    /// - Multiple partition mode: `num_hash_partitions` returns positive value.
    /// - Single partition mode: `num_hash_partitions` returns 0.
    virtual size_t num_hash_partitions() const { return 0; }

    /// `compute_partition_index` is only used for the multiple partition mode.
    virtual void compute_partition_index(const RuntimeFilterLayout& layout, const std::vector<const Column*>& columns,
                                         RunningContext* ctx) const {}
    virtual void compute_partition_index(const RuntimeFilterLayout& layout, const std::vector<const Column*>& columns,
                                         uint16_t* sel, uint16_t sel_size, std::vector<uint32_t>& hash_values,
                                         RunningContext* ctx) const {}
    virtual void compute_partition_index(const RuntimeFilterLayout& layout, const std::vector<const Column*>& columns,
                                         uint8_t* selection, uint16_t from, uint16_t to,
                                         std::vector<uint32_t>& hash_values, RunningContext* ctx) const {}

    /// Evaluate in the vectorized way.
    virtual void evaluate(const Column* input_column, RunningContext* ctx) const = 0;
    /// Evaluate in the vectorized way.
    /// Arguments:
    ///     - hash_values: only used for the multiple partition mode.
    ///     - selection: selection[i] represents the i-th row in the `input_column` is selected or filtered-out.
    ///     - from: the start index in the input_column (included).
    ///     - to: the end index in the input_column (excluded).
    virtual void evaluate(const Column* input_column, const std::vector<uint32_t>& hash_values, uint8_t* selection,
                          uint16_t from, uint16_t to) const = 0;
    /// Evaluate in the branch-less way.
    /// Arguments:
    ///     - hash_values: only used for the multiple partition mode.
    ///     - sel: sel[i] the index of the i-th row in the `input_column`.
    ///     - sel_size: the number of rows in the input_column.
    ///     - dst_sel: will write the selected index after evaluation.
    /// Return:
    ///    the number of selected rows after evaluation.
    virtual uint16_t evaluate(const Column* input_column, const std::vector<uint32_t>& hash_values, uint16_t* sel,
                              uint16_t sel_size, uint16_t* dst_sel) const = 0;

    bool always_true() const { return _always_true; }
    void set_always_true() { _always_true = true; }

    // Whether the filter passes every row by its content, see RuntimeFilterFactory::create_pass_all_filter. Unlike
    // always_true(), it survives serialization.
    virtual bool is_pass_all() const { return false; }

    bool has_null() const { return _has_null; }

    virtual std::string debug_string() const = 0;

    // RuntimeFilter version
    // if the RuntimeFilter is updated, the version will be updated as well,
    // (usually used for TopN Filter)
    size_t rf_version() const { return _rf_version; }

    virtual size_t max_serialized_size() const {
        DCHECK(false) << "unreachable path";
        return 0;
    }
    virtual size_t serialize(int serialize_version, uint8_t* data) const {
        DCHECK(false) << "unreachable path";
        return 0;
    }
    virtual size_t deserialize(int serialize_version, const uint8_t* data) {
        DCHECK(false) << "unreachable path";
        return 0;
    }

    /// Used in TopN filter to intersect with other runtime filters.
    virtual void intersect(const RuntimeFilter* rf) = 0;

    virtual void merge(const RuntimeFilter* rf) { _has_null |= rf->_has_null; }

    virtual void concat(RuntimeFilter* rf) { _has_null |= rf->_has_null; }

    virtual RuntimeFilter* create_empty(ObjectPool* pool) = 0;

    // only used in local colocate filter
    bool is_group_colocate_filter() const { return !_group_colocate_filters.empty(); }
    std::vector<RuntimeFilter*>& group_colocate_filter() { return _group_colocate_filters; }
    const std::vector<RuntimeFilter*>& group_colocate_filter() const { return _group_colocate_filters; }

    virtual const RuntimeFilter* get_in_filter() const { return nullptr; }
    virtual const RuntimeFilter* get_min_max_filter() const {
        DCHECK(false) << "unreachable path";
        return nullptr;
    }
    virtual RuntimeMembershipFilter* get_membership_filter() {
        DCHECK(false) << "unreachable path";
        return nullptr;
    }
    const RuntimeMembershipFilter* get_membership_filter() const {
        return const_cast<RuntimeFilter*>(this)->get_membership_filter();
    }

    // TODO(lzh): rename to memory_usage
    virtual size_t bf_alloc_size() const { return 0; }

    // TODO(lzh): rename to can_use
    virtual bool can_use_bf() const { return true; }

    virtual void clear_bf() {}

protected:
    void _update_version() { _rf_version++; }

    bool _has_null = false;
    bool _always_true = false;
    size_t _rf_version = 0;
    // local colocate filters is local filter we don't have to serialize them
    std::vector<RuntimeFilter*> _group_colocate_filters;
};

template <typename F>
concept HashValueForEachFunc = requires(F f, size_t index, uint32_t& hash_value) {
    { f(index, hash_value) }
    ->std::same_as<void>;
};

template <typename F>
concept HashValueAndBucketIdForEachFunc = requires(F f, size_t index, uint32_t& hash_value, uint32_t& bucket_id) {
    { f(index, hash_value, bucket_id) }
    ->std::same_as<void>;
};

struct FullScanIterator {
    typedef void (Column::*HashFuncType)(uint32_t*, uint32_t, uint32_t) const;
    static constexpr HashFuncType FNV_HASH = &Column::fnv_hash;
    static constexpr HashFuncType CRC32_HASH = &Column::crc32_hash;
    static constexpr HashFuncType XXH3_HASH = &Column::xxh3_hash;

    FullScanIterator(std::vector<uint32_t>& hash_values, size_t num_rows)
            : hash_values(hash_values), num_rows(num_rows) {}

    template <HashValueForEachFunc ForEachFuncType>
    void for_each(ForEachFuncType func) {
        for (size_t i = 0; i < num_rows; i++) {
            func(i, hash_values[i]);
        }
    }

    void compute_hash(const std::vector<const Column*>& columns, HashFuncType hash_func) {
        for (const Column* input_column : columns) {
            (input_column->*hash_func)(hash_values.data(), 0, num_rows);
        }
    }

    std::vector<uint32_t>& hash_values;
    size_t num_rows;
};

struct BucketAwareFullScanIterator {
    BucketAwareFullScanIterator(BucketAwarePartitionCtx& ctx, size_t num_rows) : ctx(ctx), num_rows(num_rows) {}

    template <HashValueAndBucketIdForEachFunc ForEachFuncType>
    void for_each(ForEachFuncType func) {
        for (size_t i = 0; i < num_rows; i++) {
            func(i, ctx.hash_values[i], ctx.bucket_ids[i]);
        }
    }

    void compute_hash(const std::vector<const Column*>& columns) { compute_hash_values_and_bucket_ids(columns, ctx); }

    BucketAwarePartitionCtx& ctx;
    size_t num_rows;
};

struct SelectionIterator {
    typedef void (Column::*HashFuncType)(uint32_t*, uint8_t*, uint16_t, uint16_t) const;
    static constexpr HashFuncType FNV_HASH = &Column::fnv_hash_with_selection;
    static constexpr HashFuncType CRC32_HASH = &Column::crc32_hash_with_selection;
    static constexpr HashFuncType XXH3_HASH = &Column::xxh3_hash_with_selection;

    SelectionIterator(std::vector<uint32_t>& hash_values, uint8_t* selection, uint16_t from, uint16_t to)
            : hash_values(hash_values), selection(selection), from(from), to(to) {}

    template <HashValueForEachFunc ForEachFuncType>
    void for_each(ForEachFuncType func) {
        for (size_t i = from; i < to; i++) {
            if (selection[i]) {
                func(i, hash_values[i]);
            }
        }
    }

    void compute_hash(const std::vector<const Column*>& columns, HashFuncType hash_func) {
        for (const Column* input_column : columns) {
            (input_column->*hash_func)(hash_values.data(), selection, from, to);
        }
    }

    std::vector<uint32_t>& hash_values;
    uint8_t* selection;
    uint16_t from;
    uint16_t to;
};

struct SelectedIndexIterator {
    typedef void (Column::*HashFuncType)(uint32_t*, uint16_t*, uint16_t) const;
    static constexpr HashFuncType FNV_HASH = &Column::fnv_hash_selective;
    static constexpr HashFuncType CRC32_HASH = &Column::crc32_hash_selective;
    static constexpr HashFuncType XXH3_HASH = &Column::xxh3_hash_selective;

    SelectedIndexIterator(std::vector<uint32_t>& hash_values, uint16_t* sel, uint16_t sel_size)
            : hash_values(hash_values), sel(sel), sel_size(sel_size) {}

    template <HashValueForEachFunc ForEachFuncType>
    void for_each(ForEachFuncType func) {
        for (uint16_t i = 0; i < sel_size; i++) {
            func(sel[i], hash_values[sel[i]]);
        }
    }

    void compute_hash(const std::vector<const Column*>& columns, HashFuncType hash_func) {
        for (const Column* input_column : columns) {
            (input_column->*hash_func)(hash_values.data(), sel, sel_size);
        }
    }

    std::vector<uint32_t>& hash_values;
    uint16_t* sel;
    uint16_t sel_size;
};

template <typename ModuloFunc, typename IteratorType = FullScanIterator>
struct WithModuloArg {
    template <TRuntimeFilterLayoutMode::type M>
    struct HashValueCompute {
        void operator()(const RuntimeFilterLayout& layout, const std::vector<const Column*>& columns,
                        size_t real_num_partitions, IteratorType iterator,
                        int32_t exchange_hash_function_version = 0) const {
            if constexpr (layout_is_singleton<M>) {
                iterator.for_each([&](size_t i, uint32_t& hash_value) { hash_value = 0; });
                return;
            }
            if constexpr (layout_is_shuffle<M>) {
                process_shuffle(layout, columns, real_num_partitions, iterator, exchange_hash_function_version);
            } else if (layout_is_bucket<M>) {
                process_bucket(layout, columns, real_num_partitions, iterator);
            }
        }

        void process_shuffle(const RuntimeFilterLayout& layout, const std::vector<const Column*>& columns,
                             size_t real_num_partitions, IteratorType& iterator,
                             int32_t exchange_hash_function_version) const {
            [[maybe_unused]] const auto num_instances = layout.num_instances();
            [[maybe_unused]] const auto num_drivers_per_instance = layout.num_drivers_per_instance();
            [[maybe_unused]] const auto num_partitions = num_instances * num_drivers_per_instance;

            // Select hash function based on exchange_hash_function_version
            // 0: FNV (default for backward compatibility), 1: XXH3
            typename IteratorType::HashFuncType hash_func =
                    (exchange_hash_function_version == 1) ? IteratorType::XXH3_HASH : IteratorType::FNV_HASH;
            uint32_t hash_seed = (exchange_hash_function_version == 1) ? HashUtil::XXH3_SEED_32 : HashUtil::FNV_SEED;

            iterator.for_each([&](size_t i, uint32_t& hash_value) { hash_value = hash_seed; });
            iterator.compute_hash(columns, hash_func);
            iterator.for_each([&](size_t i, uint32_t& hash_value) {
                if constexpr (layout_is_pipeline_shuffle<M>) {
                    hash_value = ModuloFunc()(HashUtil::xorshift32(hash_value), num_drivers_per_instance);
                } else if constexpr (layout_is_global_shuffle_1l<M>) {
                    hash_value = ModuloFunc()(hash_value, real_num_partitions);
                } else if constexpr (layout_is_global_shuffle_2l<M>) {
                    auto instance_id = ModuloFunc()(hash_value, num_instances);
                    auto driver_id = ModuloFunc()(HashUtil::xorshift32(hash_value), num_drivers_per_instance);
                    hash_value = instance_id * num_drivers_per_instance + driver_id;
                }
            });
        }

        void process_bucket(const RuntimeFilterLayout& layout, const std::vector<const Column*>& columns,
                            size_t real_num_partitions, IteratorType& iterator) const {
            [[maybe_unused]] const auto& bucketseq_to_instance = layout.bucketseq_to_instance();
            [[maybe_unused]] const auto& bucketseq_to_driverseq = layout.bucketseq_to_driverseq();
            [[maybe_unused]] const auto& bucketseq_to_partition = layout.bucketseq_to_partition();
            [[maybe_unused]] const auto num_drivers_per_instance = layout.num_drivers_per_instance();
            iterator.for_each([&](size_t i, uint32_t& hash_value) { hash_value = 0; });
            iterator.compute_hash(columns, IteratorType::CRC32_HASH);
            iterator.for_each([&](size_t i, uint32_t& hash_value) {
                if constexpr (layout_is_pipeline_bucket<M>) {
                    hash_value = bucketseq_to_driverseq[ModuloFunc()(hash_value, bucketseq_to_driverseq.size())];
                } else if constexpr (layout_is_pipeline_bucket_lx<M>) {
                    hash_value = ModuloFunc()(HashUtil::xorshift32(hash_value), num_drivers_per_instance);
                } else if constexpr (layout_is_global_bucket_1l<M>) {
                    hash_value = bucketseq_to_instance[ModuloFunc()(hash_value, bucketseq_to_instance.size())];
                } else if constexpr (layout_is_global_bucket_2l<M>) {
                    hash_value = bucketseq_to_partition[ModuloFunc()(hash_value, bucketseq_to_partition.size())];
                } else if constexpr (layout_is_global_bucket_2l_lx<M>) {
                    const auto bucketseq = ModuloFunc()(hash_value, bucketseq_to_instance.size());
                    const auto instance = bucketseq_to_instance[bucketseq];
                    const auto driverseq = ModuloFunc()(HashUtil::xorshift32(hash_value), num_drivers_per_instance);
                    hash_value = (instance == BUCKET_ABSENT) ? BUCKET_ABSENT
                                                             : instance * num_drivers_per_instance + driverseq;
                }
            });
        }
    };
};

template <>
struct WithModuloArg<ModuloOp, BucketAwareFullScanIterator> {
    template <TRuntimeFilterLayoutMode::type M>
    struct HashValueCompute {
        void operator()(const RuntimeFilterLayout& layout, const std::vector<const Column*>& columns,
                        size_t real_num_partitions, BucketAwareFullScanIterator iterator,
                        int32_t exchange_hash_function_version = 0) const {
            if constexpr (layout_is_singleton<M>) {
                iterator.for_each([&](size_t i, uint32_t& hash_value, uint32_t& bucket_id) { hash_value = 0; });
                return;
            }
            if constexpr (layout_is_bucket<M>) {
                [[maybe_unused]] const auto& bucketseq_to_instance = layout.bucketseq_to_instance();
                [[maybe_unused]] const auto num_drivers_per_instance = layout.num_drivers_per_instance();
                iterator.compute_hash(columns);
                iterator.for_each([&](size_t i, uint32_t& hash_value, uint32_t& bucket_id) {
                    if constexpr (layout_is_pipeline_bucket_lx<M>) {
                        hash_value = ModuloOp()(HashUtil::xorshift32(hash_value), num_drivers_per_instance);
                    } else if constexpr (layout_is_global_bucket_1l<M>) {
                        hash_value = bucketseq_to_instance[bucket_id];
                    } else if constexpr (layout_is_global_bucket_2l_lx<M>) {
                        const auto instance = bucketseq_to_instance[bucket_id];
                        const auto driverseq = ModuloOp()(HashUtil::xorshift32(hash_value), num_drivers_per_instance);
                        hash_value = (instance == BUCKET_ABSENT) ? BUCKET_ABSENT
                                                                 : instance * num_drivers_per_instance + driverseq;
                    } else {
                        DCHECK(false);
                    }
                });
            } else {
                DCHECK(false);
            }
        }
    };
};

template <LogicalType Type>
class MinMaxRuntimeFilter final : public RuntimeFilter {
public:
    using CppType = RunTimeCppType<Type>;
    using ColumnType = RunTimeColumnType<Type>;
    using ContainerType = RunTimeImmContainerType<Type>;

    // SORTER is used only by local TopN filters. Join filters retain IEEE comparisons.
    enum class ComparisonMode : uint8_t { IEEE, SORTER };

    explicit MinMaxRuntimeFilter(ComparisonMode mode = ComparisonMode::IEEE) : _comparison_mode(mode) {
        _init_min_max();
    }
    MinMaxRuntimeFilter(const MinMaxRuntimeFilter& rhs)
            : RuntimeFilter(rhs),
              _min(rhs._min),
              _max(rhs._max),
              _slice_min(rhs._slice_min),
              _slice_max(rhs._slice_max),
              _has_min_max(rhs._has_min_max),
              _left_close_interval(rhs._left_close_interval),
              _right_close_interval(rhs._right_close_interval),
              _comparison_mode(rhs._comparison_mode) {}
    ~MinMaxRuntimeFilter() override = default;

    const RuntimeFilter* get_min_max_filter() const override { return this; }

    RuntimeFilter* create_empty(ObjectPool* pool) override {
        auto* p = pool->add(new MinMaxRuntimeFilter(_comparison_mode));
        return p;
    }

    static MinMaxRuntimeFilter* create_with_empty_range_without_null(ObjectPool* pool,
                                                                     ComparisonMode mode = ComparisonMode::IEEE) {
        auto* rf = pool->add(new MinMaxRuntimeFilter(mode));
        rf->_always_true = true;
        return rf;
    }

    static MinMaxRuntimeFilter* create_with_only_null_range(ObjectPool* pool,
                                                            ComparisonMode mode = ComparisonMode::IEEE) {
        auto* rf = pool->add(new MinMaxRuntimeFilter(mode));
        rf->insert_null();
        rf->_always_true = true;
        return rf;
    }

    static MinMaxRuntimeFilter* create_with_full_range_without_null(ObjectPool* pool,
                                                                    ComparisonMode mode = ComparisonMode::IEEE) {
        auto* rf = pool->add(new MinMaxRuntimeFilter(mode));
        rf->_init_full_range();
        rf->_always_true = true;
        return rf;
    }

    static MinMaxRuntimeFilter* create_full_range_with_null(ObjectPool* pool,
                                                            ComparisonMode mode = ComparisonMode::IEEE) {
        auto* rf = pool->add(new MinMaxRuntimeFilter(mode));
        rf->_init_full_range();
        rf->insert_null();
        rf->_always_true = true;
        return rf;
    }

    // create a min/max LT/GT RuntimeFilter with val
    template <bool is_min>
    static MinMaxRuntimeFilter* create_with_range(ObjectPool* pool, CppType val, bool is_close_interval,
                                                  ComparisonMode mode = ComparisonMode::IEEE) {
        auto* p = pool->add(new MinMaxRuntimeFilter(mode));
        p->_init_full_range();

        if constexpr (std::is_floating_point_v<CppType>) {
            if (!p->uses_sorter_comparator() && std::isnan(val)) {
                p->_always_true = true;
                return p;
            }
        }

        if constexpr (IsSlice<CppType>) {
            if constexpr (is_min) {
                p->_slice_min = val.to_string();
                val = Slice(p->_slice_min.data(), p->_slice_min.size());
            } else {
                p->_slice_max = val.to_string();
                val = Slice(p->_slice_max.data(), p->_slice_max.size());
            }
        }

        if constexpr (is_min) {
            p->_min = val;
            p->_left_close_interval = is_close_interval;
        } else {
            p->_max = val;
            p->_right_close_interval = is_close_interval;
        }

        p->_always_true = true;
        return p;
    }

    template <bool is_min>
    static MinMaxRuntimeFilter* create_with_range(ObjectPool* pool, CppType val, bool is_close_internal, bool need_null,
                                                  ComparisonMode mode = ComparisonMode::IEEE) {
        auto* rf = create_with_range<is_min>(pool, val, is_close_internal, mode);
        if (need_null) {
            rf->insert_null();
        }
        return rf;
    }

    bool uses_sorter_comparator() const {
        if constexpr (std::is_floating_point_v<CppType>) {
            return _comparison_mode == ComparisonMode::SORTER;
        }
        return false;
    }

    void set_left_close_interval(bool close_interval) { _left_close_interval = close_interval; }
    void set_right_close_interval(bool close_interval) { _right_close_interval = close_interval; }
    bool left_close_interval() const { return _left_close_interval; }
    bool right_close_interval() const { return _right_close_interval; }

    bool is_empty_range() const {
        MinMaxLock lk(_slice_mutex);
        return _is_empty_range();
    }

    bool is_full_range() const {
        if constexpr (std::is_floating_point_v<CppType>) {
            return _with_comparison([&](auto comparison) {
                return comparison.equal(_min, comparison.lower_bound()) &&
                       comparison.equal(_max, comparison.upper_bound());
            });
        }

        MinMaxLock lk(_slice_mutex);
        if constexpr (IsSlice<CppType>) {
            return _min == Slice::min_value() && _max == Slice::max_value();
        } else if constexpr (std::is_integral_v<CppType>) {
            return _min == std::numeric_limits<CppType>::lowest() && _max == std::numeric_limits<CppType>::max();
        } else if constexpr (IsDate<CppType>) {
            return _min == DateValue::MIN_DATE_VALUE && _max == DateValue::MAX_DATE_VALUE;
        } else if constexpr (IsTimestamp<CppType>) {
            return _min = TimestampValue::MIN_TIMESTAMP_VALUE && _max == TimestampValue::MAX_TIMESTAMP_VALUE;
        } else if constexpr (IsDecimal<CppType>) {
            return _min == DecimalV2Value::get_min_decimal() && _max == DecimalV2Value::get_max_decimal();
        } else if constexpr (!lt_is_semi_structured<Type>) {
            return _min == RunTimeTypeLimits<Type>::min_value() && _max == RunTimeTypeLimits<Type>::max_value();
        } else {
            return false;
        }
    }

    void insert(const CppType& value) {
        _with_comparison([&](auto comparison) {
            if constexpr (std::is_floating_point_v<CppType> &&
                          std::is_same_v<decltype(comparison), IEEEComparison>) {
                // Bound first: unordered NaN comparisons leave the existing IEEE bounds intact.
                _min = std::min(_min, value, comparison.less);
                _max = std::max(_max, value, comparison.less);
            } else {
                _min = std::min(value, _min, comparison.less);
                _max = std::max(value, _max, comparison.less);
            }
        });
    }

    void insert_null() { _has_null = true; }

    // this->max = std::max(other->max, this->max)
    void merge(const RuntimeFilter* rf) override { _merge_min_max(down_cast<const MinMaxRuntimeFilter*>(rf)); }

    // this->min = std::max(other->min, this->min)
    // this->max = std::min(other->max, this->max)
    void intersect(const RuntimeFilter* rf) override {
        auto other = down_cast<const MinMaxRuntimeFilter*>(rf);
        MinMaxLock lk(_slice_mutex);
        _with_comparison([&](auto comparison) {
            const bool min_changed = _update_min_max<true>(other->_min, comparison);
            const bool max_changed = _update_min_max<false>(other->_max, comparison);
            if (min_changed || max_changed) {
                _update_version();
            }
        });
    }

    void concat(RuntimeFilter* rf) override { _merge_min_max(down_cast<const MinMaxRuntimeFilter*>(rf)); }

    template <bool is_min>
    void update_min_max(CppType val) {
        MinMaxLock lk(_slice_mutex);
        _with_comparison([&](auto comparison) {
            if (_update_min_max<is_min>(val, comparison)) {
                _update_version();
            }
        });
    }

    void update_to_all_null() {
        DCHECK(_has_null);

        MinMaxLock lk(_slice_mutex);
        if (_is_empty_range()) {
            return;
        }
        _init_min_max();
        _update_version();
    }

    // Widen the bounds to every value of the type and admit null, so that the filter passes every row, also after it
    // is serialized and merged with other filters. Unlike _always_true, this survives serialization.
    // Return false if the type has no such bounds (floating types, JSON/VARIANT).
    bool set_pass_all() {
        MinMaxLock lk(_slice_mutex);
        if (!_pass_all_bounds(&_min, &_max)) {
            return false;
        }
        _has_min_max = true;
        _left_close_interval = true;
        _right_close_interval = true;
        _has_null = true;
        _update_version();
        return true;
    }

    // Whether the filter is one that set_pass_all() made.
    bool is_pass_all() const override {
        CppType min;
        CppType max;
        if (!_pass_all_bounds(&min, &max)) {
            return false;
        }
        MinMaxLock lk(_slice_mutex);
        return _has_min_max && _has_null && _left_close_interval && _right_close_interval && _min == min && _max == max;
    }

    void update_to_empty_and_not_null() {
        MinMaxLock lk(_slice_mutex);
        if (!_is_empty_range() || _has_null) {
            _init_min_max();
            _has_null = false;
            _update_version();
        }
    }

    template <bool evaluate_null>
    void t_evaluate(const Column* input_column, RunningContext* ctx) const {
        size_t size = input_column->size();
        Filter& selection_filter = ctx->use_merged_selection ? ctx->merged_selection : ctx->selection;
        selection_filter.resize(size);
        uint8_t* selection = selection_filter.data();
        if (input_column->is_constant()) {
            const auto* const_column = down_cast<const ConstColumn*>(input_column);
            if (const_column->only_null()) {
                if constexpr (evaluate_null) {
                    selection[0] = _has_null;
                }
            } else {
                const auto input_data = GetContainer<Type>::get_data(const_column->data_column().get());
                evaluate_min_max(input_data, selection, 1);
            }
            uint8_t sel = selection[0];
            memset(selection, sel, size);
        } else if (input_column->is_nullable()) {
            const auto* nullable_column = down_cast<const NullableColumn*>(input_column);
            const auto input_data = GetContainer<Type>::get_data(nullable_column->data_column().get());
            evaluate_min_max(input_data, selection, size);
            if (nullable_column->has_null() && evaluate_null) {
                const uint8_t* null_data = nullable_column->immutable_null_column_data().data();
                for (int i = 0; i < size; i++) {
                    if (null_data[i]) {
                        selection[i] = _has_null;
                    }
                }
            }
        } else {
            const auto input_data = GetContainer<Type>::get_data(input_column);
            evaluate_min_max(input_data, selection, size);
        }
    }

    uint16_t t_evaluate(const Column* column, uint16_t* sel, uint16_t sel_size, uint16_t* dst_sel) const {
        DCHECK(_has_min_max);
        CHECK(dst_sel != nullptr) << "dst_sel must be set";
        CHECK(!column->is_constant()) << "not support constant column";
        uint16_t new_size = 0;
        if (column->is_nullable()) {
            const auto* nullable_column = down_cast<const NullableColumn*>(column);
            const auto data = GetContainer<Type>::get_data(nullable_column->data_column());
            if (nullable_column->has_null()) {
                const uint8_t* null_data = nullable_column->immutable_null_column_data().data();
                _with_evaluator([&](auto evaluate) {
                    for (uint16_t i = 0; i < sel_size; ++i) {
                        const uint16_t idx = sel[i];
                        dst_sel[new_size] = idx;
                        if (null_data[idx]) {
                            new_size += _has_null;
                        } else {
                            new_size += evaluate(data[idx]);
                        }
                    }
                });
            } else {
                new_size = evaluate_min_max(data, sel, sel_size, dst_sel);
            }
        } else {
            const auto data = GetContainer<Type>::get_data(column);
            new_size = evaluate_min_max(data, sel, sel_size, dst_sel);
        }
        return new_size;
    }

    void t_evaluate(const Column* column, uint8_t* selection, uint16_t from, uint16_t to) const {
        DCHECK(_has_min_max);
        CHECK(!column->is_constant()) << "not support constant column";

        if (column->is_nullable()) {
            const auto* nullable_column = down_cast<const NullableColumn*>(column);
            const auto data = GetContainer<Type>::get_data(nullable_column->data_column());
            evaluate_min_max(data, selection, from, to);
            if (nullable_column->has_null()) {
                const uint8_t* null_data = nullable_column->immutable_null_column_data().data();
                for (int i = from; i < to; i++) {
                    if (null_data[i]) {
                        selection[i] = _has_null;
                    }
                }
            }
        } else {
            const auto data = GetContainer<Type>::get_data(column);
            evaluate_min_max(data, selection, from, to);
        }
    }
    void evaluate_min_max(const ContainerType& values, uint8_t* selection, size_t size) const {
        DCHECK(_has_min_max);
        if constexpr (IsSlice<CppType>) {
            memset(selection, 0x1, size);
        } else {
            _with_evaluator([&](auto evaluate) {
                for (size_t i = 0; i < size; ++i) {
                    selection[i] = evaluate(values[i]);
                }
            });
        }
    }

    ALWAYS_INLINE bool evaluate_min_max(const CppType& value) const {
        return _with_evaluator([&](auto evaluate) { return evaluate(value); });
    }

    uint16_t evaluate_min_max(const ContainerType& values, uint16_t* sel, uint16_t sel_size, uint16_t* dst_sel) const {
        if constexpr (IsSlice<CppType>) {
            if (sel != dst_sel) {
                memcpy(dst_sel, sel, sel_size * sizeof(uint16_t));
            }
            return sel_size;
        } else {
            return _with_evaluator([&](auto evaluate) {
                uint16_t new_size = 0;
                for (uint16_t i = 0; i < sel_size; ++i) {
                    const uint16_t idx = sel[i];
                    dst_sel[new_size] = idx;
                    new_size += evaluate(values[idx]);
                }
                return new_size;
            });
        }
    }

    void evaluate_min_max(const ContainerType& values, uint8_t* selection, uint16_t from, uint16_t to) const {
        if constexpr (!IsSlice<CppType>) {
            _with_evaluator([&](auto evaluate) {
                for (uint16_t i = from; i < to; ++i) {
                    if (selection[i]) {
                        selection[i] = evaluate(values[i]);
                    }
                }
            });
        }
    }

    CppType min_value(ObjectPool* pool) const {
        if constexpr (IsSlice<CppType>) {
            std::lock_guard<std::mutex> lk(_slice_mutex);
            auto* str = pool->template add<std::string>(new std::string(_min.get_data(), _min.get_size()));
            return Slice(*str);
        } else {
            return _min;
        }
    }

    CppType max_value(ObjectPool* pool) const {
        if constexpr (IsSlice<CppType>) {
            std::lock_guard<std::mutex> lk(_slice_mutex);
            auto* str = pool->template add<std::string>(new std::string(_max.get_data(), _max.get_size()));
            return Slice(*str);
        } else {
            return _max;
        }
    }

    const CppType& min() const { return _min; }

    const CppType& max() const { return _max; }

    // filter zonemap by evaluating
    // [min_value, max_value] overlapped with [min, max]
    bool filter_zonemap_with_min_max(const CppType* min_value, const CppType* max_value) const {
        // Storage statistics do not describe NaNs using the sorting order.
        if (uses_sorter_comparator()) {
            return false;
        }

        if (min_value == nullptr || max_value == nullptr) return false;
        if (_left_close_interval) {
            if (*max_value < _min) return true;
        } else {
            if (*max_value <= _min) return true;
        }
        if (_right_close_interval) {
            if (*min_value > _max) return true;
        } else {
            if (*min_value >= _max) return true;
        }
        return false;
    }

    std::string debug_string() const override {
        std::stringstream ss;
        ss << "RuntimeMinMax(";
        ss << "type=" << Type << ", ";
        ss << "has_null=" << _has_null << ", ";
        if constexpr (std::is_integral_v<CppType> || std::is_floating_point_v<CppType>) {
            if constexpr (!std::is_same_v<CppType, __int128>) {
                ss << "_min=" << _min << ", _max=" << _max;
            } else {
                ss << "_min/_max=int128";
            }
        } else if constexpr (IsSlice<CppType>) {
            ss << "_min/_max=slice";
        } else if constexpr (IsDate<CppType> || IsTimestamp<CppType> || IsDecimal<CppType>) {
            ss << "_min=" << _min.to_string() << ", _max=" << _max.to_string();
        }
        ss << ", left_close_interval=" << _left_close_interval << ", right_close_interval=" << _right_close_interval
           << ")";
        return ss.str();
    }

    size_t min_max_serialized_size() const {
        size_t size = 0;
        if constexpr (!IsSlice<CppType>) {
            size += sizeof(_min) + sizeof(_max);
        } else {
            // slice format = | min_size | max_size | min_data | max_data |
            size += sizeof(_min.size) + _min.size;
            size += sizeof(_max.size) + _max.size;
        }
        return size;
    }

    size_t serialize_minmax(uint8_t* dst) const {
        uint8_t* begin = dst;
        memcpy(dst, &_has_min_max, sizeof(_has_min_max));
        dst += sizeof(_has_min_max);
        if constexpr (!IsSlice<CppType>) {
            memcpy(dst, &_min, sizeof(_min));
            dst += sizeof(_min);
            memcpy(dst, &_max, sizeof(_max));
            dst += sizeof(_max);
        } else {
            memcpy(dst, &_min.size, sizeof(_min.size));
            dst += sizeof(_min.size);
            memcpy(dst, &_max.size, sizeof(_max.size));
            dst += sizeof(_max.size);

            if (_min.size != 0) {
                memcpy(dst, _min.data, _min.size);
                dst += _min.size;
            }

            if (_max.size != 0) {
                memcpy(dst, _max.data, _max.size);
                dst += _max.size;
            }
        }
        return dst - begin;
    }

    size_t deserialize_minmax(const uint8_t* dst) {
        const uint8_t* begin = dst;
        if constexpr (!IsSlice<CppType>) {
            memcpy(&_min, dst, sizeof(_min));
            dst += sizeof(_min);
            memcpy(&_max, dst, sizeof(_max));
            dst += sizeof(_max);
            if constexpr (std::is_floating_point_v<CppType>) {
                // A peer that let NaN into its bounds lost the build keys before it, so they bound nothing.
                if (!uses_sorter_comparator() && (std::isnan(_min) || std::isnan(_max))) {
                    _min = -std::numeric_limits<CppType>::infinity();
                    _max = std::numeric_limits<CppType>::infinity();
                }
            }
        } else {
            _min.data = nullptr;
            _max.data = nullptr;
            memcpy(&_min.size, dst, sizeof(_min.size));
            dst += sizeof(_min.size);
            memcpy(&_max.size, dst, sizeof(_max.size));
            dst += sizeof(_max.size);

            if (_min.size != 0) {
                _slice_min.resize(_min.size);
                memcpy(_slice_min.data(), dst, _min.size);
                dst += _min.size;
                _min.data = _slice_min.data();
            }

            if (_max.size != 0) {
                _slice_max.resize(_max.size);
                memcpy(_slice_max.data(), dst, _max.size);
                dst += _max.size;
                _max.data = _slice_max.data();
            }
        }
        return dst - begin;
    }

    // Deliberately not locked, unlike the other readers of _min / _max: every evaluate_min_max()
    // overload is `if constexpr (!IsSlice<CppType>)`, so a slice filter passes every row through
    // without ever looking at the bounds, and a bound that is not a slice owns no storage another
    // thread can free. Taking the lock here would protect nothing and serialize the probe drivers
    // against each other for the length of a chunk, since they all share one filter object. A
    // slice comparison added below would need the bounds copied out under the lock first -- do not
    // just wrap the call.
    void evaluate(const Column* input_column, RunningContext* ctx) const override {
        t_evaluate<true>(input_column, ctx);
    }
    uint16_t evaluate(const Column* input_column, const std::vector<uint32_t>& hash_values, uint16_t* sel,
                      uint16_t sel_size, uint16_t* dst_sel) const override {
        return t_evaluate(input_column, sel, sel_size, dst_sel);
    }
    void evaluate(const Column* input_column, const std::vector<uint32_t>& hash_values, uint8_t* selection,
                  uint16_t from, uint16_t to) const override {
        t_evaluate(input_column, selection, from, to);
    }

private:
    // Callers already hold _slice_mutex. is_empty_range() is a bound comparison, and for a slice
    // that is a memcmp through _min.data / _max.data, which update_min_max() reallocates.
    bool _is_empty_range() const {
        return _with_comparison([&](auto comparison) { return comparison.greater(_min, _max); });
    }

    // IEEE comparisons must keep NaN unordered; negating a less-than test is not equivalent to >=.
    struct IEEEComparison {
        static bool less(const CppType& lhs, const CppType& rhs) { return lhs < rhs; }
        static bool greater(const CppType& lhs, const CppType& rhs) { return lhs > rhs; }
        static bool less_equal(const CppType& lhs, const CppType& rhs) { return lhs <= rhs; }
        static bool greater_equal(const CppType& lhs, const CppType& rhs) { return lhs >= rhs; }
        static bool equal(const CppType& lhs, const CppType& rhs) { return lhs == rhs; }
        static constexpr CppType lower_bound() {
            if constexpr (std::is_floating_point_v<CppType>) {
                return -std::numeric_limits<CppType>::infinity();
            }
            return std::numeric_limits<CppType>::lowest();
        }
        static constexpr CppType upper_bound() {
            if constexpr (std::is_floating_point_v<CppType>) {
                return std::numeric_limits<CppType>::infinity();
            }
            return std::numeric_limits<CppType>::max();
        }
    };

    struct SorterComparison {
        static bool less(const CppType& lhs, const CppType& rhs) {
            return SorterComparator<CppType>::compare(lhs, rhs) < 0;
        }
        static bool greater(const CppType& lhs, const CppType& rhs) {
            return SorterComparator<CppType>::compare(lhs, rhs) > 0;
        }
        static bool less_equal(const CppType& lhs, const CppType& rhs) {
            return SorterComparator<CppType>::compare(lhs, rhs) <= 0;
        }
        static bool greater_equal(const CppType& lhs, const CppType& rhs) {
            return SorterComparator<CppType>::compare(lhs, rhs) >= 0;
        }
        static bool equal(const CppType& lhs, const CppType& rhs) {
            return SorterComparator<CppType>::compare(lhs, rhs) == 0;
        }
        static constexpr CppType lower_bound() { return -std::numeric_limits<CppType>::infinity(); }
        static constexpr CppType upper_bound() { return std::numeric_limits<CppType>::quiet_NaN(); }
    };

    // Dispatch once per operation. The stateless policies and callbacks inline into each specialization.
    template <typename Function>
    ALWAYS_INLINE decltype(auto) _with_comparison(Function&& function) const {
        if constexpr (std::is_floating_point_v<CppType>) {
            if (uses_sorter_comparator()) {
                return function(SorterComparison{});
            }
        }
        return function(IEEEComparison{});
    }

    template <bool is_min, typename Comparison>
    bool _update_min_max(const CppType& value, Comparison comparison) {
        CppType& bound = is_min ? _min : _max;
        const bool tighter = is_min ? comparison.less(bound, value) : comparison.greater(bound, value);
        if (!tighter) {
            return false;
        }
        if constexpr (IsSlice<CppType>) {
            auto& storage = is_min ? _slice_min : _slice_max;
            storage = value.to_string();
            bound.data = storage.data();
            bound.size = storage.size();
        } else {
            bound = value;
        }
        return true;
    }

    template <bool left_closed, bool right_closed, typename Comparison>
    ALWAYS_INLINE bool _evaluate_min_max(const CppType& value, Comparison comparison) const {
        const bool left = left_closed ? comparison.greater_equal(value, _min) : comparison.greater(value, _min);
        const bool right = right_closed ? comparison.less_equal(value, _max) : comparison.less(value, _max);
        if constexpr (std::is_floating_point_v<CppType> && std::is_same_v<Comparison, IEEEComparison>) {
            // IEEE bounds exclude NaN, but serialized multi-column join keys can match NaN to NaN.
            return (left & right) | (value != value);
        } else if constexpr (std::is_arithmetic_v<CppType>) {
            // Evaluate both bounds without short-circuiting, preserving the arithmetic vectorization path.
            return left & right;
        } else {
            return left && right;
        }
    }

    // Select comparisons and endpoint tests outside the row loops, including selected and nullable inputs.
    template <typename Function>
    ALWAYS_INLINE decltype(auto) _with_evaluator(Function&& function) const {
        if constexpr (IsSlice<CppType>) {
            return function([](const CppType&) { return true; });
        } else {
            return _with_comparison([&](auto comparison) {
                if (_left_close_interval) {
                    if (_right_close_interval) {
                        return function(
                                [&](const CppType& value) { return _evaluate_min_max<true, true>(value, comparison); });
                    } else {
                        return function([&](const CppType& value) {
                            return _evaluate_min_max<true, false>(value, comparison);
                        });
                    }
                } else {
                    if (_right_close_interval) {
                        return function([&](const CppType& value) {
                            return _evaluate_min_max<false, true>(value, comparison);
                        });
                    } else {
                        return function([&](const CppType& value) {
                            return _evaluate_min_max<false, false>(value, comparison);
                        });
                    }
                }
            });
        }
    }

    void _init_min_max() {
        if constexpr (IsSlice<CppType>) {
            _min = Slice::max_value();
            _max = Slice::min_value();
        } else if constexpr (std::is_integral_v<CppType>) {
            _min = std::numeric_limits<CppType>::max();
            _max = std::numeric_limits<CppType>::lowest();
        } else if constexpr (std::is_floating_point_v<CppType>) {
            _with_comparison([&](auto comparison) {
                _min = comparison.upper_bound();
                _max = comparison.lower_bound();
            });
        } else if constexpr (IsDate<CppType>) {
            _min = DateValue::MAX_DATE_VALUE;
            _max = DateValue::MIN_DATE_VALUE;
        } else if constexpr (IsTimestamp<CppType>) {
            _min = TimestampValue::MAX_TIMESTAMP_VALUE;
            _max = TimestampValue::MIN_TIMESTAMP_VALUE;
        } else if constexpr (IsDecimal<CppType>) {
            _min = DecimalV2Value::get_max_decimal();
            _max = DecimalV2Value::get_min_decimal();
        } else if constexpr (!lt_is_semi_structured<Type>) {
            // For JSON/VARIANT the cpp type is a pointer (JsonValue* / VariantRowValue*) while
            // RunTimeTypeLimits exposes the value type, so min/max cannot be stored here.
            _min = RunTimeTypeLimits<Type>::min_value();
            _max = RunTimeTypeLimits<Type>::max_value();
        }
    }
    static bool _pass_all_bounds(CppType* min, CppType* max) {
        if constexpr (IsSlice<CppType>) {
            *min = Slice::min_value();
            *max = Slice::max_value();
        } else if constexpr (std::is_floating_point_v<CppType>) {
            // Floating-point filters retain the existing factory fallback for serialized pass-all filters.
            return false;
        } else if constexpr (std::is_integral_v<CppType>) {
            *min = std::numeric_limits<CppType>::lowest();
            *max = std::numeric_limits<CppType>::max();
        } else if constexpr (IsDate<CppType>) {
            *min = DateValue::MIN_DATE_VALUE;
            *max = DateValue::MAX_DATE_VALUE;
        } else if constexpr (IsTimestamp<CppType>) {
            *min = TimestampValue::MIN_TIMESTAMP_VALUE;
            *max = TimestampValue::MAX_TIMESTAMP_VALUE;
        } else if constexpr (IsDecimal<CppType>) {
            *min = DecimalV2Value::get_min_decimal();
            *max = DecimalV2Value::get_max_decimal();
        } else if constexpr (!lt_is_semi_structured<Type>) {
            *min = RunTimeTypeLimits<Type>::min_value();
            *max = RunTimeTypeLimits<Type>::max_value();
        } else {
            return false;
        }
        return true;
    }

    void _init_full_range() {
        if constexpr (IsSlice<CppType>) {
            _max = Slice::max_value();
            _min = Slice::min_value();
        } else if constexpr (std::is_integral_v<CppType>) {
            _max = std::numeric_limits<CppType>::max();
            _min = std::numeric_limits<CppType>::lowest();
        } else if constexpr (std::is_floating_point_v<CppType>) {
            _with_comparison([&](auto comparison) {
                _max = comparison.upper_bound();
                _min = comparison.lower_bound();
            });
        } else if constexpr (IsDate<CppType>) {
            _max = DateValue::MAX_DATE_VALUE;
            _min = DateValue::MIN_DATE_VALUE;
        } else if constexpr (IsTimestamp<CppType>) {
            _max = TimestampValue::MAX_TIMESTAMP_VALUE;
            _min = TimestampValue::MIN_TIMESTAMP_VALUE;
        } else if constexpr (IsDecimal<CppType>) {
            _max = DecimalV2Value::get_max_decimal();
            _min = DecimalV2Value::get_min_decimal();
        } else if constexpr (!lt_is_semi_structured<Type>) {
            // For JSON/VARIANT the cpp type is a pointer (JsonValue* / VariantRowValue*) while
            // RunTimeTypeLimits exposes the value type, so min/max cannot be stored here.
            _max = RunTimeTypeLimits<Type>::min_value();
            _min = RunTimeTypeLimits<Type>::max_value();
        }
    }

    void _merge_min_max(const MinMaxRuntimeFilter* rf) {
        if (rf->_has_min_max) {
            MinMaxLock lk(_slice_mutex);
            _with_comparison([&](auto comparison) {
                _min = std::min(_min, rf->_min, comparison.less);
                _max = std::max(_max, rf->_max, comparison.less);
            });

            if constexpr (IsSlice<CppType>) {
                // maybe we are refering to another runtime filter instance
                // for security we have to copy that back to our instance.
                if (_min.size != 0 && _min.data != _slice_min.data()) {
                    _slice_min.resize(_min.size);
                    memcpy(_slice_min.data(), _min.data, _min.size);
                    _min.data = _slice_min.data();
                }
                if (_max.size != 0 && _max.data != _slice_max.data()) {
                    _slice_max.resize(_max.size);
                    memcpy(_slice_max.data(), _max.data, _max.size);
                    _max.data = _slice_max.data();
                }
            }
        }
    }

private:
    // Only a slice bound owns backing storage -- _slice_min / _slice_max -- that one thread can
    // reallocate while another reads through _min / _max. Every other CppType is a self-contained
    // value whose load and store cannot tear into a freed buffer, so those types must not pay for
    // a mutex they do not need.
    struct NoLock {
        explicit NoLock(std::mutex&) {}
    };
    using MinMaxLock = std::conditional_t<IsSlice<CppType>, std::lock_guard<std::mutex>, NoLock>;

    CppType _min;
    CppType _max;
    std::string _slice_min;
    std::string _slice_max;
    mutable std::mutex _slice_mutex;
    bool _has_min_max = true;
    bool _left_close_interval = true;
    bool _right_close_interval = true;
    const ComparisonMode _comparison_mode;
};

/// `RuntimeMembershipFilter` and `MinMaxRuntimeFilter` together form ComposedRuntimeFilter.
/// `ComposedRuntimeFilter::evaluate` first uses `MinMaxRuntimeFilter::evaluate` then `RuntimeMembershipFilter::evaluate`.
/// Therefore, `RuntimeMembershipFilter::evaluate` needs to check the existing value of `selection_filter`.
class RuntimeMembershipFilter : public RuntimeFilter {
public:
    ~RuntimeMembershipFilter() override = default;

    virtual void init(size_t num_elements) { _size = num_elements; }
    virtual LogicalType logical_type() const = 0;

    size_t size() const { return _size; }

    RuntimeMembershipFilter* get_membership_filter() override { return this; }

    void concat(RuntimeFilter* rf) override {
        RuntimeFilter::concat(rf);

        const auto* other = down_cast<RuntimeMembershipFilter*>(rf);
        _join_mode = other->_join_mode;
        _size += other->_size;
    }

    void set_global() { _global = true; }
    bool is_global() const { return _global; }
    void set_join_mode(int8_t join_mode) { _join_mode = join_mode; }
    int8_t join_mode() const { return _join_mode; }

    void insert_null() { _has_null = true; }

protected:
    bool _global = false;
    int8_t _join_mode = 0;
    size_t _size = 0; // The number of elements in the filter.
};

/// The join runtime filter implement by bloom filter.
template <LogicalType Type>
class TRuntimeBloomFilter final : public RuntimeMembershipFilter {
public:
    using CppType = RunTimeCppType<Type>;
    using ColumnType = RunTimeColumnType<Type>;
    using ContainerType = RunTimeImmContainerType<Type>;

    TRuntimeBloomFilter() = default;
    explicit TRuntimeBloomFilter(const RuntimeMembershipFilter& base) : RuntimeMembershipFilter(base) {}
    ~TRuntimeBloomFilter() override = default;

    RuntimeFilterSerializeType type() const override { return RuntimeFilterSerializeType::BLOOM_FILTER; }

    void init(size_t num_elements) override {
        RuntimeMembershipFilter::init(num_elements);
        _bf.init(_size);
    }
    LogicalType logical_type() const override { return Type; }

    void clear_bf() override;
    bool can_use_bf() const override {
        if (_hash_partition_bf.empty()) {
            return _bf.can_use();
        }
        return _hash_partition_bf[0].can_use();
    }
    size_t bf_alloc_size() const override {
        if (_hash_partition_bf.empty()) {
            return _bf.get_alloc_size();
        }
        return std::accumulate(
                _hash_partition_bf.begin(), _hash_partition_bf.end(), 0ull,
                [](size_t total, const SimdBlockFilter& bf) -> size_t { return total + bf.get_alloc_size(); });
    }

    size_t num_hash_partitions() const override { return _hash_partition_bf.size(); }

    void merge(const RuntimeFilter* rf) override {
        RuntimeMembershipFilter::merge(rf);

        auto* other = down_cast<const TRuntimeBloomFilter*>(rf);
        _bf.merge(other->_bf);
    }

    void concat(RuntimeFilter* rf) override {
        RuntimeMembershipFilter::concat(rf);

        auto* other = down_cast<TRuntimeBloomFilter*>(rf);
        if (other->_hash_partition_bf.empty()) {
            _hash_partition_bf.emplace_back(std::move(other->_bf));
        } else {
            for (auto&& bf : other->_hash_partition_bf) {
                _hash_partition_bf.emplace_back(std::move(bf));
            }
        }
    }

    size_t max_serialized_size() const override;
    size_t serialize(int serialize_version, uint8_t* data) const override;
    size_t deserialize(int serialize_version, const uint8_t* data) override;

    TRuntimeBloomFilter* create_empty(ObjectPool* pool) override {
        auto* p = pool->add(new TRuntimeBloomFilter());
        return p;
    }

    size_t compute_hash(CppType value) const {
        if constexpr (IsSlice<CppType>) {
            return SliceHash()(value);
        } else {
            return phmap_mix<sizeof(size_t)>()(std::hash<CppType>()(value));
        }
    }

    void insert(const CppType& value) {
        if (LIKELY(_bf.can_use())) {
            size_t hash = compute_hash(value);
            _bf.insert_hash(hash);
        }
    }

    void insert_into_hash_partitions(const CppType& value) {
        DCHECK(!_hash_partition_bf.empty());
        size_t hash = compute_hash(value);
        for (auto& bf : _hash_partition_bf) {
            if (LIKELY(bf.can_use())) {
                bf.insert_hash(hash);
            }
        }
    }

    void evaluate(const Column* input_column, RunningContext* ctx) const override {
        if (!_hash_partition_bf.empty()) {
            return _hash_partition_bf[0].can_use() ? _t_evaluate<true, true>(input_column, ctx)
                                                   : _t_evaluate<true, false>(input_column, ctx);
        } else {
            return _bf.can_use() ? _t_evaluate<false, true>(input_column, ctx)
                                 : _t_evaluate<false, false>(input_column, ctx);
        }
    }

    uint16_t evaluate(const Column* input_column, const std::vector<uint32_t>& hash_values, uint16_t* sel,
                      uint16_t sel_size, uint16_t* dst_sel) const override {
        if (!_hash_partition_bf.empty()) {
            return _hash_partition_bf[0].can_use()
                           ? _t_evaluate<true, true>(input_column, hash_values, sel, sel_size, dst_sel)
                           : _t_evaluate<true, false>(input_column, hash_values, sel, sel_size, dst_sel);
        } else {
            return _bf.can_use() ? _t_evaluate<false, true>(input_column, hash_values, sel, sel_size, dst_sel)
                                 : _t_evaluate<false, false>(input_column, hash_values, sel, sel_size, dst_sel);
        }
    }

    void evaluate(const Column* input_column, const std::vector<uint32_t>& hash_values, uint8_t* selection,
                  uint16_t from, uint16_t to) const override {
        if (!_hash_partition_bf.empty()) {
            return _hash_partition_bf[0].can_use()
                           ? _t_evaluate<true, true>(input_column, hash_values, selection, from, to)
                           : _t_evaluate<true, false>(input_column, hash_values, selection, from, to);
        } else {
            return _bf.can_use() ? _t_evaluate<false, true>(input_column, hash_values, selection, from, to)
                                 : _t_evaluate<false, false>(input_column, hash_values, selection, from, to);
        }
    }

    void intersect(const RuntimeFilter* rf) override { DCHECK(false) << "unsupported"; }

    std::string debug_string() const override {
        LogicalType ltype = Type;
        std::stringstream ss;
        ss << "RuntimeBF(type=" << ltype << ", size=" << _size << ", has_null=" << _has_null
           << ", can_use_bf=" << can_use_bf() << ")";
        return ss.str();
    }

    void compute_partition_index(const RuntimeFilterLayout& layout, const std::vector<const Column*>& columns,
                                 RunningContext* ctx) const override {
        if (columns.empty() || _join_mode == TRuntimeFilterBuildJoinMode::NONE) return;
        size_t num_rows = columns[0]->size();

        // initialize hash_values.
        // reuse ctx's hash_values object.
        std::vector<uint32_t>& _hash_values = ctx->hash_values;
        _hash_values.resize(num_rows);
        // compute hash_values
        auto use_reduce = !ctx->compatibility && (_join_mode == TRuntimeFilterBuildJoinMode::PARTITIONED ||
                                                  _join_mode == TRuntimeFilterBuildJoinMode::SHUFFLE_HASH_BUCKET);
        int32_t exchange_hash_function_version = ctx->exchange_hash_function_version;
        if (use_reduce) {
            dispatch_layout<WithModuloArg<ReduceOp, FullScanIterator>::HashValueCompute>(
                    _global, layout, columns, _hash_partition_bf.size(), FullScanIterator(_hash_values, num_rows),
                    exchange_hash_function_version);
        } else {
            if (layout.bucket_properties().empty()) {
                dispatch_layout<WithModuloArg<ModuloOp, FullScanIterator>::HashValueCompute>(
                        _global, layout, columns, _hash_partition_bf.size(), FullScanIterator(_hash_values, num_rows),
                        exchange_hash_function_version);
            } else {
                BucketAwarePartitionCtx bctx(layout.bucket_properties(), ctx->hash_values, ctx->round_hashes,
                                             ctx->bucket_ids, ctx->round_ids);
                dispatch_layout<WithModuloArg<ModuloOp, BucketAwareFullScanIterator>::HashValueCompute>(
                        _global, layout, columns, _hash_partition_bf.size(),
                        BucketAwareFullScanIterator(bctx, num_rows), exchange_hash_function_version);
            }
        }
    }

    void compute_partition_index(const RuntimeFilterLayout& layout, const std::vector<const Column*>& columns,
                                 uint16_t* sel, uint16_t sel_size, std::vector<uint32_t>& hash_values,
                                 RunningContext* ctx) const override {
        if (columns.empty() || _join_mode == TRuntimeFilterBuildJoinMode::NONE) return;

        size_t num_rows = columns[0]->size();
        DCHECK_EQ(hash_values.size(), num_rows);

        // For SelectedIndexIterator, default to FNV (version 0) for backward compatibility
        // XXH3 selection/selective variants may not be implemented yet
        int32_t exchange_hash_function_version = ctx->exchange_hash_function_version;
        auto use_reduce = (_join_mode == TRuntimeFilterBuildJoinMode::PARTITIONED ||
                           _join_mode == TRuntimeFilterBuildJoinMode::SHUFFLE_HASH_BUCKET);
        if (use_reduce) {
            dispatch_layout<WithModuloArg<ReduceOp, SelectedIndexIterator>::HashValueCompute>(
                    _global, layout, columns, _hash_partition_bf.size(),
                    SelectedIndexIterator(hash_values, sel, sel_size), exchange_hash_function_version);
        } else {
            dispatch_layout<WithModuloArg<ModuloOp, SelectedIndexIterator>::HashValueCompute>(
                    _global, layout, columns, _hash_partition_bf.size(),
                    SelectedIndexIterator(hash_values, sel, sel_size), exchange_hash_function_version);
        }
    }

    void compute_partition_index(const RuntimeFilterLayout& layout, const std::vector<const Column*>& columns,
                                 uint8_t* selection, uint16_t from, uint16_t to, std::vector<uint32_t>& hash_values,
                                 RunningContext* ctx) const override {
        if (columns.empty() || _join_mode == TRuntimeFilterBuildJoinMode::NONE) return;
        size_t num_rows = columns[0]->size();
        DCHECK_EQ(hash_values.size(), num_rows);

        // For SelectionIterator, default to FNV (version 0) for backward compatibility
        // XXH3 selection/selective variants may not be implemented yet
        int32_t exchange_hash_function_version = ctx->exchange_hash_function_version;
        auto use_reduce = (_join_mode == TRuntimeFilterBuildJoinMode::PARTITIONED ||
                           _join_mode == TRuntimeFilterBuildJoinMode::SHUFFLE_HASH_BUCKET);
        if (use_reduce) {
            dispatch_layout<WithModuloArg<ReduceOp, SelectionIterator>::HashValueCompute>(
                    _global, layout, columns, _hash_partition_bf.size(),
                    SelectionIterator(hash_values, selection, from, to), exchange_hash_function_version);

        } else {
            dispatch_layout<WithModuloArg<ModuloOp, SelectionIterator>::HashValueCompute>(
                    _global, layout, columns, _hash_partition_bf.size(),
                    SelectionIterator(hash_values, selection, from, to), exchange_hash_function_version);
        }
    }

    bool test_data(CppType value) const { return _test_data(value); }

private:
    bool _test_data(CppType value) const {
        DCHECK(_bf.can_use());
        size_t hash = compute_hash(value);
        return _bf.test_hash(hash);
    }

    bool _test_data_with_hash(CppType value, const uint32_t shuffle_hash) const {
        if (shuffle_hash == BUCKET_ABSENT) {
            return false;
        }
        // module has been done outside, so actually here is bucket idx.
        const uint32_t bucket_idx = shuffle_hash;
        // Every branch that produces bucket_idx is supposed to have reduced it into range,
        // but the bucket-aware specialization of WithModuloArg has DCHECK(false) arms for
        // the PIPELINE_BUCKET / GLOBAL_BUCKET_2L layouts, and in a release build those
        // leave hash_value as a raw 32-bit hash.  Fail open rather than read out of
        // bounds: a runtime filter may return false positives, never false negatives.
        if (UNLIKELY(bucket_idx >= _hash_partition_bf.size())) {
            return true;
        }
        DCHECK(_hash_partition_bf[bucket_idx].can_use());
        size_t hash = compute_hash(value);
        return _hash_partition_bf[bucket_idx].test_hash(hash);
    }

    using HashValues = std::vector<uint32_t>;
    template <bool hash_partition>
    void _rf_test_data(uint8_t* selection, const ContainerType& input_data, const HashValues& hash_values,
                       int idx) const {
        if (selection[idx]) {
            if constexpr (hash_partition) {
                selection[idx] = _test_data_with_hash(input_data[idx], hash_values[idx]);
            } else {
                selection[idx] = _test_data(input_data[idx]);
            }
        }
    }

    template <bool hash_partition>
    bool _rf_test_data(const CppType& data, const uint32_t hash_value) const {
        if constexpr (hash_partition) {
            return _test_data_with_hash(data, hash_value);
        } else {
            return _test_data(data);
        }
    }

    // `multi_partition` parameters means if this runtime filter has multiple `simd-block-filter` underneath.
    // for local runtime filter, it only has once `simd-block-filter`, and `multi_partition` is false.
    // and for global runtime filter, since it concates multiple runtime filters from partitions
    // so it has multiple `simd-block-filter` and `multi_partition` is true.
    // For more information, you can refers to doc `shuffle-aware runtime filter`.
    template <bool multi_partition = false, bool can_use_bf = true>
    void _t_evaluate(const Column* input_column, RunningContext* ctx) const {
        size_t size = input_column->size();
        Filter& selection_filter = ctx->use_merged_selection ? ctx->merged_selection : ctx->selection;
        selection_filter.resize(size);
        uint8_t* selection = selection_filter.data();

        // reuse ctx's hash_values object.
        HashValues& hash_values = ctx->hash_values;
        if constexpr (multi_partition) {
            DCHECK_LE(size, hash_values.size());
        }
        if (input_column->is_constant()) {
            const auto* const_column = down_cast<const ConstColumn*>(input_column);
            if (const_column->only_null()) {
                selection[0] = _has_null;
                memset(selection, selection[0], size);
            } else {
                const auto input_data = GetContainer<Type>::get_data(const_column->data_column());
                if constexpr (multi_partition && can_use_bf) {
                    // The value is the same in every row, but the partition of each row comes from all the
                    // partition-by expressions and differs from row to row, so each row must be tested against
                    // the filter of its own partition. Testing row 0 only and copying its result dropped the rows
                    // of the other partitions.
                    for (size_t i = 0; i < size; ++i) {
                        if (selection[i]) {
                            selection[i] = _test_data_with_hash(input_data[0], hash_values[i]);
                        }
                    }
                } else {
                    if constexpr (can_use_bf) {
                        _rf_test_data<multi_partition>(selection, input_data, hash_values, 0);
                    }
                    memset(selection, selection[0], size);
                }
            }
        } else if (input_column->is_nullable()) {
            const auto* nullable_column = down_cast<const NullableColumn*>(input_column);
            const auto input_data = GetContainer<Type>::get_data(nullable_column->data_column());
            if (nullable_column->has_null()) {
                const uint8_t* null_data = nullable_column->immutable_null_column_data().data();
                for (int i = 0; i < size; i++) {
                    if (null_data[i]) {
                        selection[i] = _has_null;
                    } else {
                        if constexpr (can_use_bf) {
                            _rf_test_data<multi_partition>(selection, input_data, hash_values, i);
                        }
                    }
                }
            } else {
                if constexpr (can_use_bf) {
                    for (int i = 0; i < size; ++i) {
                        _rf_test_data<multi_partition>(selection, input_data, hash_values, i);
                    }
                }
            }
        } else {
            const auto input_data = GetContainer<Type>::get_data(input_column);
            if constexpr (can_use_bf) {
                for (int i = 0; i < size; ++i) {
                    _rf_test_data<multi_partition>(selection, input_data, hash_values, i);
                }
            }
        }
    }

    template <bool multi_partition = false, bool can_use_bf = true>
    uint16_t _t_evaluate(const Column* column, const std::vector<uint32_t>& hash_values, uint16_t* sel,
                         uint16_t sel_size, uint16_t* dst_sel) const {
        if constexpr (multi_partition) {
            CHECK_EQ(column->size(), hash_values.size())
                    << "hash values size not equal to sel_size, " << column->size() << ", " << hash_values.size();
        }
        CHECK(dst_sel != nullptr) << "dst_sel must be set";
        CHECK(!column->is_constant()) << "not support constant column";
        uint16_t new_size = 0;
        if (column->is_nullable()) {
            const auto* nullable_column = down_cast<const NullableColumn*>(column);
            const auto data = GetContainer<Type>::get_data(nullable_column->data_column());
            if (nullable_column->has_null()) {
                const uint8_t* null_data = nullable_column->immutable_null_column_data().data();
                for (int i = 0; i < sel_size; i++) {
                    uint16_t idx = sel[i];
                    dst_sel[new_size] = idx;
                    if (null_data[idx]) {
                        new_size += _has_null;
                    } else {
                        if constexpr (can_use_bf) {
                            new_size +=
                                    _rf_test_data<multi_partition>(data[idx], multi_partition ? hash_values[idx] : 0);
                        } else {
                            new_size++;
                        }
                    }
                }
            } else {
                if constexpr (can_use_bf) {
                    for (int i = 0; i < sel_size; ++i) {
                        uint16_t idx = sel[i];
                        dst_sel[new_size] = idx;
                        new_size += _rf_test_data<multi_partition>(data[idx], multi_partition ? hash_values[idx] : 0);
                    }
                } else {
                    if (sel != dst_sel) {
                        memcpy(dst_sel, sel, sel_size * sizeof(uint16_t));
                    }
                    new_size = sel_size;
                }
            }
        } else {
            const auto data = GetContainer<Type>::get_data(column);
            if constexpr (can_use_bf) {
                for (int i = 0; i < sel_size; ++i) {
                    uint16_t idx = sel[i];
                    dst_sel[new_size] = idx;
                    new_size += _rf_test_data<multi_partition>(data[idx], multi_partition ? hash_values[idx] : 0);
                }
            } else {
                if (sel != dst_sel) {
                    memcpy(dst_sel, sel, sel_size * sizeof(uint16_t));
                }
                new_size = sel_size;
            }
        }
        return new_size;
    }

    template <bool multi_partition = false, bool can_use_bf = true>
    void _t_evaluate(const Column* column, const std::vector<uint32_t>& hash_values, uint8_t* selection, uint16_t from,
                     uint16_t to) const {
        if constexpr (multi_partition) {
            CHECK_EQ(column->size(), hash_values.size())
                    << "hash values size not equal to column size, " << column->size() << ", " << hash_values.size();
        }
        CHECK(!column->is_constant()) << "not support constant column";
        if (column->is_nullable()) {
            const auto* nullable_column = down_cast<const NullableColumn*>(column);
            const auto data = GetContainer<Type>::get_data(nullable_column->data_column());
            if (nullable_column->has_null()) {
                const uint8_t* null_data = nullable_column->immutable_null_column_data().data();
                for (uint16_t i = from; i < to; i++) {
                    if (null_data[i]) {
                        selection[i] = _has_null;
                    } else if (selection[i]) {
                        if constexpr (can_use_bf) {
                            selection[i] =
                                    _rf_test_data<multi_partition>(data[i], multi_partition ? hash_values[i] : 0);
                        }
                    }
                }
            } else {
                if constexpr (can_use_bf) {
                    for (uint16_t i = from; i < to; i++) {
                        if (selection[i]) {
                            selection[i] =
                                    _rf_test_data<multi_partition>(data[i], multi_partition ? hash_values[i] : 0);
                        }
                    }
                }
            }
        } else {
            const auto data = GetContainer<Type>::get_data(column);
            if constexpr (can_use_bf) {
                for (uint16_t i = from; i < to; i++) {
                    if (selection[i]) {
                        selection[i] = _rf_test_data<multi_partition>(data[i], multi_partition ? hash_values[i] : 0);
                    }
                }
            }
        }
    }

private:
    SimdBlockFilter _bf;
    std::vector<SimdBlockFilter> _hash_partition_bf;
};

template <LogicalType LT>
class RuntimeEmptyFilter final : public RuntimeMembershipFilter {
public:
    using CppType = RunTimeCppType<LT>;
    using ColumnType = RunTimeColumnType<LT>;
    using ContainerType = RunTimeImmContainerType<LT>;

    RuntimeEmptyFilter() = default;
    explicit RuntimeEmptyFilter(const RuntimeMembershipFilter& base) : RuntimeMembershipFilter(base) {}
    ~RuntimeEmptyFilter() override = default;

    RuntimeFilterSerializeType type() const override { return RuntimeFilterSerializeType::EMPTY_FILTER; }

    void init(size_t num_elements) override { RuntimeMembershipFilter::init(num_elements); }
    LogicalType logical_type() const override { return LT; }

    bool can_use_bf() const override { return false; }

    /// `ComposedRuntimeFilter::evaluate` first uses `MinMaxRuntimeFilter::evaluate` then `RuntimeEmptyFilter::evaluate`.
    /// `MinMaxRuntimeFilter::evaluate` has already considered min, max, and has_null and set proper initial value to `selection_filter`.
    /// Therefore, `evaluate` here need do nothing.
    void evaluate(const Column* input_column, RunningContext* ctx) const override {}
    void evaluate(const Column* input_column, const std::vector<uint32_t>& hash_values, uint8_t* selection,
                  uint16_t from, uint16_t to) const override {}
    uint16_t evaluate(const Column* input_column, const std::vector<uint32_t>& hash_values, uint16_t* sel,
                      uint16_t sel_size, uint16_t* dst_sel) const override {
        return sel_size;
    }

    std::string debug_string() const override;

    size_t max_serialized_size() const override;
    size_t serialize(int serialize_version, uint8_t* data) const override;
    size_t deserialize(int serialize_version, const uint8_t* data) override;

    void intersect(const RuntimeFilter* rf) override {
        DCHECK(false) << "RuntimeEmptyFilter does not support intersect";
    }

    void insert_into_hash_partitions(const CppType& value) {
        DCHECK(false) << "RuntimeEmptyFilter does not support insert_skew_values";
    }

    RuntimeFilter* create_empty(ObjectPool* pool) override { return pool->add(new RuntimeEmptyFilter()); }

    void insert(const CppType& value) {}
};

template <LogicalType LT>
concept BitsetSupportedLogicalType = (lt_is_boolean<LT> || lt_is_date<LT> || lt_is_integer<LT> ||
                                      lt_is_decimal<LT>)&&sizeof(RunTimeCppType<LT>) <= sizeof(int64_t);

template <LogicalType LT>
class Bitset {
public:
    using CppType = RunTimeCppType<LT>;

    static_assert(BitsetSupportedLogicalType<LT>, "Bitset filter only support boolean, date, integer and decimal type");

    void set_min_max(CppType min_value, CppType max_value) {
        _min_value = min_value;
        _max_value = max_value;
    }
    void init();

    void insert(const CppType& value);

    template <bool CheckRange>
    ALWAYS_INLINE bool contains(const CppType& value, uint8_t selected) const {
        bool matched = selected != 0;
        if constexpr (CheckRange) {
            matched &= (_min_value <= value) & (value <= _max_value);
        }
        // matched_mask = matched ? 0xFFFF'FFFF : 0x0000'0000
        const uint64_t matched_mask = ~(static_cast<uint64_t>(matched) - 1);

        const uint64_t bucket = _value_interval(value) & matched_mask;
        const uint64_t group = bucket / 8;
        const uint64_t index_in_group = bucket % 8;
        matched &= (_bitset[group] & (1 << index_in_group)) != 0;

        return matched;
    }

    template <bool CheckRange>
    void contains_batch(uint8_t* __restrict selection, const CppType* __restrict values, size_t from, size_t to) const;
    template <bool CheckRange, bool NullIsTrue>
    void contains_batch(uint8_t* __restrict selection, const CppType* __restrict values,
                        const uint8_t* __restrict is_nulls, size_t from, size_t to) const;

    /// Whether the bitset contains at least one value in the range [min_value, max_value]
    bool contains_range(const CppType& min_value, const CppType& max_value) const;

    CppType min_value() const { return _min_value; }
    CppType max_value() const { return _max_value; }
    size_t value_interval() const { return _value_interval(_max_value); }
    // Bytes of a bitset covering [min, min + span], i.e. (span + 1 + 7) / 8 written so it cannot wrap:
    // span is max - min in size_t and reaches 2^64 - 1 for a full-domain BIGINT range.
    static size_t num_bytes_for_span(size_t span) { return span / 8 + 1; }
    size_t size() const { return _bitset.size(); }
    const uint8_t* data() const { return _bitset.data(); }
    uint8_t* data() { return _bitset.data(); }

    static auto to_numeric(const CppType& value) {
        if constexpr (std::is_same_v<CppType, DateValue>) {
            return static_cast<DateValue::type>(value);
        } else {
            return value;
        }
    }

private:
    size_t _value_interval(const CppType& value) const {
        return static_cast<size_t>(to_numeric(value)) - to_numeric(_min_value);
    }

    CppType _min_value;
    CppType _max_value;
    std::vector<uint8_t> _bitset;
};

/// RuntimeBitsetFilter only support BROADCAST join.
template <LogicalType LT>
class RuntimeBitsetFilter final : public RuntimeMembershipFilter {
public:
    using CppType = RunTimeCppType<LT>;
    using ColumnType = RunTimeColumnType<LT>;
    using ContainerType = RunTimeImmContainerType<LT>;

    RuntimeBitsetFilter() = default;
    explicit RuntimeBitsetFilter(const RuntimeMembershipFilter& base) : RuntimeMembershipFilter(base) {}
    ~RuntimeBitsetFilter() override = default;

    RuntimeFilterSerializeType type() const override { return RuntimeFilterSerializeType::BITSET_FILTER; }

    void init(size_t num_elements) override;
    LogicalType logical_type() const override { return LT; }

    bool can_use_bf() const override { return true; }
    size_t bf_alloc_size() const override {
        return sizeof(_bitset.min_value()) + sizeof(_bitset.max_value()) + sizeof(_bitset.size()) + _bitset.size();
    }

    void evaluate(const Column* input_column, RunningContext* ctx) const override;
    void evaluate(const Column* input_column, const std::vector<uint32_t>& hash_values, uint8_t* selection,
                  uint16_t from, uint16_t to) const override;
    uint16_t evaluate(const Column* input_column, const std::vector<uint32_t>& hash_values, uint16_t* sel,
                      uint16_t sel_size, uint16_t* dst_sel) const override;

    std::string debug_string() const override;

    size_t max_serialized_size() const override;
    size_t serialize(int serialize_version, uint8_t* data) const override;
    size_t deserialize(int serialize_version, const uint8_t* data) override;

    void intersect(const RuntimeFilter* rf) override {
        DCHECK(false) << "RuntimeBitsetFilter does not support intersect";
    }

    void insert_into_hash_partitions(const CppType& value) {
        DCHECK(false) << "RuntimeEmptyFilter does not support insert_skew_values";
    }

    /// RuntimeBitsetFilter only support for broadcast join, so `merge` and `concat` are not supported.
    void merge(const RuntimeFilter* rf) override { DCHECK(false) << "RuntimeBitsetFilter does not support merge"; }
    void concat(RuntimeFilter* rf) override { DCHECK(false) << "RuntimeBitsetFilter does not support concat"; }

    RuntimeFilter* create_empty(ObjectPool* pool) override { return pool->add(new RuntimeBitsetFilter()); }

    void set_min_max(CppType min_value, CppType max_value) { _bitset.set_min_max(min_value, max_value); }

    void insert(const CppType& value) { _bitset.insert(value); }

    static auto to_numeric(const CppType& value) { return Bitset<LT>::to_numeric(value); }

    const Bitset<LT>& bitset() const { return _bitset; }

private:
    template <bool null_is_true>
    void _evaluate_vectorized(const Column* __restrict input_column, uint8_t* __restrict selection, size_t from,
                              size_t to) const;
    template <bool null_is_true>
    uint16_t _evaluate_branchless(const Column* __restrict input_column, const std::vector<uint32_t>& hash_values,
                                  uint16_t* __restrict sel, uint16_t sel_size, uint16_t* dst_sel) const;

    bool _test_data(const CppType& value, uint8_t selected) const {
        return _bitset.template contains<false /*CheckRange*/>(value, selected);
    }

    Bitset<LT> _bitset;
};

template <typename T>
concept DerivedFromMembershipFilter = std::is_base_of_v<RuntimeMembershipFilter, T>;

template <LogicalType Type, DerivedFromMembershipFilter MembershipFilter>
class ComposedRuntimeFilter final : public RuntimeFilter {
public:
    using CppType = RunTimeCppType<Type>;
    using ColumnType = RunTimeColumnType<Type>;
    using ContainerType = RunTimeImmContainerType<Type>;

    ComposedRuntimeFilter() = default;
    ComposedRuntimeFilter(const MinMaxRuntimeFilter<Type>& min_max_filter,
                          const RuntimeMembershipFilter& membership_filter)
            : _membership_filter(membership_filter), _min_max_filter(min_max_filter) {}
    ~ComposedRuntimeFilter() override = default;

    RuntimeFilterSerializeType type() const override { return membership_filter().type(); }

    size_t num_hash_partitions() const override { return _membership_filter.num_hash_partitions(); }

    const RuntimeFilter* get_min_max_filter() const override { return &_min_max_filter; }
    MembershipFilter* get_membership_filter() override { return &_membership_filter; }

    bool is_pass_all() const override {
        return _membership_filter.type() == RuntimeFilterSerializeType::EMPTY_FILTER && _membership_filter.has_null() &&
               _min_max_filter.is_pass_all();
    }

    ComposedRuntimeFilter* create_empty(ObjectPool* pool) override {
        auto* p = pool->add(new ComposedRuntimeFilter());
        return p;
    }

    void insert(const CppType& value) {
        membership_filter().insert(value);
        min_max_filter().insert(value);
    }

    void insert_skew_values(const CppType& value) {
        _membership_filter.insert_into_hash_partitions(value);
        min_max_filter().insert(value);
    }

    void insert_null() {
        _has_null = true;
        _membership_filter.insert_null();
        _min_max_filter.insert_null();
    }

    MinMaxRuntimeFilter<Type>& min_max_filter() { return _min_max_filter; }
    const MinMaxRuntimeFilter<Type>& min_max_filter() const { return _min_max_filter; }

    MembershipFilter& membership_filter() { return _membership_filter; }
    const MembershipFilter& membership_filter() const { return _membership_filter; }

    void evaluate(const Column* input_column, RunningContext* ctx) const override {
        constexpr bool check_null_in_min_max_filter = std::is_same_v<MembershipFilter, RuntimeEmptyFilter<Type>>;
        _min_max_filter.template t_evaluate<check_null_in_min_max_filter>(input_column, ctx);
        membership_filter().evaluate(input_column, ctx);
    }

    uint16_t evaluate(const Column* input_column, const std::vector<uint32_t>& hash_values, uint16_t* sel,
                      uint16_t sel_size, uint16_t* dst_sel) const override {
        uint16_t new_size = _min_max_filter.t_evaluate(input_column, sel, sel_size, dst_sel);
        new_size = membership_filter().evaluate(input_column, hash_values, dst_sel, new_size, dst_sel);
        return new_size;
    }

    void evaluate(const Column* input_column, const std::vector<uint32_t>& hash_values, uint8_t* selection,
                  uint16_t from, uint16_t to) const override {
        _min_max_filter.t_evaluate(input_column, selection, from, to);
        membership_filter().evaluate(input_column, hash_values, selection, from, to);
    }

    void merge(const RuntimeFilter* rf) override {
        RuntimeFilter::merge(rf);
        auto* other = down_cast<const ComposedRuntimeFilter*>(rf);
        membership_filter().merge(&other->membership_filter());
        min_max_filter().merge(&other->min_max_filter());
    }

    void intersect(const RuntimeFilter* rf) override { DCHECK(false) << "unsupported"; }

    void concat(RuntimeFilter* rf) override {
        RuntimeFilter::concat(rf);
        auto* other = down_cast<ComposedRuntimeFilter*>(rf);
        membership_filter().concat(&other->membership_filter());
        min_max_filter().merge(&other->min_max_filter());
    }

    std::string debug_string() const override {
        std::stringstream ss;
        ss << membership_filter().debug_string();
        ss << min_max_filter().debug_string();
        return ss.str();
    }

    size_t max_serialized_size() const override {
        size_t size = 0;
        // 1. logical type
        size += sizeof(TPrimitiveType::type);
        // 2. membership filter
        size += membership_filter().max_serialized_size();
        // 3. min-max filter
        size += 1; // _has_min_max. for backward compatibility. serialized in min-max filter.
        size += min_max_filter().min_max_serialized_size();
        return size;
    }

    size_t serialize(int serialize_version, uint8_t* data) const override {
        DCHECK(serialize_version != RF_VERSION);
        size_t offset = 0;
        // 1. logical type
        auto ltype = to_thrift(Type);
        memcpy(data + offset, &ltype, sizeof(ltype));
        offset += sizeof(ltype);
        // 2. membership filter
        offset += _membership_filter.serialize(serialize_version, data + offset);
        // 3. min-max filter
        offset += _min_max_filter.serialize_minmax(data + offset);
        return offset;
    }

    size_t deserialize(int serialize_version, const uint8_t* data) override {
        DCHECK(serialize_version != RF_VERSION);
        size_t offset = 0;
        // 1. logical type
        auto ltype = to_thrift(Type);
        memcpy(&ltype, data + offset, sizeof(ltype));
        offset += sizeof(ltype);

        // 2. membership filter
        offset += _membership_filter.deserialize(serialize_version, data + offset);

        // 3. min-max filter
        bool has_min_max = false;
        memcpy(&has_min_max, data + offset, sizeof(has_min_max));
        offset += sizeof(has_min_max);

        if (has_min_max) {
            offset += min_max_filter().deserialize_minmax(data + offset);
        }

        _has_null = _membership_filter.has_null();
        if (_has_null) {
            _min_max_filter.insert_null();
        }

        return offset;
    }

    void compute_partition_index(const RuntimeFilterLayout& layout, const std::vector<const Column*>& columns,
                                 RunningContext* ctx) const override {
        membership_filter().compute_partition_index(layout, columns, ctx);
    }
    void compute_partition_index(const RuntimeFilterLayout& layout, const std::vector<const Column*>& columns,
                                 uint16_t* sel, uint16_t sel_size, std::vector<uint32_t>& hash_values,
                                 RunningContext* ctx) const override {
        membership_filter().compute_partition_index(layout, columns, sel, sel_size, hash_values, ctx);
    }
    void compute_partition_index(const RuntimeFilterLayout& layout, const std::vector<const Column*>& columns,
                                 uint8_t* selection, uint16_t from, uint16_t to, std::vector<uint32_t>& hash_values,
                                 RunningContext* ctx) const override {
        membership_filter().compute_partition_index(layout, columns, selection, from, to, hash_values, ctx);
    }

private:
    MembershipFilter _membership_filter;
    MinMaxRuntimeFilter<Type> _min_max_filter;
};

template <LogicalType Type>
using ComposedRuntimeBloomFilter = ComposedRuntimeFilter<Type, TRuntimeBloomFilter<Type>>;
template <LogicalType Type>
using ComposedRuntimeEmptyFilter = ComposedRuntimeFilter<Type, RuntimeEmptyFilter<Type>>;
template <LogicalType Type>
using ComposedRuntimeBitsetFilter = ComposedRuntimeFilter<Type, RuntimeBitsetFilter<Type>>;

} // namespace starrocks
