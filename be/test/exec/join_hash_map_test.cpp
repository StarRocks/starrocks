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

#include "exec/join/join_hash_map.h"

#include <gtest/gtest.h>

#include <string>
#include <vector>

#include "base/testutil/assert.h"
#include "column/array_column.h"
#include "column/binary_column.h"
#include "column/column_helper.h"
#include "column/nullable_column.h"
#include "common/config_exec_fwd.h"
#include "common/system/cpu_info.h"
#include "exec/join/join_hash_map.hpp"
#include "exec/join/join_hash_map_helper.h"
#include "exec/join/join_hash_map_method.h"
#include "exec/join/join_hash_map_method.hpp"
#include "exec/join/join_hash_table.h"
#include "exec/join/join_key_constructor.h"
#include "exprs/column_ref.h"
#include "runtime/descriptor_helper.h"
#include "runtime/mem_tracker.h"
#include "testutil/column_test_helper.h"
#include "types/datum.h"

namespace starrocks {

#define JoinHashMapForOneKey(LT) JoinHashMap<LT, JoinKeyConstructorType::ONE_KEY, JoinHashMapMethodType::BUCKET_CHAINED>

class JoinHashMapTest : public ::testing::Test {
protected:
    void SetUp() override {
        config::vector_chunk_size = 4096;
        _object_pool = std::make_shared<ObjectPool>();
        _mem_pool = std::make_shared<MemPool>();
        _runtime_profile = create_runtime_profile();
        _runtime_state = create_runtime_state();
        _int_type = TYPE_INT_DESC;
        _tinyint_type = TYPE_TINYINT_DESC;
        _varchar_type = TYPE_VARCHAR_DESC;
    }
    void TearDown() override {}

    HashTableParam create_table_param(TJoinOp::type join_type, size_t output_col_cnt);
    HashTableParam create_table_param_int(TJoinOp::type join_type, size_t output_col_cnt);
    static ColumnPtr create_int32_column(uint32_t row_count, uint32_t start_value);
    ColumnPtr create_binary_column(uint32_t row_count, uint32_t start_value);
    static ColumnPtr create_int32_nullable_column(uint32_t row_count, uint32_t start_value);
    static void check_int32_column(const Column& column, uint32_t row_count, uint32_t start_value);
    static void check_probe_index_column(const Column& column, const std::vector<uint32_t>& idxs);
    static void check_binary_column(const ColumnPtr& column, uint32_t row_count, uint32_t start_value);
    static void check_null_column(const ColumnPtr& column, uint32_t row_count);
    static void check_int32_nullable_column(const Column& column, uint32_t row_count, uint32_t start_value);
    ChunkPtr create_int32_probe_chunk(uint32_t count, uint32_t start_value, bool nullable);
    ChunkPtr create_binary_probe_chunk(uint32_t count, uint32_t start_value, bool nullable);
    ChunkPtr create_int32_build_chunk(uint32_t count, uint32_t start_value, bool nullable);
    ChunkPtr create_binary_build_chunk(uint32_t count, bool nullable);
    static TSlotDescriptor create_slot_descriptor(const std::string& column_name, LogicalType column_type,
                                                  int32_t column_pos, bool nullable);
    static void add_tuple_descriptor(TDescriptorTableBuilder* table_desc_builder, LogicalType column_type,
                                     bool nullable, size_t column_count = 3);
    DescriptorTbl* create_descriptor_tbl(TDescriptorTableBuilder* table_desc_builder);
    static std::shared_ptr<RuntimeProfile> create_runtime_profile();
    std::shared_ptr<RecordDescriptor> create_probe_desc(TDescriptorTableBuilder* probe_desc_builder);
    std::shared_ptr<RecordDescriptor> create_build_desc(TDescriptorTableBuilder* build_desc_builder);
    static std::shared_ptr<RuntimeState> create_runtime_state();

    static void check_probe_index(const Buffer<uint32_t>& probe_index, uint32_t step, uint32_t match_count,
                                  uint32_t probe_row_count);
    static void check_build_index(const Buffer<uint32_t>& build_index, uint32_t step, uint32_t match_count,
                                  uint32_t probe_row_count);
    static void check_match_index(const Buffer<uint32_t>& probe_match_index, uint32_t start, int32_t count,
                                  uint32_t match_count);
    static void check_probe_state(const JoinHashTableItems& table_items, const HashTableProbeState& probe_state,
                                  JoinMatchFlag match_flag, uint32_t step, uint32_t match_count,
                                  uint32_t probe_row_count);
    static void check_build_index(const Buffer<uint32_t>& first, const Buffer<uint32_t>& next, uint32_t row_count);
    static void check_build_index(const Buffer<uint8_t>& nulls, const Buffer<uint32_t>& first,
                                  const Buffer<uint32_t>& next, uint32_t row_count);
    static void check_build_slice(const Buffer<Slice>& slices, uint32_t row_count);
    static void check_build_slice(const Buffer<uint8_t>& nulls, const Buffer<Slice>& slices, uint32_t row_count);
    static void check_build_column(const ColumnPtr& build_column, uint32_t row_count);
    static void check_build_column(const Buffer<uint8_t>& nulls, const ColumnPtr& build_column, uint32_t row_count);

    // used for probe from ht
    static void prepare_table_items(JoinHashTableItems* table_items, TJoinOp::type join_type, bool with_other_conjunct,
                                    uint32_t batch_count);

    // used for build func
    void prepare_table_items(JoinHashTableItems* table_items, uint32_t row_count);

    void prepare_probe_state(HashTableProbeState* probe_state, uint32_t probe_row_count);
    static void prepare_build_data(Buffer<int32_t>* build_data, uint32_t batch_count);
    static void prepare_probe_data(Buffer<int32_t>* probe_data, uint32_t probe_row_count);

    static bool is_check_cur_row_match_count(TJoinOp::type join_type, bool with_other_conjunct);

    // flag: 0(all 0), 1(all 1), 2(half 0), 3(one third 0)
    static Buffer<uint8_t> create_bools(uint32_t count, int32_t flag);
    static MutableColumnPtr create_column(LogicalType LT);
    static MutableColumnPtr create_column(LogicalType LT, uint32_t start, uint32_t count);
    static MutableColumnPtr create_nullable_column(LogicalType LT);
    static MutableColumnPtr create_nullable_column(LogicalType LT, const Buffer<uint8_t>& nulls, uint32_t start,
                                                   uint32_t count);
    void check_empty_hash_map(TJoinOp::type join_type, int num_probe_rows, int32_t expect_num_rows,
                              int32_t expect_num_colums);

    void sort_results_from_coroutine(Buffer<uint32_t>& pid, Buffer<uint32_t>& bid, int size) {
        std::vector<std::pair<int, int>> zipped;
        for (auto i = 0; i < size; i++) {
            zipped.emplace_back(pid[i], bid[i]);
        }
        std::sort(std::begin(zipped), std::end(zipped), [&](const auto& a, const auto& b) {
            if (a.first == b.first) return a.second > b.second;
            return a.first < b.first;
        });
        for (auto i = 0; i < size; i++) {
            pid[i] = zipped[i].first;
            bid[i] = zipped[i].second;
        }
    }

    static void check_probe_output_slot_ids(const JoinHashTableItems& table_items,
                                            const std::vector<SlotId>& check_slot_ids);
    static void check_build_output_slot_ids(const JoinHashTableItems& table_items,
                                            const std::vector<SlotId>& check_slot_ids);
    static void check_lazy_probe_output_slot_ids(const JoinHashTableItems& table_items,
                                                 const std::vector<SlotId>& check_slot_ids);
    static void check_lazy_build_output_slot_ids(const JoinHashTableItems& table_items,
                                                 const std::vector<SlotId>& check_slot_ids);
    static void check_not_output_slot_ids(const JoinHashTableItems& table_items,
                                          const std::vector<SlotId>& check_slot_ids);

    std::shared_ptr<ObjectPool> _object_pool = nullptr;
    std::shared_ptr<MemPool> _mem_pool = nullptr;
    std::shared_ptr<RuntimeProfile> _runtime_profile = nullptr;
    std::shared_ptr<RuntimeState> _runtime_state = nullptr;
    TypeDescriptor _int_type;
    TypeDescriptor _tinyint_type;
    TypeDescriptor _varchar_type;
    std::shared_ptr<RecordDescriptor> _probe_desc;
    std::shared_ptr<RecordDescriptor> _build_desc;
};

void JoinHashMapTest::check_probe_output_slot_ids(const JoinHashTableItems& table_items,
                                                  const std::vector<SlotId>& check_slot_ids) {
    ASSERT_EQ(table_items.output_probe_column_count, check_slot_ids.size());
    std::vector<SlotId> slot_ids;
    for (const auto& slot : table_items.probe_slots) {
        if (slot.need_output) {
            slot_ids.emplace_back(slot.slot->id());
        }
    }
    std::sort(slot_ids.begin(), slot_ids.end());
    ASSERT_EQ(slot_ids, check_slot_ids);
}

void JoinHashMapTest::check_build_output_slot_ids(const JoinHashTableItems& table_items,
                                                  const std::vector<SlotId>& check_slot_ids) {
    ASSERT_EQ(table_items.output_build_column_count, check_slot_ids.size());
    std::vector<SlotId> slot_ids;
    for (const auto& slot : table_items.build_slots) {
        if (slot.need_output) {
            slot_ids.emplace_back(slot.slot->id());
        }
    }
    std::sort(slot_ids.begin(), slot_ids.end());
    ASSERT_EQ(slot_ids, check_slot_ids);
}

void JoinHashMapTest::check_lazy_probe_output_slot_ids(const JoinHashTableItems& table_items,
                                                       const std::vector<SlotId>& check_slot_ids) {
    ASSERT_EQ(table_items.lazy_output_probe_column_count, check_slot_ids.size());
    std::vector<SlotId> slot_ids;
    for (const auto& slot : table_items.probe_slots) {
        if (slot.need_lazy_materialize) {
            slot_ids.emplace_back(slot.slot->id());
        }
    }
    std::sort(slot_ids.begin(), slot_ids.end());
    ASSERT_EQ(slot_ids, check_slot_ids);
}

void JoinHashMapTest::check_lazy_build_output_slot_ids(const JoinHashTableItems& table_items,
                                                       const std::vector<SlotId>& check_slot_ids) {
    ASSERT_EQ(table_items.lazy_output_build_column_count, check_slot_ids.size());
    std::vector<SlotId> slot_ids;
    for (const auto& slot : table_items.build_slots) {
        if (slot.need_lazy_materialize) {
            slot_ids.emplace_back(slot.slot->id());
        }
    }
    std::sort(slot_ids.begin(), slot_ids.end());
    ASSERT_EQ(slot_ids, check_slot_ids);
}

void JoinHashMapTest::check_not_output_slot_ids(const JoinHashTableItems& table_items,
                                                const std::vector<SlotId>& check_slot_ids) {
    std::vector<SlotId> slot_ids;
    for (const auto& slot : table_items.probe_slots) {
        if (!slot.need_output && !slot.need_lazy_materialize) {
            slot_ids.emplace_back(slot.slot->id());
        }
    }
    for (const auto& slot : table_items.build_slots) {
        if (!slot.need_output && !slot.need_lazy_materialize) {
            slot_ids.emplace_back(slot.slot->id());
        }
    }
    std::sort(slot_ids.begin(), slot_ids.end());
    ASSERT_EQ(slot_ids, check_slot_ids);
}

HashTableParam JoinHashMapTest::create_table_param(TJoinOp::type join_type, size_t output_col_cnt) {
    HashTableParam param;
    param.with_other_conjunct = false;
    param.join_type = join_type;
    param.search_ht_timer = ADD_TIMER(_runtime_profile, "SearchHashTableTime");
    param.output_build_column_timer = ADD_TIMER(_runtime_profile, "OutputBuildColumnTime");
    param.output_probe_column_timer = ADD_TIMER(_runtime_profile, "OutputProbeColumnTime");
    for (size_t i = 0; i < output_col_cnt; i++) {
        param.probe_output_slots.emplace(i);
        param.build_output_slots.emplace(i);
    }
    return param;
}

HashTableParam JoinHashMapTest::create_table_param_int(TJoinOp::type join_type, size_t output_col_cnt) {
    TDescriptorTableBuilder row_desc_builder;
    add_tuple_descriptor(&row_desc_builder, LogicalType::TYPE_INT, false, output_col_cnt);
    add_tuple_descriptor(&row_desc_builder, LogicalType::TYPE_INT, false, output_col_cnt);
    _probe_desc = create_probe_desc(&row_desc_builder);
    _build_desc = create_build_desc(&row_desc_builder);

    HashTableParam param;
    param.with_other_conjunct = false;
    param.join_type = join_type;
    param.search_ht_timer = ADD_TIMER(_runtime_profile, "SearchHashTableTime");
    param.output_build_column_timer = ADD_TIMER(_runtime_profile, "OutputBuildColumnTime");
    param.output_probe_column_timer = ADD_TIMER(_runtime_profile, "OutputProbeColumnTime");
    for (size_t i = 0; i < output_col_cnt; i++) {
        param.probe_output_slots.emplace(i);
        param.build_output_slots.emplace(i);
    }
    param.build_record_desc = _build_desc.get();
    param.probe_record_desc = _probe_desc.get();
    param.probe_output_slots = {1};
    param.build_output_slots = {4};
    param.predicate_slots = {2, 5};
    param.join_keys.emplace_back(JoinKeyDesc{&_int_type, false, nullptr});
    return param;
}

Buffer<uint8_t> JoinHashMapTest::create_bools(uint32_t count, int32_t flag) {
    Buffer<uint8_t> nulls(count);

    if (flag == 0) {
        // all 0
        for (uint32_t i = 0; i < count; i++) {
            nulls[i] = 0;
        }
        return nulls;
    }

    if (flag == 1) {
        // all 1
        for (uint32_t i = 0; i < count; i++) {
            nulls[i] = 1;
        }
        return nulls;
    }

    if (flag == 2) {
        // half 0
        for (uint32_t i = 0; i < count; i++) {
            nulls[i] = static_cast<uint8_t>(i % 2 == 0);
        }
        return nulls;
    }

    if (flag == 3) {
        // one third 0
        for (uint32_t i = 0; i < count; i++) {
            nulls[i] = static_cast<uint8_t>(i % 3 == 0);
        }
    }

    if (flag == 4) {
        for (uint32_t i = 0; i < count; i++) {
            nulls[i] = static_cast<uint8_t>((i % 3 == 0) || (i % 2 == 0));
        }
    }

    return nulls;
}

MutableColumnPtr JoinHashMapTest::create_column(LogicalType LT) {
    if (LT == LogicalType::TYPE_INT) {
        return FixedLengthColumn<int32_t>::create();
    }

    if (LT == LogicalType::TYPE_VARCHAR) {
        return BinaryColumn::create();
    }

    return nullptr;
}

MutableColumnPtr JoinHashMapTest::create_column(LogicalType LT, uint32_t start, uint32_t count) {
    if (LT == LogicalType::TYPE_INT) {
        auto column = FixedLengthColumn<int32_t>::create();
        for (auto i = 0; i < count; i++) {
            column->append_datum(Datum(static_cast<int32_t>(start + i)));
        }
        return column;
    }

    if (LT == LogicalType::TYPE_VARCHAR) {
        auto column = BinaryColumn::create();
        for (auto i = 0; i < count; i++) {
            column->append_string(std::to_string(start + i));
        }
        return column;
    }

    return nullptr;
}

MutableColumnPtr JoinHashMapTest::create_nullable_column(LogicalType LT) {
    if (LT == LogicalType::TYPE_INT) {
        auto data_column = FixedLengthColumn<int32_t>::create();
        auto null_column = FixedLengthColumn<uint8_t>::create();
        return NullableColumn::create(std::move(data_column), std::move(null_column));
    }

    if (LT == LogicalType::TYPE_VARCHAR) {
        auto data_column = BinaryColumn::create();
        auto null_column = FixedLengthColumn<uint8_t>::create();
        return NullableColumn::create(std::move(data_column), std::move(null_column));
    }

    return nullptr;
}

MutableColumnPtr JoinHashMapTest::create_nullable_column(LogicalType LT, const Buffer<uint8_t>& nulls, uint32_t start,
                                                         uint32_t count) {
    if (LT == LogicalType::TYPE_INT) {
        auto data_column = FixedLengthColumn<int32_t>::create();
        auto null_column = FixedLengthColumn<uint8_t>::create();
        for (auto i = 0; i < count; i++) {
            null_column->append_datum(Datum(static_cast<uint8_t>(nulls[i])));
            if (nulls[i] == 0) {
                data_column->append_datum(Datum(static_cast<int32_t>(start + i)));
            } else {
                data_column->append_default();
            }
        }
        return NullableColumn::create(std::move(data_column), std::move(null_column));
    }

    if (LT == LogicalType::TYPE_VARCHAR) {
        auto data_column = BinaryColumn::create();
        auto null_column = FixedLengthColumn<uint8_t>::create();
        for (auto i = 0; i < count; i++) {
            null_column->append_datum(Datum(static_cast<uint8_t>(nulls[i])));
            if (nulls[i] == 0) {
                data_column->append_string(std::to_string(start + i));
            } else {
                data_column->append_default();
            }
        }
        return NullableColumn::create(std::move(data_column), std::move(null_column));
    }

    return nullptr;
}

ColumnPtr JoinHashMapTest::create_int32_column(uint32_t row_count, uint32_t start_value) {
    const auto& int_type_desc = TYPE_INT_DESC;
    MutableColumnPtr column = ColumnHelper::create_column(int_type_desc, false);
    for (int32_t i = 0; i < row_count; i++) {
        column->append_datum(Datum(static_cast<int32_t>(start_value) + i));
    }
    return column;
}

ColumnPtr JoinHashMapTest::create_binary_column(uint32_t row_count, uint32_t start_value) {
    MutableColumnPtr column = ColumnHelper::create_column(TYPE_VARCHAR_DESC, false);
    auto* binary_column = ColumnHelper::as_raw_column<BinaryColumn>(column);
    for (int32_t i = 0; i < row_count; i++) {
        std::string str = std::to_string(start_value + i);
        Slice slice;
        slice.data = reinterpret_cast<char*>(_mem_pool->allocate(str.size()));
        slice.size = str.size();
        memcpy(slice.data, str.data(), str.size());
        binary_column->append(slice);
    }
    return column;
}

void JoinHashMapTest::check_probe_index(const Buffer<uint32_t>& probe_index, uint32_t step, uint32_t match_count,
                                        uint32_t probe_row_count) {
    uint32_t check_count;
    if (config::vector_chunk_size * (step + 1) <= probe_row_count * match_count) {
        check_count = config::vector_chunk_size;
    } else {
        check_count = probe_row_count * match_count - config::vector_chunk_size * step;
    }

    uint32_t start = config::vector_chunk_size * step;
    for (auto i = 0; i < check_count; i++) {
        ASSERT_EQ(probe_index[i], (start + i) / match_count);
    }
}

void JoinHashMapTest::check_build_slice(const Buffer<Slice>& slices, uint32_t row_count) {
    ASSERT_EQ(slices.size(), row_count + 1);
    ASSERT_EQ(slices[0], Slice());

    for (size_t i = 0; i < row_count; i++) {
        Buffer<uint8_t> buffer(1024);
        uint32_t offset = 0;

        // serialize int
        int32_t index = i;
        memcpy(buffer.data() + offset, &index, sizeof(int32_t));
        offset += sizeof(int32_t);

        // serialize varchar
        std::string str = std::to_string(index);
        uint32_t len = str.length();
        memcpy(buffer.data() + offset, &len, sizeof(uint32_t));
        offset += sizeof(uint32_t);
        memcpy(buffer.data() + offset, str.data(), len);
        offset += len;

        // check
        ASSERT_EQ(slices[index + 1], Slice(buffer.data(), offset));
    }
}

void JoinHashMapTest::check_build_slice(const Buffer<uint8_t>& nulls, const Buffer<Slice>& slices, uint32_t row_count) {
    ASSERT_EQ(slices.size(), row_count + 1);
    ASSERT_EQ(slices[0], Slice());

    for (size_t i = 0; i < row_count; i++) {
        Buffer<uint8_t> buffer(1024);
        uint32_t offset = 0;

        if (nulls[i] == 0) {
            // serialize int
            int32_t index = i;
            memcpy(buffer.data() + offset, &index, sizeof(int32_t));
            offset += sizeof(int32_t);

            // serialize varchar
            std::string str = std::to_string(index);
            uint32_t len = str.length();
            memcpy(buffer.data() + offset, &len, sizeof(uint32_t));
            offset += sizeof(uint32_t);
            memcpy(buffer.data() + offset, str.data(), len);
            offset += len;

            // check
            ASSERT_EQ(slices[index + 1], Slice(buffer.data(), offset));
        }
    }
}

void JoinHashMapTest::check_build_column(const Buffer<uint8_t>& nulls, const ColumnPtr& build_column,
                                         uint32_t row_count) {
    auto* column = ColumnHelper::as_raw_column<Int64Column>(build_column);
    const auto& data = column->get_data();

    ASSERT_EQ(column->size(), row_count + 1);
    ASSERT_EQ(data[0], 0);

    for (size_t i = 0; i < row_count; i++) {
        if (nulls[i] == 0) {
            int32_t index = i;
            int64_t check_value = 0;
            auto* ptr = reinterpret_cast<uint8_t*>(&check_value);
            memcpy(ptr, &index, 4);
            memcpy(ptr + 4, &index, 4);
            ASSERT_EQ(check_value, data[i + 1]);
        }
    }
}

void JoinHashMapTest::check_build_column(const ColumnPtr& build_column, uint32_t row_count) {
    auto* column = ColumnHelper::as_raw_column<Int64Column>(build_column);
    const auto& data = column->get_data();

    ASSERT_EQ(column->size(), row_count + 1);
    ASSERT_EQ(data[0], 0);

    for (size_t i = 0; i < row_count; i++) {
        int32_t index = i;
        int64_t check_value = 0;
        auto* ptr = reinterpret_cast<uint8_t*>(&check_value);
        memcpy(ptr, &index, 4);
        memcpy(ptr + 4, &index, 4);
        ASSERT_EQ(check_value, data[i + 1]);
    }
}

void JoinHashMapTest::check_build_index(const Buffer<uint32_t>& first, const Buffer<uint32_t>& next,
                                        uint32_t row_count) {
    ASSERT_EQ(first.size(), JoinHashMapHelper::calc_bucket_size(row_count));
    ASSERT_EQ(next.size(), row_count + 1);
    ASSERT_EQ(next[0], 0);

    Buffer<uint32_t> check_index(row_count + 1, 0);

    for (unsigned int item : first) {
        if (item == 0) {
            continue;
        }
        auto index = item;
        while (index != 0) {
            check_index[index]++;
            index = next[index];
        }
    }

    ASSERT_EQ(check_index[0], 0);
    for (auto i = 1; i < check_index.size(); i++) {
        ASSERT_EQ(check_index[i], 1);
    }
}

void JoinHashMapTest::check_build_index(const Buffer<uint8_t>& nulls, const Buffer<uint32_t>& first,
                                        const Buffer<uint32_t>& next, uint32_t row_count) {
    ASSERT_EQ(first.size(), JoinHashMapHelper::calc_bucket_size(row_count));
    ASSERT_EQ(next.size(), row_count + 1);
    ASSERT_EQ(next[0], 0);

    Buffer<uint32_t> check_index(row_count + 1, 0);

    for (unsigned int item : first) {
        if (item == 0) {
            continue;
        }
        auto index = item;
        while (index != 0) {
            check_index[index]++;
            index = next[index];
        }
    }

    ASSERT_EQ(check_index[0], 0);
    for (auto i = 0; i < row_count; i++) {
        if (nulls[i] == 1) {
            ASSERT_EQ(check_index[i + 1], 0);
        } else {
            ASSERT_EQ(check_index[i + 1], 1);
        }
    }
}

void JoinHashMapTest::check_build_index(const Buffer<uint32_t>& build_index, uint32_t step, uint32_t match_count,
                                        uint32_t probe_row_count) {
    uint32_t check_count = 0;
    if (config::vector_chunk_size * (step + 1) <= probe_row_count * match_count) {
        check_count = config::vector_chunk_size;
    } else {
        check_count = probe_row_count * match_count - config::vector_chunk_size * step;
    }

    uint32_t start = config::vector_chunk_size * step;
    for (auto i = 0; i < check_count; i++) {
        uint32_t quo = (start + i) / match_count;
        uint32_t rem = (start + i) % match_count;
        ASSERT_EQ(build_index[i], 1 + quo + config::vector_chunk_size * (match_count - 1 - rem));
    }
}

void JoinHashMapTest::check_match_index(const Buffer<uint32_t>& probe_match_index, uint32_t start, int32_t count,
                                        uint32_t match_count) {
    for (uint32_t i = 0; i < count / match_count; i++) {
        ASSERT_EQ(probe_match_index[i], match_count);
    }
    ASSERT_EQ(probe_match_index[count / match_count], count % match_count + 1);
}

void JoinHashMapTest::check_probe_state(const JoinHashTableItems& table_items, const HashTableProbeState& probe_state,
                                        JoinMatchFlag match_flag, uint32_t step, uint32_t match_count,
                                        uint32_t probe_row_count) {
    ASSERT_EQ(probe_state.match_flag, match_flag);
    ASSERT_EQ(probe_state.has_remain, (step + 1) * config::vector_chunk_size < probe_row_count * match_count);
    if (probe_row_count * match_count > (step + 1) * config::vector_chunk_size) {
        ASSERT_EQ(probe_state.count, config::vector_chunk_size);
        if (is_check_cur_row_match_count(table_items.join_type, table_items.with_other_conjunct)) {
            ASSERT_EQ(probe_state.cur_row_match_count, ((step + 1) * config::vector_chunk_size + 1) % match_count);
        } else {
            ASSERT_EQ(probe_state.cur_row_match_count, 0);
        }
        ASSERT_EQ(probe_state.cur_probe_index, (step + 1) * config::vector_chunk_size / match_count);
    } else {
        ASSERT_EQ(probe_state.count, probe_row_count * match_count - step * config::vector_chunk_size);
        ASSERT_EQ(probe_state.cur_row_match_count, 0);
        ASSERT_EQ(probe_state.cur_probe_index, 0);
    }
    check_probe_index(probe_state.probe_index, step, match_count, probe_row_count);
    check_build_index(probe_state.build_index, step, match_count, probe_row_count);
}

void JoinHashMapTest::prepare_build_data(Buffer<int32_t>* build_data, uint32_t batch_count) {
    build_data->resize(1 + batch_count * config::vector_chunk_size, 0);
    for (size_t i = 0; i < config::vector_chunk_size; i++) {
        for (size_t j = 0; j < batch_count; j++) {
            (*build_data)[1 + j * config::vector_chunk_size + i] = i;
        }
    }
}

void JoinHashMapTest::prepare_probe_data(Buffer<int32_t>* probe_data, uint32_t probe_row_count) {
    probe_data->resize(probe_row_count);
    for (size_t i = 0; i < probe_row_count; i++) {
        (*probe_data)[i] = i;
    }
}

bool JoinHashMapTest::is_check_cur_row_match_count(TJoinOp::type join_type, bool with_other_conjunct) {
    return join_type == TJoinOp::LEFT_OUTER_JOIN && with_other_conjunct;
}

void JoinHashMapTest::prepare_table_items(JoinHashTableItems* table_items, TJoinOp::type join_type,
                                          bool with_other_conjunct, uint32_t batch_count) {
    table_items->join_type = join_type;
    table_items->with_other_conjunct = with_other_conjunct;
    const auto int_type = TYPE_INT_DESC;
    table_items->join_keys.emplace_back(JoinKeyDesc{&int_type, false, nullptr});
    table_items->next.resize(1 + batch_count * config::vector_chunk_size, 0);
    for (size_t i = 0; i < config::vector_chunk_size; i++) {
        (table_items->next)[1 + i] = 0;
        for (size_t j = 1; j < batch_count; j++) {
            (table_items->next)[1 + j * config::vector_chunk_size + i] = 1 + (j - 1) * config::vector_chunk_size + i;
        }
    }
}

void JoinHashMapTest::prepare_table_items(JoinHashTableItems* table_items, uint32_t row_count) {
    table_items->bucket_size = JoinHashMapHelper::calc_bucket_size(row_count);
    table_items->first.resize(table_items->bucket_size);
    table_items->row_count = row_count;
    table_items->next.resize(row_count + 1);
    table_items->build_pool = std::make_unique<MemPool>();
}

void JoinHashMapTest::prepare_probe_state(HashTableProbeState* probe_state, uint32_t probe_row_count) {
    probe_state->probe_row_count = probe_row_count;
    probe_state->cur_probe_index = 0;
    probe_state->probe_pool = std::make_unique<MemPool>();
    probe_state->search_ht_timer = ADD_TIMER(_runtime_profile, "SearchHashTableTime");
    probe_state->output_probe_column_timer = ADD_TIMER(_runtime_profile, "OutputProbeColumnTime");
    probe_state->build_index.resize(config::vector_chunk_size + 8);
    probe_state->probe_index.resize(config::vector_chunk_size + 8);
    probe_state->next.resize(config::vector_chunk_size);
    probe_state->probe_match_index.resize(config::vector_chunk_size);
    probe_state->build_match_index.resize(config::vector_chunk_size);
    probe_state->probe_match_filter.resize(config::vector_chunk_size);
    probe_state->buckets.resize(config::vector_chunk_size);
    probe_state->is_nulls.resize(config::vector_chunk_size);

    for (size_t i = 0; i < probe_row_count; i++) {
        probe_state->next[i] = 1 + 2 * config::vector_chunk_size + i;
    }
}

void JoinHashMapTest::check_int32_column(const Column& column, uint32_t row_count, uint32_t start_value) {
    ASSERT_EQ(column.size(), row_count);
    const auto& int_32_column = reinterpret_cast<const Int32Column&>(column);
    const auto data = int_32_column.immutable_data();

    for (uint32_t i = 0; i < row_count; i++) {
        ASSERT_EQ(data[i], start_value + i);
    }
}

void JoinHashMapTest::check_probe_index_column(const Column& column, const std::vector<uint32_t>& idxs) {
    const auto& uint_32_column = reinterpret_cast<const UInt32Column&>(column);
    ASSERT_EQ(column.size(), idxs.size());
    for (size_t i = 0; i < idxs.size(); i++) {
        ASSERT_EQ(uint_32_column.get(i).get_uint32(), idxs[i]);
    }
}

ColumnPtr JoinHashMapTest::create_int32_nullable_column(uint32_t row_count, uint32_t start_value) {
    const auto& int_type_desc = TYPE_INT_DESC;
    MutableColumnPtr data_column = ColumnHelper::create_column(int_type_desc, false);
    NullColumn::MutablePtr null_column = NullColumn::create();
    for (int32_t i = 0; i < row_count; i++) {
        if ((start_value + i) % 2 == 0) {
            data_column->append_datum(static_cast<int32_t>(start_value + i));
            null_column->append(0);
        } else {
            data_column->append_default();
            null_column->append(1);
        }
    }
    return NullableColumn::create(std::move(data_column), std::move(null_column));
}

void JoinHashMapTest::check_binary_column(const ColumnPtr& column, uint32_t row_count, uint32_t start_value) {
    auto* binary_column = ColumnHelper::as_raw_column<BinaryColumn>(column);
    auto data = binary_column->immutable_data();

    for (uint32_t i = 0; i < row_count; i++) {
        std::string str = std::to_string(start_value + i);
        Slice check_slice;
        check_slice.data = str.data();
        check_slice.size = str.size();
        ASSERT_TRUE(check_slice == data[i]);
    }
}

void JoinHashMapTest::check_null_column(const ColumnPtr& column, uint32_t row_count) {
    ASSERT_EQ(column->size(), row_count);
    for (size_t i = 0; i < row_count; i++) {
        ASSERT_TRUE(column->is_null(i));
    }
}

void JoinHashMapTest::check_int32_nullable_column(const Column& column, uint32_t row_count, uint32_t start_value) {
    const auto& nullable_column = reinterpret_cast<const NullableColumn&>(column);
    const auto& data_column = nullable_column.data_column();
    const auto data = reinterpret_cast<const Int32Column&>(*data_column).immutable_data();
    const auto& null_column = nullable_column.null_column();
    const auto null_data = null_column->immutable_data();

    uint32_t index = 0;
    for (uint32_t i = 0; i < row_count; i++) {
        if ((start_value + i) % 2 == 0) {
            ASSERT_EQ(data[index], start_value + i);
            ASSERT_EQ(null_data[index], 0);
            index++;
        }
    }
    ASSERT_EQ(index, data.size());
    ASSERT_EQ(index, null_data.size());
}

ChunkPtr JoinHashMapTest::create_int32_probe_chunk(uint32_t count, uint32_t start_value, bool nullable) {
    auto chunk = std::make_shared<Chunk>();
    if (!nullable) {
        chunk->append_column(create_int32_column(count, start_value), 0);
        chunk->append_column(create_int32_column(count, start_value + 10), 1);
        chunk->append_column(create_int32_column(count, start_value + 20), 2);
    } else {
        chunk->append_column(create_int32_nullable_column(count, start_value), 0);
        chunk->append_column(create_int32_nullable_column(count, start_value + 10), 1);
        chunk->append_column(create_int32_nullable_column(count, start_value + 20), 2);
    }
    return chunk;
}

ChunkPtr JoinHashMapTest::create_binary_probe_chunk(uint32_t count, uint32_t start_value, bool nullable) {
    auto chunk = std::make_shared<Chunk>();
    if (!nullable) {
        chunk->append_column(create_binary_column(count, start_value), 0);
        chunk->append_column(create_binary_column(count, start_value + 10), 1);
        chunk->append_column(create_binary_column(count, start_value + 20), 2);
    } else {
        //TODO:
    }
    return chunk;
}

ChunkPtr JoinHashMapTest::create_int32_build_chunk(uint32_t count, uint32_t start_value, bool nullable) {
    auto chunk = std::make_shared<Chunk>();
    if (!nullable) {
        chunk->append_column(create_int32_column(count, start_value), 3);
        chunk->append_column(create_int32_column(count, start_value + 10), 4);
        chunk->append_column(create_int32_column(count, start_value + 20), 5);
    } else {
        chunk->append_column(create_int32_nullable_column(count, start_value), 3);
        chunk->append_column(create_int32_nullable_column(count, start_value + 10), 4);
        chunk->append_column(create_int32_nullable_column(count, start_value + 20), 5);
    }
    return chunk;
}

ChunkPtr JoinHashMapTest::create_binary_build_chunk(uint32_t count, bool nullable) {
    auto chunk = std::make_shared<Chunk>();
    if (!nullable) {
        chunk->append_column(create_binary_column(count, 0), 3);
        chunk->append_column(create_binary_column(count, 10), 4);
        chunk->append_column(create_binary_column(count, 20), 5);
    } else {
        //TODO: implement
    }
    return chunk;
}

// Check probe chunk's result for empty hash table with different join type.
void JoinHashMapTest::check_empty_hash_map(TJoinOp::type join_type, int num_probe_rows, int32_t expect_num_rows,
                                           int32_t expect_num_colums) {
    TDescriptorTableBuilder row_desc_builder;
    add_tuple_descriptor(&row_desc_builder, LogicalType::TYPE_INT, false);
    add_tuple_descriptor(&row_desc_builder, LogicalType::TYPE_INT, false);

    auto probe_record_desc = create_probe_desc(&row_desc_builder);
    auto build_record_desc = create_build_desc(&row_desc_builder);

    HashTableParam param = create_table_param(join_type, 6);
    param.join_keys.emplace_back(JoinKeyDesc{&_int_type, false, nullptr});
    param.join_keys.emplace_back(JoinKeyDesc{&_int_type, false, nullptr});
    param.probe_record_desc = probe_record_desc.get();
    param.build_record_desc = build_record_desc.get();

    JoinHashTable hash_table;
    hash_table.create(param);

    ASSERT_TRUE(hash_table.build(_runtime_state.get()).ok());

    auto probe_chunk = create_int32_probe_chunk(num_probe_rows, 1, false);
    ChunkPtr result_chunk = std::make_shared<Chunk>();
    Columns probe_key_columns;
    bool eos = false;
    ASSERT_TRUE(hash_table.probe(_runtime_state.get(), probe_key_columns, &probe_chunk, &result_chunk, &eos).ok());

    ASSERT_EQ(result_chunk->num_rows(), expect_num_rows);
    ASSERT_EQ(result_chunk->num_columns(), expect_num_colums);
    if (expect_num_rows > 0 && expect_num_colums > 0) {
        // check probe's output column
        for (int i = 0; i < 3; i++) {
            if (result_chunk->columns()[i]->is_nullable()) {
                check_int32_column(*ColumnHelper::get_data_column(result_chunk->columns()[i].get()), num_probe_rows,
                                   i * 10 + 1);
            } else {
                check_int32_column(*result_chunk->columns()[i], num_probe_rows, i * 10 + 1);
            }
        }
        if (expect_num_colums > 3) {
            // check build's output column
            for (int i = 3; i < 6; i++) {
                check_null_column(result_chunk->columns()[i], num_probe_rows);
            }
        }
    }
}

TSlotDescriptor JoinHashMapTest::create_slot_descriptor(const std::string& column_name, LogicalType column_type,
                                                        int32_t column_pos, bool nullable) {
    TSlotDescriptorBuilder slot_desc_builder;
    if (column_type == LogicalType::TYPE_VARCHAR) {
        return slot_desc_builder.string_type(255)
                .column_name(column_name)
                .column_pos(column_pos)
                .nullable(nullable)
                .build();
    }
    return slot_desc_builder.type(column_type)
            .column_name(column_name)
            .column_pos(column_pos)
            .nullable(nullable)
            .build();
}

void JoinHashMapTest::add_tuple_descriptor(TDescriptorTableBuilder* table_desc_builder, LogicalType column_type,
                                           bool nullable, size_t column_count) {
    TTupleDescriptorBuilder tuple_desc_builder;
    for (size_t i = 0; i < column_count; i++) {
        auto slot = create_slot_descriptor("c" + std::to_string(i), column_type, i, nullable);
        tuple_desc_builder.add_slot(slot);
    }
    tuple_desc_builder.build(table_desc_builder);
}

std::shared_ptr<RuntimeProfile> JoinHashMapTest::create_runtime_profile() {
    auto profile = std::make_shared<RuntimeProfile>("test");
    profile->set_metadata(1);
    return profile;
}

DescriptorTbl* JoinHashMapTest::create_descriptor_tbl(TDescriptorTableBuilder* table_desc_builder) {
    auto* tbl = _object_pool->add(new DescriptorTbl());
    auto thrift_tbl = table_desc_builder->desc_tbl();

    for (const auto& tdesc : thrift_tbl.tupleDescriptors) {
        auto* tuple_desc = _object_pool->add(new TupleDescriptor(tdesc));
        tbl->_tuple_desc_map[tdesc.id] = tuple_desc;
    }

    for (const auto& sdesc : thrift_tbl.slotDescriptors) {
        auto* slot_desc = _object_pool->add(new SlotDescriptor(sdesc));
        tbl->_slot_desc_map[sdesc.id] = slot_desc;

        auto tuple = tbl->_tuple_desc_map.find(sdesc.parent);
        CHECK(tuple != tbl->_tuple_desc_map.end());
        tuple->second->add_slot(slot_desc);
    }

    return tbl;
}

std::shared_ptr<RecordDescriptor> JoinHashMapTest::create_probe_desc(TDescriptorTableBuilder* probe_desc_builder) {
    std::vector<TTupleId> row_tuples = std::vector<TTupleId>{0};
    auto* tbl = create_descriptor_tbl(probe_desc_builder);
    return std::make_shared<RecordDescriptor>(*tbl, row_tuples);
}

std::shared_ptr<RecordDescriptor> JoinHashMapTest::create_build_desc(TDescriptorTableBuilder* build_desc_builder) {
    std::vector<TTupleId> row_tuples = std::vector<TTupleId>{1};
    auto* tbl = create_descriptor_tbl(build_desc_builder);
    return std::make_shared<RecordDescriptor>(*tbl, row_tuples);
}

std::shared_ptr<RuntimeState> JoinHashMapTest::create_runtime_state() {
    TUniqueId fragment_id;
    TQueryOptions query_options;
    query_options.batch_size = config::vector_chunk_size;
    TQueryGlobals query_globals;
    auto runtime_state = std::make_shared<RuntimeState>(fragment_id, query_options, query_globals, nullptr);
    runtime_state->init_instance_mem_tracker();
    return runtime_state;
}

// NOLINTNEXTLINE
TEST_F(JoinHashMapTest, JoinKeyHash) {
    const uint32_t num_buckets = 1 << 16;
    const uint32_t log_num_buckets = 16;

    auto get_hash_statistics = [&](const std::vector<uint32_t>& count_per_bucket) {
        uint32_t min_count = *std::ranges::min_element(count_per_bucket);
        uint32_t max_count = *std::ranges::max_element(count_per_bucket);

        return std::make_tuple(min_count, max_count);
    };

    {
        std::vector<uint32_t> count_per_bucket(num_buckets);
        for (int32_t i = 0; i < num_buckets * 3 * 5; i += 3) {
            auto bucket = JoinKeyHash<int32_t>()(i, num_buckets, log_num_buckets);
            count_per_bucket[bucket]++;
        }
        auto [min_count, max_count] = get_hash_statistics(count_per_bucket);
        // crc32: 0, 11
        ASSERT_EQ(0, min_count);
        ASSERT_EQ(11, max_count);
    }

    {
        std::vector<uint32_t> count_per_bucket(num_buckets);
        for (int32_t i = 0; i < num_buckets * 7 * 5; i += 7) {
            auto bucket = JoinKeyHash<int32_t>()(i, num_buckets, log_num_buckets);
            count_per_bucket[bucket]++;
        }
        auto [min_count, max_count] = get_hash_statistics(count_per_bucket);
        // crc32: 0, 14
        ASSERT_EQ(0, min_count);
        ASSERT_EQ(14, max_count);
    }

    {
        std::vector<uint32_t> count_per_bucket(num_buckets);
        for (int32_t i = 0; i < num_buckets * 5; i++) {
            auto bucket = JoinKeyHash<int32_t>()(i, num_buckets, log_num_buckets);
            count_per_bucket[bucket]++;
        }
        auto [min_count, max_count] = get_hash_statistics(count_per_bucket);
        // crc32: 4, 6
        ASSERT_EQ(4, min_count);
        ASSERT_EQ(6, max_count);
    }

    {
        std::vector<uint32_t> count_per_bucket(num_buckets);
        for (int32_t i = 0; i < num_buckets * 3 * 5; i += 3) {
            auto bucket = JoinKeyHash<int64_t>()(i, num_buckets, log_num_buckets);
            count_per_bucket[bucket]++;
        }
        auto [min_count, max_count] = get_hash_statistics(count_per_bucket);
        // crc32: 0, 12
        ASSERT_EQ(3, min_count);
        ASSERT_EQ(7, max_count);
    }

    {
        std::vector<uint32_t> count_per_bucket(num_buckets);
        for (int32_t i = 0; i < num_buckets * 7 * 5; i += 7) {
            auto bucket = JoinKeyHash<int64_t>()(i, num_buckets, log_num_buckets);
            count_per_bucket[bucket]++;
        }
        auto [min_count, max_count] = get_hash_statistics(count_per_bucket);
        // crc32: 0, 15
        ASSERT_EQ(4, min_count);
        ASSERT_EQ(7, max_count);
    }

    {
        std::vector<uint32_t> count_per_bucket(num_buckets);
        for (int32_t i = 0; i < num_buckets * 5; i++) {
            auto bucket = JoinKeyHash<int64_t>()(i, num_buckets, log_num_buckets);
            count_per_bucket[bucket]++;
        }
        auto [min_count, max_count] = get_hash_statistics(count_per_bucket);
        // crc32: 5, 5
        ASSERT_EQ(4, min_count);
        ASSERT_EQ(6, max_count);
    }

    auto v3 = JoinKeyHash<Slice>()(Slice{"abcd", 4}, num_buckets, log_num_buckets);
    ASSERT_EQ(v3, 11538);
}

// NOLINTNEXTLINE
TEST_F(JoinHashMapTest, CalcBucketNum) {
    const uint32_t num_buckets = 1 << 2;
    const uint32_t log_num_buckets = 2;
    uint32_t bucket_num = JoinHashMapHelper::calc_bucket_num(1, num_buckets, log_num_buckets);
    ASSERT_EQ(2, bucket_num);
}

// NOLINTNEXTLINE
TEST_F(JoinHashMapTest, CalcBucketNums) {
    const uint32_t num_buckets = 1 << 2;
    const uint32_t log_num_buckets = 2;

    Buffer<int32_t> data{1, 2, 3, 4};
    Buffer<uint32_t> buckets{0, 0, 0, 0};
    Buffer<uint32_t> check_buckets{2, 0, 3, 1};

    JoinHashMapHelper::calc_bucket_nums<int32_t>(data, num_buckets, log_num_buckets, &buckets, 0, 4);
    for (size_t i = 0; i < buckets.size(); i++) {
        ASSERT_EQ(buckets[i], check_buckets[i]);
    }
}

// NOLINTNEXTLINE
TEST_F(JoinHashMapTest, GetHashKey) {
    auto c1 = JoinHashMapTest::create_int32_column(2, 0);
    auto c2 = JoinHashMapTest::create_int32_column(2, 2);
    Columns columns{c1, c2};
    Buffer<uint8_t> buffer(1024);

    auto slice = JoinHashMapHelper::get_hash_key(columns, 0, buffer.data());
    ASSERT_EQ(slice.size, 8);
    const auto* ptr = reinterpret_cast<const int32_t*>(slice.data);
    ASSERT_EQ(ptr[0], 0);
    ASSERT_EQ(ptr[1], 2);
    ASSERT_EQ(ptr[2], 0);
    ASSERT_EQ(ptr[3], 0);
}

// NOLINTNEXTLINE
TEST_F(JoinHashMapTest, CompileFixedSizeKeyColumn) {
    auto type = TYPE_BIGINT_DESC;
    auto data_column = ColumnHelper::create_column(type, false);
    data_column->resize(2);

    auto c1 = JoinHashMapTest::create_int32_column(2, 0);
    auto c2 = JoinHashMapTest::create_int32_column(2, 2);
    Columns columns{c1, c2};

    std::vector<uint32_t> serialized_fixed_size_key_bytes{4, 4};
    JoinHashMapHelper::serialize_fixed_size_key_column<LogicalType::TYPE_BIGINT>(columns, data_column.get(),
                                                                                 serialized_fixed_size_key_bytes, 0, 2);

    auto* c3 = ColumnHelper::as_raw_column<Int64Column>(data_column);
    ASSERT_EQ(c3->get_data()[0], 8589934592l);
    ASSERT_EQ(c3->get_data()[1], 12884901889l);
}

// NOLINTNEXTLINE
TEST_F(JoinHashMapTest, ProbeNullOutput) {
    JoinHashTableItems table_items;
    HashTableProbeState probe_state;
    table_items.probe_column_count = 3;

    TDescriptorTableBuilder row_desc_builder;
    add_tuple_descriptor(&row_desc_builder, LogicalType::TYPE_INT, false);
    add_tuple_descriptor(&row_desc_builder, LogicalType::TYPE_INT, false);
    auto record_desc = create_probe_desc(&row_desc_builder);
    vector<HashTableSlotDescriptor> hash_table_slot_vec;
    for (auto* slot : record_desc->slots()) {
        HashTableSlotDescriptor hash_table_slot{};
        hash_table_slot.slot = slot;
        hash_table_slot.need_output = true;
        hash_table_slot_vec.emplace_back(hash_table_slot);
    }
    table_items.probe_slots = hash_table_slot_vec;

    auto join_hash_map = std::make_unique<JoinHashMapForOneKey(TYPE_INT)>(&table_items, &probe_state);

    auto chunk = std::make_shared<Chunk>();
    join_hash_map->_probe_null_output<false>(&chunk, 2);

    ASSERT_EQ(chunk->num_columns(), 3);

    for (size_t i = 0; i < chunk->num_columns(); i++) {
        auto null_column = ColumnHelper::as_raw_column<NullableColumn>(chunk->columns()[i])->null_column();
        for (size_t j = 0; j < 2; j++) {
            ASSERT_EQ(null_column->immutable_data()[j], 1);
        }
    }
}

// NOLINTNEXTLINE
TEST_F(JoinHashMapTest, BuildDefaultOutput) {
    JoinHashTableItems table_items;
    HashTableProbeState probe_state;
    table_items.build_column_count = 3;

    TDescriptorTableBuilder row_desc_builder;
    add_tuple_descriptor(&row_desc_builder, LogicalType::TYPE_INT, false);
    add_tuple_descriptor(&row_desc_builder, LogicalType::TYPE_INT, false);
    auto record_desc = create_probe_desc(&row_desc_builder);

    vector<HashTableSlotDescriptor> hash_table_slot_vec;
    for (auto* slot : record_desc->slots()) {
        HashTableSlotDescriptor hash_table_slot{};
        hash_table_slot.slot = slot;
        hash_table_slot.need_output = true;
        hash_table_slot_vec.emplace_back(hash_table_slot);
    }
    table_items.build_slots = hash_table_slot_vec;

    auto chunk = std::make_shared<Chunk>();
    auto join_hash_map = std::make_unique<JoinHashMapForOneKey(TYPE_INT)>(&table_items, &probe_state);
    join_hash_map->_build_default_output(&chunk, 2);

    ASSERT_EQ(chunk->num_columns(), 3);

    for (size_t i = 0; i < chunk->num_columns(); i++) {
        auto null_column = ColumnHelper::as_raw_column<NullableColumn>(chunk->columns()[i])->null_column();
        for (size_t j = 0; j < 2; j++) {
            ASSERT_EQ(null_column->immutable_data()[j], 1);
        }
    }
}

// NOLINTNEXTLINE
TEST_F(JoinHashMapTest, JoinBuildProbeFunc) {
    JoinHashTableItems table_items;
    HashTableProbeState probe_state;

    auto type = TYPE_INT_DESC;
    auto build_column = ColumnHelper::create_column(type, false);
    build_column->append_default();
    build_column->append(*JoinHashMapTest::create_int32_column(10, 0), 0, 10);
    auto probe_column = JoinHashMapTest::create_int32_column(10, 0);
    table_items.first.resize(16, 0);
    table_items.key_columns.emplace_back(std::move(build_column));
    table_items.bucket_size = 16;
    table_items.row_count = 10;
    table_items.next.resize(11);
    probe_state.probe_row_count = 10;
    probe_state.buckets.resize(config::vector_chunk_size);
    probe_state.next.resize(config::vector_chunk_size, 0);
    Columns probe_columns{probe_column};
    probe_state.key_columns = &probe_columns;

    using BuildKeyConstructor = BuildKeyConstructorForOneKey<LogicalType::TYPE_INT>;
    using ProbeKeyConstructor = ProbeKeyConstructorForOneKey<LogicalType::TYPE_INT>;
    using JoinHashMapMethod = BucketChainedJoinHashMap<LogicalType::TYPE_INT>;

    BuildKeyConstructor::prepare(nullptr, &table_items);
    BuildKeyConstructor::build_key(nullptr, &table_items);
    JoinHashMapMethod::build_prepare(nullptr, &table_items);
    JoinHashMapMethod::construct_hash_table(&table_items, BuildKeyConstructor::get_key_data(table_items),
                                            BuildKeyConstructor::get_is_nulls(table_items));

    ProbeKeyConstructor::prepare(nullptr, &probe_state);
    ProbeKeyConstructor::build_key(table_items, &probe_state);
    JoinHashMapMethod::lookup_init(table_items, &probe_state, BuildKeyConstructor().get_key_data(table_items),
                                   ProbeKeyConstructor().get_key_data(probe_state), probe_state.null_array);

    for (size_t i = 0; i < 10; i++) {
        size_t found_count = 0;
        size_t probe_index = probe_state.next[i];
        auto data = ColumnHelper::as_raw_column<Int32Column>(table_items.key_columns[0])->get_data();
        while (probe_index != 0) {
            if (i == data[probe_index]) {
                found_count++;
            }
            probe_index = table_items.next[probe_index];
        }
        ASSERT_EQ(found_count, 1);
    }
}

// NOLINTNEXTLINE
TEST_F(JoinHashMapTest, JoinBuildProbeFuncNullable) {
    JoinHashTableItems table_items;
    HashTableProbeState probe_state;

    auto type = TYPE_INT_DESC;
    auto build_column = ColumnHelper::create_column(type, true);
    build_column->append_default();
    build_column->append(*JoinHashMapTest::create_int32_nullable_column(10, 0), 0, 10);
    auto probe_column = JoinHashMapTest::create_int32_nullable_column(10, 0);
    table_items.first.resize(16, 0);
    table_items.key_columns.emplace_back(std::move(build_column));
    table_items.bucket_size = 16;
    table_items.row_count = 10;
    table_items.next.resize(11);
    probe_state.probe_row_count = 10;
    probe_state.buckets.resize(config::vector_chunk_size);
    probe_state.next.resize(config::vector_chunk_size, 0);
    Columns probe_columns{probe_column};
    probe_state.key_columns = &probe_columns;

    using BuildKeyConstructor = BuildKeyConstructorForOneKey<LogicalType::TYPE_INT>;
    using ProbeKeyConstructor = ProbeKeyConstructorForOneKey<LogicalType::TYPE_INT>;
    using JoinHashMapMethod = BucketChainedJoinHashMap<LogicalType::TYPE_INT>;

    BuildKeyConstructor::prepare(nullptr, &table_items);
    BuildKeyConstructor::build_key(nullptr, &table_items);
    JoinHashMapMethod::build_prepare(nullptr, &table_items);
    JoinHashMapMethod::construct_hash_table(&table_items, BuildKeyConstructor::get_key_data(table_items),
                                            BuildKeyConstructor::get_is_nulls(table_items));

    ProbeKeyConstructor::prepare(nullptr, &probe_state);
    ProbeKeyConstructor::build_key(table_items, &probe_state);
    JoinHashMapMethod::lookup_init(table_items, &probe_state, BuildKeyConstructor().get_key_data(table_items),
                                   ProbeKeyConstructor().get_key_data(probe_state), probe_state.null_array);

    for (size_t i = 0; i < 10; i++) {
        size_t found_count = 0;
        size_t probe_index = probe_state.next[i];
        auto data_column = ColumnHelper::as_raw_column<NullableColumn>(table_items.key_columns[0])->data_column();
        auto data = ColumnHelper::as_raw_column<Int32Column>(data_column)->get_data();
        while (probe_index != 0) {
            if (i == data[probe_index]) {
                found_count++;
            }
            probe_index = table_items.next[probe_index];
        }
        if (i % 2 == 1) {
            ASSERT_EQ(found_count, 0);
        } else {
            ASSERT_EQ(found_count, 1);
        }
    }
}

// NOLINTNEXTLINE
TEST_F(JoinHashMapTest, DirectMappingJoinBuildProbeFunc) {
    TDescriptorTableBuilder row_desc_builder;
    add_tuple_descriptor(&row_desc_builder, LogicalType::TYPE_TINYINT, false, 1);
    add_tuple_descriptor(&row_desc_builder, LogicalType::TYPE_TINYINT, false, 1);

    auto probe_record_desc = create_probe_desc(&row_desc_builder);
    auto build_record_desc = create_build_desc(&row_desc_builder);

    HashTableParam param = create_table_param(TJoinOp::INNER_JOIN, 2);
    param.probe_record_desc = probe_record_desc.get();
    param.build_record_desc = build_record_desc.get();
    param.join_keys.emplace_back(JoinKeyDesc{&_tinyint_type, false, nullptr});

    JoinHashTable ht;

    // build chunk
    auto build_chunk = std::make_shared<Chunk>();
    auto build_column = Int8Column::create();
    down_cast<Int8Column*>(build_column.get())->append({-5, -3, -1, 0, 1, 3, 5});
    build_chunk->append_column(std::move(build_column), 1);

    // probe chunk
    auto probe_chunk = std::make_shared<Chunk>();
    auto probe_column = Int8Column::create();
    down_cast<Int8Column*>(probe_column.get())->append({-8, -5, 0, 1, 2, 3, 4, 5});
    probe_chunk->append_column(probe_column->clone(), 0);
    Columns probe_key_columns = {probe_column->clone()};

    // result chunk
    ChunkPtr result_chunk = std::make_shared<Chunk>();
    bool eos = false;

    // build and probe
    ht.create(param);
    Columns key_columns{build_chunk->columns()[0]};
    ht.append_chunk(build_chunk, key_columns);
    (void)ht.build(_runtime_state.get());
    (void)ht.probe(_runtime_state.get(), probe_key_columns, &probe_chunk, &result_chunk, &eos);

    // check
    ASSERT_EQ(result_chunk->columns().size(), 2);
    auto* result_column = result_chunk->get_column_raw_ptr_by_slot_id(1);
    auto result_data = down_cast<Int8Column*>(result_column)->get_data();
    std::sort(result_data.begin(), result_data.end());
    Buffer<int8_t> check_data = {-5, 0, 1, 3, 5};
    ASSERT_TRUE(result_data == check_data);
}

// NOLINTNEXTLINE
TEST_F(JoinHashMapTest, DirectMappingJoinBuildProbeFuncNullable) {
    TDescriptorTableBuilder row_desc_builder;
    add_tuple_descriptor(&row_desc_builder, LogicalType::TYPE_TINYINT, true, 1);
    add_tuple_descriptor(&row_desc_builder, LogicalType::TYPE_TINYINT, true, 1);

    auto probe_record_desc = create_probe_desc(&row_desc_builder);
    auto build_record_desc = create_build_desc(&row_desc_builder);

    HashTableParam param = create_table_param(TJoinOp::INNER_JOIN, 2);
    param.probe_record_desc = probe_record_desc.get();
    param.build_record_desc = build_record_desc.get();
    param.join_keys.emplace_back(JoinKeyDesc{&_tinyint_type, false, nullptr});

    JoinHashTable ht;

    // build chunk
    auto build_chunk = std::make_shared<Chunk>();
    auto build_data_column = FixedLengthColumn<int8_t>::create();
    auto build_null_column = NullColumn::create();
    build_data_column->append({-5, 0, 0, 0, 1, 3, 5});
    build_null_column->append({0, 1, 0, 1, 0, 0, 0});
    auto build_column = NullableColumn::create(std::move(build_data_column), std::move(build_null_column));
    build_chunk->append_column(std::move(build_column), 1);

    // probe chunk
    auto probe_chunk = std::make_shared<Chunk>();
    auto probe_data_column = FixedLengthColumn<int8_t>::create();
    auto probe_null_column = NullColumn::create();
    probe_data_column->append({-5, 0, 0, 0, 3, 0, 5, 0});
    probe_null_column->append({0, 1, 0, 1, 0, 1, 0, 1});
    ColumnPtr probe_column = NullableColumn::create(std::move(probe_data_column), std::move(probe_null_column));
    probe_chunk->append_column(probe_column, 0);
    Columns probe_key_columns = {probe_column};

    // result chunk
    ChunkPtr result_chunk = std::make_shared<Chunk>();
    bool eos = false;

    // build and probe
    ht.create(param);
    Columns key_columns{build_chunk->columns()[0]};
    ht.append_chunk(build_chunk, key_columns);
    (void)ht.build(_runtime_state.get());
    (void)ht.probe(_runtime_state.get(), probe_key_columns, &probe_chunk, &result_chunk, &eos);

    // check
    ASSERT_EQ(result_chunk->columns().size(), 2);
    auto* result_column = result_chunk->get_column_raw_ptr_by_slot_id(1);
    auto* result_data_column = down_cast<Int8Column*>(down_cast<NullableColumn*>(result_column)->data_column_raw_ptr());
    auto* result_null_column =
            down_cast<UInt8Column*>(down_cast<NullableColumn*>(result_column)->null_column_raw_ptr());
    auto result_data = result_data_column->get_data();
    auto result_null = result_null_column->get_data();
    std::sort(result_data.begin(), result_data.end());
    std::sort(result_null.begin(), result_null.end());
    Buffer<int8_t> check_data = {-5, 0, 3, 5};
    Buffer<uint8_t> check_null = {0, 0, 0, 0};
    ASSERT_TRUE(result_data == check_data);
    ASSERT_TRUE(result_null == check_null);
}

// NOLINTNEXTLINE
TEST_F(JoinHashMapTest, FixedSizeJoinBuildProbeFunc) {
    JoinHashTableItems table_items;
    HashTableProbeState probe_state;

    auto build_column1 = ColumnHelper::create_column(_int_type, false);
    build_column1->append_default();
    build_column1->append(*JoinHashMapTest::create_int32_column(10, 0), 0, 10);

    auto build_column2 = ColumnHelper::create_column(_int_type, false);
    build_column2->append_default();
    build_column2->append(*JoinHashMapTest::create_int32_column(10, 100), 0, 10);

    auto probe_column1 = JoinHashMapTest::create_int32_column(10, 0);
    auto probe_column2 = JoinHashMapTest::create_int32_column(10, 100);

    table_items.first.resize(16, 0);
    table_items.key_columns.emplace_back(std::move(build_column1));
    table_items.key_columns.emplace_back(std::move(build_column2));
    table_items.bucket_size = 16;
    table_items.row_count = 10;
    table_items.next.resize(11);
    table_items.join_keys.emplace_back(JoinKeyDesc{&_int_type, false, nullptr});
    table_items.join_keys.emplace_back(JoinKeyDesc{&_int_type, false, nullptr});
    probe_state.probe_row_count = 10;
    probe_state.buckets.resize(config::vector_chunk_size);
    probe_state.next.resize(config::vector_chunk_size, 0);
    Columns probe_columns{probe_column1, probe_column2};
    probe_state.key_columns = &probe_columns;
    table_items.serialized_fixed_size_key_bytes.emplace_back(4);
    table_items.serialized_fixed_size_key_bytes.emplace_back(4);

    using BuildKeyConstructor = BuildKeyConstructorForSerializedFixedSize<LogicalType::TYPE_BIGINT>;
    using ProbeKeyConstructor = ProbeKeyConstructorForSerializedFixedSize<LogicalType::TYPE_BIGINT>;
    using JoinHashMapMethod = BucketChainedJoinHashMap<LogicalType::TYPE_BIGINT>;

    BuildKeyConstructor::prepare(_runtime_state.get(), &table_items);
    BuildKeyConstructor::build_key(_runtime_state.get(), &table_items);
    JoinHashMapMethod::build_prepare(_runtime_state.get(), &table_items);
    JoinHashMapMethod::construct_hash_table(&table_items, BuildKeyConstructor::get_key_data(table_items),
                                            BuildKeyConstructor::get_is_nulls(table_items));

    ProbeKeyConstructor::prepare(_runtime_state.get(), &probe_state);
    ProbeKeyConstructor::build_key(table_items, &probe_state);
    JoinHashMapMethod::lookup_init(table_items, &probe_state, BuildKeyConstructor().get_key_data(table_items),
                                   ProbeKeyConstructor().get_key_data(probe_state), probe_state.null_array);

    for (size_t i = 0; i < 10; i++) {
        size_t found_count = 0;
        size_t probe_index = probe_state.next[i];
        auto* data_column = ColumnHelper::as_raw_column<Int64Column>(table_items.build_key_column);
        auto data = data_column->get_data();
        while (probe_index != 0) {
            if ((100 + i) * (1ul << 32u) + i == data[probe_index]) {
                found_count++;
            }
            probe_index = table_items.next[probe_index];
        }
        ASSERT_EQ(found_count, 1);
    }
}

// NOLINTNEXTLINE
TEST_F(JoinHashMapTest, FixedSizeJoinBuildProbeFuncNullable) {
    JoinHashTableItems table_items;
    HashTableProbeState probe_state;

    auto build_column1 = ColumnHelper::create_column(_int_type, true);
    build_column1->append_default();
    build_column1->append(*JoinHashMapTest::create_int32_nullable_column(10, 0), 0, 10);

    auto build_column2 = ColumnHelper::create_column(_int_type, true);
    build_column2->append_default();
    build_column2->append(*JoinHashMapTest::create_int32_nullable_column(10, 100), 0, 10);

    auto probe_column1 = JoinHashMapTest::create_int32_nullable_column(10, 0);
    auto probe_column2 = JoinHashMapTest::create_int32_nullable_column(10, 100);

    table_items.first.resize(16, 0);
    table_items.key_columns.emplace_back(std::move(build_column1));
    table_items.key_columns.emplace_back(std::move(build_column2));
    table_items.bucket_size = 16;
    table_items.row_count = 10;
    table_items.next.resize(11);
    table_items.join_keys.emplace_back(JoinKeyDesc{&_int_type, false, nullptr});
    table_items.join_keys.emplace_back(JoinKeyDesc{&_int_type, false, nullptr});
    probe_state.probe_row_count = 10;
    probe_state.buckets.resize(config::vector_chunk_size);
    probe_state.next.resize(config::vector_chunk_size, 0);
    Columns probe_columns{probe_column1, probe_column2};
    probe_state.key_columns = &probe_columns;
    table_items.serialized_fixed_size_key_bytes.emplace_back(4);
    table_items.serialized_fixed_size_key_bytes.emplace_back(4);

    using BuildKeyConstructor = BuildKeyConstructorForSerializedFixedSize<LogicalType::TYPE_BIGINT>;
    using ProbeKeyConstructor = ProbeKeyConstructorForSerializedFixedSize<LogicalType::TYPE_BIGINT>;
    using JoinHashMapMethod = BucketChainedJoinHashMap<LogicalType::TYPE_BIGINT>;

    BuildKeyConstructor::prepare(_runtime_state.get(), &table_items);
    BuildKeyConstructor::build_key(_runtime_state.get(), &table_items);
    JoinHashMapMethod::build_prepare(_runtime_state.get(), &table_items);
    JoinHashMapMethod::construct_hash_table(&table_items, BuildKeyConstructor::get_key_data(table_items),
                                            BuildKeyConstructor::get_is_nulls(table_items));

    ProbeKeyConstructor::prepare(_runtime_state.get(), &probe_state);
    ProbeKeyConstructor::build_key(table_items, &probe_state);
    JoinHashMapMethod::lookup_init(table_items, &probe_state, BuildKeyConstructor().get_key_data(table_items),
                                   ProbeKeyConstructor().get_key_data(probe_state), probe_state.null_array);

    for (size_t i = 0; i < 10; i++) {
        size_t found_count = 0;
        size_t probe_index = probe_state.next[i];
        auto* data_column = ColumnHelper::as_raw_column<Int64Column>(table_items.build_key_column);
        auto data = data_column->get_data();
        while (probe_index != 0) {
            if ((100 + i) * (1ul << 32ul) + i == data[probe_index]) {
                found_count++;
            }
            probe_index = table_items.next[probe_index];
        }
        if (i % 2 == 0) {
            ASSERT_EQ(found_count, 1);
        } else {
            ASSERT_EQ(found_count, 0);
        }
    }
}

// NOLINTNEXTLINE
TEST_F(JoinHashMapTest, SerializedJoinBuildProbeFunc) {
    JoinHashTableItems table_items;
    HashTableProbeState probe_state;

    auto build_column1 = ColumnHelper::create_column(_int_type, true);
    build_column1->append_default();
    build_column1->append(*JoinHashMapTest::create_int32_column(10, 0), 0, 10);

    auto build_column2 = ColumnHelper::create_column(_int_type, true);
    build_column2->append_default();
    build_column2->append(*JoinHashMapTest::create_int32_column(10, 100), 0, 10);

    auto probe_column1 = JoinHashMapTest::create_int32_column(10, 0);
    auto probe_column2 = JoinHashMapTest::create_int32_column(10, 100);

    table_items.first.resize(16, 0);
    table_items.key_columns.emplace_back(std::move(build_column1));
    table_items.key_columns.emplace_back(std::move(build_column2));
    table_items.bucket_size = 16;
    table_items.row_count = 10;
    table_items.next.resize(11);
    table_items.join_keys.emplace_back(JoinKeyDesc{&_int_type, false, nullptr});
    table_items.join_keys.emplace_back(JoinKeyDesc{&_int_type, false, nullptr});
    table_items.build_pool = std::make_unique<MemPool>();
    probe_state.probe_pool = std::make_unique<MemPool>();
    probe_state.probe_row_count = 10;
    probe_state.buckets.resize(config::vector_chunk_size);
    probe_state.next.resize(config::vector_chunk_size, 0);
    Columns probe_columns{probe_column1, probe_column2};
    probe_state.key_columns = &probe_columns;
    Buffer<uint8_t> buffer(1024);

    using BuildKeyConstructor = BuildKeyConstructorForSerialized;
    using ProbeKeyConstructor = ProbeKeyConstructorForSerialized;
    using JoinHashMapMethod = BucketChainedJoinHashMap<LogicalType::TYPE_VARCHAR>;

    BuildKeyConstructor::prepare(_runtime_state.get(), &table_items);
    BuildKeyConstructor::build_key(_runtime_state.get(), &table_items);
    JoinHashMapMethod::build_prepare(_runtime_state.get(), &table_items);
    JoinHashMapMethod::construct_hash_table(&table_items, BuildKeyConstructor::get_key_data(table_items),
                                            BuildKeyConstructor::get_is_nulls(table_items));

    ProbeKeyConstructor::prepare(_runtime_state.get(), &probe_state);
    ProbeKeyConstructor::build_key(table_items, &probe_state);
    JoinHashMapMethod::lookup_init(table_items, &probe_state, BuildKeyConstructor().get_key_data(table_items),
                                   ProbeKeyConstructor().get_key_data(probe_state), probe_state.null_array);

    for (size_t i = 0; i < 10; i++) {
        size_t found_count = 0;
        size_t probe_index = probe_state.next[i];
        auto data = table_items.build_slice;
        while (probe_index != 0) {
            if (JoinHashMapHelper::get_hash_key(*probe_state.key_columns, i, buffer.data()) == data[probe_index]) {
                found_count++;
            }
            probe_index = table_items.next[probe_index];
        }
        ASSERT_EQ(found_count, 1);
    }
    table_items.build_pool.reset();
    probe_state.probe_pool.reset();
}

// NOLINTNEXTLINE
TEST_F(JoinHashMapTest, SerializedJoinBuildProbeFuncNullable) {
    JoinHashTableItems table_items;
    HashTableProbeState probe_state;

    auto build_column1 = ColumnHelper::create_column(_int_type, true);
    build_column1->append_default();
    build_column1->append(*JoinHashMapTest::create_int32_nullable_column(10, 0), 0, 10);

    auto build_column2 = ColumnHelper::create_column(_int_type, true);
    build_column2->append_default();
    build_column2->append(*JoinHashMapTest::create_int32_nullable_column(10, 100), 0, 10);

    auto probe_column1 = JoinHashMapTest::create_int32_nullable_column(10, 0);
    auto probe_column2 = JoinHashMapTest::create_int32_nullable_column(10, 100);

    table_items.first.resize(16, 0);
    table_items.key_columns.emplace_back(std::move(build_column1));
    table_items.key_columns.emplace_back(std::move(build_column2));
    table_items.bucket_size = 16;
    table_items.row_count = 10;
    table_items.join_keys.emplace_back(JoinKeyDesc{&_int_type, false, nullptr});
    table_items.join_keys.emplace_back(JoinKeyDesc{&_int_type, false, nullptr});
    table_items.next.resize(11);
    table_items.build_pool = std::make_unique<MemPool>();
    probe_state.probe_pool = std::make_unique<MemPool>();
    probe_state.probe_row_count = 10;
    probe_state.buckets.resize(config::vector_chunk_size);
    probe_state.next.resize(config::vector_chunk_size, 0);
    Columns probe_columns{probe_column1, probe_column2};
    probe_state.key_columns = &probe_columns;
    Buffer<uint8_t> buffer(1024);

    using BuildKeyConstructor = BuildKeyConstructorForSerialized;
    using ProbeKeyConstructor = ProbeKeyConstructorForSerialized;
    using JoinHashMapMethod = BucketChainedJoinHashMap<LogicalType::TYPE_VARCHAR>;

    BuildKeyConstructor::prepare(_runtime_state.get(), &table_items);
    BuildKeyConstructor::build_key(_runtime_state.get(), &table_items);
    JoinHashMapMethod::build_prepare(_runtime_state.get(), &table_items);
    JoinHashMapMethod::construct_hash_table(&table_items, BuildKeyConstructor::get_key_data(table_items),
                                            BuildKeyConstructor::get_is_nulls(table_items));

    ProbeKeyConstructor::prepare(_runtime_state.get(), &probe_state);
    ProbeKeyConstructor::build_key(table_items, &probe_state);
    JoinHashMapMethod::lookup_init(table_items, &probe_state, BuildKeyConstructor().get_key_data(table_items),
                                   ProbeKeyConstructor().get_key_data(probe_state), probe_state.null_array);

    Columns probe_data_columns;
    probe_data_columns.emplace_back(
            ColumnHelper::as_raw_column<NullableColumn>((*probe_state.key_columns)[0])->data_column());
    probe_data_columns.emplace_back(
            ColumnHelper::as_raw_column<NullableColumn>((*probe_state.key_columns)[1])->data_column());

    for (size_t i = 0; i < 10; i++) {
        size_t found_count = 0;
        size_t probe_index = probe_state.next[i];
        auto data = table_items.build_slice;
        while (probe_index != 0) {
            auto probe_slice = JoinHashMapHelper::get_hash_key(probe_data_columns, i, buffer.data());
            if (probe_slice == data[probe_index]) {
                found_count++;
            }
            probe_index = table_items.next[probe_index];
        }
        if (i % 2 == 0) {
            ASSERT_EQ(found_count, 1);
        } else {
            ASSERT_EQ(found_count, 0);
        }
    }
    table_items.build_pool.reset();
    probe_state.probe_pool.reset();
}

#define DO_TEST_PROBE(FUNC, FIRST, INIT)                                                                       \
    for (auto& group : {2, 1, 0}) {                                                                            \
        probe_state.probe_index.assign(4096 + 8, 0);                                                           \
        probe_state.build_index.assign(4096 + 8, 0);                                                           \
        probe_state.probe_match_index.assign(4096 + 8, 0);                                                     \
        if (group == 0) {                                                                                      \
            join_hash_map->FUNC<FIRST, false>(_runtime_state.get(), build_data, probe_data);                   \
        } else {                                                                                               \
            probe_state.handles.clear();                                                                       \
            for (int i = 0; i < group; ++i) {                                                                  \
                probe_state.handles.insert(join_hash_map->FUNC(_runtime_state.get(), build_data, probe_data)); \
            }                                                                                                  \
            probe_state.active_coroutines = group;                                                             \
            join_hash_map->_probe_coroutine<FIRST>(_runtime_state.get(), build_data, probe_data);              \
            sort_results_from_coroutine(probe_state.probe_index, probe_state.build_index, probe_state.count);  \
        }

#define DO_TEST_PROBE_MID(FUNC)                                                                           \
    if (group == 0) {                                                                                     \
        join_hash_map->FUNC<false, false>(_runtime_state.get(), build_data, probe_data);                  \
    } else {                                                                                              \
        join_hash_map->_probe_coroutine<false>(_runtime_state.get(), build_data, probe_data);             \
        sort_results_from_coroutine(probe_state.probe_index, probe_state.build_index, probe_state.count); \
    }

#define DO_TEST_PROBE_END()                                                              \
    probe_state.has_remain = false;                                                      \
    probe_state.cur_probe_index = 0;                                                     \
    probe_state.cur_row_match_count = 0;                                                 \
    for (auto it = probe_state.handles.begin(); it != probe_state.handles.end(); it++) { \
        it->destroy();                                                                   \
    }                                                                                    \
    probe_state.handles.clear();                                                         \
    }

// NOLINTNEXTLINE
TEST_F(JoinHashMapTest, ProbeFromHtFirstOneToOneAllMatch) {
    JoinHashTableItems table_items;
    HashTableProbeState probe_state;

    table_items.next.resize(8193);
    table_items.join_keys.emplace_back(JoinKeyDesc{&_int_type, false, nullptr});

    prepare_probe_state(&probe_state, 4096);
    probe_state.next.resize(config::vector_chunk_size);

    Buffer<int32_t> build_data(8193);
    Buffer<int32_t> probe_data(4096);

    table_items.next[0] = 0;
    for (size_t i = 0; i < 4096; i++) {
        build_data[1 + i] = i;
        build_data[1 + 4096 + i] = i;
        table_items.next[1 + i] = 0;
        table_items.next[1 + 4096 + i] = 1 + i;
    }

    for (size_t i = 0; i < 4096; i++) {
        probe_data[i] = i;
        probe_state.next[i] = 1 + i;
    }

    auto join_hash_map = std::make_unique<JoinHashMapForOneKey(TYPE_INT)>(&table_items, &probe_state);

    DO_TEST_PROBE(_probe_from_ht, true, false)
    ASSERT_EQ(probe_state.match_flag, JoinMatchFlag::ALL_MATCH_ONE);
    ASSERT_FALSE(probe_state.has_remain);
    ASSERT_EQ(probe_state.cur_probe_index, 0);
    ASSERT_EQ(probe_state.count, 4096);
    ASSERT_EQ(probe_state.cur_row_match_count, 0);
    for (uint32_t i = 0; i < 4096; i++) {
        ASSERT_EQ(probe_state.probe_index[i], i);
        ASSERT_EQ(probe_state.build_index[i], i + 1);
    }
    DO_TEST_PROBE_END()
}

// NOLINTNEXTLINE
TEST_F(JoinHashMapTest, ProbeFromHtFirstOneToOneMostMatch) {
    JoinHashTableItems table_items;
    HashTableProbeState probe_state;

    table_items.next.resize(8193);
    table_items.join_keys.emplace_back(JoinKeyDesc{&_int_type, false, nullptr});

    prepare_probe_state(&probe_state, 4096);

    Buffer<int32_t> build_data(8193);
    Buffer<int32_t> probe_data(4096);

    table_items.next[0] = 0;
    for (size_t i = 0; i < 4096; i++) {
        if (i % 4 == 0) {
            build_data[1 + i] = 100000;
        } else {
            build_data[1 + i] = i;
        }
        build_data[4096 + 1 + i] = i;
        table_items.next[1 + i] = 0;
        table_items.next[4096 + 1 + i] = 1 + i;
    }

    for (size_t i = 0; i < 4096; i++) {
        probe_data[i] = i;
        probe_state.next[i] = 1 + i;
    }

    auto join_hash_map = std::make_unique<JoinHashMapForOneKey(TYPE_INT)>(&table_items, &probe_state);

    DO_TEST_PROBE(_probe_from_ht, true, false)
    ASSERT_EQ(probe_state.match_flag, JoinMatchFlag::MOST_MATCH_ONE);
    ASSERT_FALSE(probe_state.has_remain);
    ASSERT_EQ(probe_state.cur_probe_index, 0);
    ASSERT_EQ(probe_state.count, 3072);
    ASSERT_EQ(probe_state.cur_row_match_count, 0);
    size_t cur_index = 0;
    for (uint32_t i = 0; i < 4096; i++) {
        if (i % 4 == 0) {
            continue;
        }
        ASSERT_EQ(probe_state.probe_index[cur_index], i);
        ASSERT_EQ(probe_state.build_index[cur_index], i + 1);
        cur_index++;
    }
    DO_TEST_PROBE_END()
}

// NOLINTNEXTLINE
TEST_F(JoinHashMapTest, ProbeFromHtFirstOneToMany) {
    JoinHashTableItems table_items;
    HashTableProbeState probe_state;

    table_items.row_count = 8193;
    table_items.next.resize(8193);
    table_items.join_keys.emplace_back(JoinKeyDesc{&_int_type, false, nullptr});

    prepare_probe_state(&probe_state, 3000);

    Buffer<int32_t> build_data(8193);
    Buffer<int32_t> probe_data(3000);

    table_items.next[0] = 0;
    for (size_t i = 0; i < 4096; i++) {
        build_data[1 + i] = i;
        build_data[4096 + 1 + i] = i;
        table_items.next[1 + i] = 0;
        table_items.next[4096 + 1 + i] = 1 + i;
    }
    table_items.used_buckets = 4097;

    for (size_t i = 0; i < 3000; i++) {
        probe_data[i] = i;
        probe_state.next[i] = 4096 + 1 + i;
    }

    auto join_hash_map = std::make_unique<JoinHashMapForOneKey(TYPE_INT)>(&table_items, &probe_state);
    DO_TEST_PROBE(_probe_from_ht, true, false)
    std::vector<std::pair<uint32_t, uint32_t>> results;
    ASSERT_EQ(probe_state.match_flag, JoinMatchFlag::NORMAL);
    ASSERT_TRUE(probe_state.has_remain);
    if (group == 0) {
        ASSERT_EQ(probe_state.cur_probe_index, 2048);
        ASSERT_EQ(probe_state.cur_row_match_count, 1);
    } else {
        ASSERT_GE(probe_state.cur_probe_index, 2048);
    }
    ASSERT_EQ(probe_state.count, 4096);
    for (uint32_t i = 0; i < probe_state.count; i += 1) {
        results.emplace_back(probe_state.probe_index[i], probe_state.build_index[i]);
    }

    DO_TEST_PROBE_MID(_probe_from_ht)
    ASSERT_EQ(probe_state.match_flag, JoinMatchFlag::NORMAL);
    ASSERT_FALSE(probe_state.has_remain);
    ASSERT_EQ(probe_state.cur_probe_index, 0);
    ASSERT_EQ(probe_state.count, 1904);
    ASSERT_EQ(probe_state.cur_row_match_count, 0);
    for (uint32_t i = 0; i < probe_state.count; i += 1) {
        results.emplace_back(probe_state.probe_index[i], probe_state.build_index[i]);
    }
    std::sort(results.begin(), results.end(), [&](auto& a, auto& b) {
        if (a.first == b.first) return a.second > b.second;
        return a.first < b.first;
    });
    for (uint32_t i = 0; i < 3000; i += 1) {
        ASSERT_EQ(results[2 * i].first, i);
        ASSERT_EQ(results[2 * i].second, i + 1 + 4096);

        ASSERT_EQ(results[2 * i + 1].first, i);
        ASSERT_EQ(results[2 * i + 1].second, i + 1);
    }
    DO_TEST_PROBE_END()
}

// NOLINTNEXTLINE
TEST_F(JoinHashMapTest, ProbeFromHtForLeftJoinFoundEmpty) {
    JoinHashTableItems table_items;
    HashTableProbeState probe_state;

    table_items.next.resize(8193);
    table_items.join_keys.emplace_back(JoinKeyDesc{&_int_type, false, nullptr});

    prepare_probe_state(&probe_state, 3000);

    Buffer<int32_t> build_data(8193);
    Buffer<int32_t> probe_data(3000);

    table_items.next[0] = 0;
    for (size_t i = 0; i < 4096; i++) {
        build_data[1 + i] = i;
        build_data[1 + 4096 + i] = i;
        table_items.next[1 + i] = 0;
        table_items.next[1 + 4096 + i] = 1 + i;
    }
    for (size_t i = 2; i < 4096; i++) {
        table_items.next[i] = 1;
    }

    for (size_t i = 0; i < 3000; i++) {
        probe_data[i] = i;
        probe_state.next[i] = 4096 + 1 + i;
    }

    auto join_hash_map = std::make_unique<JoinHashMapForOneKey(TYPE_INT)>(&table_items, &probe_state);
    DO_TEST_PROBE(_probe_from_ht_for_left_outer_join, true, false)
    std::vector<std::pair<uint32_t, uint32_t>> results;
    ASSERT_EQ(probe_state.match_flag, JoinMatchFlag::NORMAL);
    ASSERT_TRUE(probe_state.has_remain);
    if (group == 0) {
        ASSERT_EQ(probe_state.cur_probe_index, 2048);
        ASSERT_EQ(probe_state.cur_row_match_count, 1);
    } else {
        ASSERT_GE(probe_state.cur_probe_index, 2048);
    }
    ASSERT_EQ(probe_state.count, 4096);
    for (uint32_t i = 0; i < probe_state.count; i += 1) {
        results.emplace_back(probe_state.probe_index[i], probe_state.build_index[i]);
    }

    DO_TEST_PROBE_MID(_probe_from_ht_for_left_outer_join)
    ASSERT_EQ(probe_state.match_flag, JoinMatchFlag::NORMAL);
    ASSERT_FALSE(probe_state.has_remain);
    ASSERT_EQ(probe_state.cur_probe_index, 0);
    ASSERT_EQ(probe_state.count, 1904);
    ASSERT_EQ(probe_state.cur_row_match_count, 0);
    for (uint32_t i = 0; i < probe_state.count; i += 1) {
        results.emplace_back(probe_state.probe_index[i], probe_state.build_index[i]);
    }
    std::sort(results.begin(), results.end(), [&](auto& a, auto& b) {
        if (a.first == b.first) return a.second > b.second;
        return a.first < b.first;
    });
    for (uint32_t i = 0; i < 3000; i += 1) {
        ASSERT_EQ(results[2 * i].first, i);
        ASSERT_EQ(results[2 * i].second, i + 1 + 4096);

        ASSERT_EQ(results[2 * i + 1].first, i);
        ASSERT_EQ(results[2 * i + 1].second, i + 1);
    }
    DO_TEST_PROBE_END()
}

// NOLINTNEXTLINE
TEST_F(JoinHashMapTest, ProbeFromHtForLeftJoinNextEmpty) {
    JoinHashTableItems table_items;
    HashTableProbeState probe_state;
    Buffer<int32_t> build_data;
    Buffer<int32_t> probe_data;

    uint32_t match_count = 3;
    uint32_t probe_row_count = 3000;

    this->prepare_table_items(&table_items, TJoinOp::LEFT_OUTER_JOIN, true, match_count);
    this->prepare_build_data(&build_data, match_count);
    this->prepare_probe_state(&probe_state, probe_row_count);
    this->prepare_probe_data(&probe_data, probe_row_count);

    auto join_hash_map = std::make_unique<JoinHashMapForOneKey(TYPE_INT)>(&table_items, &probe_state);
    join_hash_map->_probe_from_ht_for_left_outer_left_anti_full_outer_join_with_other_conjunct<true, false>(
            _runtime_state.get(), build_data, probe_data);
    this->check_probe_state(table_items, probe_state, JoinMatchFlag::NORMAL, 0, match_count, probe_row_count);
    this->check_match_index(probe_state.probe_match_index, 0, config::vector_chunk_size, match_count);
}

// NOLINTNEXTLINE
TEST_F(JoinHashMapTest, ProbeFromHtForLeftJoinNextEmptyMore) {
    JoinHashTableItems table_items;
    HashTableProbeState probe_state;
    Buffer<int32_t> build_data;
    Buffer<int32_t> probe_data;

    uint32_t match_count = 3;
    uint32_t probe_row_count = 2000;

    this->prepare_table_items(&table_items, TJoinOp::LEFT_OUTER_JOIN, true, match_count);
    this->prepare_build_data(&build_data, match_count);
    this->prepare_probe_state(&probe_state, probe_row_count);
    this->prepare_probe_data(&probe_data, probe_row_count);

    auto join_hash_map = std::make_unique<JoinHashMapForOneKey(TYPE_INT)>(&table_items, &probe_state);
    join_hash_map->_probe_from_ht_for_left_outer_left_anti_full_outer_join_with_other_conjunct<true, false>(
            _runtime_state.get(), build_data, probe_data);
    std::vector<std::pair<uint32_t, uint32_t>> results;
    ASSERT_EQ(probe_state.match_flag, JoinMatchFlag::NORMAL);
    ASSERT_EQ(probe_state.count, 4096);
    for (uint32_t i = 0; i < probe_state.count; i += 1) {
        results.emplace_back(probe_state.probe_index[i], probe_state.build_index[i]);
    }

    join_hash_map->_probe_from_ht_for_left_outer_left_anti_full_outer_join_with_other_conjunct<false, false>(
            _runtime_state.get(), build_data, probe_data);
    ASSERT_EQ(probe_state.match_flag, JoinMatchFlag::NORMAL);
    ASSERT_FALSE(probe_state.has_remain);
    ASSERT_EQ(probe_state.count, 1904);
    for (uint32_t i = 0; i < probe_state.count; i += 1) {
        results.emplace_back(probe_state.probe_index[i], probe_state.build_index[i]);
    }
    std::sort(results.begin(), results.end(), [&](auto& a, auto& b) {
        if (a.first == b.first) return a.second > b.second;
        return a.first < b.first;
    });

    for (uint32_t i = 0; i < 2000; i += 1) {
        ASSERT_EQ(results[3 * i].first, i);
        ASSERT_EQ(results[3 * i].second, i + 1 + 4096 + 4096);

        ASSERT_EQ(results[3 * i + 1].first, i);
        ASSERT_EQ(results[3 * i + 1].second, i + 1 + 4096);

        ASSERT_EQ(results[3 * i + 2].first, i);
        ASSERT_EQ(results[3 * i + 2].second, i + 1);
        ASSERT_EQ(match_count, probe_state.probe_match_index[i]);
    }
}

// Test case for right semi join with other conjunct.
// - One probe row match three build row.
// - All match.
// - The build rows for one probe row, exist in different chunk
// NOLINTNEXTLINE
TEST_F(JoinHashMapTest, ProbeFromHtForRightXXXJoinWithOtherConjunct) {
    for (auto& join_type : {TJoinOp::RIGHT_SEMI_JOIN, TJoinOp::RIGHT_OUTER_JOIN, TJoinOp::RIGHT_ANTI_JOIN}) {
        JoinHashTableItems table_items;
        HashTableProbeState probe_state;
        Buffer<int32_t> build_data;
        Buffer<int32_t> probe_data;

        uint32_t match_count = 3;
        uint32_t probe_row_count = 2000;

        table_items.join_keys.emplace_back(JoinKeyDesc{&_int_type, false, nullptr});
        this->prepare_table_items(&table_items, join_type, true, match_count);
        this->prepare_build_data(&build_data, match_count);
        this->prepare_probe_state(&probe_state, probe_row_count);
        this->prepare_probe_data(&probe_data, probe_row_count);

        // first probe
        auto join_hash_map = std::make_unique<JoinHashMapForOneKey(TYPE_INT)>(&table_items, &probe_state);
        join_hash_map->_probe_from_ht_for_right_outer_right_semi_right_anti_join_with_other_conjunct<true, false>(
                _runtime_state.get(), build_data, probe_data);
        this->check_probe_state(table_items, probe_state, JoinMatchFlag::NORMAL, 0, match_count, probe_row_count);

        // second probe
        join_hash_map = std::make_unique<JoinHashMapForOneKey(TYPE_INT)>(&table_items, &probe_state);
        join_hash_map->_probe_from_ht_for_right_outer_right_semi_right_anti_join_with_other_conjunct<false, false>(
                _runtime_state.get(), build_data, probe_data);
        this->check_probe_state(table_items, probe_state, JoinMatchFlag::NORMAL, 1, match_count, probe_row_count);
    }
}

TEST_F(JoinHashMapTest, ProbeFromHtForRightXXXJoinWithOtherConjunctMore) {
    for (auto& join_type : {TJoinOp::RIGHT_SEMI_JOIN, TJoinOp::RIGHT_OUTER_JOIN, TJoinOp::RIGHT_ANTI_JOIN}) {
        JoinHashTableItems table_items;
        HashTableProbeState probe_state;
        Buffer<int32_t> build_data;
        Buffer<int32_t> probe_data;

        uint32_t match_count = 3;
        uint32_t probe_row_count = 2000;

        this->prepare_table_items(&table_items, join_type, true, match_count);
        this->prepare_build_data(&build_data, match_count);
        this->prepare_probe_state(&probe_state, probe_row_count);
        this->prepare_probe_data(&probe_data, probe_row_count);

        auto join_hash_map = std::make_unique<JoinHashMapForOneKey(TYPE_INT)>(&table_items, &probe_state);
        join_hash_map->_probe_from_ht_for_right_outer_right_semi_right_anti_join_with_other_conjunct<true, false>(
                _runtime_state.get(), build_data, probe_data);
        std::vector<std::pair<uint32_t, uint32_t>> results;
        ASSERT_EQ(probe_state.match_flag, JoinMatchFlag::NORMAL);
        ASSERT_EQ(probe_state.count, 4096);
        for (uint32_t i = 0; i < probe_state.count; i += 1) {
            results.emplace_back(probe_state.probe_index[i], probe_state.build_index[i]);
        }

        join_hash_map->_probe_from_ht_for_right_outer_right_semi_right_anti_join_with_other_conjunct<false, false>(
                _runtime_state.get(), build_data, probe_data);
        ASSERT_EQ(probe_state.match_flag, JoinMatchFlag::NORMAL);
        ASSERT_FALSE(probe_state.has_remain);
        ASSERT_EQ(probe_state.count, 1904);
        for (uint32_t i = 0; i < probe_state.count; i += 1) {
            results.emplace_back(probe_state.probe_index[i], probe_state.build_index[i]);
        }
        std::sort(results.begin(), results.end(), [&](auto& a, auto& b) {
            if (a.first == b.first) return a.second > b.second;
            return a.first < b.first;
        });

        for (uint32_t i = 0; i < 2000; i += 1) {
            ASSERT_EQ(results[3 * i].first, i);
            ASSERT_EQ(results[3 * i].second, i + 1 + 4096 + 4096);

            ASSERT_EQ(results[3 * i + 1].first, i);
            ASSERT_EQ(results[3 * i + 1].second, i + 1 + 4096);

            ASSERT_EQ(results[3 * i + 2].first, i);
            ASSERT_EQ(results[3 * i + 2].second, i + 1);
        }
    }
}

// NOLINTNEXTLINE
TEST_F(JoinHashMapTest, OneKeyJoinHashTable) {
    TDescriptorTableBuilder row_desc_builder;
    add_tuple_descriptor(&row_desc_builder, LogicalType::TYPE_INT, false);
    add_tuple_descriptor(&row_desc_builder, LogicalType::TYPE_INT, false);

    auto probe_record_desc = create_probe_desc(&row_desc_builder);
    auto build_record_desc = create_build_desc(&row_desc_builder);

    HashTableParam param = create_table_param(TJoinOp::INNER_JOIN, 6);
    param.join_keys.emplace_back(JoinKeyDesc{&_int_type, false, nullptr});
    param.probe_record_desc = probe_record_desc.get();
    param.build_record_desc = build_record_desc.get();

    JoinHashTable hash_table;
    hash_table.create(param);

    auto build_chunk = create_int32_build_chunk(10, 0, false);
    auto probe_chunk = create_int32_probe_chunk(5, 1, false);
    Columns probe_key_columns;
    probe_key_columns.emplace_back(probe_chunk->columns()[0]);

    Columns build_keys_column{build_chunk->columns()[0]};
    hash_table.append_chunk(build_chunk, build_keys_column);
    (void)hash_table.build(_runtime_state.get());

    ChunkPtr result_chunk = std::make_shared<Chunk>();
    bool eos = false;

    (void)hash_table.probe(_runtime_state.get(), probe_key_columns, &probe_chunk, &result_chunk, &eos);

    ASSERT_EQ(result_chunk->num_columns(), 6);

    auto* column1 = result_chunk->get_column_raw_ptr_by_slot_id(0);
    check_int32_column(*column1, 5, 1);
    auto* column2 = result_chunk->get_column_raw_ptr_by_slot_id(1);
    check_int32_column(*column2, 5, 11);
    auto* column3 = result_chunk->get_column_raw_ptr_by_slot_id(2);
    check_int32_column(*column3, 5, 21);
    auto* column4 = result_chunk->get_column_raw_ptr_by_slot_id(3);
    check_int32_column(*column4, 5, 1);
    auto* column5 = result_chunk->get_column_raw_ptr_by_slot_id(4);
    check_int32_column(*column5, 5, 11);
    auto* column6 = result_chunk->get_column_raw_ptr_by_slot_id(5);
    check_int32_column(*column6, 5, 21);

    hash_table.close();
}

// NOLINTNEXTLINE
TEST_F(JoinHashMapTest, OneNullableKeyJoinHashTable) {
    config::vector_chunk_size = 4096;

    TDescriptorTableBuilder row_desc_builder;
    add_tuple_descriptor(&row_desc_builder, LogicalType::TYPE_INT, true);
    add_tuple_descriptor(&row_desc_builder, LogicalType::TYPE_INT, true);

    auto probe_record_desc = create_probe_desc(&row_desc_builder);
    auto build_record_desc = create_build_desc(&row_desc_builder);

    HashTableParam param = create_table_param(TJoinOp::INNER_JOIN, 6);
    param.join_keys.emplace_back(JoinKeyDesc{&_int_type, false, nullptr});
    param.probe_record_desc = probe_record_desc.get();
    param.build_record_desc = build_record_desc.get();

    JoinHashTable hash_table;
    hash_table.create(param);

    auto build_chunk = create_int32_build_chunk(10, 0, true);
    auto probe_chunk = create_int32_probe_chunk(5, 1, true);
    Columns probe_key_columns;
    probe_key_columns.emplace_back(probe_chunk->columns()[0]);

    Columns build_key_columns;
    build_key_columns.emplace_back(build_chunk->columns()[0]);
    hash_table.append_chunk(build_chunk, build_key_columns);
    (void)hash_table.build(_runtime_state.get());

    ChunkPtr result_chunk = std::make_shared<Chunk>();
    bool eos = false;

    (void)hash_table.probe(_runtime_state.get(), probe_key_columns, &probe_chunk, &result_chunk, &eos);

    ASSERT_EQ(result_chunk->num_columns(), 6);

    auto* column1 = result_chunk->get_column_raw_ptr_by_slot_id(0);
    check_int32_nullable_column(*column1, 5, 1);
    auto* column2 = result_chunk->get_column_raw_ptr_by_slot_id(1);
    check_int32_nullable_column(*column2, 5, 11);
    auto* column3 = result_chunk->get_column_raw_ptr_by_slot_id(2);
    check_int32_nullable_column(*column3, 5, 21);
    auto* column4 = result_chunk->get_column_raw_ptr_by_slot_id(3);
    check_int32_nullable_column(*column4, 5, 1);
    auto* column5 = result_chunk->get_column_raw_ptr_by_slot_id(4);
    check_int32_nullable_column(*column5, 5, 11);
    auto* column6 = result_chunk->get_column_raw_ptr_by_slot_id(5);
    check_int32_nullable_column(*column6, 5, 21);

    hash_table.close();
}

// NOLINTNEXTLINE
TEST_F(JoinHashMapTest, FixedSizeJoinHashTable) {
    config::vector_chunk_size = 4096;

    TDescriptorTableBuilder row_desc_builder;
    add_tuple_descriptor(&row_desc_builder, LogicalType::TYPE_INT, false);
    add_tuple_descriptor(&row_desc_builder, LogicalType::TYPE_INT, false);

    auto probe_record_desc = create_probe_desc(&row_desc_builder);
    auto build_record_desc = create_build_desc(&row_desc_builder);

    HashTableParam param = create_table_param(TJoinOp::INNER_JOIN, 6);
    param.join_keys.emplace_back(JoinKeyDesc{&_int_type, false, nullptr});
    param.join_keys.emplace_back(JoinKeyDesc{&_int_type, false, nullptr});
    param.probe_record_desc = probe_record_desc.get();
    param.build_record_desc = build_record_desc.get();

    JoinHashTable hash_table;
    hash_table.create(param);

    auto build_chunk = create_int32_build_chunk(10, 0, false);
    auto probe_chunk = create_int32_probe_chunk(5, 1, false);
    Columns probe_key_columns;
    probe_key_columns.emplace_back(probe_chunk->columns()[0]);
    probe_key_columns.emplace_back(probe_chunk->columns()[1]);

    Columns build_key_columns{build_chunk->columns()[0], build_chunk->columns()[1]};
    hash_table.append_chunk(build_chunk, build_key_columns);
    (void)hash_table.build(_runtime_state.get());

    ChunkPtr result_chunk = std::make_shared<Chunk>();
    bool eos = false;

    (void)hash_table.probe(_runtime_state.get(), probe_key_columns, &probe_chunk, &result_chunk, &eos);

    ASSERT_EQ(result_chunk->num_columns(), 6);

    auto* column1 = result_chunk->get_column_raw_ptr_by_slot_id(0);
    check_int32_column(*column1, 5, 1);
    auto* column2 = result_chunk->get_column_raw_ptr_by_slot_id(1);
    check_int32_column(*column2, 5, 11);
    auto* column3 = result_chunk->get_column_raw_ptr_by_slot_id(2);
    check_int32_column(*column3, 5, 21);
    auto* column4 = result_chunk->get_column_raw_ptr_by_slot_id(3);
    check_int32_column(*column4, 5, 1);
    auto* column5 = result_chunk->get_column_raw_ptr_by_slot_id(4);
    check_int32_column(*column5, 5, 11);
    auto* column6 = result_chunk->get_column_raw_ptr_by_slot_id(5);
    check_int32_column(*column6, 5, 21);

    hash_table.close();
}

// NOLINTNEXTLINE
TEST_F(JoinHashMapTest, SerializeJoinHashTable) {
    TDescriptorTableBuilder row_desc_builder;
    add_tuple_descriptor(&row_desc_builder, LogicalType::TYPE_VARCHAR, false);
    add_tuple_descriptor(&row_desc_builder, LogicalType::TYPE_VARCHAR, false);

    auto probe_record_desc = create_probe_desc(&row_desc_builder);
    auto build_record_desc = create_build_desc(&row_desc_builder);

    HashTableParam param = create_table_param(TJoinOp::INNER_JOIN, 6);
    param.join_keys.emplace_back(JoinKeyDesc{&_varchar_type, false, nullptr});
    param.join_keys.emplace_back(JoinKeyDesc{&_varchar_type, false, nullptr});
    param.probe_record_desc = probe_record_desc.get();
    param.build_record_desc = build_record_desc.get();

    JoinHashTable hash_table;
    hash_table.create(param);

    auto build_chunk = create_binary_build_chunk(10, false);
    auto probe_chunk = create_binary_probe_chunk(5, 1, false);
    Columns probe_key_columns;
    probe_key_columns.emplace_back(probe_chunk->columns()[0]);
    probe_key_columns.emplace_back(probe_chunk->columns()[1]);

    Columns build_key_columns{build_chunk->columns()[0], build_chunk->columns()[1]};
    hash_table.append_chunk(build_chunk, build_key_columns);
    (void)hash_table.build(_runtime_state.get());

    ChunkPtr result_chunk = std::make_shared<Chunk>();
    bool eos = false;

    (void)hash_table.probe(_runtime_state.get(), probe_key_columns, &probe_chunk, &result_chunk, &eos);

    ASSERT_EQ(result_chunk->num_columns(), 6);

    auto* column1 = result_chunk->get_column_raw_ptr_by_slot_id(0);
    check_binary_column(column1, 5, 1);
    auto* column2 = result_chunk->get_column_raw_ptr_by_slot_id(1);
    check_binary_column(column2, 5, 11);
    auto* column3 = result_chunk->get_column_raw_ptr_by_slot_id(2);
    check_binary_column(column3, 5, 21);
    auto* column4 = result_chunk->get_column_raw_ptr_by_slot_id(3);
    check_binary_column(column4, 5, 1);
    auto* column5 = result_chunk->get_column_raw_ptr_by_slot_id(4);
    check_binary_column(column5, 5, 11);
    auto* column6 = result_chunk->get_column_raw_ptr_by_slot_id(5);
    check_binary_column(column6, 5, 21);

    hash_table.close();
}

// The hash table used to convert a build chunk whose binary payload crossed 4GB to LargeBinaryColumn, and to downgrade
// the probe output again. Now it keeps the BinaryColumn, whose offsets are 64-bit past 4GB. Give the build and key
// columns of the hash table 64-bit offsets after append_chunk, and check that a one-key and a serialized two-key join
// still match and that the output columns are BinaryColumn.
TEST_F(JoinHashMapTest, BinaryColumnWithLargeOffsetsJoinHashTable) {
    for (size_t num_keys : {1, 2}) {
        SCOPED_TRACE("num_keys=" + std::to_string(num_keys));
        TDescriptorTableBuilder row_desc_builder;
        add_tuple_descriptor(&row_desc_builder, LogicalType::TYPE_VARCHAR, false);
        add_tuple_descriptor(&row_desc_builder, LogicalType::TYPE_VARCHAR, false);

        auto probe_record_desc = create_probe_desc(&row_desc_builder);
        auto build_record_desc = create_build_desc(&row_desc_builder);

        HashTableParam param = create_table_param(TJoinOp::INNER_JOIN, 6);
        for (size_t i = 0; i < num_keys; i++) {
            param.join_keys.emplace_back(JoinKeyDesc{&_varchar_type, false, nullptr});
        }
        param.probe_record_desc = probe_record_desc.get();
        param.build_record_desc = build_record_desc.get();

        JoinHashTable hash_table;
        hash_table.create(param);

        auto build_chunk = create_binary_build_chunk(10, false);
        auto probe_chunk = create_binary_probe_chunk(5, 1, false);
        Columns build_key_columns;
        Columns probe_key_columns;
        for (size_t i = 0; i < num_keys; i++) {
            build_key_columns.emplace_back(build_chunk->columns()[i]);
            probe_key_columns.emplace_back(probe_chunk->columns()[i]);
        }
        hash_table.append_chunk(build_chunk, build_key_columns);
        for (auto& column : hash_table.get_build_chunk()->columns()) {
            ColumnTestHelper::force_large_offsets(column->as_mutable_raw_ptr());
        }
        for (auto& column : hash_table.get_key_columns()) {
            ColumnTestHelper::force_large_offsets(column->as_mutable_raw_ptr());
        }
        ASSERT_OK(hash_table.build(_runtime_state.get()));

        ChunkPtr result_chunk = std::make_shared<Chunk>();
        bool eos = false;
        ASSERT_OK(hash_table.probe(_runtime_state.get(), probe_key_columns, &probe_chunk, &result_chunk, &eos));

        ASSERT_EQ(result_chunk->num_columns(), 6);
        for (SlotId slot_id = 0; slot_id < 6; slot_id++) {
            const ColumnPtr& column = result_chunk->get_column_by_slot_id(slot_id);
            const Column* data_column = ColumnHelper::get_data_column(column.get());
            EXPECT_TRUE(data_column->is_binary());
            check_binary_column(column, 5, (slot_id % 3) * 10 + 1);
        }

        hash_table.close();
    }
}

static MutableColumnPtr build_varchar_column(const std::vector<std::string>& values) {
    auto column = BinaryColumn::create();
    for (const auto& value : values) {
        column->append(Slice(value));
    }
    return column;
}

static std::vector<std::string> varchar_column_values(const Column& column) {
    const auto* binary = down_cast<const BinaryColumn*>(ColumnHelper::get_data_column(&column));
    std::vector<std::string> values;
    for (size_t i = 0; i < binary->size(); i++) {
        values.push_back(binary->get_slice(i).to_string());
    }
    return values;
}

// With enable_hash_join_serialize_fixed_size_string, short VARCHAR build keys are encoded as fixed-size integers.
// _get_binary_column_max_size used to skip a LargeBinaryColumn key, so a build key over 4GB can only take this path
// now. Give the build and key columns 64-bit offsets, check that the fixed-size path is chosen, and probe with strings
// that match, that are absent, that are longer than every build key or that end with '\0'; the last two are encoded
// as 0xFF and must never match.
TEST_F(JoinHashMapTest, FixedSizeStringKeyWithLargeOffsetsJoinHashTable) {
    TQueryOptions query_options;
    query_options.batch_size = config::vector_chunk_size;
    query_options.__set_enable_hash_join_serialize_fixed_size_string(true);
    auto state = std::make_shared<RuntimeState>(TUniqueId(), query_options, TQueryGlobals(), nullptr);
    state->init_instance_mem_tracker();

    // Build rows are ("i", "1i", "2i") for i in [0, 10), so the build keys are at most 1 and 2 bytes long.
    const std::string trailing_zero("1\0", 2);
    const std::vector<std::string> probe_col0{"1", "x", "2", "123456", trailing_zero, "3"};
    const std::vector<std::string> probe_col1{"11", "11", "12", "11", "11", "123456"};
    const std::vector<std::string> probe_col2{"p0", "p1", "p2", "p3", "p4", "p5"};

    for (size_t num_keys : {1, 2}) {
        SCOPED_TRACE("num_keys=" + std::to_string(num_keys));
        TDescriptorTableBuilder row_desc_builder;
        add_tuple_descriptor(&row_desc_builder, LogicalType::TYPE_VARCHAR, false);
        add_tuple_descriptor(&row_desc_builder, LogicalType::TYPE_VARCHAR, false);

        auto probe_record_desc = create_probe_desc(&row_desc_builder);
        auto build_record_desc = create_build_desc(&row_desc_builder);

        HashTableParam param = create_table_param(TJoinOp::INNER_JOIN, 6);
        for (size_t i = 0; i < num_keys; i++) {
            param.join_keys.emplace_back(JoinKeyDesc{&_varchar_type, false, nullptr});
        }
        param.probe_record_desc = probe_record_desc.get();
        param.build_record_desc = build_record_desc.get();

        JoinHashTable hash_table;
        hash_table.create(param);

        auto build_chunk = create_binary_build_chunk(10, false);
        auto probe_chunk = std::make_shared<Chunk>();
        probe_chunk->append_column(build_varchar_column(probe_col0), 0);
        probe_chunk->append_column(build_varchar_column(probe_col1), 1);
        probe_chunk->append_column(build_varchar_column(probe_col2), 2);
        Columns build_key_columns;
        Columns probe_key_columns;
        for (size_t i = 0; i < num_keys; i++) {
            build_key_columns.emplace_back(build_chunk->columns()[i]);
            probe_key_columns.emplace_back(probe_chunk->columns()[i]);
        }
        hash_table.append_chunk(build_chunk, build_key_columns);
        for (auto& column : hash_table.get_build_chunk()->columns()) {
            ColumnTestHelper::force_large_offsets(column->as_mutable_raw_ptr());
        }
        for (auto& column : hash_table.get_key_columns()) {
            ColumnTestHelper::force_large_offsets(column->as_mutable_raw_ptr());
            ASSERT_TRUE(down_cast<const BinaryColumn*>(ColumnHelper::get_data_column(column.get()))
                                ->get_offset()
                                .is_large());
        }
        ASSERT_OK(hash_table.build(state.get()));

        const std::vector<uint32_t> expected_key_bytes =
                num_keys == 1 ? std::vector<uint32_t>{1} : std::vector<uint32_t>{1, 2};
        EXPECT_EQ(expected_key_bytes, hash_table.table_items()->serialized_fixed_size_key_bytes);

        ChunkPtr result_chunk = std::make_shared<Chunk>();
        bool eos = false;
        ASSERT_OK(hash_table.probe(state.get(), probe_key_columns, &probe_chunk, &result_chunk, &eos));

        // "x" is absent, "123456" is longer than every build key and "1\0" ends with '\0', so only "1", "2" and,
        // with one key, "3" match. With two keys, ("3", "123456") does not match because its second key is too long.
        std::vector<std::vector<std::string>> expected{{"1", "2", "3"}, {"11", "12", "123456"}, {"p0", "p2", "p5"},
                                                       {"1", "2", "3"}, {"11", "12", "13"},     {"21", "22", "23"}};
        if (num_keys == 2) {
            for (auto& values : expected) {
                values.pop_back();
            }
        }
        ASSERT_EQ(result_chunk->num_columns(), 6);
        for (SlotId slot_id = 0; slot_id < 6; slot_id++) {
            SCOPED_TRACE("slot_id=" + std::to_string(slot_id));
            EXPECT_EQ(expected[slot_id], varchar_column_values(*result_chunk->get_column_by_slot_id(slot_id)));
        }

        hash_table.close();
    }
}

// With column_view_concat_rows_limit enabled, the hash table keeps its non-key VARCHAR build columns as ColumnView.
// Building checks the build chunk with capacity_limit_reached(), which ColumnView used to throw from. Check that the
// build succeeds and that the probe copies the referenced rows out of the views into plain BinaryColumn.
TEST_F(JoinHashMapTest, ColumnViewBuildColumnJoinHashTable) {
    TDescriptorTableBuilder row_desc_builder;
    add_tuple_descriptor(&row_desc_builder, LogicalType::TYPE_VARCHAR, false);
    add_tuple_descriptor(&row_desc_builder, LogicalType::TYPE_VARCHAR, false);

    auto probe_record_desc = create_probe_desc(&row_desc_builder);
    auto build_record_desc = create_build_desc(&row_desc_builder);

    HashTableParam param = create_table_param(TJoinOp::INNER_JOIN, 6);
    param.join_keys.emplace_back(JoinKeyDesc{&_varchar_type, false, nullptr});
    param.probe_record_desc = probe_record_desc.get();
    param.build_record_desc = build_record_desc.get();
    // 0 keeps every view as is and never concatenates it.
    param.column_view_concat_rows_limit = 0;

    JoinHashTable hash_table;
    hash_table.create(param);

    auto build_chunk = create_binary_build_chunk(10, false);
    auto probe_chunk = create_binary_probe_chunk(5, 1, false);
    Columns build_key_columns{build_chunk->columns()[0]};
    Columns probe_key_columns{probe_chunk->columns()[0]};
    hash_table.append_by_column({{build_chunk, build_key_columns}});
    for (const auto& column : hash_table.get_build_chunk()->columns()) {
        ASSERT_TRUE(column->is_view());
    }
    ASSERT_OK(hash_table.build(_runtime_state.get()));

    ChunkPtr result_chunk = std::make_shared<Chunk>();
    bool eos = false;
    ASSERT_OK(hash_table.probe(_runtime_state.get(), probe_key_columns, &probe_chunk, &result_chunk, &eos));

    ASSERT_EQ(result_chunk->num_columns(), 6);
    for (SlotId slot_id = 0; slot_id < 6; slot_id++) {
        const ColumnPtr& column = result_chunk->get_column_by_slot_id(slot_id);
        EXPECT_FALSE(column->is_view());
        EXPECT_TRUE(column->is_binary());
        check_binary_column(column, 5, (slot_id % 3) * 10 + 1);
    }

    hash_table.close();
}

// append_by_column() adds a chunk and another hash table to a table that already holds rows. The rows are the same as if
// every chunk was appended, the columns have their exact size, and the sources are released but not modified.
TEST_F(JoinHashMapTest, AppendByColumn) {
    TDescriptorTableBuilder row_desc_builder;
    add_tuple_descriptor(&row_desc_builder, LogicalType::TYPE_VARCHAR, false);
    add_tuple_descriptor(&row_desc_builder, LogicalType::TYPE_VARCHAR, false);
    auto probe_record_desc = create_probe_desc(&row_desc_builder);
    auto build_record_desc = create_build_desc(&row_desc_builder);

    HashTableParam param = create_table_param(TJoinOp::INNER_JOIN, 6);
    // The key is an expression, so it is stored in a column of its own.
    param.join_keys.emplace_back(JoinKeyDesc{&_varchar_type, false, nullptr});
    param.probe_record_desc = probe_record_desc.get();
    param.build_record_desc = build_record_desc.get();

    const std::vector<ChunkPtr> chunks{create_binary_build_chunk(10, false), create_binary_build_chunk(1000, false),
                                       create_binary_build_chunk(300, false)};
    // One nullable source makes the build column nullable.
    auto null_column = NullColumn::create(1000, 0);
    null_column->get_data()[7] = 1;
    chunks[1]->columns()[1] = NullableColumn::create(chunks[1]->columns()[1], std::move(null_column));
    const auto key_columns = [](const ChunkPtr& chunk) { return Columns{chunk->columns()[2]}; };

    JoinHashTable expected;
    expected.create(param);
    for (const auto& chunk : chunks) {
        expected.append_chunk(chunk, key_columns(chunk));
    }

    JoinHashTable other;
    other.create(param);
    other.append_chunk(chunks[2], key_columns(chunks[2]));
    JoinHashTable hash_table;
    hash_table.create(param);
    hash_table.append_chunk(chunks[0], key_columns(chunks[0]));
    hash_table.append_by_column(
            {{chunks[1], key_columns(chunks[1])}, {other.get_build_chunk(), other.get_key_columns(), 1}});

    ASSERT_EQ(1310, hash_table.get_row_count());
    Columns columns = hash_table.get_build_chunk()->columns();
    Columns expected_columns = expected.get_build_chunk()->columns();
    columns.emplace_back(hash_table.get_key_columns()[0]);
    expected_columns.emplace_back(expected.get_key_columns()[0]);
    for (size_t i = 0; i < columns.size(); i++) {
        ASSERT_EQ(expected_columns[i]->is_nullable(), columns[i]->is_nullable());
        ASSERT_EQ(expected_columns[i]->debug_string(), columns[i]->debug_string());
        // NullableColumn::byte_size() leaves out the last offset of the strings.
        const auto* data_column = ColumnHelper::get_data_column(columns[i].get());
        ASSERT_EQ(data_column->byte_size(), data_column->container_memory_usage());
    }
    for (const auto& column : chunks[1]->columns()) {
        ASSERT_EQ(1, column->use_count());
        ASSERT_EQ(1000, column->size());
    }
}

// NOLINTNEXTLINE
TEST_F(JoinHashMapTest, BuildKeyConstructorForSerializedFixedSizeForNotNullableColumn) {
    JoinHashTableItems table_items;
    HashTableProbeState probe_state;
    uint32_t build_row_count = 9000;
    uint32_t probe_row_count = 10;

    prepare_table_items(&table_items, build_row_count);
    prepare_probe_state(&probe_state, probe_row_count);

    // Add int column
    auto column_1 = create_column(TYPE_INT);
    column_1->append_default();
    column_1->append(*create_column(TYPE_INT, 0, build_row_count));
    table_items.key_columns.emplace_back(std::move(column_1));
    table_items.join_keys.emplace_back(JoinKeyDesc{&_int_type, false, nullptr});
    table_items.serialized_fixed_size_key_bytes.emplace_back(4);
    table_items.serialized_fixed_size_key_bytes.emplace_back(4);

    // Add int column
    auto column_2 = create_column(TYPE_INT);
    column_2->append_default();
    column_2->append(*create_column(TYPE_INT, 0, build_row_count), 0, build_row_count);
    table_items.key_columns.emplace_back(std::move(column_2));
    table_items.join_keys.emplace_back(JoinKeyDesc{&_int_type, false, nullptr});

    // Construct Hash Table
    using BuildKeyConstructor = BuildKeyConstructorForSerializedFixedSize<LogicalType::TYPE_BIGINT>;
    using JoinHashMapMethod = BucketChainedJoinHashMap<LogicalType::TYPE_BIGINT>;

    BuildKeyConstructor::prepare(_runtime_state.get(), &table_items);
    BuildKeyConstructor::build_key(_runtime_state.get(), &table_items);
    JoinHashMapMethod::build_prepare(_runtime_state.get(), &table_items);
    JoinHashMapMethod::construct_hash_table(&table_items, BuildKeyConstructor::get_key_data(table_items),
                                            BuildKeyConstructor::get_is_nulls(table_items));

    // Check
    check_build_index(table_items.first, table_items.next, build_row_count);
    check_build_column(table_items.build_key_column, build_row_count);
}

// NOLINTNEXTLINE
TEST_F(JoinHashMapTest, BuildKeyConstructorForSerializedFixedSizeForNullableColumn) {
    JoinHashTableItems table_items;
    HashTableProbeState probe_state;
    uint32_t build_row_count = 9000;
    uint32_t probe_row_count = 10;

    prepare_table_items(&table_items, build_row_count);
    prepare_probe_state(&probe_state, probe_row_count);

    // Add int column
    auto nulls_1 = create_bools(build_row_count, 0);
    auto column_1 = create_nullable_column(TYPE_INT);
    column_1->append_datum(0);
    column_1->append(*create_nullable_column(TYPE_INT, nulls_1, 0, build_row_count));
    table_items.key_columns.emplace_back(std::move(column_1));
    table_items.join_keys.emplace_back(JoinKeyDesc{&_int_type, false, nullptr});
    table_items.serialized_fixed_size_key_bytes.emplace_back(4);
    table_items.serialized_fixed_size_key_bytes.emplace_back(4);

    // Add int column
    auto nulls_2 = create_bools(build_row_count, 0);
    auto column_2 = create_nullable_column(TYPE_INT);
    column_2->append_datum(0);
    column_2->append(*create_nullable_column(TYPE_INT, nulls_2, 0, build_row_count), 0, build_row_count);
    table_items.key_columns.emplace_back(std::move(column_2));
    table_items.join_keys.emplace_back(JoinKeyDesc{&_int_type, false, nullptr});

    // Construct Hash Table
    using BuildKeyConstructor = BuildKeyConstructorForSerializedFixedSize<LogicalType::TYPE_BIGINT>;
    using JoinHashMapMethod = BucketChainedJoinHashMap<LogicalType::TYPE_BIGINT>;

    BuildKeyConstructor::prepare(_runtime_state.get(), &table_items);
    BuildKeyConstructor::build_key(_runtime_state.get(), &table_items);
    JoinHashMapMethod::build_prepare(_runtime_state.get(), &table_items);
    JoinHashMapMethod::construct_hash_table(&table_items, BuildKeyConstructor::get_key_data(table_items),
                                            BuildKeyConstructor::get_is_nulls(table_items));

    // Check
    check_build_index(table_items.first, table_items.next, build_row_count);
    check_build_column(table_items.build_key_column, build_row_count);
}

// NOLINTNEXTLINE
TEST_F(JoinHashMapTest, BuildKeyConstructorForSerializedFixedSizeForPartialNullableColumn) {
    JoinHashTableItems table_items;
    HashTableProbeState probe_state;
    uint32_t build_row_count = 9000;
    uint32_t probe_row_count = 10;

    prepare_table_items(&table_items, build_row_count);
    prepare_probe_state(&probe_state, probe_row_count);

    // Add int column
    auto nulls_1 = create_bools(build_row_count, 3);
    auto column_1 = create_nullable_column(TYPE_INT);
    column_1->append_datum(0);
    column_1->append(*create_nullable_column(TYPE_INT, nulls_1, 0, build_row_count));
    table_items.key_columns.emplace_back(std::move(column_1));
    table_items.join_keys.emplace_back(JoinKeyDesc{&_int_type, false, nullptr});
    table_items.serialized_fixed_size_key_bytes.emplace_back(4);
    table_items.serialized_fixed_size_key_bytes.emplace_back(4);

    // Add int column
    auto nulls_2 = create_bools(build_row_count, 2);
    auto column_2 = create_nullable_column(TYPE_INT);
    column_2->append_datum(0);
    column_2->append(*create_nullable_column(TYPE_INT, nulls_2, 0, build_row_count), 0, build_row_count);
    table_items.key_columns.emplace_back(std::move(column_2));
    table_items.join_keys.emplace_back(JoinKeyDesc{&_int_type, false, nullptr});

    // Construct Hash Table
    using BuildKeyConstructor = BuildKeyConstructorForSerializedFixedSize<LogicalType::TYPE_BIGINT>;
    using JoinHashMapMethod = BucketChainedJoinHashMap<LogicalType::TYPE_BIGINT>;

    BuildKeyConstructor::prepare(_runtime_state.get(), &table_items);
    BuildKeyConstructor::build_key(_runtime_state.get(), &table_items);
    JoinHashMapMethod::build_prepare(_runtime_state.get(), &table_items);
    JoinHashMapMethod::construct_hash_table(&table_items, BuildKeyConstructor::get_key_data(table_items),
                                            BuildKeyConstructor::get_is_nulls(table_items));

    // Check
    auto nulls = create_bools(build_row_count, 4);
    check_build_index(nulls, table_items.first, table_items.next, build_row_count);
    check_build_column(nulls, table_items.build_key_column, build_row_count);
}

// NOLINTNEXTLINE
TEST_F(JoinHashMapTest, BuildKeyConstructorForSerializedForNotNullableColumn) {
    JoinHashTableItems table_items;
    HashTableProbeState probe_state;
    uint32_t build_row_count = 9000;
    uint32_t probe_row_count = 10;

    prepare_table_items(&table_items, build_row_count);
    prepare_probe_state(&probe_state, probe_row_count);

    // Add int column
    auto column_1 = create_column(TYPE_INT);
    column_1->append_default();
    column_1->append(*create_column(TYPE_INT, 0, build_row_count));
    table_items.key_columns.emplace_back(std::move(column_1));
    table_items.join_keys.emplace_back(JoinKeyDesc{&_int_type, false, nullptr});

    // Add binary column
    auto column_2 = create_column(TYPE_VARCHAR);
    column_2->append_default();
    column_2->append(*create_column(TYPE_VARCHAR, 0, build_row_count), 0, build_row_count);
    table_items.key_columns.emplace_back(std::move(column_2));
    table_items.join_keys.emplace_back(JoinKeyDesc{&_int_type, false, nullptr});

    // Construct Hash Table
    using BuildKeyConstructor = BuildKeyConstructorForSerialized;
    using JoinHashMapMethod = BucketChainedJoinHashMap<LogicalType::TYPE_VARCHAR>;

    BuildKeyConstructor::prepare(_runtime_state.get(), &table_items);
    BuildKeyConstructor::build_key(_runtime_state.get(), &table_items);
    JoinHashMapMethod::build_prepare(_runtime_state.get(), &table_items);
    JoinHashMapMethod::construct_hash_table(&table_items, BuildKeyConstructor::get_key_data(table_items),
                                            BuildKeyConstructor::get_is_nulls(table_items));

    // Check
    check_build_index(table_items.first, table_items.next, build_row_count);
    check_build_slice(table_items.build_slice, build_row_count);
}

// NOLINTNEXTLINE
TEST_F(JoinHashMapTest, BuildKeyConstructorForSerializedForNullableColumn) {
    JoinHashTableItems table_items;
    HashTableProbeState probe_state;
    uint32_t build_row_count = 9000;
    uint32_t probe_row_count = 10;

    prepare_table_items(&table_items, build_row_count);
    prepare_probe_state(&probe_state, probe_row_count);

    // Add int column
    auto nulls_1 = create_bools(build_row_count, 0);
    auto column_1 = create_nullable_column(TYPE_INT);
    column_1->append_datum(0);
    column_1->append(*create_nullable_column(TYPE_INT, nulls_1, 0, build_row_count));
    table_items.key_columns.emplace_back(std::move(column_1));
    table_items.join_keys.emplace_back(JoinKeyDesc{&_int_type, false, nullptr});

    // Add binary column
    auto nulls_2 = create_bools(build_row_count, 0);
    auto column_2 = create_nullable_column(TYPE_VARCHAR);
    column_2->append_datum(Slice());
    column_2->append(*create_nullable_column(TYPE_VARCHAR, nulls_2, 0, build_row_count), 0, build_row_count);
    table_items.key_columns.emplace_back(std::move(column_2));
    table_items.join_keys.emplace_back(JoinKeyDesc{&_int_type, false, nullptr});

    // Construct Hash Table
    using BuildKeyConstructor = BuildKeyConstructorForSerialized;
    using JoinHashMapMethod = BucketChainedJoinHashMap<LogicalType::TYPE_VARCHAR>;

    BuildKeyConstructor::prepare(_runtime_state.get(), &table_items);
    BuildKeyConstructor::build_key(_runtime_state.get(), &table_items);
    JoinHashMapMethod::build_prepare(_runtime_state.get(), &table_items);
    JoinHashMapMethod::construct_hash_table(&table_items, BuildKeyConstructor::get_key_data(table_items),
                                            BuildKeyConstructor::get_is_nulls(table_items));

    // Check
    check_build_index(table_items.first, table_items.next, build_row_count);
    check_build_slice(table_items.build_slice, build_row_count);
}

// NOLINTNEXTLINE
TEST_F(JoinHashMapTest, BuildKeyConstructorForSerializedForPartialNullColumn) {
    JoinHashTableItems table_items;
    HashTableProbeState probe_state;
    uint32_t build_row_count = 9000;
    uint32_t probe_row_count = 10;

    prepare_table_items(&table_items, build_row_count);
    prepare_probe_state(&probe_state, probe_row_count);

    // Add int column
    auto nulls_1 = create_bools(build_row_count, 3);
    auto column_1 = create_nullable_column(TYPE_INT);
    column_1->append_datum(0);
    column_1->append(*create_nullable_column(TYPE_INT, nulls_1, 0, build_row_count));
    table_items.key_columns.emplace_back(std::move(column_1));
    table_items.join_keys.emplace_back(JoinKeyDesc{&_int_type, false, nullptr});

    // Add binary column
    auto nulls_2 = create_bools(build_row_count, 2);
    auto column_2 = create_nullable_column(TYPE_VARCHAR);
    column_2->append_datum(Slice());
    column_2->append(*create_nullable_column(TYPE_VARCHAR, nulls_2, 0, build_row_count), 0, build_row_count);
    table_items.key_columns.emplace_back(std::move(column_2));
    table_items.join_keys.emplace_back(JoinKeyDesc{&_int_type, false, nullptr});

    // Construct Hash Table
    using BuildKeyConstructor = BuildKeyConstructorForSerialized;
    using JoinHashMapMethod = BucketChainedJoinHashMap<LogicalType::TYPE_VARCHAR>;

    BuildKeyConstructor::prepare(_runtime_state.get(), &table_items);
    BuildKeyConstructor::build_key(_runtime_state.get(), &table_items);
    JoinHashMapMethod::build_prepare(_runtime_state.get(), &table_items);
    JoinHashMapMethod::construct_hash_table(&table_items, BuildKeyConstructor::get_key_data(table_items),
                                            BuildKeyConstructor::get_is_nulls(table_items));

    // Check
    auto nulls = create_bools(build_row_count, 4);
    check_build_index(nulls, table_items.first, table_items.next, build_row_count);
    check_build_slice(nulls, table_items.build_slice, build_row_count);
}

// NOLINTNEXTLINE
TEST_F(JoinHashMapTest, EmptyHashMapTest) {
    check_empty_hash_map(TJoinOp::LEFT_OUTER_JOIN, 5, 5, 6);
    check_empty_hash_map(TJoinOp::FULL_OUTER_JOIN, 5, 5, 6);
    check_empty_hash_map(TJoinOp::LEFT_ANTI_JOIN, 5, 5, 6);
    check_empty_hash_map(TJoinOp::NULL_AWARE_LEFT_ANTI_JOIN, 5, 5, 6);
    check_empty_hash_map(TJoinOp::INNER_JOIN, 5, 0, 0);
    check_empty_hash_map(TJoinOp::LEFT_SEMI_JOIN, 5, 0, 0);
    check_empty_hash_map(TJoinOp::RIGHT_SEMI_JOIN, 5, 0, 0);
    check_empty_hash_map(TJoinOp::RIGHT_OUTER_JOIN, 5, 0, 0);
    check_empty_hash_map(TJoinOp::RIGHT_ANTI_JOIN, 5, 0, 0);
    check_empty_hash_map(TJoinOp::CROSS_JOIN, 5, 0, 0);
}

// NOLINTNEXTLINE
TEST_F(JoinHashMapTest, EmptyHashMapTestLazyFilter) {
    TDescriptorTableBuilder row_desc_builder;
    add_tuple_descriptor(&row_desc_builder, LogicalType::TYPE_INT, false, 3);
    add_tuple_descriptor(&row_desc_builder, LogicalType::TYPE_INT, false, 3);

    auto probe_record_desc = create_probe_desc(&row_desc_builder);
    auto build_record_desc = create_build_desc(&row_desc_builder);

    JoinHashTable ht;

    HashTableParam param;
    param.enable_late_materialization = true;
    param.probe_record_desc = probe_record_desc.get();
    param.build_record_desc = build_record_desc.get();
    param.probe_output_slots = {1};
    param.build_output_slots = {4};
    param.predicate_slots = {2, 5};
    param.join_type = TJoinOp::LEFT_OUTER_JOIN;

    ht.create(param);
    ASSERT_TRUE(ht.build(_runtime_state.get()).ok());

    size_t num_probe_rows = 5;
    auto probe_chunk = create_int32_probe_chunk(num_probe_rows, 1, false);
    ChunkPtr result_chunk = std::make_shared<Chunk>();
    Columns probe_key_columns;
    bool eos = false;
    ASSERT_TRUE(ht.probe(_runtime_state.get(), probe_key_columns, &probe_chunk, &result_chunk, &eos).ok());
    ASSERT_EQ(result_chunk->num_columns(), 3);
    auto* c2 = result_chunk->get_column_raw_ptr_by_slot_id(2);
    check_int32_column(*c2, 5, 21);
    auto* c5 = result_chunk->get_column_raw_ptr_by_slot_id(5);
    check_null_column(c5, 5);
    auto* probe_index_col = result_chunk->get_column_raw_ptr_by_slot_id(Chunk::HASH_JOIN_PROBE_INDEX_SLOT_ID);
    check_probe_index_column(*probe_index_col, {0, 1, 2, 3, 4});

    ASSERT_EQ(result_chunk->filter({1, 0, 1, 0, 1}, true), 3);
    ASSERT_TRUE(ht.lazy_output<false>(_runtime_state.get(), &probe_chunk, &result_chunk).ok());
    ASSERT_EQ(result_chunk->num_columns(), 4);
    ASSERT_EQ(result_chunk->num_rows(), 3);

    auto* c1 = result_chunk->get_column_raw_ptr_by_slot_id(1);
    c2 = result_chunk->get_column_raw_ptr_by_slot_id(2);
    auto* c4 = result_chunk->get_column_raw_ptr_by_slot_id(4);
    c5 = result_chunk->get_column_raw_ptr_by_slot_id(5);

    for (size_t i = 0; i < 3; i++) {
        ASSERT_EQ(c1->get(i).get_int32(), 10 + i * 2 + 1);
        ASSERT_EQ(c2->get(i).get_int32(), 20 + i * 2 + 1);
        ASSERT_TRUE(c4->get(i).is_null());
        ASSERT_TRUE(c5->get(i).is_null());
    }
}

// NOLINTNEXTLINE
TEST_F(JoinHashMapTest, EmptyHashMapTestLazyOutputAll) {
    TDescriptorTableBuilder row_desc_builder;
    add_tuple_descriptor(&row_desc_builder, LogicalType::TYPE_INT, false, 3);
    add_tuple_descriptor(&row_desc_builder, LogicalType::TYPE_INT, false, 3);

    auto probe_record_desc = create_probe_desc(&row_desc_builder);
    auto build_record_desc = create_build_desc(&row_desc_builder);

    JoinHashTable ht;

    HashTableParam param;
    param.enable_late_materialization = true;
    param.probe_record_desc = probe_record_desc.get();
    param.build_record_desc = build_record_desc.get();
    param.probe_output_slots = {1};
    param.build_output_slots = {4};
    param.predicate_slots = {2, 5};
    param.join_type = TJoinOp::LEFT_OUTER_JOIN;

    ht.create(param);
    ASSERT_TRUE(ht.build(_runtime_state.get()).ok());

    size_t num_probe_rows = 5;
    auto probe_chunk = create_int32_probe_chunk(num_probe_rows, 1, false);
    ChunkPtr result_chunk = std::make_shared<Chunk>();
    Columns probe_key_columns;
    bool eos = false;
    ASSERT_TRUE(ht.probe(_runtime_state.get(), probe_key_columns, &probe_chunk, &result_chunk, &eos).ok());
    ASSERT_EQ(result_chunk->num_columns(), 3);
    auto* c2 = result_chunk->get_column_raw_ptr_by_slot_id(2);
    check_int32_column(*c2, 5, 21);
    auto* c5 = result_chunk->get_column_raw_ptr_by_slot_id(5);
    check_null_column(c5, 5);
    auto* probe_index_col = result_chunk->get_column_raw_ptr_by_slot_id(Chunk::HASH_JOIN_PROBE_INDEX_SLOT_ID);
    check_probe_index_column(*probe_index_col, {0, 1, 2, 3, 4});

    ASSERT_EQ(result_chunk->filter({1, 1, 1, 1, 1}, true), 5);
    ASSERT_TRUE(ht.lazy_output<false>(_runtime_state.get(), &probe_chunk, &result_chunk).ok());
    ASSERT_EQ(result_chunk->num_columns(), 4);
    ASSERT_EQ(result_chunk->num_rows(), 5);

    auto* c1 = result_chunk->get_column_raw_ptr_by_slot_id(1);
    c2 = result_chunk->get_column_raw_ptr_by_slot_id(2);
    auto* c4 = result_chunk->get_column_raw_ptr_by_slot_id(4);
    c5 = result_chunk->get_column_raw_ptr_by_slot_id(5);

    for (size_t i = 0; i < 5; i++) {
        ASSERT_EQ(c1->get(i).get_int32(), 10 + i + 1);
        ASSERT_EQ(c2->get(i).get_int32(), 20 + i + 1);
        ASSERT_TRUE(c4->get(i).is_null());
        ASSERT_TRUE(c5->get(i).is_null());
    }
}

// NOLINTNEXTLINE
//
// build table
// 0, 10, 20
// 1, 11, 21
// 2, 12, 22
// 3, 13, 23
// 4, 14, 24
//
// probe table
// 0, 10, 20
// 1, 11, 21
// 2, 12, 22
// 3, 13, 23
// 4, 14, 24
TEST_F(JoinHashMapTest, NormalHashMapTestLazyOutputAll) {
    size_t num_probe_rows = 5;
    size_t num_build_rows = 5;
    bool eos = false;
    Column *c1, *c2, *c4, *c5, *probe_index_col, *build_index_col;

    // prepare data
    auto build_chunk = create_int32_build_chunk(num_build_rows, 0, false);
    Columns build_key_columns{build_chunk->columns()[0]};
    auto probe_chunk = create_int32_probe_chunk(num_probe_rows, 0, false);
    Columns probe_key_columns = {probe_chunk->columns()[0]};
    ChunkPtr result_chunk = std::make_shared<Chunk>();

    // create param
    auto param = create_table_param_int(TJoinOp::INNER_JOIN, 3);
    param.enable_late_materialization = true;

    // create hash table
    JoinHashTable ht;
    ht.create(param);

    // append build chunk
    ht.append_chunk(build_chunk, build_key_columns);
    ASSERT_OK(ht.build(_runtime_state.get()));

    // probe
    ASSERT_OK(ht.probe(_runtime_state.get(), probe_key_columns, &probe_chunk, &result_chunk, &eos));

    ASSERT_EQ(result_chunk->num_columns(), 4);
    c2 = result_chunk->get_column_raw_ptr_by_slot_id(2);
    c5 = result_chunk->get_column_raw_ptr_by_slot_id(5);
    probe_index_col = result_chunk->get_column_raw_ptr_by_slot_id(Chunk::HASH_JOIN_PROBE_INDEX_SLOT_ID);
    build_index_col = result_chunk->get_column_raw_ptr_by_slot_id(Chunk::HASH_JOIN_BUILD_INDEX_SLOT_ID);
    ASSERT_EQ(c2->debug_string(), "[20, 21, 22, 23, 24]");
    ASSERT_EQ(c5->debug_string(), "[20, 21, 22, 23, 24]");
    ASSERT_EQ(probe_index_col->debug_string(), "[0, 1, 2, 3, 4]");
    ASSERT_EQ(build_index_col->debug_string(), "[1, 2, 3, 4, 5]");

    // filter
    ASSERT_EQ(result_chunk->filter({1, 1, 1, 1, 1}, true), 5);

    // lazy output
    ASSERT_OK(ht.lazy_output<false>(_runtime_state.get(), &probe_chunk, &result_chunk));
    ASSERT_EQ(result_chunk->num_columns(), 4);
    ASSERT_EQ(result_chunk->num_rows(), 5);

    c1 = result_chunk->get_column_raw_ptr_by_slot_id(1);
    c2 = result_chunk->get_column_raw_ptr_by_slot_id(2);
    c4 = result_chunk->get_column_raw_ptr_by_slot_id(4);
    c5 = result_chunk->get_column_raw_ptr_by_slot_id(5);

    ASSERT_EQ(c1->debug_string(), "[10, 11, 12, 13, 14]");
    ASSERT_EQ(c2->debug_string(), "[20, 21, 22, 23, 24]");
    ASSERT_EQ(c4->debug_string(), "[10, 11, 12, 13, 14]");
    ASSERT_EQ(c5->debug_string(), "[20, 21, 22, 23, 24]");
}

// NOLINTNEXTLINE
//
// build table
// 0, 10, 20
// 1, 11, 21
// 2, 12, 22
// 3, 13, 23
// 4, 14, 24
//
// probe table
// 0, 10, 20
// 1, 11, 21
// 2, 12, 22
// 3, 13, 23
// 4, 14, 24
TEST_F(JoinHashMapTest, NormalHashMapTestLazyOutputPart) {
    size_t num_probe_rows = 4;
    size_t num_build_rows = 5;
    bool eos = false;
    Column *c1, *c2, *c4, *c5, *probe_index_col, *build_index_col;

    // prepare data
    auto build_chunk = create_int32_build_chunk(num_build_rows, 0, false);
    Columns key_columns{build_chunk->columns()[0]};
    auto probe_chunk = create_int32_probe_chunk(num_probe_rows, 0, false);
    Columns probe_key_columns = {probe_chunk->columns()[0]};
    ChunkPtr result_chunk = std::make_shared<Chunk>();

    // create param
    auto param = create_table_param_int(TJoinOp::INNER_JOIN, 3);
    param.enable_late_materialization = true;

    // create hash table
    JoinHashTable ht;
    ht.create(param);

    // append build chunk
    ht.append_chunk(build_chunk, key_columns);

    // build hash table
    ASSERT_TRUE(ht.build(_runtime_state.get()).ok());

    // probe
    ASSERT_OK(ht.probe(_runtime_state.get(), probe_key_columns, &probe_chunk, &result_chunk, &eos));

    ASSERT_EQ(result_chunk->num_columns(), 4);
    c2 = result_chunk->get_column_raw_ptr_by_slot_id(2);
    c5 = result_chunk->get_column_raw_ptr_by_slot_id(5);
    probe_index_col = result_chunk->get_column_raw_ptr_by_slot_id(Chunk::HASH_JOIN_PROBE_INDEX_SLOT_ID);
    build_index_col = result_chunk->get_column_raw_ptr_by_slot_id(Chunk::HASH_JOIN_BUILD_INDEX_SLOT_ID);
    ASSERT_EQ(c2->debug_string(), "[20, 21, 22, 23]");
    ASSERT_EQ(c5->debug_string(), "[20, 21, 22, 23]");
    ASSERT_EQ(probe_index_col->debug_string(), "[0, 1, 2, 3]");
    ASSERT_EQ(build_index_col->debug_string(), "[1, 2, 3, 4]");

    // filter
    ASSERT_EQ(result_chunk->filter({1, 0, 1, 0}, true), 2);

    // lazy output
    ASSERT_TRUE(ht.lazy_output<false>(_runtime_state.get(), &probe_chunk, &result_chunk).ok());

    ASSERT_EQ(result_chunk->num_columns(), 4);
    ASSERT_EQ(result_chunk->num_rows(), 2);
    c1 = result_chunk->get_column_raw_ptr_by_slot_id(1);
    c2 = result_chunk->get_column_raw_ptr_by_slot_id(2);
    c4 = result_chunk->get_column_raw_ptr_by_slot_id(4);
    c5 = result_chunk->get_column_raw_ptr_by_slot_id(5);
    ASSERT_EQ(c1->debug_string(), "[10, 12]");
    ASSERT_EQ(c2->debug_string(), "[20, 22]");
    ASSERT_EQ(c4->debug_string(), "[10, 12]");
    ASSERT_EQ(c5->debug_string(), "[20, 22]");
}

// NOLINTNEXTLINE
//
// build table
// 1, 11, 21
// 2, 12, 22
// 3, 13, 23
// 4, 14, 24
// 5, 15, 25
//
// probe table
// 0, 10, 20
// 1, 11, 21
// 2, 12, 22
// 3, 13, 23
TEST_F(JoinHashMapTest, NormalHashMapTestLazyOutputPartRemain) {
    size_t num_probe_rows = 4;
    size_t num_build_rows = 5;
    bool eos = false;
    Column *c1, *c2, *c4, *c5, *probe_index_col, *build_index_col;

    // prepare data
    ChunkPtr build_chunk = create_int32_build_chunk(num_build_rows, 1, false);
    Columns build_key_columns = {build_chunk->columns()[0]};
    ChunkPtr probe_chunk = create_int32_probe_chunk(num_probe_rows, 0, false);
    ChunkPtr result_chunk = std::make_shared<Chunk>();
    Columns probe_key_columns = {probe_chunk->columns()[0]};

    // create param
    auto param = create_table_param_int(TJoinOp::RIGHT_OUTER_JOIN, 3);
    param.enable_late_materialization = true;

    // create hash table
    JoinHashTable ht;
    ht.create(param);

    // append build chunk
    ht.append_chunk(build_chunk, build_key_columns);

    // build hash table
    ASSERT_OK(ht.build(_runtime_state.get()));

    // probe
    ASSERT_OK(ht.probe(_runtime_state.get(), probe_key_columns, &probe_chunk, &result_chunk, &eos));

    ASSERT_EQ(result_chunk->num_columns(), 4);
    ASSERT_EQ(result_chunk->num_rows(), 3);
    c2 = result_chunk->get_column_raw_ptr_by_slot_id(2);
    c5 = result_chunk->get_column_raw_ptr_by_slot_id(5);
    probe_index_col = result_chunk->get_column_raw_ptr_by_slot_id(Chunk::HASH_JOIN_PROBE_INDEX_SLOT_ID);
    build_index_col = result_chunk->get_column_raw_ptr_by_slot_id(Chunk::HASH_JOIN_BUILD_INDEX_SLOT_ID);
    ASSERT_EQ(c2->debug_string(), "[21, 22, 23]");
    ASSERT_EQ(c5->debug_string(), "[21, 22, 23]");
    ASSERT_EQ(probe_index_col->debug_string(), "[1, 2, 3]");
    ASSERT_EQ(build_index_col->debug_string(), "[1, 2, 3]");

    // filter
    ASSERT_EQ(result_chunk->filter({1, 0, 1}, true), 2);

    // lazy output
    ASSERT_OK(ht.lazy_output<false>(_runtime_state.get(), &probe_chunk, &result_chunk));
    ASSERT_EQ(result_chunk->num_columns(), 4);
    ASSERT_EQ(result_chunk->num_rows(), 2);

    c1 = result_chunk->get_column_raw_ptr_by_slot_id(1);
    c2 = result_chunk->get_column_raw_ptr_by_slot_id(2);
    c4 = result_chunk->get_column_raw_ptr_by_slot_id(4);
    c5 = result_chunk->get_column_raw_ptr_by_slot_id(5);
    ASSERT_EQ(c1->debug_string(), "[11, 13]");
    ASSERT_EQ(c2->debug_string(), "[21, 23]");
    ASSERT_EQ(c4->debug_string(), "[11, 13]");
    ASSERT_EQ(c5->debug_string(), "[21, 23]");

    // probe remain
    result_chunk = std::make_shared<Chunk>();
    ASSERT_OK(ht.probe_remain(_runtime_state.get(), &result_chunk, &eos));

    ASSERT_EQ(result_chunk->num_columns(), 3);
    ASSERT_EQ(result_chunk->num_rows(), 2);
    c2 = result_chunk->get_column_raw_ptr_by_slot_id(2);
    c5 = result_chunk->get_column_raw_ptr_by_slot_id(5);
    build_index_col = result_chunk->get_column_raw_ptr_by_slot_id(Chunk::HASH_JOIN_BUILD_INDEX_SLOT_ID);
    ASSERT_EQ(c2->debug_string(), "[NULL, NULL]");
    ASSERT_EQ(c5->debug_string(), "[24, 25]");
    ASSERT_EQ(build_index_col->debug_string(), "[4, 5]");

    // filter
    ASSERT_EQ(result_chunk->filter({1, 0}, true), 1);

    // lazy output
    ASSERT_OK(ht.lazy_output<true>(_runtime_state.get(), &probe_chunk, &result_chunk));

    ASSERT_EQ(result_chunk->num_columns(), 4);
    ASSERT_EQ(result_chunk->num_rows(), 1);
    c1 = result_chunk->get_column_raw_ptr_by_slot_id(1);
    c2 = result_chunk->get_column_raw_ptr_by_slot_id(2);
    c4 = result_chunk->get_column_raw_ptr_by_slot_id(4);
    c5 = result_chunk->get_column_raw_ptr_by_slot_id(5);
    ASSERT_EQ(c1->debug_string(), "[NULL]");
    ASSERT_EQ(c2->debug_string(), "[NULL]");
    ASSERT_EQ(c4->debug_string(), "[14]");
    ASSERT_EQ(c5->debug_string(), "[24]");
}

// NOLINTNEXTLINE
TEST_F(JoinHashMapTest, NullAwareAntiJoinTest) {
    JoinHashTableItems table_items;
    HashTableProbeState probe_state;

    uint32_t build_row_count = 4;
    uint32_t probe_row_count = 3;

    table_items.first.resize(build_row_count + 1, 0);
    table_items.next.resize(build_row_count + 1);
    table_items.join_keys.emplace_back(JoinKeyDesc{&_int_type, false, nullptr});
    auto build_col_nulls = create_bools(build_row_count + 1, 3);
    auto column_1 = create_nullable_column(TYPE_INT);
    column_1->append(*create_nullable_column(TYPE_INT, build_col_nulls, 0, build_row_count + 1));
    table_items.key_columns.emplace_back(std::move(column_1));
    table_items.join_type = TJoinOp::NULL_AWARE_LEFT_ANTI_JOIN;
    table_items.row_count = build_row_count;

    auto probe_col_nulls = create_bools(build_row_count, 3);

    probe_state.null_array = probe_col_nulls;
    prepare_probe_state(&probe_state, probe_row_count);
    for (size_t i = 0; i < probe_row_count; i++) {
        probe_state.next[i] = 0;
    }

    Buffer<int32_t> build_data;
    Buffer<int32_t> probe_data;
    this->prepare_probe_data(&build_data, build_row_count);
    this->prepare_probe_data(&probe_data, probe_row_count);

    auto join_hash_map = std::make_unique<JoinHashMapForOneKey(TYPE_INT)>(&table_items, &probe_state);
    join_hash_map->_probe_from_ht_for_null_aware_anti_join_with_other_conjunct<true, false>(_runtime_state.get(),
                                                                                            build_data, probe_data);

    // null in probe table match all build table rows
    ASSERT_EQ(probe_state.probe_match_index[0], build_row_count);
    // value in probe table not hit hash table match all null value rows in build table
    ASSERT_EQ(probe_state.probe_match_index[1], 1);
}

// NOLINTNEXTLINE
TEST_F(JoinHashMapTest, TestOutputSlotsEmpty) {
    TDescriptorTableBuilder row_desc_builder;
    add_tuple_descriptor(&row_desc_builder, LogicalType::TYPE_INT, false, 3);
    add_tuple_descriptor(&row_desc_builder, LogicalType::TYPE_INT, false, 3);

    auto probe_record_desc = create_probe_desc(&row_desc_builder);
    auto build_record_desc = create_build_desc(&row_desc_builder);

    JoinHashTable ht;

    HashTableParam param;
    param.enable_late_materialization = false;
    param.probe_record_desc = probe_record_desc.get();
    param.build_record_desc = build_record_desc.get();

    ht.create(param);

    ASSERT_EQ(ht.get_probe_column_count(), 3);
    ASSERT_EQ(ht.get_build_column_count(), 3);
    check_probe_output_slot_ids(*ht.table_items(), {0, 1, 2});
    check_build_output_slot_ids(*ht.table_items(), {3, 4, 5});
    check_lazy_probe_output_slot_ids(*ht.table_items(), {});
    check_lazy_build_output_slot_ids(*ht.table_items(), {});
    check_not_output_slot_ids(*ht.table_items(), {});
}

// NOLINTNEXTLINE
TEST_F(JoinHashMapTest, TestOutputSlotsNormal) {
    TDescriptorTableBuilder row_desc_builder;
    add_tuple_descriptor(&row_desc_builder, LogicalType::TYPE_INT, false, 3);
    add_tuple_descriptor(&row_desc_builder, LogicalType::TYPE_INT, false, 3);

    auto probe_record_desc = create_probe_desc(&row_desc_builder);
    auto build_record_desc = create_build_desc(&row_desc_builder);

    JoinHashTable ht;

    HashTableParam param;
    param.enable_late_materialization = false;
    param.probe_record_desc = probe_record_desc.get();
    param.build_record_desc = build_record_desc.get();
    param.probe_output_slots = {1};
    param.build_output_slots = {4};
    param.predicate_slots = {2, 5};

    ht.create(param);

    ASSERT_EQ(ht.get_probe_column_count(), 3);
    ASSERT_EQ(ht.get_build_column_count(), 3);
    check_probe_output_slot_ids(*ht.table_items(), {1, 2});
    check_build_output_slot_ids(*ht.table_items(), {4, 5});
    check_lazy_probe_output_slot_ids(*ht.table_items(), {});
    check_lazy_build_output_slot_ids(*ht.table_items(), {});
    check_not_output_slot_ids(*ht.table_items(), {0, 3});
}

// NOLINTNEXTLINE
TEST_F(JoinHashMapTest, TestLazyOutputSlotsEmpty) {
    TDescriptorTableBuilder row_desc_builder;
    add_tuple_descriptor(&row_desc_builder, LogicalType::TYPE_INT, false, 3);
    add_tuple_descriptor(&row_desc_builder, LogicalType::TYPE_INT, false, 3);

    auto probe_record_desc = create_probe_desc(&row_desc_builder);
    auto build_record_desc = create_build_desc(&row_desc_builder);

    JoinHashTable ht;

    HashTableParam param;
    param.enable_late_materialization = true;
    param.probe_record_desc = probe_record_desc.get();
    param.build_record_desc = build_record_desc.get();

    ht.create(param);

    ASSERT_EQ(ht.get_probe_column_count(), 3);
    ASSERT_EQ(ht.get_build_column_count(), 3);
    check_probe_output_slot_ids(*ht.table_items(), {0, 1, 2});
    check_build_output_slot_ids(*ht.table_items(), {3, 4, 5});
    check_lazy_probe_output_slot_ids(*ht.table_items(), {});
    check_lazy_build_output_slot_ids(*ht.table_items(), {});
    check_not_output_slot_ids(*ht.table_items(), {});
}

// NOLINTNEXTLINE
TEST_F(JoinHashMapTest, TestLazyPredicateSlotsEmpty) {
    TDescriptorTableBuilder row_desc_builder;
    add_tuple_descriptor(&row_desc_builder, LogicalType::TYPE_INT, false, 3);
    add_tuple_descriptor(&row_desc_builder, LogicalType::TYPE_INT, false, 3);

    auto probe_record_desc = create_probe_desc(&row_desc_builder);
    auto build_record_desc = create_build_desc(&row_desc_builder);

    JoinHashTable ht;

    HashTableParam param;
    param.enable_late_materialization = true;
    param.probe_record_desc = probe_record_desc.get();
    param.build_record_desc = build_record_desc.get();
    param.probe_output_slots = {1};
    param.build_output_slots = {4};
    param.predicate_slots = {};

    ht.create(param);

    ASSERT_EQ(ht.get_probe_column_count(), 3);
    ASSERT_EQ(ht.get_build_column_count(), 3);
    check_probe_output_slot_ids(*ht.table_items(), {0, 1, 2});
    check_build_output_slot_ids(*ht.table_items(), {3, 4, 5});
    check_lazy_probe_output_slot_ids(*ht.table_items(), {});
    check_lazy_build_output_slot_ids(*ht.table_items(), {});
    check_not_output_slot_ids(*ht.table_items(), {});
}

// NOLINTNEXTLINE
TEST_F(JoinHashMapTest, TestLazyPredicateSlotsNormal) {
    TDescriptorTableBuilder row_desc_builder;
    add_tuple_descriptor(&row_desc_builder, LogicalType::TYPE_INT, false, 3);
    add_tuple_descriptor(&row_desc_builder, LogicalType::TYPE_INT, false, 3);

    auto probe_record_desc = create_probe_desc(&row_desc_builder);
    auto build_record_desc = create_build_desc(&row_desc_builder);

    JoinHashTable ht;

    HashTableParam param;
    param.enable_late_materialization = true;
    param.probe_record_desc = probe_record_desc.get();
    param.build_record_desc = build_record_desc.get();
    param.probe_output_slots = {1};
    param.build_output_slots = {4};
    param.predicate_slots = {2, 5};

    ht.create(param);

    ASSERT_EQ(ht.get_probe_column_count(), 3);
    ASSERT_EQ(ht.get_build_column_count(), 3);
    check_probe_output_slot_ids(*ht.table_items(), {2});
    check_build_output_slot_ids(*ht.table_items(), {5});
    check_lazy_probe_output_slot_ids(*ht.table_items(), {1});
    check_lazy_build_output_slot_ids(*ht.table_items(), {4});
    check_not_output_slot_ids(*ht.table_items(), {0, 3});
}

TEST_F(JoinHashMapTest, TestBuildKeyConstructorForOneKeyNonNullable) {
    using BuildKeyBuilder = BuildKeyConstructorForOneKey<LogicalType::TYPE_INT>;

    const auto int_type = TYPE_INT_DESC;

    JoinHashTableItems table_items;
    table_items.row_count = 10;
    table_items.join_keys.emplace_back(JoinKeyDesc{&int_type, false, nullptr});

    auto build_column = ColumnHelper::create_column(int_type, false);
    build_column->append_datum(Datum(0));
    build_column->append(*JoinHashMapTest::create_int32_column(10, 0), 0, 10);
    table_items.key_columns.emplace_back(std::move(build_column));

    BuildKeyBuilder::prepare(nullptr, &table_items);
    BuildKeyBuilder::build_key(nullptr, &table_items);

    const auto keys = BuildKeyBuilder::get_key_data(table_items);
    ASSERT_EQ(keys.size(), 11);
    for (uint32_t i = 0; i < 10; ++i) {
        ASSERT_EQ(keys[1 + i], i);
    }

    ASSERT_TRUE(!BuildKeyBuilder::get_is_nulls(table_items).has_value());
}

TEST_F(JoinHashMapTest, TestBuildKeyConstructorForOneKeyNullable) {
    using BuildKeyBuilder = BuildKeyConstructorForOneKey<LogicalType::TYPE_INT>;

    const auto int_type = TYPE_INT_DESC;

    JoinHashTableItems table_items;
    table_items.join_keys.emplace_back(JoinKeyDesc{&int_type, false, nullptr});

    auto build_column = ColumnHelper::create_column(int_type, true);
    build_column->append_datum(Datum(0));
    build_column->append(*JoinHashMapTest::create_int32_column(10, 0), 0, 10);
    table_items.key_columns.emplace_back(build_column);

    BuildKeyBuilder::prepare(nullptr, &table_items);

    {
        table_items.row_count = 10;
        BuildKeyBuilder::build_key(nullptr, &table_items);

        const auto keys = BuildKeyBuilder::get_key_data(table_items);
        ASSERT_EQ(keys.size(), 11);
        for (uint32_t i = 0; i < 10; ++i) {
            ASSERT_EQ(keys[1 + i], i);
        }

        ASSERT_TRUE(!BuildKeyBuilder::get_is_nulls(table_items).has_value());
    }

    {
        build_column->append_nulls(3);
        table_items.row_count = 13;
        BuildKeyBuilder::build_key(nullptr, &table_items);

        const auto keys = BuildKeyBuilder::get_key_data(table_items);
        ASSERT_EQ(keys.size(), 14);
        for (uint32_t i = 0; i < 10; ++i) {
            ASSERT_EQ(keys[1 + i], i);
        }

        const auto is_nulls = BuildKeyBuilder::get_is_nulls(table_items);
        for (uint32_t i = 0; i < 13; ++i) {
            ASSERT_EQ((*is_nulls)[1 + i] != 0, i >= 10);
        }
    }
}

TEST_F(JoinHashMapTest, TestBuildKeyConstructorForSerializedFixedSizeNonNullable) {
    using BuildKeyBuilder = BuildKeyConstructorForSerializedFixedSize<LogicalType::TYPE_BIGINT>;

    const auto int_type = TYPE_INT_DESC;

    JoinHashTableItems table_items;
    table_items.row_count = 10;
    table_items.join_keys.emplace_back(JoinKeyDesc{&int_type, false, nullptr});
    table_items.join_keys.emplace_back(JoinKeyDesc{&int_type, false, nullptr});

    auto build_column1 = ColumnHelper::create_column(int_type, false);
    build_column1->append_datum(Datum(0));
    build_column1->append(*JoinHashMapTest::create_int32_column(10, 0), 0, 10);
    table_items.key_columns.emplace_back(build_column1);
    auto build_column2 = ColumnHelper::create_column(int_type, false);
    build_column2->append_datum(Datum(0));
    build_column2->append(*JoinHashMapTest::create_int32_column(10, 100), 0, 10);
    table_items.key_columns.emplace_back(build_column2);
    table_items.serialized_fixed_size_key_bytes.emplace_back(4);
    table_items.serialized_fixed_size_key_bytes.emplace_back(4);

    BuildKeyBuilder::prepare(nullptr, &table_items);
    BuildKeyBuilder::build_key(nullptr, &table_items);

    const auto keys = BuildKeyBuilder::get_key_data(table_items);
    ASSERT_EQ(keys.size(), 11);
    for (uint64_t i = 0; i < 10; ++i) {
        const uint64_t expected_value = ((100 + i) << 32) | i;
        ASSERT_EQ(keys[1 + i], expected_value);
    }

    ASSERT_TRUE(!BuildKeyBuilder::get_is_nulls(table_items));
}

TEST_F(JoinHashMapTest, TestBuildKeyConstructorForSerializedFixedSizeNullable) {
    using BuildKeyBuilder = BuildKeyConstructorForSerializedFixedSize<LogicalType::TYPE_BIGINT>;

    const auto int_type = TYPE_INT_DESC;

    JoinHashTableItems table_items;
    table_items.join_keys.emplace_back(JoinKeyDesc{&int_type, false, nullptr});
    table_items.join_keys.emplace_back(JoinKeyDesc{&int_type, false, nullptr});

    auto build_column1 = ColumnHelper::create_column(int_type, true);
    build_column1->append_datum(Datum(0));
    build_column1->append(*JoinHashMapTest::create_int32_column(10, 0), 0, 10);
    table_items.key_columns.emplace_back(build_column1);
    auto build_column2 = ColumnHelper::create_column(int_type, true);
    build_column2->append_datum(Datum(0));
    build_column2->append(*JoinHashMapTest::create_int32_column(10, 100), 0, 10);
    table_items.key_columns.emplace_back(build_column2);
    table_items.serialized_fixed_size_key_bytes.emplace_back(4);
    table_items.serialized_fixed_size_key_bytes.emplace_back(4);

    {
        table_items.row_count = 10;
        BuildKeyBuilder::prepare(nullptr, &table_items);
        BuildKeyBuilder::build_key(nullptr, &table_items);

        const auto keys = BuildKeyBuilder::get_key_data(table_items);
        ASSERT_EQ(keys.size(), 11);
        for (uint64_t i = 0; i < 10; ++i) {
            const uint64_t expected_value = ((100 + i) << 32) | i;
            ASSERT_EQ(keys[1 + i], expected_value);
        }

        ASSERT_TRUE(!BuildKeyBuilder::get_is_nulls(table_items).has_value());
    }

    {
        build_column1->append_nulls(3);
        build_column2->append_datum(Datum(1));
        build_column2->append_nulls(2);
        table_items.row_count = 13;
        BuildKeyBuilder::prepare(nullptr, &table_items);
        BuildKeyBuilder::build_key(nullptr, &table_items);

        const auto keys = BuildKeyBuilder::get_key_data(table_items);
        ASSERT_EQ(keys.size(), 14);
        for (uint64_t i = 0; i < 10; ++i) {
            const uint64_t expected_value = ((100 + i) << 32) | i;
            ASSERT_EQ(keys[1 + i], expected_value);
        }

        const auto is_nulls = BuildKeyBuilder::get_is_nulls(table_items);
        for (uint32_t i = 0; i < 13; ++i) {
            ASSERT_EQ((*is_nulls)[1 + i] != 0, i >= 10);
        }
    }
}

TEST_F(JoinHashMapTest, TestProbeKeyConstructorForSerializedFixedSizeNullable) {
    using ProbeKeyBuilder = ProbeKeyConstructorForSerializedFixedSize<LogicalType::TYPE_BIGINT>;

    const auto int_type = TYPE_INT_DESC;
    JoinHashTableItems table_items;
    table_items.join_keys.emplace_back(JoinKeyDesc{&int_type, false, nullptr});
    table_items.join_keys.emplace_back(JoinKeyDesc{&int_type, false, nullptr});
    table_items.serialized_fixed_size_key_bytes.emplace_back(4);
    table_items.serialized_fixed_size_key_bytes.emplace_back(4);

    HashTableProbeState probe_state;

    auto probe_column1 = ColumnHelper::create_column(int_type, true);
    probe_column1->append(*JoinHashMapTest::create_int32_column(10, 0), 0, 10);
    auto probe_column2 = ColumnHelper::create_column(int_type, true);
    probe_column2->append(*JoinHashMapTest::create_int32_column(10, 100), 0, 10);

    Columns probe_columns{probe_column1, probe_column2};
    probe_state.key_columns = &probe_columns;

    ProbeKeyBuilder::prepare(_runtime_state.get(), &probe_state);

    {
        probe_state.probe_row_count = 10;
        ProbeKeyBuilder::build_key(table_items, &probe_state);

        const auto keys = ProbeKeyBuilder::get_key_data(probe_state);
        for (uint64_t i = 0; i < 10; ++i) {
            const uint64_t expected_value = ((100 + i) << 32) | i;
            ASSERT_EQ(keys[i], expected_value);
        }

        ASSERT_TRUE(!probe_state.null_array.has_value());
    }

    {
        probe_column1->append_nulls(3);
        probe_column2->append_datum(Datum(1));
        probe_column2->append_nulls(2);
        probe_state.probe_row_count = 13;
        ProbeKeyBuilder::build_key(table_items, &probe_state);

        const auto keys = ProbeKeyBuilder::get_key_data(probe_state);
        for (uint64_t i = 0; i < 10; ++i) {
            const uint64_t expected_value = ((100 + i) << 32) | i;
            ASSERT_EQ(keys[i], expected_value);
        }

        const auto is_nulls = probe_state.null_array;
        for (uint32_t i = 0; i < 13; ++i) {
            ASSERT_EQ((*is_nulls)[i] != 0, i >= 10);
        }
    }
}

TEST_F(JoinHashMapTest, TestBuildKeyConstructorForSerializedNullable) {
    using BuildKeyBuilder = BuildKeyConstructorForSerialized;

    const auto int_type = TYPE_INT_DESC;

    JoinHashTableItems table_items;
    table_items.join_keys.emplace_back(JoinKeyDesc{&int_type, false, nullptr});
    table_items.join_keys.emplace_back(JoinKeyDesc{&int_type, false, nullptr});

    auto build_column1 = ColumnHelper::create_column(int_type, true);
    build_column1->append_datum(Datum(0));
    build_column1->append(*JoinHashMapTest::create_int32_column(10, 0), 0, 10);
    table_items.key_columns.emplace_back(build_column1);
    auto build_column2 = ColumnHelper::create_column(int_type, true);
    build_column2->append_datum(Datum(0));
    build_column2->append(*JoinHashMapTest::create_int32_column(10, 100), 0, 10);
    table_items.key_columns.emplace_back(build_column2);

    {
        table_items.row_count = 10;
        BuildKeyBuilder::prepare(_runtime_state.get(), &table_items);
        BuildKeyBuilder::build_key(_runtime_state.get(), &table_items);

        const auto keys = BuildKeyBuilder::get_key_data(table_items);
        ASSERT_EQ(keys.size(), 11);
        for (uint64_t i = 0; i < 10; ++i) {
            const uint64_t expected_value = ((100 + i) << 32) | i;
            Slice expected_slice(reinterpret_cast<const char*>(&expected_value), sizeof(expected_value));
            ASSERT_EQ(keys[1 + i], expected_slice);
        }

        ASSERT_TRUE(!BuildKeyBuilder::get_is_nulls(table_items));
    }

    {
        build_column1->append_nulls(3);
        build_column2->append_datum(Datum(1));
        build_column2->append_nulls(2);
        table_items.row_count = 13;
        BuildKeyBuilder::prepare(_runtime_state.get(), &table_items);
        BuildKeyBuilder::build_key(_runtime_state.get(), &table_items);

        const auto& keys = BuildKeyBuilder::get_key_data(table_items);
        ASSERT_EQ(keys.size(), 14);
        for (uint64_t i = 0; i < 10; ++i) {
            const uint64_t expected_value = ((100 + i) << 32) | i;
            Slice expected_slice(reinterpret_cast<const char*>(&expected_value), sizeof(expected_value));
            ASSERT_EQ(keys[1 + i], expected_slice);
        }

        const auto is_nulls = BuildKeyBuilder::get_is_nulls(table_items);
        for (uint32_t i = 0; i < 13; ++i) {
            ASSERT_EQ((*is_nulls)[1 + i] != 0, i >= 10);
        }
    }
}

TEST_F(JoinHashMapTest, TestProbeKeyConstructorForSerializedNullable) {
    using ProbeKeyBuilder = ProbeKeyConstructorForSerialized;

    const auto int_type = TYPE_INT_DESC;
    JoinHashTableItems table_items;
    table_items.join_keys.emplace_back(JoinKeyDesc{&int_type, false, nullptr});
    table_items.join_keys.emplace_back(JoinKeyDesc{&int_type, false, nullptr});

    HashTableProbeState probe_state;

    auto probe_column1 = ColumnHelper::create_column(int_type, true);
    probe_column1->append(*JoinHashMapTest::create_int32_column(10, 0), 0, 10);
    auto probe_column2 = ColumnHelper::create_column(int_type, true);
    probe_column2->append(*JoinHashMapTest::create_int32_column(10, 100), 0, 10);

    Columns probe_columns{probe_column1, probe_column2};
    probe_state.key_columns = &probe_columns;

    ProbeKeyBuilder::prepare(_runtime_state.get(), &probe_state);

    {
        probe_state.probe_row_count = 10;
        ProbeKeyBuilder::build_key(table_items, &probe_state);

        const auto& keys = ProbeKeyBuilder::get_key_data(probe_state);
        for (uint64_t i = 0; i < 10; ++i) {
            const uint64_t expected_value = ((100 + i) << 32) | i;
            Slice expected_slice(reinterpret_cast<const char*>(&expected_value), sizeof(expected_value));
            ASSERT_EQ(keys[i], expected_slice);
        }

        ASSERT_TRUE(!probe_state.null_array.has_value());
    }

    {
        probe_column1->append_nulls(3);
        probe_column2->append_datum(Datum(1));
        probe_column2->append_nulls(2);
        probe_state.probe_row_count = 13;
        ProbeKeyBuilder::build_key(table_items, &probe_state);

        const auto& keys = ProbeKeyBuilder::get_key_data(probe_state);
        for (uint64_t i = 0; i < 10; ++i) {
            const uint64_t expected_value = ((100 + i) << 32) | i;
            Slice expected_slice(reinterpret_cast<const char*>(&expected_value), sizeof(expected_value));
            ASSERT_EQ(keys[i], expected_slice);
        }

        const auto* is_nulls = probe_state.null_array->data();
        for (uint32_t i = 0; i < 13; ++i) {
            ASSERT_EQ(is_nulls[i] != 0, i >= 10);
        }
    }
}

TEST_F(JoinHashMapTest, TestJoinHashTableMemUsageAndAnalyticalEstimators) {
    static std::once_flag cpu_once;
    std::call_once(cpu_once, []() { CpuInfo::init(); });
    TQueryOptions opts;
    opts.__set_batch_size(4096);
    opts.__set_enable_hash_join_range_direct_mapping_opt(true);
    opts.__set_enable_hash_join_linear_chained_opt(true);
    opts.__set_enable_hash_join_serialize_fixed_size_string(true);
    RuntimeState state(TUniqueId(), opts, TQueryGlobals(), nullptr);

    // 1. Wide table with expression key (col_ref == nullptr) + RIGHT_OUTER_JOIN (allocates build_match_index).
    TDescriptorTableBuilder row_desc_builder;
    add_tuple_descriptor(&row_desc_builder, LogicalType::TYPE_BIGINT, false, 1);
    add_tuple_descriptor(&row_desc_builder, LogicalType::TYPE_BIGINT, false, 16);
    auto probe_desc = create_probe_desc(&row_desc_builder);
    auto build_desc = create_build_desc(&row_desc_builder);

    std::vector<SlotDescriptor*> build_slots;
    for (auto* s : build_desc->slots()) {
        build_slots.push_back(s);
    }

    TypeDescriptor bigint_type = TYPE_BIGINT_DESC;
    HashTableParam param;
    param.with_other_conjunct = false;
    param.join_type = TJoinOp::RIGHT_OUTER_JOIN;
    param.build_record_desc = build_desc.get();
    param.probe_record_desc = probe_desc.get();
    // col_ref == nullptr simulates an expression join key stored separately in table_items->key_columns.
    param.join_keys.push_back(JoinKeyDesc{&bigint_type, false, nullptr});

    JoinHashTable ht;
    ht.create(param);

    constexpr uint32_t kNumChunks = 8;
    constexpr uint32_t kChunkRows = 4096;
    for (uint32_t c = 0; c < kNumChunks; ++c) {
        auto chunk = std::make_shared<Chunk>();
        for (size_t col_idx = 0; col_idx < build_slots.size(); ++col_idx) {
            auto col = Int64Column::create();
            col->reserve(kChunkRows);
            for (uint32_t r = 0; r < kChunkRows; ++r) {
                col->append(static_cast<int64_t>((c * kChunkRows + r) * 100003LL));
            }
            chunk->append_column(std::move(col), build_slots[col_idx]->id());
        }
        Columns expr_keys{chunk->get_column_by_slot_id(build_slots[0]->id())};
        if (c == kNumChunks - 1) {
            // Check append estimate before pushing a chunk when columns already hold 7*4096 = 28672 rows (capacity 32768).
            int64_t est_append = ht.estimate_append_memory_bytes(chunk);
            int64_t naive_append = static_cast<int64_t>(chunk->memory_usage()) + ht.mem_usage();
            EXPECT_LT(est_append, naive_append / 2) << "est_append=" << est_append << " naive_append=" << naive_append;
        }
        ht.append_chunk(chunk, expr_keys);
    }

    // Verify expression key_column memory is included in mem_usage().
    int64_t build_chunk_bytes = static_cast<int64_t>(ht.get_build_chunk()->memory_usage());
    int64_t expr_key_bytes = static_cast<int64_t>(ht.get_key_columns()[0]->memory_usage());
    EXPECT_GE(ht.mem_usage(), build_chunk_bytes + expr_key_bytes);

    int64_t pre_build_mem = ht.mem_usage();
    int64_t est_build_delta = ht.estimate_build_memory_bytes();
    ASSERT_OK(ht.build(&state));
    int64_t post_build_mem = ht.mem_usage();
    int64_t actual_build_delta = post_build_mem - pre_build_mem;

    ASSERT_GT(actual_build_delta, 0);
    double ratio = static_cast<double>(est_build_delta) / static_cast<double>(actual_build_delta);
    EXPECT_GE(ratio, 0.90) << "est=" << est_build_delta << " actual=" << actual_build_delta;
    EXPECT_LE(ratio, 1.35) << "est=" << est_build_delta << " actual=" << actual_build_delta;
    // Wide 16-column table: analytical estimate must be far below naive ht_mem_usage() * 2.
    EXPECT_LT(est_build_delta, pre_build_mem / 4);
    // Post-build estimate accounts for already-allocated index buffers.
    EXPECT_LE(ht.estimate_build_memory_bytes(), est_build_delta);
}

TEST_F(JoinHashMapTest, TestEstimateAppendMemoryBytesAllColumnTypes) {
    TQueryOptions opts;
    opts.__set_batch_size(4096);
    RuntimeState state(TUniqueId(), opts, TQueryGlobals(), nullptr);

    TDescriptorTableBuilder desc_builder;
    add_tuple_descriptor(&desc_builder, LogicalType::TYPE_INT, false, 1);

    // Build tuple with diverse column types: INT (non-null), INT (nullable), VARCHAR (view), VARCHAR (binary),
    // ARRAY<INT>, TINYINT, SMALLINT, DOUBLE.
    TTupleDescriptorBuilder btuple;
    btuple.add_slot(TSlotDescriptorBuilder().type(TYPE_INT).column_name("c_int").column_pos(0).nullable(false).build());
    btuple.add_slot(
            TSlotDescriptorBuilder().type(TYPE_INT).column_name("c_null_int").column_pos(1).nullable(true).build());
    btuple.add_slot(
            TSlotDescriptorBuilder().string_type(64).column_name("c_view_str").column_pos(2).nullable(false).build());
    btuple.add_slot(
            TSlotDescriptorBuilder().string_type(64).column_name("c_bin_str").column_pos(3).nullable(false).build());
    btuple.add_slot(TSlotDescriptorBuilder()
                            .type(TypeDescriptor::create_array_type(TypeDescriptor(TYPE_INT)))
                            .column_name("c_arr")
                            .column_pos(4)
                            .nullable(false)
                            .build());
    btuple.add_slot(
            TSlotDescriptorBuilder().type(TYPE_TINYINT).column_name("c_tiny").column_pos(5).nullable(false).build());
    btuple.add_slot(
            TSlotDescriptorBuilder().type(TYPE_SMALLINT).column_name("c_small").column_pos(6).nullable(false).build());
    btuple.add_slot(
            TSlotDescriptorBuilder().type(TYPE_DOUBLE).column_name("c_dbl").column_pos(7).nullable(false).build());
    btuple.build(&desc_builder);

    auto probe_desc = create_probe_desc(&desc_builder);
    auto build_desc = create_build_desc(&desc_builder);
    std::vector<SlotDescriptor*> slots(build_desc->slots().begin(), build_desc->slots().end());

    TypeDescriptor varchar_type = TYPE_VARCHAR_DESC;
    TypeDescriptor tinyint_type = TYPE_TINYINT_DESC;
    TypeDescriptor smallint_type = TYPE_SMALLINT_DESC;
    TypeDescriptor int_type = TYPE_INT_DESC;
    HashTableParam param;
    param.with_other_conjunct = false;
    param.join_type = TJoinOp::INNER_JOIN;
    param.build_record_desc = build_desc.get();
    param.probe_record_desc = probe_desc.get();
    param.column_view_concat_rows_limit = 0; // keeps non-key VARCHAR column as ColumnView
    // Expression keys (col_ref == nullptr) covering fixed-size (TINYINT, SMALLINT, INT) and variable-size (VARCHAR).
    param.join_keys.push_back(JoinKeyDesc{&varchar_type, false, nullptr});
    param.join_keys.push_back(JoinKeyDesc{&tinyint_type, false, nullptr});
    param.join_keys.push_back(JoinKeyDesc{&smallint_type, false, nullptr});
    param.join_keys.push_back(JoinKeyDesc{&int_type, false, nullptr});

    JoinHashTable ht;
    ht.create(param);

    // Null / empty chunk returns 0.
    EXPECT_EQ(0, ht.estimate_append_memory_bytes(nullptr));
    auto empty_chunk = std::make_shared<Chunk>();
    EXPECT_EQ(0, ht.estimate_append_memory_bytes(empty_chunk));

    auto make_chunk = [&](size_t n, bool make_c0_nullable, bool make_c1_nullable, size_t str_len) {
        auto chunk = std::make_shared<Chunk>();
        auto c0_data = Int32Column::create();
        for (size_t i = 0; i < n; ++i) c0_data->append(static_cast<int32_t>(i));
        if (make_c0_nullable) {
            auto n0 = NullColumn::create(n, 0);
            chunk->append_column(NullableColumn::create(std::move(c0_data), std::move(n0)), slots[0]->id());
        } else {
            chunk->append_column(std::move(c0_data), slots[0]->id());
        }

        auto c1_data = Int32Column::create();
        for (size_t i = 0; i < n; ++i) c1_data->append(static_cast<int32_t>(i));
        if (make_c1_nullable) {
            auto n1 = NullColumn::create(n, 0);
            chunk->append_column(NullableColumn::create(std::move(c1_data), std::move(n1)), slots[1]->id());
        } else {
            chunk->append_column(std::move(c1_data), slots[1]->id());
        }

        std::string payload(str_len, 'x');
        auto c2 = BinaryColumn::create();
        auto c3 = BinaryColumn::create();
        for (size_t i = 0; i < n; ++i) {
            c2->append(Slice(payload));
            c3->append(Slice(payload));
        }
        chunk->append_column(std::move(c2), slots[2]->id());
        chunk->append_column(std::move(c3), slots[3]->id());

        auto elem = NullableColumn::create(Int32Column::create(), NullColumn::create());
        auto offsets = UInt32Column::create();
        offsets->append(0);
        for (size_t i = 0; i < n; ++i) {
            elem->append_datum(Datum(static_cast<int32_t>(i)));
            offsets->append(static_cast<uint32_t>(i + 1));
        }
        chunk->append_column(ArrayColumn::create(std::move(elem), std::move(offsets)), slots[4]->id());

        auto c5 = Int8Column::create();
        auto c6 = Int16Column::create();
        auto c7 = DoubleColumn::create();
        for (size_t i = 0; i < n; ++i) {
            c5->append(static_cast<int8_t>(i & 0x7f));
            c6->append(static_cast<int16_t>(i));
            c7->append(static_cast<double>(i));
        }
        chunk->append_column(std::move(c5), slots[5]->id());
        chunk->append_column(std::move(c6), slots[6]->id());
        chunk->append_column(std::move(c7), slots[7]->id());
        return chunk;
    };

    auto keys_of = [&](const ChunkPtr& ch) {
        return Columns{
                ch->get_column_by_slot_id(slots[3]->id()),
                ch->get_column_by_slot_id(slots[5]->id()),
                ch->get_column_by_slot_id(slots[6]->id()),
                ch->get_column_by_slot_id(slots[0]->id()),
        };
    };

    // First chunk seeds dst columns (non-null c0, nullable c1, view c2, binary c3, array c4, fixed c5..c7).
    auto ch1 = make_chunk(32, false, true, 16);
    EXPECT_GT(ht.estimate_append_memory_bytes(ch1), 0);
    ht.append_chunk(ch1, keys_of(ch1));

    // Second chunk: nullable c1 + non-null src for c1 (tests dst->is_nullable && !src->is_nullable),
    // and large strings forcing BinaryColumn offset + bytes capacity growth.
    auto ch2 = make_chunk(64, false, false, 128);
    EXPECT_GT(ht.estimate_append_memory_bytes(ch2), 0);

    // Third chunk: nullable c0 upgrading non-nullable dst c0 (tests !dst->is_nullable && src->is_nullable)
    // and nullable c1 + nullable src (tests dst->is_nullable && src->is_nullable).
    auto ch3 = make_chunk(16, true, true, 8);
    EXPECT_GT(ht.estimate_append_memory_bytes(ch3), 0);

    // Fourth small chunk: fits within already-grown capacities of fixed columns while VARCHAR expression key still counts.
    auto ch_big = make_chunk(256, false, true, 32);
    ht.append_chunk(ch_big, keys_of(ch_big));
    auto ch_small = make_chunk(4, false, true, 4);
    EXPECT_GT(ht.estimate_append_memory_bytes(ch_small), 0);
}

TEST_F(JoinHashMapTest, TestEstimateBuildMemoryBytesAllKeyAndJoinTypes) {
    TQueryOptions opts;
    opts.__set_batch_size(4096);
    opts.__set_enable_hash_join_linear_chained_opt(true);
    RuntimeState state(TUniqueId(), opts, TQueryGlobals(), nullptr);

    // 1. Empty hash table returns 0.
    {
        TDescriptorTableBuilder db;
        add_tuple_descriptor(&db, LogicalType::TYPE_INT, false, 1);
        add_tuple_descriptor(&db, LogicalType::TYPE_INT, false, 1);
        auto pdesc = create_probe_desc(&db);
        auto bdesc = create_build_desc(&db);
        HashTableParam param;
        param.join_type = TJoinOp::INNER_JOIN;
        param.build_record_desc = bdesc.get();
        param.probe_record_desc = pdesc.get();
        param.join_keys.push_back(JoinKeyDesc{&_int_type, false, nullptr});
        JoinHashTable ht;
        ht.create(param);
        EXPECT_EQ(0, ht.estimate_build_memory_bytes());
    }

    // 2. Single-key BOOLEAN (2 buckets), TINYINT (256 buckets), SMALLINT (65536 buckets), and VARCHAR (Slice).
    auto test_single_key = [&](LogicalType lt, const TypeDescriptor& td) {
        TDescriptorTableBuilder db;
        add_tuple_descriptor(&db, lt, false, 1);
        add_tuple_descriptor(&db, lt, false, 1);
        auto pdesc = create_probe_desc(&db);
        auto bdesc = create_build_desc(&db);
        SlotDescriptor* bslot = *bdesc->slots().begin();
        auto* col_ref = _object_pool->add(new ColumnRef(bslot));
        HashTableParam param;
        param.join_type = TJoinOp::INNER_JOIN;
        param.build_record_desc = bdesc.get();
        param.probe_record_desc = pdesc.get();
        param.join_keys.push_back(JoinKeyDesc{&td, false, col_ref});
        JoinHashTable ht;
        ht.create(param);
        auto chunk = std::make_shared<Chunk>();
        MutableColumnPtr col = ColumnHelper::create_column(td, false);
        for (int i = 0; i < 16; ++i) {
            if (lt == TYPE_BOOLEAN) {
                down_cast<BooleanColumn*>(col.get())->append(static_cast<uint8_t>(i & 1));
            } else if (lt == TYPE_TINYINT) {
                down_cast<Int8Column*>(col.get())->append(static_cast<int8_t>(i));
            } else if (lt == TYPE_SMALLINT) {
                down_cast<Int16Column*>(col.get())->append(static_cast<int16_t>(i));
            } else {
                down_cast<BinaryColumn*>(col.get())->append(Slice("key_" + std::to_string(i)));
            }
        }
        chunk->append_column(std::move(col), bslot->id());
        Columns bkeys{chunk->get_column_by_slot_id(bslot->id())};
        ht.append_chunk(chunk, bkeys);
        EXPECT_GT(ht.estimate_build_memory_bytes(), 0);
        ASSERT_OK(ht.build(&state));
        EXPECT_GT(ht.mem_usage(), 0);
    };
    TypeDescriptor bool_td = TYPE_BOOLEAN_DESC;
    TypeDescriptor tiny_td = TYPE_TINYINT_DESC;
    TypeDescriptor small_td = TYPE_SMALLINT_DESC;
    test_single_key(TYPE_BOOLEAN, bool_td);
    test_single_key(TYPE_TINYINT, tiny_td);
    test_single_key(TYPE_SMALLINT, small_td);
    test_single_key(TYPE_VARCHAR, _varchar_type);

    // 3. Multi-key fixed-size (<=4B, <=8B, <=16B with null-safe-equal) and serialized (VARCHAR + INT, col_ref & expr).
    auto test_multi_key = [&](LogicalType lt1, const TypeDescriptor& td1, LogicalType lt2, const TypeDescriptor& td2,
                              bool null_safe, bool use_col_ref) {
        TDescriptorTableBuilder db;
        add_tuple_descriptor(&db, LogicalType::TYPE_INT, false, 1);
        TTupleDescriptorBuilder bt;
        bt.add_slot(TSlotDescriptorBuilder().type(td1).column_name("k1").column_pos(0).nullable(false).build());
        bt.add_slot(TSlotDescriptorBuilder().type(td2).column_name("k2").column_pos(1).nullable(false).build());
        bt.build(&db);
        auto pdesc = create_probe_desc(&db);
        auto bdesc = create_build_desc(&db);
        std::vector<SlotDescriptor*> bslots(bdesc->slots().begin(), bdesc->slots().end());
        ColumnRef* ref0 = use_col_ref ? _object_pool->add(new ColumnRef(bslots[0])) : nullptr;
        ColumnRef* ref1 = use_col_ref ? _object_pool->add(new ColumnRef(bslots[1])) : nullptr;

        HashTableParam param;
        param.join_type = TJoinOp::INNER_JOIN;
        param.build_record_desc = bdesc.get();
        param.probe_record_desc = pdesc.get();
        param.join_keys.push_back(JoinKeyDesc{&td1, null_safe, ref0});
        param.join_keys.push_back(JoinKeyDesc{&td2, false, ref1});
        JoinHashTable ht;
        ht.create(param);

        auto chunk = std::make_shared<Chunk>();
        auto make_col = [](LogicalType lt, const TypeDescriptor& td) {
            MutableColumnPtr c = ColumnHelper::create_column(td, false);
            for (int i = 0; i < 32; ++i) {
                if (lt == TYPE_BOOLEAN) {
                    down_cast<BooleanColumn*>(c.get())->append(static_cast<uint8_t>(i & 1));
                } else if (lt == TYPE_TINYINT) {
                    down_cast<Int8Column*>(c.get())->append(static_cast<int8_t>(i));
                } else if (lt == TYPE_INT) {
                    down_cast<Int32Column*>(c.get())->append(i);
                } else if (lt == TYPE_BIGINT) {
                    down_cast<Int64Column*>(c.get())->append(i);
                } else {
                    down_cast<BinaryColumn*>(c.get())->append(Slice("val_" + std::to_string(i)));
                }
            }
            return c;
        };
        chunk->append_column(make_col(lt1, td1), bslots[0]->id());
        chunk->append_column(make_col(lt2, td2), bslots[1]->id());
        Columns bkeys{chunk->get_column_by_slot_id(bslots[0]->id()), chunk->get_column_by_slot_id(bslots[1]->id())};
        ht.append_chunk(chunk, bkeys);
        EXPECT_GT(ht.estimate_build_memory_bytes(), 0);
        ASSERT_OK(ht.build(&state));
        EXPECT_GT(ht.mem_usage(), 0);
    };
    TypeDescriptor bigint_td = TYPE_BIGINT_DESC;
    test_multi_key(TYPE_BOOLEAN, bool_td, TYPE_TINYINT, tiny_td, false, true);      // <= 4B
    test_multi_key(TYPE_INT, _int_type, TYPE_INT, _int_type, false, true);          // <= 8B
    test_multi_key(TYPE_BIGINT, bigint_td, TYPE_INT, _int_type, true, true);        // <= 16B (with null-safe)
    test_multi_key(TYPE_VARCHAR, _varchar_type, TYPE_INT, _int_type, false, true);  // serialized via col_ref
    test_multi_key(TYPE_VARCHAR, _varchar_type, TYPE_INT, _int_type, false, false); // serialized via key_columns

    // 4. ASOF_INNER_JOIN covers is_asof_join in estimate_build_memory_bytes() and asof_index_memory_usage() in mem_usage().
    {
        TDescriptorTableBuilder db;
        TTupleDescriptorBuilder pt;
        pt.add_slot(TSlotDescriptorBuilder().type(TYPE_INT).column_name("pk").column_pos(0).nullable(false).build());
        pt.add_slot(TSlotDescriptorBuilder().type(TYPE_BIGINT).column_name("pt").column_pos(1).nullable(false).build());
        pt.build(&db);
        TTupleDescriptorBuilder bt;
        bt.add_slot(TSlotDescriptorBuilder().type(TYPE_INT).column_name("bk").column_pos(0).nullable(false).build());
        bt.add_slot(TSlotDescriptorBuilder().type(TYPE_BIGINT).column_name("bt").column_pos(1).nullable(false).build());
        bt.build(&db);
        auto pdesc = create_probe_desc(&db);
        auto bdesc = create_build_desc(&db);
        std::vector<SlotDescriptor*> pslots(pdesc->slots().begin(), pdesc->slots().end());
        std::vector<SlotDescriptor*> bslots(bdesc->slots().begin(), bdesc->slots().end());
        auto* col_ref = _object_pool->add(new ColumnRef(bslots[0]));

        HashTableParam param;
        param.join_type = TJoinOp::ASOF_INNER_JOIN;
        param.build_record_desc = bdesc.get();
        param.probe_record_desc = pdesc.get();
        param.join_keys.push_back(JoinKeyDesc{&_int_type, false, col_ref});
        param.asof_join_condition_desc.probe_slot_id = pslots[1]->id();
        param.asof_join_condition_desc.build_slot_id = bslots[1]->id();
        param.asof_join_condition_desc.probe_logical_type = TYPE_BIGINT;
        param.asof_join_condition_desc.build_logical_type = TYPE_BIGINT;
        param.asof_join_condition_desc.condition_op = TExprOpcode::GE;

        JoinHashTable ht;
        ht.create(param);
        auto chunk = std::make_shared<Chunk>();
        auto kcol = Int32Column::create();
        auto tcol = Int64Column::create();
        for (int i = 0; i < 64; ++i) {
            kcol->append(i % 8);
            tcol->append(static_cast<int64_t>(i * 10));
        }
        chunk->append_column(std::move(kcol), bslots[0]->id());
        chunk->append_column(std::move(tcol), bslots[1]->id());
        Columns bkeys{chunk->get_column_by_slot_id(bslots[0]->id())};
        ht.append_chunk(chunk, bkeys);
        EXPECT_GT(ht.estimate_build_memory_bytes(), 0);
        ASSERT_OK(ht.build(&state));
        EXPECT_GT(ht.table_items()->asof_index_memory_usage(), 0);
        EXPECT_GT(ht.mem_usage(), ht.table_items()->asof_index_memory_usage());
    }
}

TEST_F(JoinHashMapTest, TestEstimateBuildMemoryBytesRangeDirectMapping) {
    TQueryOptions opts;
    opts.__set_batch_size(4096);
    opts.__set_enable_hash_join_range_direct_mapping_opt(true);
    opts.__set_enable_hash_join_linear_chained_opt(true);
    RuntimeState state(TUniqueId(), opts, TQueryGlobals(), nullptr);

    // 1. Wide-range BIGINT LEFT_SEMI_JOIN without other conjuncts: RANGE_DIRECT_MAPPING_SET allocates key_bitset.
    {
        TDescriptorTableBuilder db;
        add_tuple_descriptor(&db, LogicalType::TYPE_BIGINT, false, 1);
        add_tuple_descriptor(&db, LogicalType::TYPE_BIGINT, false, 1);
        auto pdesc = create_probe_desc(&db);
        auto bdesc = create_build_desc(&db);
        SlotDescriptor* bslot = *bdesc->slots().begin();
        auto* col_ref = _object_pool->add(new ColumnRef(bslot));
        TypeDescriptor bigint_td = TYPE_BIGINT_DESC;

        HashTableParam param;
        param.with_other_conjunct = false;
        param.join_type = TJoinOp::LEFT_SEMI_JOIN;
        param.build_record_desc = bdesc.get();
        param.probe_record_desc = pdesc.get();
        param.join_keys.push_back(JoinKeyDesc{&bigint_td, false, col_ref});

        JoinHashTable ht;
        ht.create(param);

        // 100k rows -> bucket_size = 131072, bucket_size * 64 = 8 MiB.
        // Keys spanning [0, 64'000'000] -> key_bitset = ~8,000,001 bytes (vs ~924 KiB default index).
        constexpr size_t kRows = 100000;
        constexpr int64_t kMaxKey = 64000000;
        auto chunk = std::make_shared<Chunk>();
        auto col = Int64Column::create();
        col->reserve(kRows);
        for (size_t i = 0; i + 1 < kRows; ++i) {
            col->append(static_cast<int64_t>(i));
        }
        col->append(kMaxKey);
        chunk->append_column(std::move(col), bslot->id());
        Columns bkeys{chunk->get_column_by_slot_id(bslot->id())};
        ht.append_chunk(chunk, bkeys);

        const int64_t pre_mem = ht.mem_usage();
        const int64_t est = ht.estimate_build_memory_bytes();
        EXPECT_GE(est, (kMaxKey + 1 + 7) / 8);

        ASSERT_OK(ht.build(&state));
        EXPECT_NE(ht.get_hash_map_type().find("RANGE_DIRECT_MAPPING_SET"), std::string::npos)
                << "got: " << ht.get_hash_map_type();
        const int64_t actual_delta = ht.mem_usage() - pre_mem;
        EXPECT_LE(actual_delta, est + 4096);
        EXPECT_EQ(0, ht.estimate_build_memory_bytes());
    }

    // 2. INT INNER_JOIN with interval > bucket_size and <= L2_CACHE_SIZE: RANGE_DIRECT_MAPPING allocates wider `first`.
    {
        TDescriptorTableBuilder db;
        add_tuple_descriptor(&db, LogicalType::TYPE_INT, false, 1);
        add_tuple_descriptor(&db, LogicalType::TYPE_INT, false, 1);
        auto pdesc = create_probe_desc(&db);
        auto bdesc = create_build_desc(&db);
        SlotDescriptor* bslot = *bdesc->slots().begin();
        auto* col_ref = _object_pool->add(new ColumnRef(bslot));

        HashTableParam param;
        param.with_other_conjunct = false;
        param.join_type = TJoinOp::INNER_JOIN;
        param.build_record_desc = bdesc.get();
        param.probe_record_desc = pdesc.get();
        param.join_keys.push_back(JoinKeyDesc{&_int_type, false, col_ref});

        JoinHashTable ht;
        ht.create(param);

        constexpr size_t kRows = 500;
        constexpr int32_t kMaxKey = 20000;
        auto chunk = std::make_shared<Chunk>();
        auto col = Int32Column::create();
        col->reserve(kRows);
        for (size_t i = 0; i + 1 < kRows; ++i) {
            col->append(static_cast<int32_t>(i));
        }
        col->append(kMaxKey);
        chunk->append_column(std::move(col), bslot->id());
        Columns bkeys{chunk->get_column_by_slot_id(bslot->id())};
        ht.append_chunk(chunk, bkeys);

        const int64_t est = ht.estimate_build_memory_bytes();
        EXPECT_GE(est, static_cast<int64_t>((kMaxKey + 1 + kRows + 1) * sizeof(uint32_t)));
        ASSERT_OK(ht.build(&state));
        EXPECT_EQ(0, ht.estimate_build_memory_bytes());
    }

    // 3. Direct unit check of estimate_hash_map_build_bytes for DENSE_RANGE_DIRECT_MAPPING, overflow, and 0 rows.
    {
        TypeDescriptor bigint_td = TYPE_BIGINT_DESC;
        std::vector<JoinKeyDesc> keys{JoinKeyDesc{&bigint_td, false, nullptr}};
        EXPECT_EQ(0, JoinHashTable::estimate_hash_map_build_bytes(keys, TJoinOp::INNER_JOIN, false, 0));

        // 1M rows -> bucket_size = 2M. Interval 4M qualifies for DENSE_RANGE_DIRECT_MAPPING.
        const int64_t dense_est = JoinHashTable::estimate_hash_map_build_bytes(
                keys, TJoinOp::INNER_JOIN, false, 1000000, 0, std::make_pair<int64_t, int64_t>(0, 4000000));
        const int64_t base_est =
                JoinHashTable::estimate_hash_map_build_bytes(keys, TJoinOp::INNER_JOIN, false, 1000000);
        EXPECT_GE(dense_est, base_est);

        // Extreme min/max overflow guard and >= UINT32_MAX interval fall back to default index size.
        EXPECT_EQ(base_est,
                  JoinHashTable::estimate_hash_map_build_bytes(
                          keys, TJoinOp::LEFT_SEMI_JOIN, false, 1000000, 0,
                          std::make_pair(std::numeric_limits<int64_t>::min(), std::numeric_limits<int64_t>::max())));
        EXPECT_EQ(base_est,
                  JoinHashTable::estimate_hash_map_build_bytes(keys, TJoinOp::LEFT_SEMI_JOIN, false, 1000000, 0,
                                                               std::make_pair<int64_t, int64_t>(0, 5000000000LL)));
        EXPECT_FALSE(JoinHashTable::int_column_min_max(nullptr, TYPE_VARCHAR, 0, 1).has_value());
    }
}

} // namespace starrocks
