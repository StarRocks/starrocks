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

#include "exec/join/join_hash_table.h"

#include <algorithm>
#include <memory>

#include "base/failpoint/fail_point.h"
#include "base/simd/simd.h"
#include "base/utility/defer_op.h"
#include "column/array_column.h"
#include "column/chunk.h"
#include "column/nullable_column.h"
#include "column/vectorized_fwd.h"
#include "common/runtime_profile.h"
#include "common/stack_util.h"
#include "common/statusor.h"
#include "common/system/cpu_info.h"
#include "exec/join/join_hash_map_method.h"
#include "exec/join/join_hash_table_descriptor.h"
#include "exec/join/join_key_constructor.h"
#include "exprs/column_ref.h"
#include "runtime/descriptors.h"
#include "types/logical_type_infra.h"

namespace starrocks {

DEFINE_FAIL_POINT(hash_join_append_bad_alloc);
DEFINE_FAIL_POINT(hash_join_build_bad_alloc);

// ------------------------------------------------------------------------------------
// JoinHashMapSelector
// ------------------------------------------------------------------------------------

class JoinHashMapSelector {
public:
    static std::tuple<JoinKeyConstructorUnaryType, JoinHashMapMethodUnaryType> construct_key_and_determine_hash_map(
            RuntimeState* state, JoinHashTableItems* table_items);

private:
    static size_t _get_size_of_fixed_and_contiguous_type(LogicalType data_type);
    static JoinKeyConstructorUnaryType _determine_key_constructor(RuntimeState* state, JoinHashTableItems* table_items);
    static JoinHashMapMethodUnaryType _determine_hash_map_method(RuntimeState* state, JoinHashTableItems* table_items,
                                                                 JoinKeyConstructorUnaryType key_constructor_type);
    static size_t _get_binary_column_max_size(RuntimeState* state, const ColumnPtr& column);
    // @return: <can_use, JoinHashMapMethodUnaryType>, where `JoinHashMapMethodUnaryType` is effective only when `can_use` is true.
    template <LogicalType LT>
    static std::pair<bool, JoinHashMapMethodUnaryType> _try_use_range_direct_mapping(RuntimeState* state,
                                                                                     JoinHashTableItems* table_items);
    // @return: <can_use, JoinHashMapMethodUnaryType>, where `JoinHashMapMethodUnaryType` is effective only when `can_use` is true.
    template <LogicalType LT>
    static std::pair<bool, JoinHashMapMethodUnaryType> _try_use_linear_chained(RuntimeState* state,
                                                                               JoinHashTableItems* table_items);

    // Helper method to get fallback hash map method type based on join type
    template <LogicalType LT>
    static std::pair<bool, JoinHashMapMethodUnaryType> _get_fallback_method(bool is_asof_join_type);
};

std::tuple<JoinKeyConstructorUnaryType, JoinHashMapMethodUnaryType>
JoinHashMapSelector::construct_key_and_determine_hash_map(RuntimeState* state, JoinHashTableItems* table_items) {
    const auto key_constructor_type = _determine_key_constructor(state, table_items);
    dispatch_join_key_constructor_unary(key_constructor_type, [&]<JoinKeyConstructorUnaryType CT> {
        using KeyConstructor = typename JoinKeyConstructorUnaryTypeTraits<CT>::BuildType;
        KeyConstructor().prepare(state, table_items);
        KeyConstructor().build_key(state, table_items);
    });

    const auto method_type = _determine_hash_map_method(state, table_items, key_constructor_type);
    return {key_constructor_type, method_type};
}

size_t JoinHashMapSelector::_get_size_of_fixed_and_contiguous_type(const LogicalType data_type) {
    switch (data_type) {
    case LogicalType::TYPE_BOOLEAN:
        return sizeof(RunTimeTypeTraits<LogicalType::TYPE_BOOLEAN>::CppType);
    case LogicalType::TYPE_TINYINT:
        return sizeof(RunTimeTypeTraits<LogicalType::TYPE_TINYINT>::CppType);
    case LogicalType::TYPE_SMALLINT:
        return sizeof(RunTimeTypeTraits<LogicalType::TYPE_SMALLINT>::CppType);
    case LogicalType::TYPE_INT:
        return sizeof(RunTimeTypeTraits<LogicalType::TYPE_INT>::CppType);
    case LogicalType::TYPE_BIGINT:
        return sizeof(RunTimeTypeTraits<LogicalType::TYPE_BIGINT>::CppType);
    case LogicalType::TYPE_FLOAT:
        // float will be convert to double, so current can't reach here
        return sizeof(RunTimeTypeTraits<LogicalType::TYPE_FLOAT>::CppType);
    case LogicalType::TYPE_DOUBLE:
        return sizeof(RunTimeTypeTraits<LogicalType::TYPE_DOUBLE>::CppType);
    case LogicalType::TYPE_DATE:
        // date will be convert to datetime, so current can't reach here
        return sizeof(RunTimeTypeTraits<LogicalType::TYPE_DATE>::CppType);
    case LogicalType::TYPE_DATETIME:
        return sizeof(RunTimeTypeTraits<LogicalType::TYPE_DATETIME>::CppType);
    default:
        return 0;
    }
}

// If all builder strings have a length ≤ 16, they can be represented using fixed-length INT/BIGINT/LARGEINT types
// instead of strings. This representation is guaranteed to use less memory than the original string form,
// which requires both a `Slice` (16 bytes) and the string data itself.
//
// Representation format using fixed-length INT/BIGINT/LARGEINT:
// - Record the maximum string length among all builders as `max_str_length`.
//   For each string, the first `length` bytes store the actual string content,
//   and the remaining bytes from `length + 1` to `max_str_length` are filled with `'\0'`.
//   Therefore, if any string ends with a `'\0'`, this optimization cannot be applied.
// - During the probe phase, a string may exceed `max_str_length` or end with `'\0'`.
//   In such cases, represent it as `0xFF`, since `0xFF` is an invalid UTF-8 byte and our VARCHAR type must use UTF-8
//   encoding. The maximum VARCHAR value (`0xFF`) also leverages this property.
size_t JoinHashMapSelector::_get_binary_column_max_size(RuntimeState* state, const ColumnPtr& column) {
    if (!state->enable_hash_join_serialize_fixed_size_string()) {
        return 0;
    }

    if (column->is_view()) {
        return 0;
    }

    const BinaryColumn* binary_column = nullptr;
    if (column->is_nullable()) {
        auto* null_column = ColumnHelper::as_raw_column<NullableColumn>(column);
        const auto data_column = null_column->data_column();
        binary_column = down_cast<const BinaryColumn*>(data_column.get());
    } else {
        binary_column = down_cast<const BinaryColumn*>(column.get());
    }

    const auto& offsets = binary_column->get_offset();
    auto bytes = binary_column->get_immutable_bytes();

    bool has_tail_zero = false;
    offsets.visit_storage([&](const auto& offsets_buf) {
        const auto* __restrict offset_data = offsets_buf.data();
        for (size_t i = offsets_buf.size() - 1; i > 0 && offset_data[i] > 0; i--) {
            has_tail_zero |= bytes[offset_data[i] - 1] == 0;
        }
    });
    if (has_tail_zero) {
        return 0;
    }

    int64_t max_size = 1;
    for (size_t i = 0; i + 1 < offsets.size(); i++) {
        max_size = std::max<int64_t>(max_size, offsets[i + 1] - offsets[i]);
    }

    if (max_size <= 16) {
        return max_size;
    }
    return 0;
}

JoinKeyConstructorUnaryType JoinHashMapSelector::_determine_key_constructor(RuntimeState* state,
                                                                            JoinHashTableItems* table_items) {
    const size_t num_keys = table_items->join_keys.size();
    DCHECK_GT(num_keys, 0);

    for (size_t i = 0; i < num_keys; i++) {
        if (!table_items->key_columns[i]->has_null()) {
            table_items->join_keys[i].is_null_safe_equal = false;
        }
    }

    if (num_keys == 1 && !table_items->join_keys[0].is_null_safe_equal) {
        return dispatch_join_logical_type(
                table_items->join_keys[0].type->type, JoinKeyConstructorUnaryType::SERIALIZED_VARCHAR,
                [&]<LogicalType LT>() {
                    static constexpr auto MAPPING_LT = LT == TYPE_CHAR ? TYPE_VARCHAR : LT;
                    if constexpr (MAPPING_LT == TYPE_VARCHAR) {
                        const size_t max_size = _get_binary_column_max_size(state, table_items->key_columns[0]);
                        if (max_size > 0) {
                            table_items->serialized_fixed_size_key_bytes.emplace_back(max_size);
                            if (max_size <= 4) {
                                return JoinKeyConstructorUnaryType::SERIALIZED_FIXED_SIZE_INT;
                            }
                            if (max_size <= 8) {
                                return JoinKeyConstructorUnaryType::SERIALIZED_FIXED_SIZE_BIGINT;
                            }
                            if (max_size <= 16) {
                                return JoinKeyConstructorUnaryType::SERIALIZED_FIXED_SIZE_LARGEINT;
                            }
                        }
                    }
                    return JoinKeyConstructorTypeTraits<JoinKeyConstructorType::ONE_KEY, MAPPING_LT>::unary_type;
                });
    }

    size_t total_size_in_byte = 0;
    for (size_t i = 0; i < table_items->join_keys.size(); i++) {
        const auto& join_key = table_items->join_keys[i];
        const LogicalType join_type = table_items->join_keys[i].type->type;

        size_t cur_key_bytes = _get_size_of_fixed_and_contiguous_type(join_type);
        if (cur_key_bytes <= 0 && (join_type == TYPE_CHAR || join_type == TYPE_VARCHAR)) {
            cur_key_bytes = _get_binary_column_max_size(state, table_items->key_columns[i]);
        }

        if (cur_key_bytes > 0) {
            cur_key_bytes += join_key.is_null_safe_equal;
            table_items->serialized_fixed_size_key_bytes.emplace_back(cur_key_bytes);
            total_size_in_byte += cur_key_bytes;
        } else {
            return JoinKeyConstructorUnaryType::SERIALIZED_VARCHAR;
        }
    }

    if (total_size_in_byte <= 4) {
        return JoinKeyConstructorUnaryType::SERIALIZED_FIXED_SIZE_INT;
    }
    if (total_size_in_byte <= 8) {
        return JoinKeyConstructorUnaryType::SERIALIZED_FIXED_SIZE_BIGINT;
    }
    if (total_size_in_byte <= 16) {
        return JoinKeyConstructorUnaryType::SERIALIZED_FIXED_SIZE_LARGEINT;
    }

    return JoinKeyConstructorUnaryType::SERIALIZED_VARCHAR;
}

JoinHashMapMethodUnaryType JoinHashMapSelector::_determine_hash_map_method(
        RuntimeState* state, JoinHashTableItems* table_items, JoinKeyConstructorUnaryType key_constructor_type) {
    return dispatch_join_key_constructor_unary(key_constructor_type, [&]<JoinKeyConstructorUnaryType CUT>() {
        static constexpr auto LT = JoinKeyConstructorUnaryTypeTraits<CUT>::logical_type;
        static constexpr auto CT = JoinKeyConstructorUnaryTypeTraits<CUT>::key_constructor_type;

        if constexpr (LT == TYPE_BOOLEAN || LT == TYPE_TINYINT || LT == TYPE_SMALLINT) {
            return JoinHashMapMethodTypeTraits<JoinHashMapMethodType::DIRECT_MAPPING, LT>::unary_type;
        } else {
            if constexpr (CT == JoinKeyConstructorType::ONE_KEY && (LT == TYPE_INT || LT == TYPE_BIGINT)) {
                const auto [can_use, hash_map_type] = _try_use_range_direct_mapping<LT>(state, table_items);
                if (can_use) {
                    return hash_map_type;
                }
            }

            if (const auto [can_use, hash_map_type] = _try_use_linear_chained<LT>(state, table_items); can_use) {
                return hash_map_type;
            }

            return _get_fallback_method<LT>(is_asof_join(table_items->join_type)).second;
        }
    });
}

template <LogicalType LT>
std::pair<bool, JoinHashMapMethodUnaryType> JoinHashMapSelector::_get_fallback_method(bool is_asof_join_type) {
    return {false, is_asof_join_type
                           ? JoinHashMapMethodTypeTraits<JoinHashMapMethodType::LINEAR_CHAINED_ASOF, LT>::unary_type
                           : JoinHashMapMethodTypeTraits<JoinHashMapMethodType::BUCKET_CHAINED, LT>::unary_type};
}

template <LogicalType LT>
std::pair<bool, JoinHashMapMethodUnaryType> JoinHashMapSelector::_try_use_range_direct_mapping(
        RuntimeState* state, JoinHashTableItems* table_items) {
    bool is_asof_join_type = is_asof_join(table_items->join_type);

    if (!state->enable_hash_join_range_direct_mapping_opt() || table_items->row_count == 0) {
        return _get_fallback_method<LT>(is_asof_join_type);
    }

    using KeyConstructor = typename JoinKeyConstructorTypeTraits<JoinKeyConstructorType::ONE_KEY, LT>::BuildType;
    const auto* keys = KeyConstructor().get_key_data(*table_items).data();
    const size_t num_rows = table_items->row_count + 1;
    const int64_t min_value = *std::min_element(keys + 1, keys + num_rows);
    const int64_t max_value = *std::max_element(keys + 1, keys + num_rows);

    // `max_value - min_value + 1` will be overflow.
    if (min_value == std::numeric_limits<int64_t>::min() && max_value == std::numeric_limits<int64_t>::max()) {
        return _get_fallback_method<LT>(is_asof_join_type);
    }

    const uint64_t value_interval = static_cast<uint64_t>(max_value) - min_value + 1;
    if (value_interval >= std::numeric_limits<uint32_t>::max()) {
        return _get_fallback_method<LT>(is_asof_join_type);
    }

    table_items->min_value = min_value;
    table_items->max_value = max_value;

    const uint64_t row_count = table_items->row_count;
    const uint64_t bucket_size = JoinHashMapHelper::calc_bucket_size(table_items->row_count + 1);
    static const size_t HALF_L3_CACHE_SIZE = CpuInfo::get_l3_cache_size() / 2;
    static const size_t L2_CACHE_SIZE = CpuInfo::get_l2_cache_size();

    if ((table_items->join_type == TJoinOp::LEFT_ANTI_JOIN || table_items->join_type == TJoinOp::LEFT_SEMI_JOIN) &&
        !table_items->with_other_conjunct) {
        const uint64_t bitset_bytes = (value_interval + 7) / 8;
        // one bit vs. 8 bytes(`first` and `next`)
        if (bitset_bytes <= bucket_size * 8 || bitset_bytes <= HALF_L3_CACHE_SIZE) {
            return {true, JoinHashMapMethodTypeTraits<JoinHashMapMethodType::RANGE_DIRECT_MAPPING_SET, LT>::unary_type};
        }
    } else {
        if (value_interval <= bucket_size || value_interval <= L2_CACHE_SIZE) {
            return {true, JoinHashMapMethodTypeTraits<JoinHashMapMethodType::RANGE_DIRECT_MAPPING, LT>::unary_type};
        }

        // BUCKET_CHAINE:
        // - The size of `table_items.first` is `bucket_size`.
        // - Assuming we can use 10% more memory than `BUCKET_CHAINED`, so the total is `(bucket_size + bucket_size / 10) * 4`.
        // DENSE_RANGE_DIRECT_MAPPING`:
        // - Each value index uses 2 bits, so totally uses `value_interval / 4` bytes.
        // - The size of `table_items.first` only needs `row_count`.
        if (value_interval / 4 + row_count * 4 <= (bucket_size + bucket_size / 10) * 4) {
            return {true,
                    JoinHashMapMethodTypeTraits<JoinHashMapMethodType::DENSE_RANGE_DIRECT_MAPPING, LT>::unary_type};
        }
    }

    return _get_fallback_method<LT>(is_asof_join_type);
}

template <LogicalType LT>
std::pair<bool, JoinHashMapMethodUnaryType> JoinHashMapSelector::_try_use_linear_chained(
        RuntimeState* state, JoinHashTableItems* table_items) {
    bool is_asof_join_type = is_asof_join(table_items->join_type);
    if (!state->enable_hash_join_linear_chained_opt()) {
        return _get_fallback_method<LT>(is_asof_join_type);
    }

    const uint64_t bucket_size = JoinHashMapHelper::calc_bucket_size(table_items->row_count + 1);
    if (bucket_size > LinearChainedJoinHashMap<LT>::max_supported_bucket_size()) {
        return _get_fallback_method<LT>(is_asof_join_type);
    }

    const bool is_left_anti_join_without_other_conjunct =
            (table_items->join_type == TJoinOp::LEFT_ANTI_JOIN || table_items->join_type == TJoinOp::LEFT_SEMI_JOIN) &&
            !table_items->with_other_conjunct;
    if (is_left_anti_join_without_other_conjunct) {
        return {true, JoinHashMapMethodTypeTraits<JoinHashMapMethodType::LINEAR_CHAINED_SET, LT>::unary_type};
    } else {
        return {true, JoinHashMapMethodTypeTraits<JoinHashMapMethodType::LINEAR_CHAINED, LT>::unary_type};
    }
}

// ------------------------------------------------------------------------------------
// JoinHashTable::build
// ------------------------------------------------------------------------------------

Status JoinHashTable::build(RuntimeState* state, bool allow_build_empty_table) {
    CancelableDefer defer = CancelableDefer([&]() {
        _table_items->key_columns.clear();
        _table_items->build_chunk->columns().clear();
        _hash_map = {};
    });

    RETURN_IF_ERROR(_table_items->build_chunk->capacity_limit_reached());

    // If the join key is column ref of build chunk, fetch from build chunk directly
    size_t join_key_count = _table_items->join_keys.size();
    for (size_t i = 0; i < join_key_count; i++) {
        if (_table_items->join_keys[i].col_ref != nullptr) {
            SlotId slot_id = _table_items->join_keys[i].col_ref->slot_id();
            _table_items->key_columns[i] = _table_items->build_chunk->get_column_by_slot_id(slot_id);
        }
    }

    RETURN_IF_ERROR(_check_key_columns_capacity());

    if (_table_items->row_count == 0 && allow_build_empty_table) {
        _is_empty_map = true;
        _hash_map = std::make_unique<JoinHashMapForEmpty>(_table_items.get(), _probe_state.get());
    } else {
        _is_empty_map = false;
        std::tie(_key_constructor_type, _hash_map_method_type) =
                JoinHashMapSelector::construct_key_and_determine_hash_map(state, _table_items.get());
        // Look up the concrete factory registered by the join_hash_map_*_inst.cpp files and
        // invoke it. build.cpp thus never names a concrete JoinHashMap<LT, CT, MT> and avoids the
        // per-combo instantiation cost that a compile-time dispatch pays here.
        JoinHashMapFactoryFn factory = find_join_hash_map_factory(_key_constructor_type, _hash_map_method_type);
        if (factory == nullptr) {
            return Status::InternalError("no join hash map factory registered for the selected key/method type");
        }
        _hash_map = factory(_table_items.get(), _probe_state.get());
    }
    // Dispatch is now a single virtual call rather than an ~80-way std::visit.
    _hash_map->build_prepare(state);
    _hash_map->probe_prepare(state);
    _hash_map->build(state);
    if (_table_items->join_type == TJoinOp::NULL_AWARE_LEFT_ANTI_JOIN && _table_items->with_other_conjunct &&
        !_is_empty_map && join_key_count > 1) {
        _table_items->null_aware_key_index = std::make_shared<NullAwareKeyIndex>(*_table_items);
    }
    FAIL_POINT_TRIGGER_EXECUTE(hash_join_build_bad_alloc, { throw std::bad_alloc(); });
    defer.cancel();

    return Status::OK();
}

// ------------------------------------------------------------------------------------
// JoinHashTable
// ------------------------------------------------------------------------------------

void JoinHashTable::set_probe_profile(RuntimeProfile::Counter* search_ht_timer,
                                      RuntimeProfile::Counter* output_probe_column_timer,
                                      RuntimeProfile::Counter* output_build_column_timer,
                                      RuntimeProfile::Counter* probe_count) {
    if (_probe_state == nullptr) return;
    _probe_state->search_ht_timer = search_ht_timer;
    _probe_state->output_probe_column_timer = output_probe_column_timer;
    _probe_state->output_build_column_timer = output_build_column_timer;
    _probe_state->probe_counter = probe_count;
}

float JoinHashTable::get_keys_per_bucket() const {
    return _table_items->get_keys_per_bucket();
}

void JoinHashTable::close() {
    _table_items.reset();
    _probe_state.reset();
    _probe_state = nullptr;
    _table_items = nullptr;
}

// may be called more than once if spill
void JoinHashTable::create(const HashTableParam& param) {
    _table_items = std::make_shared<JoinHashTableItems>();
    if (_probe_state == nullptr) {
        _probe_state = std::make_unique<HashTableProbeState>();
        _probe_state->search_ht_timer = param.search_ht_timer;
        _probe_state->output_probe_column_timer = param.output_probe_column_timer;
        _probe_state->output_build_column_timer = param.output_build_column_timer;
        _probe_state->probe_counter = param.probe_counter;
    }

    _table_items->build_chunk = std::make_shared<Chunk>();
    _table_items->with_other_conjunct = param.with_other_conjunct;
    _table_items->only_null_aware_key_conjuncts = param.only_null_aware_key_conjuncts;
    _table_items->join_type = param.join_type;
    _table_items->enable_late_materialization = param.enable_late_materialization;
    _table_items->asof_join_condition_desc = param.asof_join_condition_desc;

    if (_table_items->join_type == TJoinOp::RIGHT_SEMI_JOIN || _table_items->join_type == TJoinOp::RIGHT_ANTI_JOIN ||
        _table_items->join_type == TJoinOp::RIGHT_OUTER_JOIN) {
        _table_items->left_to_nullable = true;
    } else if (_table_items->join_type == TJoinOp::LEFT_SEMI_JOIN ||
               _table_items->join_type == TJoinOp::LEFT_ANTI_JOIN ||
               _table_items->join_type == TJoinOp::NULL_AWARE_LEFT_ANTI_JOIN ||
               _table_items->join_type == TJoinOp::LEFT_OUTER_JOIN ||
               _table_items->join_type == TJoinOp::ASOF_LEFT_OUTER_JOIN) {
        _table_items->right_to_nullable = true;
    } else if (_table_items->join_type == TJoinOp::FULL_OUTER_JOIN) {
        _table_items->left_to_nullable = true;
        _table_items->right_to_nullable = true;
    }

    if (is_asof_join(_table_items->join_type)) {
        auto variant_index = get_asof_variant_index(_table_items->asof_join_condition_desc.build_logical_type,
                                                    _table_items->asof_join_condition_desc.condition_op);
        DCHECK_LT(variant_index, 12) << "Invalid variant index";
        _table_items->asof_index_vector = create_asof_index_vector(variant_index);
    }

    _table_items->join_keys = param.join_keys;

    _init_probe_column(param);
    _init_build_column(param);

    _init_join_keys();
}

void JoinHashTable::_init_probe_column(const HashTableParam& param) {
    const auto& probe_desc = *param.probe_record_desc;
    for (auto* slot : probe_desc.slots()) {
        {
            HashTableSlotDescriptor hash_table_slot;
            hash_table_slot.slot = slot;

            if (param.enable_late_materialization) {
                if (param.probe_output_slots.empty()) {
                    // Empty means need output all
                    hash_table_slot.need_output = true;
                    hash_table_slot.need_lazy_materialize = false;
                    _table_items->output_probe_column_count++;
                } else if (std::find(param.probe_output_slots.begin(), param.probe_output_slots.end(), slot->id()) !=
                           param.probe_output_slots.end()) {
                    if (param.predicate_slots.empty() ||
                        // Empty means no other predicate, so need output all
                        std::find(param.predicate_slots.begin(), param.predicate_slots.end(), slot->id()) !=
                                param.predicate_slots.end()) {
                        hash_table_slot.need_output = true;
                        hash_table_slot.need_lazy_materialize = false;
                        _table_items->output_probe_column_count++;
                    } else {
                        hash_table_slot.need_output = false;
                        hash_table_slot.need_lazy_materialize = true;
                        _table_items->lazy_output_probe_column_count++;
                    }
                } else {
                    if (param.predicate_slots.empty() ||
                        std::find(param.predicate_slots.begin(), param.predicate_slots.end(), slot->id()) !=
                                param.predicate_slots.end()) {
                        hash_table_slot.need_output = true;
                        hash_table_slot.need_lazy_materialize = false;
                        _table_items->output_probe_column_count++;
                    } else {
                        hash_table_slot.need_output = false;
                        hash_table_slot.need_lazy_materialize = false;
                    }
                }
            } else {
                if (param.probe_output_slots.empty() ||
                    std::find(param.probe_output_slots.begin(), param.probe_output_slots.end(), slot->id()) !=
                            param.probe_output_slots.end() ||
                    std::find(param.predicate_slots.begin(), param.predicate_slots.end(), slot->id()) !=
                            param.predicate_slots.end()) {
                    hash_table_slot.need_output = true;
                    _table_items->output_probe_column_count++;
                } else {
                    hash_table_slot.need_output = false;
                }
            }

            _table_items->probe_slots.emplace_back(hash_table_slot);
            _table_items->probe_column_count++;
        }
    }
}

void JoinHashTable::_init_build_column(const HashTableParam& param) {
    const auto& build_desc = *param.build_record_desc;
    std::unordered_set<SlotId> join_key_col_refs;
    for (const auto& join_key : param.join_keys) {
        if (join_key.col_ref != nullptr) {
            join_key_col_refs.insert(join_key.col_ref->slot_id());
        }
    }
    for (auto* slot : build_desc.slots()) {
        {
            HashTableSlotDescriptor hash_table_slot;
            hash_table_slot.slot = slot;

            if (param.enable_late_materialization) {
                if (param.build_output_slots.empty()) {
                    hash_table_slot.need_output = true;
                    hash_table_slot.need_lazy_materialize = false;
                    _table_items->output_build_column_count++;
                } else if (std::find(param.build_output_slots.begin(), param.build_output_slots.end(), slot->id()) !=
                           param.build_output_slots.end()) {
                    if (param.predicate_slots.empty() ||
                        std::find(param.predicate_slots.begin(), param.predicate_slots.end(), slot->id()) !=
                                param.predicate_slots.end()) {
                        hash_table_slot.need_output = true;
                        hash_table_slot.need_lazy_materialize = false;
                        _table_items->output_build_column_count++;
                    } else {
                        hash_table_slot.need_output = false;
                        hash_table_slot.need_lazy_materialize = true;
                        _table_items->lazy_output_build_column_count++;
                    }
                } else {
                    if (param.predicate_slots.empty() ||
                        std::find(param.predicate_slots.begin(), param.predicate_slots.end(), slot->id()) !=
                                param.predicate_slots.end()) {
                        hash_table_slot.need_output = true;
                        hash_table_slot.need_lazy_materialize = false;
                        _table_items->output_build_column_count++;
                    } else {
                        hash_table_slot.need_output = false;
                        hash_table_slot.need_lazy_materialize = false;
                    }
                }
            } else {
                if (param.build_output_slots.empty() ||
                    std::find(param.build_output_slots.begin(), param.build_output_slots.end(), slot->id()) !=
                            param.build_output_slots.end() ||
                    std::find(param.predicate_slots.begin(), param.predicate_slots.end(), slot->id()) !=
                            param.predicate_slots.end()) {
                    hash_table_slot.need_output = true;
                    _table_items->output_build_column_count++;
                } else {
                    hash_table_slot.need_output = false;
                }
            }
            _table_items->build_slots.emplace_back(hash_table_slot);
            const auto use_view =
                    (join_key_col_refs.find(slot->id()) == join_key_col_refs.end()) &&
                    (param.column_view_concat_rows_limit >= 0 || param.column_view_concat_bytes_limit >= 0);

            MutableColumnPtr column = ColumnHelper::create_column(slot->type(), slot->is_nullable(), use_view,
                                                                  param.column_view_concat_rows_limit,
                                                                  param.column_view_concat_bytes_limit);
            if (column->is_nullable()) {
                auto* nullable_column = ColumnHelper::as_raw_column<NullableColumn>(column);
                nullable_column->append_default_not_null_value();
            } else {
                column->append_default();
            }
            _table_items->build_chunk->append_column(std::move(column), slot->id());
            _table_items->build_column_count++;
        }
    }
}

void JoinHashTable::_init_join_keys() {
    for (const auto& key_desc : _table_items->join_keys) {
        if (key_desc.col_ref) {
            _table_items->key_columns.emplace_back(nullptr);
        } else {
            auto key_column = ColumnHelper::create_column(*key_desc.type, false);
            key_column->append_default();
            _table_items->key_columns.emplace_back(std::move(key_column));
        }
    }
}

int64_t JoinHashTable::mem_usage() const {
    // `_table_items` is legitimately null after a cancel: the build hash table can be reset/torn down
    // while a memory-tracking query (ht_mem_usage from estimated_memory_reserved / revocable-bytes /
    // close metrics) races in. Return 0 defensively; do NOT DCHECK(false) here -- that is a real,
    // expected state on cancel and would abort debug/ASan builds (release already returns 0).
    if (_table_items == nullptr) {
        return 0;
    }

    int64_t usage = 0;
    if (_table_items->build_chunk != nullptr) {
        usage += _table_items->build_chunk->memory_usage();
    }
    usage += _table_items->first.capacity() * sizeof(uint32_t);
    usage += _table_items->next.capacity() * sizeof(uint32_t);
    if (_table_items->build_pool != nullptr) {
        usage += _table_items->build_pool->total_reserved_bytes();
    }
    if (_probe_state->probe_pool != nullptr) {
        usage += _probe_state->probe_pool->total_reserved_bytes();
    }
    if (_table_items->build_key_column != nullptr) {
        usage += _table_items->build_key_column->memory_usage();
    }
    usage += _table_items->build_slice.size() * sizeof(Slice);
    if (_table_items->null_aware_key_index != nullptr) {
        usage += _table_items->null_aware_key_index->memory_usage();
    }
    return usage;
}

namespace {

// Returns true if appending |src| into |dst| may force one of |dst|'s own containers to
// reallocate. Errs towards true: whenever the two shapes do not line up, or a column kind
// cannot be inspected in constant time, the caller must keep reserving as before.
bool column_may_reallocate(const Column& dst, const Column& src) {
    // ConstColumn forwards is_nullable()/is_array() to the column it wraps, so the down_casts
    // below would not match the dynamic type. Bail out before relying on either predicate.
    if (dst.is_constant() || src.is_constant()) {
        return true;
    }
    if (dst.is_nullable()) {
        const auto& nullable_dst = down_cast<const NullableColumn&>(dst);
        const Column& dst_null = *nullable_dst.null_column();
        if (src.is_nullable()) {
            const auto& nullable_src = down_cast<const NullableColumn&>(src);
            return column_may_reallocate(*nullable_dst.data_column(), *nullable_src.data_column()) ||
                   column_may_reallocate(dst_null, *nullable_src.null_column());
        }
        // A non-nullable source still appends one null flag per row.
        return column_may_reallocate(*nullable_dst.data_column(), src) ||
               dst_null.capacity() < dst_null.size() + src.size();
    }
    if (src.is_nullable()) {
        // append_chunk() upgrades |dst| to nullable first, which allocates a whole null column.
        return true;
    }

    // Element capacity. Exact for fixed-width and object columns, and it covers the offsets
    // array of binary and array columns.
    if (dst.capacity() < dst.size() + src.size()) {
        return true;
    }

    // A binary column owns a byte buffer that grows independently of its offsets array.
    if (dst.is_binary()) {
        const size_t container = dst.container_memory_usage();
        const size_t used = dst.byte_size();
        const size_t free_bytes = container > used ? container - used : 0;
        return free_bytes < src.byte_size();
    }

    // An array column's elements grow independently of its offsets array.
    if (dst.is_array()) {
        if (!src.is_array()) {
            return true;
        }
        return column_may_reallocate(down_cast<const ArrayColumn&>(dst).elements(),
                                     down_cast<const ArrayColumn&>(src).elements());
    }

    // capacity() fully describes a fixed-width or object column: its element vector is the only
    // container it owns. Every other kind (json, variant, map, struct, the view columns, ...)
    // owns storage that cannot be inspected cheaply here, so assume it may grow.
    return !(dst.is_numeric() || dst.is_decimal() || dst.is_date() || dst.is_timestamp() || dst.is_object());
}

} // namespace

size_t JoinHashTable::estimated_expand_bytes(const ChunkPtr& chunk) const {
    // Build-side columns accumulate into a single growing `build_chunk`, and their containers are
    // std::vector-backed, so they grow geometrically rather than on every append. On the pushes
    // that do reallocate, the old and new buffers coexist and the transient requirement is about
    // twice the current container size; on every other push it is zero.
    //
    // Reporting the whole hash table on every push instead (as this used to) inflates the query's
    // peak memory by roughly one extra copy of the build side for as long as the build runs, which
    // can by itself push a query past the spill watermark and make it spill without ever having
    // been short on memory.
    if (_table_items == nullptr || _table_items->build_chunk == nullptr || chunk == nullptr) {
        return 0;
    }

    size_t expand_bytes = 0;
    auto accumulate = [&expand_bytes](const Column& dst, const Column& src) {
        if (column_may_reallocate(dst, src)) {
            // Geometric growth: the replacement buffer is about twice the current container, and
            // the current one is still held while the data is copied over.
            expand_bytes += dst.container_memory_usage() * 2;
        }
    };

    // A concurrent cancel can clear these while a memory-tracking query races in, the same way
    // mem_usage() can observe a torn-down table; stay within whatever is still there.
    const auto& columns = _table_items->build_chunk->columns();
    const size_t build_column_count =
            std::min({_table_items->build_column_count, columns.size(), _table_items->build_slots.size()});
    for (size_t i = 0; i < build_column_count; i++) {
        SlotDescriptor* slot = _table_items->build_slots[i].slot;
        accumulate(*columns[i], *chunk->get_column_by_slot_id(slot->id()));
    }
    // Join keys that are not slot refs are appended into their own columns; the key columns
    // themselves are not part of |chunk|, so size them by the row count instead.
    const size_t key_column_count = std::min(_table_items->key_columns.size(), _table_items->join_keys.size());
    for (size_t i = 0; i < key_column_count; i++) {
        if (_table_items->join_keys[i].col_ref == nullptr) {
            const Column& key_column = *_table_items->key_columns[i];
            if (key_column.capacity() < key_column.size() + chunk->num_rows()) {
                expand_bytes += key_column.container_memory_usage() * 2;
            }
        }
    }
    return expand_bytes;
}

void JoinHashTable::append_chunk(const ChunkPtr& chunk, const Columns& key_columns) {
    auto& columns = _table_items->build_chunk->columns();

    CancelableDefer defer = CancelableDefer([&]() {
        columns.clear();
        _table_items->key_columns.clear();
    });

    for (size_t i = 0; i < _table_items->build_column_count; i++) {
        SlotDescriptor* slot = _table_items->build_slots[i].slot;
        ColumnPtr& column = chunk->get_column_by_slot_id(slot->id());

        if (!columns[i]->is_nullable() && !columns[i]->is_view() && column->is_nullable()) {
            // upgrade to nullable column
            size_t col_size = columns[i]->size();
            columns[i] = NullableColumn::create(columns[i], NullColumn::create(col_size, 0));
        }
        columns[i]->as_mutable_raw_ptr()->append(*column);
        FAIL_POINT_TRIGGER_EXECUTE(hash_join_append_bad_alloc, {
            if (i > 0) throw std::bad_alloc();
        });
    }

    for (size_t i = 0; i < _table_items->key_columns.size(); i++) {
        // If the join key is slot ref, will get from build chunk directly,
        // otherwise will append from key_column of input
        if (_table_items->join_keys[i].col_ref == nullptr) {
            // upgrade to nullable column
            if (!_table_items->key_columns[i]->is_nullable() && key_columns[i]->is_nullable()) {
                size_t row_count = _table_items->key_columns[i]->size();
                _table_items->key_columns[i] =
                        NullableColumn::create(_table_items->key_columns[i], NullColumn::create(row_count, 0));
            }
            _table_items->key_columns[i]->as_mutable_raw_ptr()->append(*key_columns[i]);
        }
    }

    _table_items->row_count += chunk->num_rows();

    defer.cancel();
}

static bool contains_array(const TypeDescriptor& type) {
    return type.is_array_type() || std::any_of(type.children.begin(), type.children.end(), contains_array);
}

// Allocates `column` for `num_rows` rows, including the bytes of `sources` if they are strings, so that appending them does
// not reallocate it.
static void reserve_build_column(Column* column, const TypeDescriptor& type, const Columns& sources, size_t num_rows) {
    // ArrayColumn::reserve() also allocates one element per row, which is too much if most arrays are empty.
    if (column->is_view() || contains_array(type)) {
        return;
    }
    column->reserve(num_rows);

    // Reserve bytes for BinaryColumn as well.
    auto* data_column = ColumnHelper::get_data_column(column);
    if (data_column->is_binary()) {
        auto* binary_column = down_cast<BinaryColumn*>(data_column);
        size_t num_bytes = binary_column->get_offset().back();
        for (const auto& source : sources) {
            const auto* src_column = ColumnHelper::get_data_column(source.get());
            if (src_column->is_binary()) {
                num_bytes += down_cast<const BinaryColumn*>(src_column)->get_offset().back();
            }
        }
        binary_column->reserve(num_rows, num_bytes);
    }
}

void JoinHashTable::append_by_column(std::vector<BuildRows> sources) {
    auto& columns = _table_items->build_chunk->columns();
    auto& key_columns = _table_items->key_columns;

    CancelableDefer defer = CancelableDefer([&]() {
        columns.clear();
        key_columns.clear();
    });

    // Take the columns out of the sources, so that each one can be freed on its own.
    const size_t num_build_columns = _table_items->build_column_count;
    std::vector<Columns> source_columns(num_build_columns + key_columns.size());
    std::vector<size_t> first_rows;
    size_t num_rows = 0;
    for (auto& source : sources) {
        for (size_t i = 0; i < num_build_columns; i++) {
            const SlotId slot_id = _table_items->build_slots[i].slot->id();
            source_columns[i].emplace_back(source.chunk->get_column_by_slot_id(slot_id));
        }
        for (size_t i = 0; i < key_columns.size(); i++) {
            // If the join key is slot ref, will get from build chunk directly.
            if (_table_items->join_keys[i].col_ref == nullptr) {
                source_columns[num_build_columns + i].emplace_back(std::move(source.key_columns[i]));
            }
        }
        first_rows.emplace_back(source.first_row);
        num_rows += source.num_rows();
    }
    sources.clear();

    const auto append_and_free = [&](ColumnPtr& column, const TypeDescriptor& type, Columns& from) {
        const bool has_nullable =
                std::any_of(from.begin(), from.end(), [](const auto& source) { return source->is_nullable(); });
        if (!column->is_nullable() && !column->is_view() && has_nullable) {
            // upgrade to nullable column
            const size_t col_size = column->size();
            column = NullableColumn::create(column, NullColumn::create(col_size, 0));
        }
        auto* dst_column = column->as_mutable_raw_ptr();
        reserve_build_column(dst_column, type, from, dst_column->size() + num_rows);
        for (size_t i = 0; i < from.size(); i++) {
            dst_column->append(*from[i], first_rows[i], from[i]->size() - first_rows[i]);
            from[i].reset();
        }
    };

    for (size_t i = 0; i < num_build_columns; i++) {
        append_and_free(columns[i], _table_items->build_slots[i].slot->type(), source_columns[i]);
        FAIL_POINT_TRIGGER_EXECUTE(hash_join_append_bad_alloc, {
            if (i > 0) throw std::bad_alloc();
        });
    }
    for (size_t i = 0; i < key_columns.size(); i++) {
        if (_table_items->join_keys[i].col_ref == nullptr) {
            append_and_free(key_columns[i], *_table_items->join_keys[i].type, source_columns[num_build_columns + i]);
        }
    }

    _table_items->row_count += num_rows;

    defer.cancel();
}

ChunkPtr JoinHashTable::convert_to_spill_schema(const ChunkPtr& chunk) const {
    DCHECK(chunk != nullptr && chunk->num_rows() > 0);
    ChunkPtr output = std::make_shared<Chunk>();
    for (size_t i = 0; i < _table_items->build_column_count; i++) {
        SlotDescriptor* slot = _table_items->build_slots[i].slot;
        ColumnPtr& column = chunk->get_column_by_slot_id(slot->id());
        if (slot->is_nullable()) {
            column = ColumnHelper::cast_to_nullable_column(std::move(column));
        }
        output->append_column(column, slot->id());
    }

    return output;
}

void JoinHashTable::remove_duplicate_index(Filter* filter) {
    if (_is_empty_map) {
        switch (_table_items->join_type) {
        case TJoinOp::LEFT_OUTER_JOIN:
        case TJoinOp::ASOF_LEFT_OUTER_JOIN:
        case TJoinOp::LEFT_ANTI_JOIN:
        case TJoinOp::FULL_OUTER_JOIN:
        case TJoinOp::NULL_AWARE_LEFT_ANTI_JOIN: {
            size_t row_count = filter->size();
            for (size_t i = 0; i < row_count; i++) {
                (*filter)[i] = 1;
            }
            break;
        }
        default:
            break;
        }
        return;
    }

    DCHECK_LT(0, _table_items->row_count);
    switch (_table_items->join_type) {
    case TJoinOp::LEFT_OUTER_JOIN:
    case TJoinOp::ASOF_LEFT_OUTER_JOIN:
        _remove_duplicate_index_for_left_outer_join(filter);
        break;
    case TJoinOp::LEFT_SEMI_JOIN:
        _remove_duplicate_index_for_left_semi_join(filter);
        break;
    case TJoinOp::LEFT_ANTI_JOIN:
    case TJoinOp::NULL_AWARE_LEFT_ANTI_JOIN:
        _remove_duplicate_index_for_left_anti_join(filter);
        break;
    case TJoinOp::RIGHT_OUTER_JOIN:
        _remove_duplicate_index_for_right_outer_join(filter);
        break;
    case TJoinOp::RIGHT_SEMI_JOIN:
        _remove_duplicate_index_for_right_semi_join(filter);
        break;
    case TJoinOp::RIGHT_ANTI_JOIN:
        _remove_duplicate_index_for_right_anti_join(filter);
        break;
    case TJoinOp::FULL_OUTER_JOIN:
        _remove_duplicate_index_for_full_outer_join(filter);
        break;
    default:
        break;
    }
}

// A key column that comes from an expression is built separately from build_chunk, so check its row-count and
// nested-element limits on its own.
Status JoinHashTable::_check_key_columns_capacity() const {
    for (const auto& column : _table_items->key_columns) {
        RETURN_IF_ERROR(column->capacity_limit_reached());
    }
    return Status::OK();
}

void JoinHashTable::_remove_duplicate_index_for_left_outer_join(Filter* filter) {
    size_t row_count = filter->size();

    for (size_t i = 0; i < row_count; i++) {
        if (_probe_state->probe_match_index[_probe_state->probe_index[i]] == 0) {
            (*filter)[i] = 1;
            continue;
        }

        if (_probe_state->probe_match_index[_probe_state->probe_index[i]] == 1) {
            if ((*filter)[i] == 0) {
                (*filter)[i] = 1;
            }
            continue;
        }

        if ((*filter)[i] == 0) {
            _probe_state->probe_match_index[_probe_state->probe_index[i]]--;
        }
    }
}

void JoinHashTable::_remove_duplicate_index_for_left_semi_join(Filter* filter) {
    size_t row_count = filter->size();
    for (size_t i = 0; i < row_count; i++) {
        if ((*filter)[i] == 1) {
            if (_probe_state->probe_match_index[_probe_state->probe_index[i]] == 0) {
                _probe_state->probe_match_index[_probe_state->probe_index[i]] = 1;
            } else {
                (*filter)[i] = 0;
            }
        }
    }
}

void JoinHashTable::_remove_duplicate_index_for_left_anti_join(Filter* filter) {
    size_t row_count = filter->size();
    for (size_t i = 0; i < row_count; i++) {
        if (_probe_state->probe_match_index[_probe_state->probe_index[i]] == 0) {
            (*filter)[i] = 1;
        } else if (_probe_state->probe_match_index[_probe_state->probe_index[i]] == 1) {
            _probe_state->probe_match_index[_probe_state->probe_index[i]]--;
            (*filter)[i] = !(*filter)[i];
        } else if ((*filter)[i] == 0) {
            _probe_state->probe_match_index[_probe_state->probe_index[i]]--;
        } else {
            (*filter)[i] = 0;
        }
    }
}

void JoinHashTable::_remove_duplicate_index_for_right_outer_join(Filter* filter) {
    size_t row_count = filter->size();
    for (size_t i = 0; i < row_count; i++) {
        if ((*filter)[i] == 1) {
            _probe_state->build_match_index[_probe_state->build_index[i]] = 1;
        }
    }
}

void JoinHashTable::_remove_duplicate_index_for_right_semi_join(Filter* filter) {
    size_t row_count = filter->size();
    for (size_t i = 0; i < row_count; i++) {
        if ((*filter)[i] == 1) {
            if (_probe_state->build_match_index[_probe_state->build_index[i]] == 0) {
                _probe_state->build_match_index[_probe_state->build_index[i]] = 1;
            } else {
                (*filter)[i] = 0;
            }
        }
    }
}

void JoinHashTable::_remove_duplicate_index_for_right_anti_join(Filter* filter) {
    size_t row_count = filter->size();
    for (size_t i = 0; i < row_count; i++) {
        if ((*filter)[i] == 1) {
            _probe_state->build_match_index[_probe_state->build_index[i]] = 1;
        }
    }
}

void JoinHashTable::_remove_duplicate_index_for_full_outer_join(Filter* filter) {
    size_t row_count = filter->size();
    for (size_t i = 0; i < row_count; i++) {
        if (_probe_state->probe_match_index[_probe_state->probe_index[i]] == 0) {
            (*filter)[i] = 1;
            continue;
        }

        if (_probe_state->probe_match_index[_probe_state->probe_index[i]] == 1) {
            if ((*filter)[i] == 0) {
                (*filter)[i] = 1;
            } else {
                _probe_state->build_match_index[_probe_state->build_index[i]] = 1;
            }
            continue;
        }

        if ((*filter)[i] == 0) {
            _probe_state->probe_match_index[_probe_state->probe_index[i]]--;
        } else {
            _probe_state->build_match_index[_probe_state->build_index[i]] = 1;
        }
    }
}

std::string JoinHashTable::get_hash_map_type() const {
    if (_hash_map == nullptr) {
        return "NONE";
    }

    if (_is_empty_map) {
        return "EMPTY";
    }

    return dispatch_join_hash_map(
            _key_constructor_type, _hash_map_method_type,
            [&]<JoinKeyConstructorUnaryType CUT, JoinHashMapMethodUnaryType MUT>() {
                static constexpr auto LT = JoinKeyConstructorUnaryTypeTraits<CUT>::logical_type;
                static constexpr auto CT = JoinKeyConstructorUnaryTypeTraits<CUT>::key_constructor_type;
                static constexpr auto MT = JoinHashMapMethodUnaryTypeTraits<MUT>::map_method_type;
                return fmt::format("{}-{}-{}", join_key_constructor_type_to_string(CT),
                                   join_hash_map_method_type_to_string(MT), logical_type_to_string(LT));
            });
}

JoinHashTable JoinHashTable::clone_readable_table() {
    JoinHashTable ht;

    ht._is_empty_map = this->_is_empty_map;
    ht._key_constructor_type = this->_key_constructor_type;
    ht._hash_map_method_type = this->_hash_map_method_type;

    ht._table_items = this->_table_items;
    // Clone a new probe state.
    ht._probe_state = std::make_unique<HashTableProbeState>(*this->_probe_state);

    // Clone a fresh hash map of the same concrete type, bound to the cloned items/state.
    if (_hash_map != nullptr) {
        ht._hash_map = _hash_map->clone(ht._table_items.get(), ht._probe_state.get());
    }

    return ht;
}

void JoinHashTable::reset_probe_state(RuntimeState* state) {
    if (_hash_map == nullptr) {
        return;
    }
    _hash_map = _hash_map->clone(_table_items.get(), _probe_state.get());
    _hash_map->probe_prepare(state);
}

Status JoinHashTable::probe(RuntimeState* state, const Columns& key_columns, ChunkPtr* probe_chunk, ChunkPtr* chunk,
                            bool* eos) {
    _hash_map->probe(state, key_columns, probe_chunk, chunk, eos);
    return Status::OK();
}

Status JoinHashTable::probe_remain(RuntimeState* state, ChunkPtr* chunk, bool* eos) {
    _hash_map->probe_remain(state, chunk, eos);
    return Status::OK();
}

template <bool is_remain>
Status JoinHashTable::lazy_output(RuntimeState* state, ChunkPtr* probe_chunk, ChunkPtr* result_chunk) {
    if constexpr (is_remain) {
        _hash_map->lazy_output_for_remain(state, probe_chunk, result_chunk);
    } else {
        _hash_map->lazy_output_for_probe(state, probe_chunk, result_chunk);
    }
    return Status::OK();
}

template Status JoinHashTable::lazy_output<true>(RuntimeState* state, ChunkPtr* probe_chunk, ChunkPtr* result_chunk);
template Status JoinHashTable::lazy_output<false>(RuntimeState* state, ChunkPtr* probe_chunk, ChunkPtr* result_chunk);

} // namespace starrocks
