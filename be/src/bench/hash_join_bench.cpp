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

// hash_join_bench runs a whole hash join, build then probe, on generated data.
//
// It drives a real HashJoiner with the calls the two join operators make, so both builders are covered:
// SingleHashJoinBuilder (partition=0) and AdaptivePartitionHashJoinBuilder (partition=1), including the buffering of
// input chunks, the filling of the 16 sub-tables and the merge back into one table. With joiners=N, N joiners run at
// the same time, each with its own table, which is the shape of a shuffle join at DOP N. Scan, exchange, runtime
// filters, broadcast joins and spill are not part of it.
//
// A case name lists the fields of JoinCase:
//   join/<group>/key=<key_kind>/build_rows=<build_rows>/
//   build_payload=<build_payload_cols>[+s<build_string_payload_len>]/probe_payload=<probe_payload_cols>/
//   match=<probe_match_pct>/rows_per_key=<build_rows_per_key>/partition=<enable_partition_hash_join>/
//   joiners=<num_joiners>
//
// Each case reports these counters:
//   append_ns    build time per build row while the rows arrive (HashJoiner::append_chunk_to_ht), including the
//                creation of the first empty table (HashJoiner::prepare_builder). The adaptive builder creates the
//                other 15 when it splits.
//   finish_ns    build time per build row at finish (HashJoiner::build_ht)
//   probe_ns     probe time per probe row, including the copy of the output columns
//   data_bytes   size of the build input (Chunk::bytes_usage), per joiner
//   ht_bytes     HashJoinBuilder::ht_mem_usage() after the build, per joiner
//   peak_bytes   peak of the memory tracker over the whole run, all joiners together. The tracker is fed by the
//                malloc hooks of starrocks_be. It is read after every chunk, and a spike inside one call is seen once
//                it exceeds the 2 MB thread-local batch of the hooks.
//   split_rows   build rows pushed when the adaptive builder started to fill the 16 sub-tables, 0 if it never did
//   merge_rows   build rows pushed when the 16 sub-tables were merged back into one table, 0 if they never were.
//                Equal to the build row count when the merge happened at finish.
// The label is the hash map type the build chose. With partition=1 it ends with the number of tables after the build.
// The reported time is the sum of the three phases of one joiner.
//
// The bounds of the adaptive builder depend on the L2 and L3 cache sizes and on the row widths, so split_rows and
// merge_rows differ between machines. The cache sizes are printed in the benchmark context.

#include <benchmark/benchmark.h>

#include <algorithm>
#include <barrier>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <list>
#include <map>
#include <memory>
#include <random>
#include <set>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#include "column/binary_column.h"
#include "column/chunk.h"
#include "column/fixed_length_column.h"
#include "column/vectorized_fwd.h"
#include "common/config_memory_allocator_fwd.h"
#include "common/configbase.h"
#include "common/object_pool.h"
#include "common/runtime_profile.h"
#include "common/status.h"
#include "common/statusor.h"
#include "common/system/cpu_info.h"
#include "exec/hash_join_components.h"
#include "exec/hash_joiner.h"
#include "exprs/column_ref.h"
#include "exprs/expr_context.h"
#include "gen_cpp/InternalService_types.h"
#include "gen_cpp/PlanNodes_types.h"
#include "gen_cpp/Types_types.h"
#include "runtime/current_thread.h"
#include "runtime/descriptor_helper.h"
#include "runtime/descriptors.h"
#include "runtime/mem_tracker.h"
#include "runtime/runtime_state.h"
#include "types/logical_type.h"

namespace starrocks {
namespace {

constexpr size_t kChunkSize = 4096;
constexpr TTupleId kProbeTupleId = 0;
constexpr TTupleId kBuildTupleId = 1;

// ---------------------------------------------------------------------------------------------------------------
// Case description
// ---------------------------------------------------------------------------------------------------------------

enum class KeyKind { INT, BIGINT, STR12, STR32, INT_BIGINT, BIGINT_STR32 };

const char* key_kind_name(KeyKind kind) {
    switch (kind) {
    case KeyKind::INT:
        return "int";
    case KeyKind::BIGINT:
        return "bigint";
    case KeyKind::STR12:
        return "str12";
    case KeyKind::STR32:
        return "str32";
    case KeyKind::INT_BIGINT:
        return "int_bigint";
    case KeyKind::BIGINT_STR32:
        return "bigint_str32";
    }
    return "unknown";
}

std::vector<LogicalType> key_types(KeyKind kind) {
    switch (kind) {
    case KeyKind::INT:
        return {TYPE_INT};
    case KeyKind::BIGINT:
        return {TYPE_BIGINT};
    case KeyKind::STR12:
    case KeyKind::STR32:
        return {TYPE_VARCHAR};
    case KeyKind::INT_BIGINT:
        return {TYPE_INT, TYPE_BIGINT};
    case KeyKind::BIGINT_STR32:
        return {TYPE_BIGINT, TYPE_VARCHAR};
    }
    return {};
}

struct JoinCase {
    // Only a part of the case name, to select cases with --benchmark_filter.
    std::string group;

    // Build rows of one joiner.
    size_t build_rows = 1'000'000;

    // Types of the join key columns.
    KeyKind key_kind = KeyKind::BIGINT;
    // Single int and bigint keys only. Dense keys are 1..N, which the build maps to buckets without hashing.
    // Otherwise the keys are spread over the whole value range.
    bool dense_keys = false;

    // BIGINT payload columns of the build side. The join outputs every payload column of both sides.
    int build_payload_cols = 2;
    // If above 0, the build side has one more payload column: a VARCHAR whose values all have this length.
    int build_string_payload_len = 0;

    // BIGINT payload columns of the probe side.
    int probe_payload_cols = 0;

    // Percent of the probe rows whose key is on the build side.
    int probe_match_pct = 100;
    // Build rows per distinct key.
    int build_rows_per_key = 1;

    // The session variable of the same name. If off, the build uses one table. If on, the adaptive builder may use
    // 16 sub-tables.
    bool enable_partition_hash_join = true;

    // Joiners that run at the same time, each on its own thread and with its own table.
    int num_joiners = 1;

    size_t distinct_keys() const { return std::max<size_t>(build_rows / build_rows_per_key, 1); }

    // Probe rows of one joiner: enough for a stable time per row, and fewer when every match emits several rows.
    size_t probe_rows() const {
        const size_t rows = std::clamp<size_t>(build_rows, 1 << 20, 1 << 24);
        return std::max<size_t>(rows / build_rows_per_key, kChunkSize);
    }
};

std::string case_name(const JoinCase& c) {
    std::ostringstream name;
    name << "join/" << c.group << "/key=" << key_kind_name(c.key_kind) << (c.dense_keys ? "_dense" : "")
         << "/build_rows=" << c.build_rows << "/build_payload=" << c.build_payload_cols;
    if (c.build_string_payload_len > 0) {
        name << "+s" << c.build_string_payload_len;
    }
    name << "/probe_payload=" << c.probe_payload_cols << "/match=" << c.probe_match_pct
         << "/rows_per_key=" << c.build_rows_per_key << "/partition=" << (c.enable_partition_hash_join ? 1 : 0)
         << "/joiners=" << c.num_joiners;
    return name.str();
}

// ---------------------------------------------------------------------------------------------------------------
// Data generation
// ---------------------------------------------------------------------------------------------------------------

// The join hashes 4-byte and 8-byte keys by multiplication (JoinKeyHash), so keys of the form i * constant would
// land in structured buckets. The murmur3 finalizers are bijections, which keeps distinct ordinals distinct.
inline uint64_t mix64(uint64_t x) {
    x ^= x >> 33;
    x *= 0xff51afd7ed558ccdULL;
    x ^= x >> 33;
    x *= 0xc4ceb9fe1a85ec53ULL;
    x ^= x >> 33;
    return x;
}

inline uint32_t mix32(uint32_t x) {
    x ^= x >> 16;
    x *= 0x85ebca6bU;
    x ^= x >> 13;
    x *= 0xc2b2ae35U;
    x ^= x >> 16;
    return x;
}

inline void put_hex(char* dst, uint64_t value, int digits) {
    static const char kHex[] = "0123456789abcdef";
    for (int i = digits - 1; i >= 0; --i) {
        dst[i] = kHex[value & 15];
        value >>= 4;
    }
}

// Builds key column `key_index` of `kind` for the key ordinals `ordinals`. Distinct ordinals give distinct keys.
MutableColumnPtr make_key_column(KeyKind kind, size_t key_index, bool dense, const uint64_t* ordinals,
                                 size_t num_rows) {
    const LogicalType type = key_types(kind)[key_index];
    if (type == TYPE_INT) {
        auto column = Int32Column::create();
        column->resize_uninitialized(num_rows);
        auto* data = column->get_data().data();
        if (kind == KeyKind::INT) {
            for (size_t i = 0; i < num_rows; ++i) {
                const auto v = static_cast<uint32_t>(ordinals[i] + 1);
                data[i] = static_cast<int32_t>(dense ? v : mix32(v));
            }
        } else {
            // The other column of the key is unique on its own.
            for (size_t i = 0; i < num_rows; ++i) {
                data[i] = static_cast<int32_t>(ordinals[i] & 1023);
            }
        }
        return column;
    }
    if (type == TYPE_BIGINT) {
        auto column = Int64Column::create();
        column->resize_uninitialized(num_rows);
        auto* data = column->get_data().data();
        const bool use_dense = dense && kind == KeyKind::BIGINT;
        for (size_t i = 0; i < num_rows; ++i) {
            const uint64_t v = ordinals[i] + 1;
            data[i] = static_cast<int64_t>(use_dense ? v : mix64(v));
        }
        return column;
    }
    auto column = BinaryColumn::create();
    if (kind == KeyKind::STR12) {
        // At most 16 bytes, so the build serializes the key into a fixed-size integer.
        column->reserve(num_rows, num_rows * 12);
        char buf[12];
        for (size_t i = 0; i < num_rows; ++i) {
            // Multiplication by an odd constant is a bijection on 48 bits.
            put_hex(buf, ((ordinals[i] + 1) * 0x9e3779b97f4bULL) & ((1ULL << 48) - 1), 12);
            column->append(Slice(buf, 12));
        }
    } else {
        // Longer than 16 bytes, so the build keeps the key as a string.
        column->reserve(num_rows, num_rows * 32);
        char buf[32];
        memcpy(buf + 16, "0123456789abcdef", 16);
        for (size_t i = 0; i < num_rows; ++i) {
            put_hex(buf, mix64(ordinals[i] + 1), 16);
            column->append(Slice(buf, 32));
        }
    }
    return column;
}

MutableColumnPtr make_bigint_payload(uint64_t first_row, size_t num_rows, int column_index) {
    auto column = Int64Column::create();
    column->resize_uninitialized(num_rows);
    auto* data = column->get_data().data();
    for (size_t i = 0; i < num_rows; ++i) {
        data[i] = static_cast<int64_t>((first_row + i) * 31 + column_index);
    }
    return column;
}

MutableColumnPtr make_string_payload(size_t num_rows, const std::string& value) {
    auto column = BinaryColumn::create();
    column->reserve(num_rows, num_rows * value.size());
    for (size_t i = 0; i < num_rows; ++i) {
        column->append(Slice(value.data(), value.size()));
    }
    return column;
}

struct JoinSlots {
    std::vector<SlotId> probe_keys;
    std::vector<SlotId> probe_payloads;
    std::vector<SlotId> build_keys;
    std::vector<SlotId> build_payloads;
    SlotId build_str_payload = -1;
};

// Produces the build rows of one joiner. Build row r has key ordinal r % distinct_keys, so the rows of one key are
// spread over the whole build side.
class BuildSource {
public:
    BuildSource(const JoinCase& c, const JoinSlots& slots)
            : _case(c),
              _slots(slots),
              _distinct(c.distinct_keys()),
              _ordinals(kChunkSize),
              _str_value(c.build_string_payload_len, 'x') {}

    bool has_next() const { return _next_row < _case.build_rows; }

    ChunkPtr next() {
        const size_t num_rows = std::min(kChunkSize, _case.build_rows - _next_row);
        for (size_t i = 0; i < num_rows; ++i) {
            _ordinals[i] = _next_ordinal;
            if (++_next_ordinal == _distinct) {
                _next_ordinal = 0;
            }
        }

        auto chunk = std::make_shared<Chunk>();
        for (size_t k = 0; k < _slots.build_keys.size(); ++k) {
            chunk->append_column(make_key_column(_case.key_kind, k, _case.dense_keys, _ordinals.data(), num_rows),
                                 _slots.build_keys[k]);
        }
        for (size_t j = 0; j < _slots.build_payloads.size(); ++j) {
            chunk->append_column(make_bigint_payload(_next_row, num_rows, static_cast<int>(j)),
                                 _slots.build_payloads[j]);
        }
        if (_slots.build_str_payload >= 0) {
            chunk->append_column(make_string_payload(num_rows, _str_value), _slots.build_str_payload);
        }
        _next_row += num_rows;
        return chunk;
    }

private:
    const JoinCase& _case;
    const JoinSlots& _slots;
    const size_t _distinct;
    std::vector<uint64_t> _ordinals;
    const std::string _str_value;
    size_t _next_row = 0;
    size_t _next_ordinal = 0;
};

// Produces the probe rows of one joiner. A matching row takes a uniformly random build key. Any other row takes a
// key that no build row has.
class ProbeSource {
public:
    ProbeSource(const JoinCase& c, const JoinSlots& slots, uint64_t seed)
            : _case(c),
              _slots(slots),
              _rows(c.probe_rows()),
              _distinct(c.distinct_keys()),
              _rows_per_key(c.build_rows / _distinct),
              _keys_with_extra_row(c.build_rows % _distinct),
              _rng(seed),
              _ordinals(kChunkSize) {}

    bool has_next() const { return _next_row < _rows; }

    ChunkPtr next() {
        const size_t num_rows = std::min(kChunkSize, _rows - _next_row);
        const auto probe_match_pct = static_cast<uint64_t>(_case.probe_match_pct);
        for (size_t i = 0; i < num_rows; ++i) {
            const bool matched = _rng() % 100 < probe_match_pct;
            const uint64_t ordinal = _rng() % _distinct;
            if (matched) {
                _ordinals[i] = ordinal;
                _expected_output_rows += _rows_per_key + (ordinal < _keys_with_extra_row ? 1 : 0);
            } else {
                _ordinals[i] = _distinct + ordinal;
            }
        }

        auto chunk = std::make_shared<Chunk>();
        for (size_t k = 0; k < _slots.probe_keys.size(); ++k) {
            chunk->append_column(make_key_column(_case.key_kind, k, _case.dense_keys, _ordinals.data(), num_rows),
                                 _slots.probe_keys[k]);
        }
        for (size_t j = 0; j < _slots.probe_payloads.size(); ++j) {
            chunk->append_column(make_bigint_payload(_next_row, num_rows, static_cast<int>(j)),
                                 _slots.probe_payloads[j]);
        }
        _next_row += num_rows;
        return chunk;
    }

    // Rows an inner join outputs for the chunks produced so far.
    size_t expected_output_rows() const { return _expected_output_rows; }

private:
    const JoinCase& _case;
    const JoinSlots& _slots;
    const size_t _rows;
    const size_t _distinct;
    const size_t _rows_per_key;
    const size_t _keys_with_extra_row;
    std::mt19937_64 _rng;
    std::vector<uint64_t> _ordinals;
    size_t _next_row = 0;
    size_t _expected_output_rows = 0;
};

// ---------------------------------------------------------------------------------------------------------------
// Plan: descriptors, expressions and joiner parameters
// ---------------------------------------------------------------------------------------------------------------

// What one HashJoinerFactory holds for all drivers of a fragment. Every joiner of a case is created from it and
// must be destroyed before it.
class JoinPlan {
public:
    JoinPlan() = default;
    ~JoinPlan() {
        for (auto* ctx : _probe_exprs) {
            ctx->close(_state.get());
        }
        for (auto* ctx : _build_exprs) {
            ctx->close(_state.get());
        }
    }

    Status init(const JoinCase& c) {
        // The session defaults of the FE, as far as the join reads them.
        TQueryOptions query_options;
        query_options.__set_batch_size(kChunkSize);
        query_options.__set_interleaving_group_size(10);
        query_options.__set_enable_hash_join_range_direct_mapping_opt(true);
        query_options.__set_enable_hash_join_linear_chained_opt(true);
        query_options.__set_enable_hash_join_serialize_fixed_size_string(true);
        TQueryGlobals query_globals;
        _state = std::make_shared<RuntimeState>(TUniqueId(), query_options, query_globals, nullptr);
        _state->init_instance_mem_tracker();

        const std::vector<LogicalType> types = key_types(c.key_kind);
        auto make_slot = [](LogicalType type, const std::string& name) {
            TSlotDescriptorBuilder builder;
            if (type == TYPE_VARCHAR) {
                builder.string_type(65533);
            } else {
                builder.type(type);
            }
            return builder.column_name(name).nullable(false).build();
        };

        TDescriptorTableBuilder table_builder;
        {
            TTupleDescriptorBuilder probe_tuple;
            for (size_t k = 0; k < types.size(); ++k) {
                probe_tuple.add_slot(make_slot(types[k], "pk" + std::to_string(k)));
            }
            for (int j = 0; j < c.probe_payload_cols; ++j) {
                probe_tuple.add_slot(make_slot(TYPE_BIGINT, "pp" + std::to_string(j)));
            }
            probe_tuple.build(&table_builder);
        }
        {
            TTupleDescriptorBuilder build_tuple;
            for (size_t k = 0; k < types.size(); ++k) {
                build_tuple.add_slot(make_slot(types[k], "bk" + std::to_string(k)));
            }
            for (int j = 0; j < c.build_payload_cols; ++j) {
                build_tuple.add_slot(make_slot(TYPE_BIGINT, "bp" + std::to_string(j)));
            }
            if (c.build_string_payload_len > 0) {
                build_tuple.add_slot(make_slot(TYPE_VARCHAR, "bs"));
            }
            build_tuple.build(&table_builder);
        }
        DescriptorTbl* desc_tbl = nullptr;
        RETURN_IF_ERROR(DescriptorTbl::create(_state.get(), &_pool, table_builder.desc_tbl(), &desc_tbl, kChunkSize));
        _probe_desc = std::make_unique<RecordDescriptor>(*desc_tbl, std::vector<TTupleId>{kProbeTupleId});
        _build_desc = std::make_unique<RecordDescriptor>(*desc_tbl, std::vector<TTupleId>{kBuildTupleId});

        // The join outputs every probe column and the build payload. The build keys are stored but not output.
        std::set<SlotId> output_slots;
        const auto& probe_slots = desc_tbl->get_tuple_descriptor(kProbeTupleId)->slots();
        const auto& build_slots = desc_tbl->get_tuple_descriptor(kBuildTupleId)->slots();
        for (size_t i = 0; i < probe_slots.size(); ++i) {
            (i < types.size() ? _slots.probe_keys : _slots.probe_payloads).push_back(probe_slots[i]->id());
            output_slots.insert(probe_slots[i]->id());
        }
        for (size_t i = 0; i < build_slots.size(); ++i) {
            const SlotId id = build_slots[i]->id();
            if (i < types.size()) {
                _slots.build_keys.push_back(id);
                continue;
            }
            if (i < types.size() + c.build_payload_cols) {
                _slots.build_payloads.push_back(id);
            } else {
                _slots.build_str_payload = id;
            }
            output_slots.insert(id);
        }

        for (size_t k = 0; k < types.size(); ++k) {
            _probe_exprs.push_back(_pool.add(new ExprContext(_pool.add(new ColumnRef(probe_slots[k])))));
            _build_exprs.push_back(_pool.add(new ExprContext(_pool.add(new ColumnRef(build_slots[k])))));
        }
        for (auto* ctx : _probe_exprs) {
            RETURN_IF_ERROR(ctx->prepare(_state.get()));
            RETURN_IF_ERROR(ctx->open(_state.get()));
        }
        for (auto* ctx : _build_exprs) {
            RETURN_IF_ERROR(ctx->prepare(_state.get()));
            RETURN_IF_ERROR(ctx->open(_state.get()));
        }

        const auto distribution_mode = TJoinDistributionMode::PARTITIONED;
        _join_node.__set_join_op(TJoinOp::INNER_JOIN);
        _join_node.__set_distribution_mode(distribution_mode);

        _param = std::make_unique<HashJoinerParam>(
                &_pool, _join_node, std::vector<bool>(types.size(), false), _build_exprs, _probe_exprs,
                std::vector<ExprContext*>{}, std::vector<ExprContext*>{}, *_build_desc, *_probe_desc,
                TPlanNodeType::EXCHANGE_NODE, TPlanNodeType::EXCHANGE_NODE, true,
                std::list<RuntimeFilterBuildDescriptor*>{}, output_slots, output_slots,
                static_cast<size_t>(c.num_joiners), distribution_mode, false, c.enable_partition_hash_join, false,
                std::map<SlotId, ExprContext*>{}, TExprOpcode::INVALID_OPCODE, nullptr, nullptr);
        return Status::OK();
    }

    RuntimeState* state() const { return _state.get(); }
    const HashJoinerParam& param() const { return *_param; }
    const JoinSlots& slots() const { return _slots; }

private:
    ObjectPool _pool;
    std::shared_ptr<RuntimeState> _state;
    THashJoinNode _join_node;
    std::unique_ptr<RecordDescriptor> _probe_desc;
    std::unique_ptr<RecordDescriptor> _build_desc;
    std::vector<ExprContext*> _probe_exprs;
    std::vector<ExprContext*> _build_exprs;
    JoinSlots _slots;
    std::unique_ptr<HashJoinerParam> _param;
};

// ---------------------------------------------------------------------------------------------------------------
// One join
// ---------------------------------------------------------------------------------------------------------------

inline int64_t now_ns() {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now().time_since_epoch())
            .count();
}

// Makes the memory tracker see what this thread has allocated so far.
inline void flush_tracked_memory() {
    CurrentThread::current().mem_tracker_ctx_shift();
}

class ScopedMemTracker {
public:
    explicit ScopedMemTracker(MemTracker* tracker) : _prev(CurrentThread::current().set_mem_tracker(tracker)) {}
    ~ScopedMemTracker() { CurrentThread::current().set_mem_tracker(_prev); }

private:
    MemTracker* _prev;
};

// Sums over joiners and over benchmark iterations.
struct JoinStats {
    int64_t append_ns = 0;
    int64_t finish_ns = 0;
    int64_t probe_ns = 0;
    int64_t data_bytes = 0;
    int64_t ht_bytes = 0;
    size_t split_rows = 0;
    size_t merge_rows = 0;
    std::string hash_map_type;

    void add(const JoinStats& other) {
        append_ns += other.append_ns;
        finish_ns += other.finish_ns;
        probe_ns += other.probe_ns;
        data_bytes += other.data_bytes;
        ht_bytes += other.ht_bytes;
        split_rows = std::max(split_rows, other.split_rows);
        merge_rows = std::max(merge_rows, other.merge_rows);
        if (hash_map_type.empty()) {
            hash_map_type = other.hash_map_type;
        }
    }
};

// Reads the counter of the adaptive builder. HashJoinBuilder::visitHt() would create the sub-tables that the builder
// has not created yet. SingleHashJoinBuilder leaves the counter at 0.
int count_tables(HashJoiner* joiner) {
    return std::max(1, static_cast<int>(joiner->build_metrics().partition_nums->value()));
}

// The build side of HashJoinBuildOperator: prepare, push_chunk for every chunk, set_finishing.
Status run_build(const JoinCase& c, const JoinPlan& plan, HashJoiner* joiner, RuntimeProfile* profile,
                 JoinStats* stats) {
    RuntimeState* state = plan.state();
    const int64_t prepare_start = now_ns();
    RETURN_IF_ERROR(joiner->prepare_builder(state, profile));
    stats->append_ns += now_ns() - prepare_start;

    BuildSource source(c, plan.slots());
    size_t rows = 0;
    bool split = false;
    while (source.has_next()) {
        ChunkPtr chunk = source.next();
        stats->data_bytes += chunk->bytes_usage();
        rows += chunk->num_rows();

        const int64_t start = now_ns();
        RETURN_IF_ERROR(joiner->append_chunk_to_ht(state, chunk));
        stats->append_ns += now_ns() - start;

        // The adaptive builder keeps a reference to the chunk while it buffers, and copies the rows otherwise.
        const bool buffered = chunk.use_count() > 1;
        const int tables = count_tables(joiner);
        if (!split && tables > 1 && !buffered) {
            split = true;
            stats->split_rows = rows;
        }
        if (split && tables == 1 && stats->merge_rows == 0) {
            stats->merge_rows = rows;
        }
        chunk.reset();
        flush_tracked_memory();
    }

    const int64_t start = now_ns();
    RETURN_IF_ERROR(joiner->build_ht(state));
    stats->finish_ns += now_ns() - start;
    flush_tracked_memory();
    joiner->enter_probe_phase();

    // The split or the merge may also happen at finish.
    const int tables = count_tables(joiner);
    if (tables > 1 && !split) {
        stats->split_rows = rows;
    }
    if (tables == 1 && split && stats->merge_rows == 0) {
        stats->merge_rows = rows;
    }
    stats->ht_bytes += joiner->hash_join_builder()->ht_mem_usage();
    size_t bucket_size = 0;
    float keys_per_bucket = 0;
    joiner->hash_join_builder()->get_build_info(&bucket_size, &keys_per_bucket, &stats->hash_map_type);

    if (joiner->get_ht_row_count() != c.build_rows) {
        return Status::InternalError("the hash table does not hold all build rows");
    }
    return Status::OK();
}

// The probe side of HashJoinProbeOperator: push_chunk and pull_chunk for every chunk, set_finishing, and
// pull_chunk until the joiner is done.
Status run_probe(const JoinCase& c, const JoinPlan& plan, HashJoiner* joiner, uint64_t seed, JoinStats* stats) {
    RuntimeState* state = plan.state();
    joiner->reference_hash_table(joiner);

    ProbeSource source(c, plan.slots(), seed);
    size_t output_rows = 0;
    while (source.has_next()) {
        ChunkPtr chunk = source.next();

        const int64_t start = now_ns();
        RETURN_IF_ERROR(joiner->push_chunk(state, std::move(chunk)));
        while (joiner->has_output()) {
            ASSIGN_OR_RETURN(auto output, joiner->pull_chunk(state));
            if (output != nullptr) {
                output_rows += output->num_rows();
            }
        }
        stats->probe_ns += now_ns() - start;
        flush_tracked_memory();
    }

    const int64_t start = now_ns();
    RETURN_IF_ERROR(joiner->probe_input_finished(state));
    joiner->enter_post_probe_phase();
    while (!joiner->is_done()) {
        ASSIGN_OR_RETURN(auto output, joiner->pull_chunk(state));
        if (output != nullptr) {
            output_rows += output->num_rows();
        }
    }
    stats->probe_ns += now_ns() - start;
    flush_tracked_memory();

    if (output_rows != source.expected_output_rows()) {
        return Status::InternalError("the join output " + std::to_string(output_rows) + " rows, expected " +
                                     std::to_string(source.expected_output_rows()));
    }
    return Status::OK();
}

// Runs c.num_joiners joiners, each on its own thread and with its own table. The builds start together, and so do the
// probes. Returns the peak of the memory tracker in `peak_bytes`.
Status run_joiners(const JoinCase& c, JoinStats* stats, int64_t* peak_bytes) {
    MemTracker tracker(-1, "hash_join_bench");
    {
        ScopedMemTracker scoped_tracker(&tracker);
        JoinPlan plan;
        RETURN_IF_ERROR(plan.init(c));

        const int num_joiners = c.num_joiners;
        std::barrier start_build(num_joiners);
        std::barrier start_probe(num_joiners);
        std::vector<Status> statuses(num_joiners);
        std::vector<JoinStats> thread_stats(num_joiners);
        std::vector<std::thread> threads;
        for (int t = 0; t < num_joiners; ++t) {
            threads.emplace_back([&, t] {
                ScopedMemTracker thread_tracker(&tracker);
                {
                    RuntimeProfile profile("hash_join_bench");
                    HashJoiner joiner(plan.param());
                    Status st = joiner.prepare_prober(plan.state(), &profile);
                    start_build.arrive_and_wait();
                    if (st.ok()) {
                        st = run_build(c, plan, &joiner, &profile, &thread_stats[t]);
                    }
                    start_probe.arrive_and_wait();
                    if (st.ok()) {
                        st = run_probe(c, plan, &joiner, t + 1, &thread_stats[t]);
                    }
                    statuses[t] = st;
                }
                flush_tracked_memory();
            });
        }
        for (auto& thread : threads) {
            thread.join();
        }
        for (int t = 0; t < num_joiners; ++t) {
            RETURN_IF_ERROR(statuses[t]);
            stats->add(thread_stats[t]);
        }
        flush_tracked_memory();
    }
    *peak_bytes = tracker.peak_consumption();
    return Status::OK();
}

benchmark::Counter bytes_counter(double bytes) {
    return {bytes, benchmark::Counter::kDefaults, benchmark::Counter::OneK::kIs1024};
}

void run_case(benchmark::State& state, const JoinCase& c) {
    JoinStats total;
    int64_t peak_bytes = 0;
    for (auto _ : state) {
        JoinStats stats;
        int64_t run_peak_bytes = 0;
        const Status status = run_joiners(c, &stats, &run_peak_bytes);
        if (!status.ok()) {
            state.SkipWithError(status.to_string().c_str());
            return;
        }
        // The mean time of one joiner.
        state.SetIterationTime((stats.append_ns + stats.finish_ns + stats.probe_ns) * 1e-9 / c.num_joiners);
        total.add(stats);
        peak_bytes = std::max(peak_bytes, run_peak_bytes);
    }

    const double joins = static_cast<double>(state.iterations()) * c.num_joiners;
    const double build_rows = joins * c.build_rows;
    const double probe_rows = joins * c.probe_rows();
    state.counters["append_ns"] = total.append_ns / build_rows;
    state.counters["finish_ns"] = total.finish_ns / build_rows;
    state.counters["probe_ns"] = total.probe_ns / probe_rows;
    state.counters["data_bytes"] = bytes_counter(total.data_bytes / joins);
    state.counters["ht_bytes"] = bytes_counter(total.ht_bytes / joins);
    state.counters["peak_bytes"] = bytes_counter(static_cast<double>(peak_bytes));
    state.counters["split_rows"] = static_cast<double>(total.split_rows);
    state.counters["merge_rows"] = static_cast<double>(total.merge_rows);
    state.SetLabel(total.hash_map_type);
}

// ---------------------------------------------------------------------------------------------------------------
// Cases
// ---------------------------------------------------------------------------------------------------------------

void register_case(const JoinCase& c) {
    benchmark::RegisterBenchmark(case_name(c).c_str(), [c](benchmark::State& state) { run_case(state, c); })
            ->UseManualTime()
            ->Unit(benchmark::kMillisecond);
}

// Registers `c` at every build row count, with enable_partition_hash_join off and on.
void register_at(JoinCase c, const std::vector<size_t>& build_rows) {
    for (size_t rows : build_rows) {
        c.build_rows = rows;
        for (bool enable : {false, true}) {
            c.enable_partition_hash_join = enable;
            register_case(c);
        }
    }
}

// The base case is the defaults of JoinCase. Every line below names the fields in which its cases differ from the base
// case, and the build row counts they run at.
void register_cases() {
    // A small, a medium and a large table. 10 thousand rows stay in the CPU caches, 10 million rows are far larger
    // than them, and 1 million rows lie in between.
    const std::vector<size_t> three_sizes = {10'000, 1'000'000, 10'000'000};
    const std::vector<size_t> two_sizes = {1'000'000, 10'000'000};

    // Build row count.
    register_at({.group = "rows"}, {1'000, 3'000, 10'000, 30'000, 100'000, 300'000, 1'000'000, 3'000'000, 10'000'000,
                                    30'000'000, 100'000'000, 150'000'000, 200'000'000, 300'000'000});

    // Build row count with a 24-byte probe row.
    register_at({.group = "rows_wide_probe", .probe_payload_cols = 2},
                {1'000'000, 3'000'000, 10'000'000, 30'000'000, 100'000'000});

    // Key type.
    register_at({.group = "key", .key_kind = KeyKind::INT}, three_sizes);
    register_at({.group = "key", .key_kind = KeyKind::INT, .dense_keys = true}, three_sizes);
    register_at({.group = "key", .key_kind = KeyKind::BIGINT, .dense_keys = true}, three_sizes);
    register_at({.group = "key", .key_kind = KeyKind::STR12}, three_sizes);
    register_at({.group = "key", .key_kind = KeyKind::STR32}, three_sizes);
    register_at({.group = "key", .key_kind = KeyKind::INT_BIGINT}, three_sizes);
    register_at({.group = "key", .key_kind = KeyKind::BIGINT_STR32}, three_sizes);

    // Payload width.
    register_at({.group = "payload", .build_payload_cols = 0}, three_sizes);
    register_at({.group = "payload", .build_payload_cols = 8}, three_sizes);
    register_at({.group = "payload", .build_string_payload_len = 32}, three_sizes);

    // Match rate.
    register_at({.group = "match", .probe_match_pct = 0}, three_sizes);
    register_at({.group = "match", .probe_match_pct = 50}, three_sizes);

    // Duplicate rate.
    register_at({.group = "duplicate_keys", .build_rows_per_key = 4}, two_sizes);
    register_at({.group = "duplicate_keys", .build_rows_per_key = 16}, two_sizes);

    // Several joiners at the same time, each with its own table. They share the L3 cache and the memory bandwidth,
    // which changes how 16 sub-tables compare with one table.
    register_at({.group = "concurrent_joiners", .num_joiners = 4}, two_sizes);
    register_at({.group = "concurrent_joiners", .num_joiners = 16}, {300'000, 1'000'000, 3'000'000, 10'000'000});
}

MemTracker* g_process_mem_tracker = nullptr;

MemTracker* process_mem_tracker() {
    return g_process_mem_tracker;
}

bool mem_tracker_ready() {
    return true;
}

} // namespace
} // namespace starrocks

int main(int argc, char** argv) {
    using namespace starrocks;

    if (!config::init(nullptr)) {
        return 1;
    }
    CpuInfo::init();
    config::large_memory_alloc_report_threshold = 0;
    g_process_mem_tracker = new MemTracker(-1, "process");
    CurrentThread::set_mem_tracker_source(&mem_tracker_ready, &process_mem_tracker);

    register_cases();

    benchmark::Initialize(&argc, argv);
    if (benchmark::ReportUnrecognizedArguments(argc, argv)) {
        return 1;
    }
    benchmark::AddCustomContext("l2_cache_bytes", std::to_string(CpuInfo::get_l2_cache_size()));
    benchmark::AddCustomContext("l3_cache_bytes", std::to_string(CpuInfo::get_l3_cache_size()));
    benchmark::RunSpecifiedBenchmarks();
    benchmark::Shutdown();
    return 0;
}
