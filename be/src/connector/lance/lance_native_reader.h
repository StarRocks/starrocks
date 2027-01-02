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

#include <lance_rs_ffi.h>

#include <memory>
#include <optional>
#include <vector>

#include "base/statusor.h"
#include "column/vectorized_fwd.h"
#include "common/object_pool.h"
#include "common/status.h"

namespace arrow {
class RecordBatch;
}
namespace starrocks {
class RuntimeState;
class MemTracker;
class SlotDescriptor;
class TupleDescriptor;
class Expr;
struct TCloudConfiguration;
struct ConvertFuncTree;

// Lance-owned adapter: neither Hive nor other connectors depend on the native reader.
class LanceNativeReader {
public:
    LanceNativeReader();
    virtual ~LanceNativeReader();
    virtual Status open(RuntimeState* state, const TupleDescriptor* tuple, const std::string& uri,
                        const TCloudConfiguration& cloud, std::optional<int32_t> row_source = std::nullopt);
    virtual Status get_next(RuntimeState* state, ChunkPtr* chunk);
    virtual void close();
    int64_t cpu_time_spent() const { return _convert_time_ns; }
    int64_t io_time_spent() const { return _io_time_ns; }

    // Used by the scan adapter and Arrow conversion tests; no load-style row rejection.
    static Status convert_batch(RuntimeState* state, const TupleDescriptor* tuple,
                                const std::shared_ptr<arrow::RecordBatch>& batch, ChunkPtr* chunk);
#ifdef SR_LANCE_HAS_TAKE_ROWS
    static StatusOr<ChunkPtr> take_rows(RuntimeState* state, const std::string& uri, uint64_t version,
                                        const TCloudConfiguration& cloud, const std::vector<uint64_t>& ids,
                                        const std::vector<SlotDescriptor*>& slots);
#endif

private:
    static Status _convert_slots(RuntimeState* state, const std::vector<SlotDescriptor*>& slots,
                                 const std::shared_ptr<arrow::RecordBatch>& batch, ChunkPtr* chunk);
    Status _open_reader(const std::string& dataset_uri, const TCloudConfiguration& cloud);
    Status _next_batch();
    Status _append_batch_to_read_chunk(ChunkPtr* chunk);
    Status _init_read_fields();
    bool _batch_is_exhausted() const;
    void _release_batch();

    RuntimeState* _state = nullptr;
    int _max_chunk_size = 0;
    std::vector<std::string> _field_names;
    std::vector<SlotDescriptor*> _read_slots;
    std::optional<int32_t> _row_source;
    const SlotDescriptor* _source_slot = nullptr;
    std::shared_ptr<MemTracker> _mem_tracker;
    int64_t _batch_bytes = 0;
    SrLanceReader* _reader = nullptr;
    const TupleDescriptor* _tuple = nullptr;
    std::shared_ptr<arrow::RecordBatch> _arrow_batch;
    int64_t _batch_start_idx = 0;
    int64_t _convert_time_ns = 0;
    int64_t _io_time_ns = 0;
};
} // namespace starrocks
