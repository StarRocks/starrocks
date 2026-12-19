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

#include <arrow/memory_pool.h>
#include <cctz/time_zone.h>

#include <cstdint>
#include <functional>
#include <memory>
#include <vector>

#include "common/status.h"

namespace arrow {
class RecordBatch;
class Schema;
} // namespace arrow

namespace starrocks {
class Chunk;
class OdpsTableDescriptor;
class SlotDescriptor;
class Slice;

// One converter per scan projection. Descriptors and the Arrow pool are borrowed from the scanner.
// Bind on the first nonempty batch and rebuild only when the Arrow schema changes.
class OdpsArrowConverter {
public:
    explicit OdpsArrowConverter(std::vector<SlotDescriptor*> slots, const OdpsTableDescriptor* table = nullptr,
                                cctz::time_zone timezone = cctz::utc_time_zone(),
                                arrow::MemoryPool* pool = arrow::default_memory_pool());
    ~OdpsArrowConverter();
    OdpsArrowConverter(const OdpsArrowConverter&) = delete;
    OdpsArrowConverter& operator=(const OdpsArrowConverter&) = delete;

    Status convert(const arrow::RecordBatch& batch, int64_t offset, int64_t rows, Chunk* chunk,
                   const std::function<bool()>& cancelled = {});
    int64_t scratch_bytes() const;

private:
    struct ColumnBinding;
    Status bind_columns(const arrow::Schema& schema, const Chunk& chunk);

    const std::vector<SlotDescriptor*> _slots;
    const OdpsTableDescriptor* const _table;
    const cctz::time_zone _timezone;
    arrow::MemoryPool* const _pool;
    std::vector<ColumnBinding> _bindings;
    std::vector<Slice> _dictionary_slices; // Shared scratch across string columns, empty between appends.
    std::shared_ptr<arrow::Schema> _schema;
};

} // namespace starrocks
