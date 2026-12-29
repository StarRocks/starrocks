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

#include <memory>
#include <vector>

#include "base/status.h"
#include "common/object_pool.h"
#include "runtime/descriptors.h"
#include "runtime/runtime_state_fwd.h"
#include "storage_primitive/chunk_iterator.h"
#include "storage_primitive/range.h"
#include "storage_primitive/rowid_types.h"

namespace starrocks {

namespace io {
class CacheWarmHandle;
}
class GlobalLateMaterilizationContext;
class LookUpTabletAdaptor {
public:
    LookUpTabletAdaptor() = default;
    virtual ~LookUpTabletAdaptor() = default;

    virtual Status init(int64_t tablet_id) = 0;
    virtual Status capture(GlobalLateMaterilizationContext* glm_ctx) = 0;

    virtual Status init_schema(RuntimeState* state) = 0;

    virtual Status init_access_path(RuntimeState* state, ObjectPool* pool) = 0;

    virtual Status init_global_dicts(RuntimeState* state, ObjectPool* pool,
                                     const std::vector<SlotDescriptor*>& slots) = 0;
    virtual Status init_read_columns(const std::vector<SlotDescriptor*>& slots) = 0;

    using ChunkIteratorPtr = std::shared_ptr<ChunkIterator>;
    virtual StatusOr<ChunkIteratorPtr> get_iterator(int64_t rssid, SparseRange<rowid_t> row_id_range) = 0;

    // Whether warm() starts any fill, so that the caller may warm every segment before reading any of them.
    virtual bool warms_index_pages() const { return false; }
    // Starts filling the cache with the index pages a read of the read columns at |rssid| needs first, without waiting
    // for them, and appends the handles of the fills to |handles|, which the caller keeps until the read is done.
    virtual void warm(int64_t rssid, std::vector<std::shared_ptr<io::CacheWarmHandle>>* handles) {}
    // Once every warm() has been asked for: starts filling the cache with the pages that hold |rows| of the read columns
    // at |rssid|, without waiting for them, and appends the handles of the fills to |handles|.
    virtual void warm_rows(int64_t rssid, const SparseRange<rowid_t>& rows,
                           std::vector<std::shared_ptr<io::CacheWarmHandle>>* handles) {}
};

using LookUpTabletAdaptorPtr = std::unique_ptr<LookUpTabletAdaptor>;

StatusOr<LookUpTabletAdaptorPtr> create_look_up_tablet_adaptor(RowPositionDescriptor::Type type);

} // namespace starrocks
