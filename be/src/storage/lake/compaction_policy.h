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

#include <unordered_set>
#include <vector>

#include "common/statusor.h"
#include "gen_cpp/lake_service.pb.h"
#include "storage/compaction_utils.h"

namespace starrocks {
class TabletMetadataPB;
}

namespace starrocks::lake {

class Rowset;
using RowsetPtr = std::shared_ptr<Rowset>;
class CompactionPolicy;
using CompactionPolicyPtr = std::shared_ptr<CompactionPolicy>;
class TabletManager;

// Compaction policy for lake tablet
class CompactionPolicy {
public:
    virtual ~CompactionPolicy();

    virtual StatusOr<std::vector<RowsetPtr>> pick_rowsets() = 0;

    // Autonomous compaction extension. Pick rowsets honoring two constraints:
    //   1. excluded_rowset_ids: rowsets currently held by either an in-flight task
    //      (running_inputs) or a pending CompactionResultPB (pending_inputs); must
    //      not be selected so that overlapping subtasks don't collide.
    //   2. max_input_bytes: total input size of returned rowsets must not exceed
    //      this cap (<= 0 means unlimited). Lets a large tablet split into multiple
    //      compaction tasks driven by LakeCompactionManager.
    // Default implementation calls pick_rowsets() and post-filters; subclasses may
    // override for an integrated, score-aware selection.
    virtual StatusOr<std::vector<RowsetPtr>> pick_rowsets_with_limit(
            const std::unordered_set<uint32_t>& excluded_rowset_ids, int64_t max_input_bytes);

    virtual StatusOr<CompactionAlgorithm> choose_compaction_algorithm(const std::vector<RowsetPtr>& rowsets);

    static StatusOr<CompactionPolicyPtr> create(TabletManager* tablet_mgr,
                                                std::shared_ptr<const TabletMetadataPB> tablet_metadata,
                                                bool force_base_compaction, bool is_unshare = false,
                                                bool allow_base_compaction = true);

    // The pick of this policy's kind among the rowsets of its tablet from position |first| on, as if the tablet held
    // only those. Autonomous compaction uses it to compact the rowsets after those an unpublished result or a running
    // task holds. Never a base compaction. The returned rowsets belong to this policy's metadata: Rowset::index() is
    // their position in the whole tablet, which compaction readers key delete predicates by.
    StatusOr<std::vector<RowsetPtr>> pick_rowsets_from(int first);

    // A policy of the same kind on |tablet_metadata|, which holds the newest rowsets of this policy's tablet; it never
    // picks a base compaction, the first rowset it sees not being the first rowset of the tablet.
    virtual StatusOr<CompactionPolicyPtr> create_for(std::shared_ptr<const TabletMetadataPB> tablet_metadata) const;

    // Whether a compaction asked for with `is_unshare` runs as UNSHARE on this tablet. ALTER TABLE ... COMPACT asks
    // every tablet of a range primary-key partition for UNSHARE together with a forced base compaction, and a tablet
    // that holds nothing an UNSHARE would rewrite runs that manual compaction instead. A split's own UNSHARE does not
    // force a base compaction and always runs as UNSHARE.
    static StatusOr<bool> runs_as_unshare(const TabletMetadataPB& metadata, bool is_unshare,
                                          bool force_base_compaction);

    bool picked_base_compaction() const { return _picked_base_compaction; }

    static bool is_real_time_compaction_strategy(const std::shared_ptr<const TabletMetadataPB>& metadata);

protected:
    explicit CompactionPolicy(TabletManager* tablet_mgr, std::shared_ptr<const TabletMetadataPB> tablet_metadata,
                              bool force_base_compaction, bool allow_base_compaction = true)
            : _tablet_mgr(tablet_mgr),
              _tablet_metadata(std::move(tablet_metadata)),
              _force_base_compaction(force_base_compaction),
              _request_allows_base_compaction(allow_base_compaction) {
        CHECK(_tablet_mgr != nullptr) << "tablet_mgr is null";
        CHECK(_tablet_metadata != nullptr) << "tablet metadata is null";
    }

    TabletManager* _tablet_mgr;
    std::shared_ptr<const TabletMetadataPB> _tablet_metadata;
    bool _force_base_compaction;
    bool _request_allows_base_compaction;
    bool _picked_base_compaction = false;

    bool base_compaction_allowed() const;
};

double compaction_score(TabletManager* tablet_mgr, const std::shared_ptr<const TabletMetadataPB>& metadata);

} // namespace starrocks::lake
