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

#include "common/status.h"
#include "gutil/macros.h"
#include "storage/lake/tablet_metadata.h"
#include "storage/lake/txn_log.h"

namespace starrocks {
class TxnLogPB;
class TabletMetadataPB;
class RowsetMetadataPB;
} // namespace starrocks

namespace starrocks::lake {

class Tablet;

// Does this rowset hold any rows? Neither the rowset-level count nor the segment count alone can
// answer it -- see the definition for why. Callers use it to decide whether an op_write carries
// anything at all.
bool rowset_holds_rows(const RowsetMetadataPB& rowset);

class TxnLogApplier {
public:
    virtual ~TxnLogApplier() = default;

    virtual Status init() { return Status::OK(); }

    virtual Status apply(const TxnLogPB& txn_log) = 0;

    virtual Status apply(const TxnLogVector& txn_logs) = 0;

    virtual Status finish() = 0;

    // Mark this publish iteration as carrying a "no-op apply" — i.e. a txn that
    // produces no rowset changes against the metadata. Used by:
    //   (1) compaction whose txnlog is missing + force_publish=true (legacy
    //       "empty compaction" path),
    //   (2) admin-issued no-op publish (ADMIN SKIP COMMITTED TRANSACTION,
    //       TxnInfoPB.no_op_publish=true), and
    //   (3) compaction whose input rowsets were all replaced
    //       (drop_compaction_with_replaced_inputs).
    // The flag drives downstream PK persistent-index handling in finish() to
    // still load the primary index even when no rowsets changed, so a later
    // real compaction does not skip due to a stale in-memory index.
    void observe_no_op_apply() { _has_no_op_apply = true; }

protected:
    // Drops the compaction in |log| if all of its input rowsets have been replaced in |metadata|; see the
    // definition. Returns whether the compaction was dropped.
    bool drop_compaction_with_replaced_inputs(const Tablet& tablet, const TxnLogPB& log,
                                              const TabletMetadataPB& metadata);

    bool _has_no_op_apply = false;
    bool _skip_write_tablet_metadata = false;
};

// |base_metadata| is the metadata |metadata| was copied from, at the version the publish starts from, or
// null. A primary key tablet takes the delete vectors at that version from |base_metadata| instead of
// reading that version back from storage: for the old segments a write deletes rows from, and to rebuild
// an index that is cold.
// |enable_tablet_write_log| is the table's enable_tablet_write_log property from the publish request: a primary
// key tablet records the index sstables the publish flushes in be_tablet_write_log even when
// config::enable_tablet_write_log is off.
std::unique_ptr<TxnLogApplier> new_txn_log_applier(const Tablet& tablet, MutableTabletMetadataPtr metadata,
                                                   int64_t new_version, bool rebuild_pindex,
                                                   bool skip_write_tablet_metadata,
<<<<<<< HEAD
                                                   TabletMetadataPtr base_metadata = nullptr);
=======
                                                   std::optional<PublishPropertyPBRef> publish_property,
                                                   TabletMetadataPtr base_metadata = nullptr,
                                                   bool enable_tablet_write_log = false);
>>>>>>> 54b6f6c860a... [Enhancement][RB-2332] Support enabling the tablet write log per table (#72583)

} // namespace starrocks::lake
