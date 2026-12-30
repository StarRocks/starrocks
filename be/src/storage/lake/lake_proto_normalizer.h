// Copyright 2021-present StarRocks, Inc. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#pragma once

// Bridge between the canonical structured fields (RowsetMetadataPB.segment_metas[],
// OpWrite.dels_meta[] / rewrite_segments_meta[]) and the deprecated legacy parallel
// arrays (deprecated_segments / deprecated_segment_size / ... / deprecated_dels / ...).
//
// These free functions are invoked at the lake metadata load/save choke points in
// TabletManager:
//   - AFTER LOAD: back-fill segment_metas / *_meta from the legacy arrays for old
//     rowsets written by a pre-feature BE, so the migrated readers (which only look
//     at segment_metas) work on pre-upgrade on-disk data.
//   - BEFORE SAVE: fill the legacy arrays from segment_metas / *_meta so a BE that is
//     rolled back to a pre-feature version can still read every segment. (Phase 2 will
//     gate the dual-write off once rollback below this version is unsupported.)

#include "common/status.h"
#include "gen_cpp/lake_types.pb.h"

namespace starrocks::lake {

// Walk every nested RowsetMetadataPB / OpWrite carrier in a TabletMetadataPB or TxnLogPB
// and normalize it. After-load merges the legacy arrays into the structured fields (structured
// wins, except for a segment that a pre-feature BE changed after a newer BE wrote it; never
// errors). Before-save rebuilds the legacy arrays from the structured fields; it
// returns an error if it cannot do so without losing data: Corruption on a mix of bundled and
// standalone segments, or when un-normalized input (legacy arrays longer than the structured
// fields, i.e. after-load was skipped) would otherwise be silently truncated.
void normalize_tablet_metadata_after_load(TabletMetadataPB* tablet_metadata);

// Force the cloud-native persistent index for shared-data primary-key tablets. Normally
// invoked via normalize_tablet_metadata_after_load(), but the bundle-metadata path must
// call it separately after restoring the (bundle-stripped) schema, because keys_type() is
// not yet known when the generic after-load hook runs.
void force_cloud_native_pk_persistent_index(TabletMetadataPB* tablet_metadata);
Status normalize_tablet_metadata_before_save(TabletMetadataPB* tablet_metadata);

void normalize_txn_log_after_load(TxnLogPB* txn_log);
Status normalize_txn_log_before_save(TxnLogPB* txn_log);

// Lower-level entrypoints, exposed for targeted callers and unit tests.
void normalize_rowset_after_load(RowsetMetadataPB* rowset_metadata);
Status normalize_rowset_before_save(RowsetMetadataPB* rowset_metadata);
void normalize_op_write_after_load(TxnLogPB::OpWrite* op_write);
Status normalize_op_write_before_save(TxnLogPB::OpWrite* op_write);

// A writer bundles a segment only when it is the one segment written at end of stream, so a rowset
// merged from several writers' output (e.g. the statements of a multi-statement transaction) can
// hold both bundled and standalone segments, which normalize_rowset_before_save refuses. A standalone
// segment file is exactly a bundle holding one slice at offset 0, so once any segment of the rowset is
// bundled this gives every standalone segment bundle_file_offset 0: the same bytes, readable on every
// BE version through the legacy all-or-nothing offsets array. The synthetic flag lets physical-file
// operations distinguish these standalone objects from true bundles. A segment without a size is left
// as it is, since a slice is read as [offset, offset + size).
void give_standalone_segments_a_bundle_offset(RowsetMetadataPB* rowset_metadata);

// An offset selects a readable slice. Only a non-synthetic offset also identifies a physical
// bundle file whose slices may belong to other tablets or use distinct encryption keys.
inline bool is_physical_bundle_segment(const SegmentMetadataPB& segment_meta) {
    return segment_meta.has_bundle_file_offset() && !segment_meta.synthetic_bundle_file_offset();
}

} // namespace starrocks::lake
