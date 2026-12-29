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

#include <string>
#include <unordered_map>

#include "storage/lake/lake_persistent_index_parallel_compact_mgr.h"
#include "storage/lake/tablet_metadata.h"
#include "storage/lake/types_fwd.h"
#include "storage/primary_index.h"

namespace starrocks {

class ParallelPublishContext;

namespace lake {

class Tablet;
class MetaFileBuilder;
class TabletManager;
class LakePersistentIndexParallelCompactMgr;
class SegmentPKIterator;

class LakePrimaryIndex : public PrimaryIndex {
public:
    LakePrimaryIndex() : PrimaryIndex() {}
    ~LakePrimaryIndex() override;

    // Fetch all primary keys from the tablet associated with this index into memory
    // to build a hash index.
    //
    // [thread-safe]
    //
    // |rebuilt|, when given, is set to whether this call loaded a cloud-native index and rebuilt rows
    // from segments; false when the index was already loaded.
    Status lake_load(TabletManager* tablet_mgr, const TabletMetadataPtr& metadata, int64_t base_version,
                     const MetaFileBuilder* builder, bool* rebuilt = nullptr);

    bool is_load(int64_t base_version);

    int64_t data_version() const { return _data_version; }
    void update_data_version(int64_t version) { _data_version = version; }

    std::unique_ptr<std::lock_guard<std::shared_timed_mutex>> fetch_guard() {
        return std::make_unique<std::lock_guard<std::shared_timed_mutex>>(_mutex);
    }

    std::unique_ptr<std::lock_guard<std::shared_timed_mutex>> try_fetch_guard() {
        if (_mutex.try_lock()) {
            return std::make_unique<std::lock_guard<std::shared_timed_mutex>>(_mutex, std::adopt_lock);
        }
        return nullptr;
    }

    std::shared_timed_mutex* get_index_lock() { return &_mutex; }

    void set_enable_persistent_index(bool enable_persistent_index) {
        _enable_persistent_index = enable_persistent_index;
    }

    // |applied| as in LakePersistentIndex::apply_opcompaction; left untouched when there is no persistent index.
    Status apply_opcompaction(const TabletMetadataPtr& metadata, const TxnLogPB_OpCompaction& op_compaction,
                              bool* applied = nullptr);

    // As LakePersistentIndex::has_compaction_inputs. True without a cloud-native persistent index, which keeps no
    // sstables.
    bool has_compaction_inputs(const TxnLogPB_OpCompaction& op_compaction) const;

    // |wait_inflight_flushes|: see LakePersistentIndex::commit().
    Status commit(const TabletMetadataPtr& metadata, MetaFileBuilder* builder, int64_t generation_version = 0,
                  bool wait_inflight_flushes = false);

    // Force any in-memory memtables of the cloud-native persistent index to
    // be flushed into sstables on shared storage. A no-op for LOCAL /
    // in-memory index types. Used by the reshard flush path where the
    // default commit()'s heuristic flush is not sufficient.
    Status sync_flush_persistent_index(int64_t wait_timeout_us);

    Status ingest_sst(const FileMetaPB& sst_meta, const PersistentIndexSstableRangePB& sst_range, uint32_t rssid,
                      int64_t version, const DelvecPagePB& delvec_page, DelVectorPtr delvec);

    double get_local_pk_index_write_amp_score();

    void set_local_pk_index_write_amp_score(double score);

    // This function is used for handling delete operation in cloud native PK table.
    // It is different from another pk index implementation (such as in-memory index or local persistent index),
    // because it need `rowset_id` to setup the rebuild point.
    //
    // |metadata| Used to decide the index type.
    //
    // |key_col| contains the *encoded* primary keys to be deleted from this index.
    // The position of deleted keys will be appended into |new_deletes|.
    //
    // |del_rssid| rssid stamped for these deletes (rowset_id + op_offset). Used as the rebuild point
    // (cloud native index only).
    Status erase(const TabletMetadataPtr& metadata, const Column& pks, DeletesMap* deletes, uint32_t del_rssid);

    // Same as erase(), but applies the delete by ingesting the tombstone sstable |del_sst_meta| that was
    // pre-built at import time, instead of accumulating every tombstone in the memtable and triggering
    // additional flushes. |pks| still supplies the keys reverse-looked-up to build the delete vector; that
    // lookup can run in parallel in both erase paths. Cloud-native index only.
    Status bulk_erase(const TabletMetadataPtr& metadata, const Column& pks, DeletesMap* deletes, uint32_t del_rssid,
                      const FileMetaPB& del_sst_meta, const PersistentIndexSstableRangePB& del_sst_range,
                      int64_t version);

    int32_t current_fileset_index() const;

    StatusOr<AsyncCompactCBPtr> early_sst_compact(LakePersistentIndexParallelCompactMgr* compact_mgr,
                                                  TabletManager* tablet_mgr, const TabletMetadataPtr& metadata,
                                                  int32_t fileset_start_idx);

    // This function could be called in cloud native persistent index only.
    Status parallel_get(ThreadPoolToken* token, SegmentPKIterator* segment_pk_iterator, DeletesMap* new_deletes);

    // Parallel query of PK index to retrieve rss_rowids for all segments at once.
    // Submits chunks from all segments to a single shared thread pool token, enabling
    // cross-segment parallelism. Each rss_rowids[i] = (rssid << 32 | rowid) for the
    // i-th primary key, or NullIndexValue if the key doesn't exist.
    // Used by column mode partial update to build the update-row-to-source-row mapping.
    // To learn each segment's physical rowid base (range_start), call
    // SegmentPKIterator::physical_rowid_base() on the iterator after this returns.
    Status batch_parallel_get_rss_rowids(ThreadPoolToken* token,
                                         std::vector<std::unique_ptr<SegmentPKIterator>>& pk_iters,
                                         std::vector<std::vector<uint64_t>>* rss_rowids_per_segment);

    // This function will be called when parallel upsert happens.
    // The process flow of parallel upsert is:
    // 1. upsert into memtable. (serialize)
    // 2. parallel get from inactive memtables and sstables. (parallel)
    // 3. Call `flush_memtable`, and flush memtable into sstable when memtable is full. (serialize)
    Status parallel_upsert(ThreadPoolToken* token, uint32_t rssid, SegmentPKIterator* segment_pk_iterator,
                           DeletesMap* new_deletes);

    // Flush memtable data into sstable.
    Status flush_memtable(bool force = false);

    // Publish-phase SST flush stats (for cloud native persistent index)
    void reset_publish_sst_stats();
    int32_t publish_sst_flush_count() const;
    int64_t publish_sst_flush_bytes() const;

private:
    Status _do_lake_load(TabletManager* tablet_mgr, const TabletMetadataPtr& metadata, int64_t base_version,
                         const MetaFileBuilder* builder, bool* rebuilt);

private:
    // We don't support multi version in PrimaryIndex yet, but we will record latest data version for some checking
    int64_t _data_version = 0;
    // make sure at most 1 thread is read or write primary index
    std::shared_timed_mutex _mutex;
    bool _enable_persistent_index = false;
};

} // namespace lake
} // namespace starrocks
