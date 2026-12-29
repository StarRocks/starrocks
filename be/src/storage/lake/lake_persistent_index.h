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

#include <functional>

#include "storage/lake/lake_persistent_index_key_value_merger.h"
#include "storage/lake/lake_persistent_index_parallel_compact_mgr.h"
#include "storage/lake/tablet_metadata.h"
#include "storage/lake/types_fwd.h"
#include "storage/persistent_index.h"
#include "storage/sstable/filter_policy.h"
#include "storage/sstable/table_builder.h"

namespace starrocks {
class TxnLogPB;
class TxnLogPB_OpCompaction;
class ParallelPublishContext;

namespace sstable {
class Iterator;
} // namespace sstable

namespace lake {

class MetaFileBuilder;
class PersistentIndexMemtable;
class PersistentIndexSstable;
class TabletManager;
class PersistentIndexSstableFileset;

// LakePersistentIndex is not thread-safe.
// Caller should take care of the multi-thread safety
class LakePersistentIndex : public PersistentIndex {
public:
    explicit LakePersistentIndex(TabletManager* tablet_mgr, int64_t tablet_id);

    ~LakePersistentIndex();

    DISALLOW_COPY(LakePersistentIndex);

    Status init(const TabletMetadataPtr& metadata);

    // batch get
    // |n|: size of key/value array
    // |keys|: key array as raw buffer
    // |values|: value array for return values
    Status get(size_t n, const Slice* keys, IndexValue* values) override;

    // batch upsert
    // |n|: size of key/value array
    // |keys|: key array as raw buffer
    // |values|: value array
    // |old_values|: return old values for updates, or set to NullValue for inserts
    // |stat|: used for collect statistic
    Status upsert(size_t n, const Slice* keys, const IndexValue* values, IndexValue* old_values, IOStat* stat = nullptr,
                  ParallelPublishContext* ctx = nullptr) override;

    // batch erase
    // |n|: size of key/value array
    // |keys|: key array as raw buffer
    // |old_values|: return old values if key exist, or set to NullValue if not
    // |del_rssid|: rssid stamped for these deletes (rowset_id + op_offset); used as the rebuild point
    Status erase(size_t n, const Slice* keys, IndexValue* old_values, uint32_t del_rssid);

    // Use erase with `del_rssid` instead of this one.
    Status erase(size_t n, const Slice* keys, IndexValue* old_values) override {
        return Status::NotSupported("LakePersistentIndex::erase not supported");
    }

    // Apply a large delete by ingesting the tombstone sstable |del_sst_meta| that was pre-built at import
    // time (PkTabletWriter::flush_del_file), avoiding tombstone accumulation and additional memtable flushes.
    // Flushes the existing memtable first (so the ingested sstable becomes the newest layer), reverse-looks-up
    // each key's rss_rowid into |old_values| for the delete vector, then ingests the sstable stamped with
    // |del_rssid| and |version| (the sstable was written with entry version 0). Cloud-native only.
    //
    // Precondition: |keys| holds no repeated primary key -- one del file is one memtable flush, and
    // MemTable::_sort aggregates duplicate primary keys away before re-sorting by the sort key. Unlike
    // erase(), which resolves a repeat against the tombstone its first occurrence just wrote and so
    // reports it once, this reverse-looks-up every position independently and would report the same
    // rss_rowid once per occurrence, overshooting the delete vector's cardinality at publish.
    Status bulk_erase(size_t n, const Slice* keys, IndexValue* old_values, uint32_t del_rssid,
                      const FileMetaPB& del_sst_meta, const PersistentIndexSstableRangePB& del_sst_range,
                      int64_t version);

    // batch insert delete operations, used when rebuild index.
    // |n|: size of key/value array
    // |keys|: key array as raw buffer
    // |filter| : used for filter keys that need to skip. `True` means need skip.
    // |version|: version of values
    // |del_rssid|: rssid stamped for these deletes (rowset_id + op_offset); used as the rebuild point
    Status replay_erase(size_t n, const Slice* keys, const std::vector<bool>& filter, int64_t version,
                        uint32_t del_rssid);

    // batch replace
    // |n|: size of key/value array
    // |keys|: key array as raw buffer
    // |values|: value array
    // |max_src_rssid|: maximum of rssid array
    // |failed|: return not match rowid
    Status try_replace(size_t n, const Slice* keys, const IndexValue* values, const uint32_t max_src_rssid,
                       std::vector<uint32_t>* failed) override;

    // batch replace without return old values
    // |n|: size of key/value array
    // |keys|: key array as raw buffer
    // |values|: value array
    // |replace_indexes|: The index of the |keys| array that need to replace.
    Status replace(size_t n, const Slice* keys, const IndexValue* values,
                   const std::vector<uint32_t>& replace_indexes) override;

    // batch insert, return error if key already exists
    // |n|: size of key/value array
    // |keys|: key array as raw buffer
    // |values|: value array
    // |version|: version of values
    Status insert(size_t n, const Slice* keys, const IndexValue* values, int64_t version);

    Status ingest_sst(const FileMetaPB& sst_meta, const PersistentIndexSstableRangePB& sst_range, uint32_t rssid,
                      int64_t version, const DelvecPagePB& delvec_page, DelVectorPtr delvec);

    // Serial major compaction, only called by unit tests. It picks sstables from the flattened list, so it can
    // take part of a range-split fileset, and apply_opcompaction then drops the rest of that fileset (issue
    // #84533). Production code must use parallel_major_compact, which always takes whole filesets.
    static Status major_compact(TabletManager* tablet_mgr, const TabletMetadataPtr& metadata, TxnLogPB* txn_log);

    static Status parallel_major_compact(LakePersistentIndexParallelCompactMgr* compact_mgr, TabletManager* tablet_mgr,
                                         const TabletMetadataPtr& metadata, TxnLogPB* txn_log);

    // Whether the index holds a fileset of the input sstables of |op_compaction|.
    bool has_compaction_inputs(const TxnLogPB_OpCompaction& op_compaction) const;

    // Replaces the input sstable filesets of |op_compaction| with its output sstables. If none of the input filesets
    // is in the index (a full replication or an index rebuild replaced them), leaves the index unchanged: sets
    // |*applied| to false and returns OK when |applied| is given, else returns InternalError. Otherwise |*applied|
    // is set to true.
    Status apply_opcompaction(const TabletMetadataPtr& metadata, const TxnLogPB_OpCompaction& op_compaction,
                              bool* applied = nullptr);

    // Write the sstables into |builder|'s metadata. |wait_inflight_flushes|: wait for the async flushes
    // still running and persist them too; the publish passes true when its load rebuilt rows from
    // segments, so those rows are not rebuilt again by the next load.
    Status commit(MetaFileBuilder* builder, int64_t generation_version = 0, bool wait_inflight_flushes = false);

    // |rebuilt|, when given, is set to whether any file had to be rebuilt from segments or del files.
    Status load_from_lake_tablet(TabletManager* tablet_mgr, const TabletMetadataPtr& metadata, int64_t base_version,
                                 const MetaFileBuilder* builder, bool* rebuilt = nullptr);

    size_t memory_usage() const override;

    int32_t current_fileset_index() const { return (int32_t)_sstable_filesets.size() - 1; }

    // During large import, we may have many sst files to ingest and get, so we do parallel compaction to speedup the process.
    StatusOr<AsyncCompactCBPtr> early_sst_compact(lake::LakePersistentIndexParallelCompactMgr* compact_mgr,
                                                  TabletManager* tablet_mgr, const TabletMetadataPtr& metadata,
                                                  int32_t fileset_start_idx);

    static void pick_sstables_for_merge(const PersistentIndexSstableMetaPB& sstable_meta,
                                        std::vector<PersistentIndexSstablePB>* sstables, bool* merge_base_level);

    // Assign the generation version (PersistentIndexSstablePB.generation_version) to each
    // sstable in |new_meta|: a sstable that already carries a non-zero value is left
    // untouched; a file present in |prev_meta| keeps its recorded value (a legacy 0 stays 0,
    // so lake vacuum retention treats it conservatively); a file absent from |prev_meta| is
    // new this publish and is stamped with |generation_version|.
    static void assign_generation_versions(PersistentIndexSstableMetaPB* new_meta,
                                           const PersistentIndexSstableMetaPB& prev_meta, int64_t generation_version);

    // Check if this rowset need to rebuild, return `True` means need to rebuild this rowset.
    static bool needs_rowset_rebuild(const RowsetMetadataPB& rowset, uint32_t rebuild_rss_id);

    // Return the {file_cnt, row_cnt} that need to rebuild in a single rowset traversal.
    static std::pair<size_t, int64_t> need_rebuild_counts(const TabletMetadataPB& metadata,
                                                          const PersistentIndexSstableMetaPB& sstable_meta);

    Status flush_memtable(bool force = false);

    Status sync_flush_all_memtables(int64_t wait_timeout_us);

    // Publish-phase SST flush stats tracking
    void reset_publish_sst_stats() {
        _publish_sst_flush_count = 0;
        _publish_sst_flush_bytes = 0;
    }
    int32_t publish_sst_flush_count() const { return _publish_sst_flush_count; }
    int64_t publish_sst_flush_bytes() const { return _publish_sst_flush_bytes; }

private:
    // Open all SSTables in parallel using thread pool.
    // Returns opened SSTables in the same order as sstable_meta.sstables().
    static StatusOr<std::vector<PersistentIndexSstableUniquePtr>> _open_sstables_parallel(
            const PersistentIndexSstableMetaPB& sstable_meta, TabletManager* tablet_mgr, int64_t tablet_id,
            Cache* cache, const TabletMetadataPtr& metadata);

    bool is_memtable_full() const;

    // Whether a reload that has to rebuild |file_cnt| files and |row_cnt| rows is costly enough
    // that commit() should flush the memtable rather than leave those rows to the next load.
    static bool too_many_rebuild(size_t file_cnt, int64_t row_cnt);

    // Merge the sstables of the async flushes that have finished, oldest first, stopping at the
    // first one still running. Never waits.
    Status _merge_finished_flushes();

    // Wait for every async flush and merge its sstable.
    Status _wait_inactive_flushes(int64_t wait_timeout_us);

    // The sstable metadata of _sstable_filesets, oldest first.
    Status _dump_sstable_meta(PersistentIndexSstableMetaPB* sstable_meta) const;

    // batch get
    // |n|: size of key/value array
    // |keys|: key array as raw buffer
    // |values|: value array
    // |key_indexes|: the indexes of keys. If a key is found, its index will be erased.
    // |version|: version of values
    Status get_from_sstables(size_t n, const Slice* keys, IndexValue* values, KeyIndexSet* key_indexes,
                             int64_t version) const;

    Status get_from_inactive_memtables(size_t n, const Slice* keys, IndexValue* values, KeyIndexSet* key_indexes,
                                       int64_t version) const;

    // Reverse-look up |num_tasks| subsets of positions from the inactive memtables + sstables into
    // |old_values|, fanning out on pk_index_execution_thread_pool when |parallel_worthwhile|, else serial.
    // |make_subset(i)| yields task i's key indexes and is invoked inside the task, so a caller iterating a
    // contiguous range never materializes one giant KeyIndexSet. Shared by erase() and bulk_erase().
    Status parallel_reverse_lookup(size_t n, const Slice* keys, IndexValue* old_values, size_t num_tasks,
                                   const std::function<KeyIndexSet(size_t)>& make_subset, bool parallel_worthwhile);

    // rebuild delete operation from rowset.
    Status load_dels(const RowsetPtr& rowset, const Schema& pkey_schema, int64_t rowset_version);

    static void set_difference(KeyIndexSet* key_indexes, const KeyIndexSet& found_key_indexes);

    // get sstable's iterator that need to compact and modify txn_log
    static Status prepare_merging_iterator(TabletManager* tablet_mgr, const TabletMetadataPtr& metadata,
                                           TxnLogPB* txn_log,
                                           std::vector<std::shared_ptr<PersistentIndexSstable>>* merging_sstables,
                                           std::unique_ptr<sstable::Iterator>* merging_iter_ptr, bool* merge_base_level,
                                           bool* contain_shared_sstables);

    static StatusOr<std::vector<KeyValueMerger::KeyValueMergerOutput>> merge_sstables(
            std::unique_ptr<sstable::Iterator> iter_ptr, bool base_level_merge, TabletManager* tablet_mgr,
            const TabletMetadataPtr& metadata, bool contain_shared_sstables);

    Status merge_sstable_into_fileset(std::unique_ptr<PersistentIndexSstable>& sstable);

private:
    std::shared_ptr<PersistentIndexMemtable> _memtable;
    std::vector<std::shared_ptr<PersistentIndexMemtable>> _inactive_memtables;
    TabletManager* _tablet_mgr{nullptr};
    int64_t _tablet_id{0};
    // Collection of sstable fileset, from old to new.
    std::vector<std::unique_ptr<PersistentIndexSstableFileset>> _sstable_filesets;

    // Counters for SST files flushed during publish phase
    int32_t _publish_sst_flush_count{0};
    int64_t _publish_sst_flush_bytes{0};
};

} // namespace lake
} // namespace starrocks
