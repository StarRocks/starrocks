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

#include <condition_variable>
#include <memory>
#include <mutex>
#include <string>

#include "base/phmap/btree.h"
#include "common/thread/threadpool.h"
#include "fs/remote_read_context.h"
#include "storage/lake/types_fwd.h"
#include "storage/persistent_index.h"
#include "storage/sstable/key_dict.h"

namespace starrocks::lake {

class TabletManager;
class PersistentIndexSstable;

// Allocator that adds the bytes of every allocation to a counter. PersistentIndexMemtable gives it to its btree,
// so it knows the btree's node memory without btree_map::bytes_used(), which walks every node.
template <typename T>
class ByteCountingAllocator {
public:
    using value_type = T;

    explicit ByteCountingAllocator(int64_t* bytes) : _bytes(bytes) {}
    template <typename U>
    ByteCountingAllocator(const ByteCountingAllocator<U>& other) : _bytes(other._bytes) {}

    T* allocate(size_t n) {
        T* p = std::allocator<T>().allocate(n);
        *_bytes += n * sizeof(T);
        return p;
    }
    void deallocate(T* p, size_t n) {
        std::allocator<T>().deallocate(p, n);
        *_bytes -= n * sizeof(T);
    }

    template <typename U>
    bool operator==(const ByteCountingAllocator<U>& other) const {
        return _bytes == other._bytes;
    }
    template <typename U>
    bool operator!=(const ByteCountingAllocator<U>& other) const {
        return _bytes != other._bytes;
    }

private:
    template <typename U>
    friend class ByteCountingAllocator;
    int64_t* _bytes;
};

using PersistentIndexMemtableMap =
        phmap::btree_map<std::string, IndexValueWithVer, std::less<>,
                         ByteCountingAllocator<phmap::priv::Pair<const std::string, IndexValueWithVer>>>;

// PersistentIndexMemtable is an in-memory index for persistent index.
// It supports upsert/insert/erase/replace/get operations.
// That this class can be submitted to a thread pool for async flush,
// after flush finish, we can get sstable via `release_sstable()`.
// E.g.
// PersistentIndexMemtable memtable;
// thread_pool->submit(&memtable); // async flush
// ...
// RETURN_IF_ERROR(memtable.flush_status()); // check flush status
// auto sstable = memtable.release_sstable(); // get sstable after flush finish
class PersistentIndexMemtable : public Runnable {
public:
    PersistentIndexMemtable(TabletManager* tablet_mgr = nullptr, int64_t tablet_id = 0, uint64_t max_rss_rowid = 0);
    ~PersistentIndexMemtable() override;
    // |version|: version of index values
    Status upsert(size_t n, const Slice* keys, const IndexValue* values, IndexValue* old_values,
                  KeyIndexSet* not_founds, size_t* num_found, int64_t version);

    // |version|: version of index values
    Status insert(size_t n, const Slice* keys, const IndexValue* values, int64_t version);

    // |version|: version of index values
    // |del_rssid|: rssid stamped for these deletes (rowset_id + op_offset); used as the rebuild point
    Status erase(size_t n, const Slice* keys, IndexValue* old_values, KeyIndexSet* not_founds, size_t* num_found,
                 int64_t version, uint32_t del_rssid);

    // Erase from index, used when rebuild index.
    // |n| : key count
    // |keys| : key array as raw buffer
    // |filter| : used for filter keys that need to skip. `True` means need skip.
    // |version|: version of index values
    // |del_rssid|: rssid stamped for these deletes (rowset_id + op_offset); used as the rebuild point
    Status erase_with_filter(size_t n, const Slice* keys, const std::vector<bool>& filter, int64_t version,
                             uint32_t del_rssid);

    // |version|: version of index values
    Status replace(const Slice* keys, const IndexValue* values, const std::vector<size_t>& replace_idxes,
                   int64_t version);

    // |version|: version of index values
    Status get(size_t n, const Slice* keys, IndexValue* values, KeyIndexSet* not_founds, int64_t version) const;

    // batch get
    // |keys|: key array as raw buffer
    // |values|: value array
    // |key_indexes|: the indexes of keys to be found.
    // |found_key_indexes|: return the found indexes of keys.
    // |version|: version of values
    Status get(const Slice* keys, IndexValue* values, const KeyIndexSet& key_indexes, KeyIndexSet* found_key_indexes,
               int64_t version) const;

    size_t memory_usage() const;

    Status flush();

    void advance_max_rss_rowid(uint64_t max_rss_rowid);

    void clear();

    const uint64_t max_rss_rowid() const { return _max_rss_rowid; }

    bool empty() const { return _map.size() == 0; }

    std::unique_ptr<PersistentIndexSstable> release_sstable();

    // Layout of the keys, so that the flushed sstable can dictionary encode them (see pk_index_key_layout()).
    // Set before the memtable is flushed.
    void set_key_layout(std::shared_ptr<const sstable::KeyLayout> key_layout) { _key_layout = std::move(key_layout); }

    // Remote read context of an async flush (run()), which runs on a thread of its own. Set before submitting.
    void set_flush_remote_read(const RemoteReadContext& ctx) { _flush_remote_read = ctx; }

    void run() override;

    void cancel() override;

    Status flush_status() const;

    // Block until async flush (`run()`) or `cancel()` has published a result, or |timeout_us|
    // elapses. OK means `release_sstable()` can take the SST. A memtable that was flushed
    // synchronously before being queued as inactive returns immediately.
    Status wait_for_flush(int64_t timeout_us);

private:
    Status flush(WritableFile* wf, uint64_t* filesize, PersistentIndexSstableRangePB* range_pb);
    static void update_index_value(IndexValueWithVer* index_value_info, int64_t version, const IndexValue& value);

private:
    // Bytes of the btree nodes of _map, kept by its allocator. Declared before _map, which frees its nodes into
    // it on destruction.
    int64_t _node_bytes{0};
    // The size can be up to 230K. The performance of std::map may be poor.
    PersistentIndexMemtableMap _map{std::less<>(), PersistentIndexMemtableMap::allocator_type(&_node_bytes)};
    int64_t _keys_heap_size{0};
    TabletManager* _tablet_mgr{nullptr};
    int64_t _tablet_id{0};
    uint64_t _max_rss_rowid{0};
    // sstable generated after flush
    std::unique_ptr<PersistentIndexSstable> _sstable;
    // flush status
    Status _flush_status = Status::OK();
    // flush state mutex
    mutable std::mutex _flush_mutex;
    std::condition_variable _flush_cv;
    RemoteReadContext _flush_remote_read;
    std::shared_ptr<const sstable::KeyLayout> _key_layout;
};

} // namespace starrocks::lake
