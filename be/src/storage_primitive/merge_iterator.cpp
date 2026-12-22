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

#include "storage_primitive/merge_iterator.h"

#include <algorithm>
#include <atomic>
#include <climits>
#include <condition_variable>
#include <future>
#include <memory>
#include <mutex>
#include <queue>
#include <vector>

#include "base/time/time.h"
#include "base/utility/defer_op.h"
#include "column/chunk.h"
#include "column/chunk_factory.h"
#include "column/nullable_column.h"
#include "column/sorting/sorting.h"
#include "common/config_compaction_fwd.h"
#include "common/logging.h"
#include "common/thread/threadpool.h"
#include "gutil/strings/substitute.h"
#include "runtime/current_thread.h"
#include "storage_primitive/storage_stats.h"

namespace starrocks {

// Compare the row of index |m| in |lhs|, with the row of index |n| in |rhs|.
// The `compare_at` result is multiplied by `sort_order`, so the null hint must be `null_first`, which already
// carries the `sort_order` factor. Using `nan_direction()` here would cancel that factor out and place the NULLs
// at the opposite end of a descending run, disagreeing with how the runs themselves were sorted.
inline int compare_column(const ColumnPtr& lc, size_t m, const ColumnPtr& rc, size_t n, const SortDesc* sort_desc) {
    int sort_order = 1;
    int null_first = -1;
    if (sort_desc) {
        sort_order = sort_desc->sort_order;
        null_first = sort_desc->null_first;
    }
    return lc->compare_at(m, n, *rc, null_first) * sort_order;
}

// Compare the row of index |m| in |lhs|, with the row of index |n| in |rhs|.
inline int compare_chunk(size_t key_columns, const std::vector<uint32_t>& sort_key_idxes,
                         const std::shared_ptr<SortDescs>& sort_descs, const Chunk& lhs, size_t m, const Chunk& rhs,
                         size_t n, const std::string& merge_condition) {
    for (size_t pos = 0; pos < sort_key_idxes.size(); ++pos) {
        uint32_t sort_key_idx = sort_key_idxes[pos];
        const ColumnPtr& lc = lhs.get_column_by_index(sort_key_idx);
        const ColumnPtr& rc = rhs.get_column_by_index(sort_key_idx);
        SortDesc* sort_desc = nullptr;
        if (sort_descs && pos < sort_descs->descs.size()) {
            sort_desc = &sort_descs->descs[pos];
        }
        if (int r = compare_column(lc, m, rc, n, sort_desc); r != 0) {
            return r;
        }
    }

    // we append merge_condition into schema in rowset writer, so here we use key_columns as
    // update condition column index
    if (!merge_condition.empty() && lhs.columns().size() > key_columns) {
        const ColumnPtr& lc = lhs.get_column_by_index(key_columns);
        const ColumnPtr& rc = rhs.get_column_by_index(key_columns);
        if (int r = compare_column(lc, m, rc, n, nullptr); r != 0) {
            return r;
        }
    }

    return 0;
}

// MergingChunk contains a chunk for merge and an index of compared row.
class MergingChunk {
public:
    MergingChunk() = default;
    explicit MergingChunk(Chunk* chunk) : _chunk(chunk) {}

    size_t compared_row() const { return _compared_row; }

    void advance(size_t row) { _compared_row += row; }

    size_t remaining_rows() const { return _chunk->num_rows() - _compared_row; }

protected:
    friend class MaskMergeIterator;

    Chunk* _chunk = nullptr;
    // use uint16_t for better heap merge performance
    uint16_t _compared_row = 0;
};

// Compare two chunks by the one specific row of each other.
// How the chunks of one heap merge compare. Owned by the merge iterator and shared by all its ComparableChunks, so
// that moving a chunk in and out of the heap, once per run of rows it contributes, copies no vector, string or
// shared pointer.
struct MergeKeys {
    size_t key_columns = 0;
    std::vector<uint32_t> sort_key_idxes;
    std::shared_ptr<SortDescs> sort_descs;
    std::string merge_condition;
};

class ComparableChunk : public MergingChunk {
public:
    // `keys` must outlive the chunk.
    explicit ComparableChunk(Chunk* chunk, size_t order, const MergeKeys* keys)
            : MergingChunk(chunk), _order(order), _keys(keys) {}

    explicit ComparableChunk(Chunk* chunk, size_t order, const MergeKeys* keys,
                             std::shared_ptr<std::vector<uint64_t>> rssid_rowids)
            : ComparableChunk(chunk, order, keys) {
        _rssid_rowids = std::move(rssid_rowids);
    }

    bool operator>(const ComparableChunk& rhs) const {
        DCHECK_EQ(_keys, rhs._keys);
        int r = compare_chunk(_keys->key_columns, _keys->sort_key_idxes, _keys->sort_descs, *_chunk, _compared_row,
                              *rhs._chunk, rhs._compared_row, _keys->merge_condition);
        return (r > 0) | ((r == 0) & (_order > rhs._order));
    }

    // return true iff all rows in |this| chunk are less than those in |rhs|, i.e, if
    // last row in |this| chunk is less than the first row in |rhs|.
    // assume both |this| and |rhs| are not empty.
    bool less_than_all(const ComparableChunk& rhs) {
        size_t last_row = _chunk->num_rows() - 1;
        return less_than(last_row, rhs);
    }

    // return the next row number of last row whose key value is less than all values in |rhs|
    size_t last_row_less_than(const ComparableChunk& rhs, size_t limit_num) {
        // As we previously pop this chunk from the heap top, `_compared_row` in this chunk
        // must be less than all rows in rhs, thus here we start comparision from _compared_row + 1;
        size_t next_compare_row = _compared_row + 1;
        size_t upper_bound = std::min(_compared_row + limit_num, _chunk->num_rows());
        while (next_compare_row < upper_bound && less_than(next_compare_row, rhs)) {
            next_compare_row++;
        }
        return next_compare_row;
    }

    bool less_than(size_t lhs_row, const ComparableChunk& rhs) {
        int r = compare_chunk(_keys->key_columns, _keys->sort_key_idxes, _keys->sort_descs, *_chunk, lhs_row,
                              *rhs._chunk, rhs._compared_row, _keys->merge_condition);
        return (r < 0) | ((r == 0) & (_order < rhs._order));
    }

private:
    friend class HeapMergeIterator;

    // used to determinate the order of two rows when their key columns are all equals.
    uint16_t _order;
    const MergeKeys* _keys;
    std::shared_ptr<std::vector<uint64_t>> _rssid_rowids;
};

namespace {

// Threads of the prefill pool, which every concurrent merge on this node shares. A merge's own
// in-flight limit never exceeds it either.
int merge_prefill_pool_threads() {
    return std::max(1, config::compaction_parallel_merge_init_pool_threads);
}

// The prefill borrows no existing pool on purpose: the compaction workers are the callers here,
// and the ingestion pools serve latency-sensitive writes, so either choice would make this
// contend with unrelated work. Built once, lazily, so a BE that never enables the config never
// pays for it.
ThreadPool* merge_prefill_pool() {
    static std::unique_ptr<ThreadPool> pool = []() -> std::unique_ptr<ThreadPool> {
        std::unique_ptr<ThreadPool> p;
        Status st = ThreadPoolBuilder("merge_prefill")
                            .set_min_threads(0)
                            .set_max_threads(merge_prefill_pool_threads())
                            .set_max_queue_size(INT_MAX)
                            .set_idle_timeout(MonoDelta::FromMilliseconds(10000))
                            .build(&p);
        if (!st.ok()) {
            LOG(WARNING) << "Failed to create merge prefill thread pool, fall back to serial merge init: " << st;
            return nullptr;
        }
        return p;
    }();
    return pool.get();
}

// A prefill read may itself drive a nested merge iterator. Letting the nested level submit into
// the same bounded pool and then block on it would deadlock once the pool is saturated, so a
// nested merge always reads inline.
thread_local bool tls_in_merge_prefill = false;

} // namespace

class MergeIterator : public ChunkIterator {
public:
    explicit MergeIterator(std::vector<ChunkIteratorPtr> children)
            : ChunkIterator(children[0]->schema(), children[0]->chunk_size()),
              _children(std::move(children)),
              _chunk_pool(_children.size()),
              _fill_status(_children.size()) {
#ifndef NDEBUG
        // ensure that the children's schemas are all the same.
        for (size_t i = 1; i < _children.size(); i++) {
            CHECK_EQ(_schema.num_fields(), _children[i]->schema().num_fields());
            for (size_t j = 0; j < _schema.num_fields(); j++) {
                CHECK_EQ(_schema.field(j)->to_string(), _children[i]->schema().field(j)->to_string());
            }
        }
#endif
    }

    ~MergeIterator() override { close(); }

    void close() override;

    size_t merged_rows() const override { return _merged_rows; }

    // See MergeIteratorOptions::compaction_merge; the factories set it before the first get_next().
    void set_compaction_merge(bool v) { _compaction_merge = v; }

    OlapReaderStatistics* set_read_stats(OlapReaderStatistics* stats) override {
        DCHECK(!_inited);
        OlapReaderStatistics* previous = nullptr;
        for (auto& child : _children) {
            if (auto* original = child->set_read_stats(stats); original != nullptr) {
                DCHECK(previous == nullptr || previous == original);
                previous = original;
            }
        }
        return previous;
    }

    Status init_encoded_schema(ColumnIdToGlobalDictMap& dict_maps) override {
        RETURN_IF_ERROR(ChunkIterator::init_encoded_schema(dict_maps));
        for (auto& i : _children) {
            RETURN_IF_ERROR(i->init_encoded_schema(dict_maps));
        }
        return Status::OK();
    }

    Status init_output_schema(const std::unordered_set<uint32_t>& unused_output_column_ids) override {
        RETURN_IF_ERROR(ChunkIterator::init_output_schema(unused_output_column_ids));
        for (auto& i : _children) {
            RETURN_IF_ERROR(i->init_output_schema(unused_output_column_ids));
        }
        return Status::OK();
    }

protected:
    Status init();
    void close_child(size_t child);

    // A fill is a read followed by a commit. The read touches only the child's own iterator and
    // chunk, so different children may read concurrently; it leaves its status in _fill_status.
    // The commit mutates the shared merge state, so it stays serial and in child order.
    Status fill(size_t child) {
        fill_read(child);
        merge_stats(child);
        return fill_commit(child);
    }
    virtual void fill_read(size_t child) = 0;
    virtual Status fill_commit(size_t child) = 0;

    std::vector<ChunkIteratorPtr> _children;
    std::vector<ChunkPtr> _chunk_pool;
    std::vector<Status> _fill_status;
    size_t _merged_rows = 0;
    bool _inited = false;

private:
    // Counters a child writes once the parallel prefill has redirected them. The child keeps
    // writing them after the prefill, so every commit folds in what was added since the last one.
    struct ReadStats {
        OlapReaderStatistics local;
        OlapReaderStatistics merged;
        OlapReaderStatistics* destination = nullptr;
    };

    Status parallel_prefill(ThreadPool* pool);
    void merge_stats(size_t child);

    // Per child, only after a parallel prefill; null for a child without reader counters.
    std::vector<std::unique_ptr<ReadStats>> _read_stats;
    bool _compaction_merge = false;
};

inline Status MergeIterator::init() {
    DCHECK(_chunk_size > 0);
    DCHECK_EQ(_children.size(), _chunk_pool.size());
    // Only a merge a compaction reader opted in (MergeIteratorOptions::compaction_merge) reads its
    // children in parallel. Query, load and other merges share this class and keep the serial path
    // whatever enable_compaction_parallel_merge_init says.
    ThreadPool* pool = nullptr;
    if (_compaction_merge && config::enable_compaction_parallel_merge_init && _children.size() > 1 &&
        !tls_in_merge_prefill) {
        pool = merge_prefill_pool();
    }
    const int64_t start_ns = MonotonicNanos();
    if (pool != nullptr) {
        for (auto& chunk : _chunk_pool) {
            chunk = ChunkFactory::new_chunk(output_schema(), 0);
        }
        RETURN_IF_ERROR(parallel_prefill(pool));
    } else {
        for (size_t i = 0; i < _children.size(); i++) {
            // No need to reserve, because it's already reserved in segment interators.
            // If we reserve here, for small segment files, it will consume large memory then need.
            _chunk_pool[i] = ChunkFactory::new_chunk(output_schema(), 0);
            RETURN_IF_ERROR(fill(i));
        }
    }
    if (_compaction_merge) {
        // Every child is read before the merge emits a row, so a prefill this slow is a real stall.
        const int64_t cost_ms = (MonotonicNanos() - start_ns) / 1000000;
        LOG_IF(INFO, cost_ms >= 1000) << "slow merge iterator prefill: children=" << _children.size()
                                      << ", parallel=" << (pool != nullptr) << ", cost=" << cost_ms << "ms";
    }
    _inited = true;
    return Status::OK();
}

// Reads the first chunk of every child concurrently, then commits them serially in child order. The
// commit order is what makes this equivalent to the serial prefill: the heap and the per-child state
// see the same sequence of updates, and a child that fails surfaces its error at the same point the
// serial path would. Once a read has failed, no further read is submitted, as the serial path reads
// no child after the failed one. Each read is a demand read of the child's own file; no data is read
// ahead.
inline Status MergeIterator::parallel_prefill(ThreadPool* pool) {
    const size_t n = _children.size();
    // All children of one reader write the same counters, which are plain fields. Give each child
    // its own while it may run off this thread, and fold them in on this thread at every commit.
    _read_stats.resize(n);
    for (size_t i = 0; i < n; i++) {
        auto stats = std::make_unique<ReadStats>();
        stats->destination = _children[i]->set_read_stats(&stats->local);
        if (stats->destination != nullptr) {
            _read_stats[i] = std::move(stats);
        }
    }

    std::vector<std::future<void>> futures;
    futures.reserve(n);
    // The tasks capture `this`, so every submitted task must finish before returning, even when
    // something below throws -- a task still running after the iterator is destroyed would touch
    // freed memory.
    DeferOp wait_all([&futures]() {
        for (auto& f : futures) {
            if (f.valid()) f.wait();
        }
    });

    // Set by a read that fails; the loop below submits no read after it sees it.
    auto failed = std::make_shared<std::atomic<bool>>(false);

    // Reads child `i` and leaves a failure, an allocation or runtime failure included, in its status,
    // where fill_commit() reports it in child order like any other read error. The pool tasks and the
    // inline fallback below both read through here, so a child fails the same way wherever it is read.
    const auto read_child = [this, failed](size_t i) {
        const auto read = [&]() -> Status {
            TRY_CATCH_BAD_ALLOC({
                fill_read(i);
                return Status::OK();
            });
        };
        if (auto st = read(); !st.ok()) {
            _fill_status[i] = std::move(st);
        }
        if (!_fill_status[i].ok() && !_fill_status[i].is_end_of_file()) {
            failed->store(true);
        }
    };

    MemTracker* mem_tracker = tls_thread_status.mem_tracker();
    // Per-merge in-flight limit: the pool is shared by concurrent merges, so without it one merge
    // with many children would occupy the whole pool. It never exceeds the pool size.
    const int inflight_cap =
            std::clamp(config::compaction_parallel_merge_init_threads, 1, merge_prefill_pool_threads());
    auto gate = std::make_shared<std::pair<std::mutex, std::condition_variable>>();
    auto inflight = std::make_shared<int>(0);
    // Children [0, num_read) are read. A failed read stops the loop, and the failed child is one of
    // those, so the commit below returns the same error as the serial path.
    size_t num_read = n;
    for (size_t i = 0; i < n; i++) {
        {
            std::unique_lock<std::mutex> l(gate->first);
            gate->second.wait(l, [&]() { return *inflight < inflight_cap; });
            // A read records its failure before it releases its slot, so a failure that ends this
            // wait is seen here.
            if (failed->load()) {
                num_read = i;
                break;
            }
            ++*inflight;
        }
        auto done = [gate, inflight]() {
            std::lock_guard<std::mutex> l(gate->first);
            --*inflight;
            gate->second.notify_one();
        };
        // Creating or submitting the task can throw, e.g. std::bad_alloc. submit_func() gives the
        // strong exception guarantee, so a submission that throws accepted nothing, like one the
        // pool refused: either way the task never runs.
        bool submitted = false;
        try {
            auto task = std::make_shared<std::packaged_task<void()>>([read_child, i, mem_tracker, done]() {
                // Memory tracking is thread local: without re-installing the caller's tracker the
                // bytes read here would vanish from the task's account and escape its memory limit.
                SCOPED_THREAD_LOCAL_MEM_TRACKER_SETTER(mem_tracker);
                tls_in_merge_prefill = true;
                DeferOp reset_flag([done]() {
                    tls_in_merge_prefill = false;
                    done();
                });
                read_child(i);
            });
            auto future = task->get_future();
            if (pool->submit_func([task]() { (*task)(); }).ok()) {
                futures.push_back(std::move(future));
                submitted = true;
            }
        } catch (const std::exception& e) {
            LOG(WARNING) << "Failed to submit a merge prefill task, reading the child inline: " << e.what();
        }
        if (!submitted) {
            // The task never reached the pool: release its slot and read this child inline. Still
            // correct, just not overlapped.
            done();
            read_child(i);
        }
    }
    for (auto& f : futures) {
        f.get();
    }
    futures.clear();

    for (size_t i = 0; i < num_read; i++) {
        merge_stats(i);
        RETURN_IF_ERROR(fill_commit(i));
    }
    // The loop above has returned the error of the read that stopped the submissions. Never merge
    // with children left unread.
    if (num_read < n) {
        return Status::InternalError("merge prefill stopped without a read error");
    }
    return Status::OK();
}

inline void MergeIterator::merge_stats(size_t child) {
    if (child < _read_stats.size() && _read_stats[child] != nullptr) {
        ReadStats& s = *_read_stats[child];
        s.destination->add_delta(s.local, s.merged);
        s.merged = s.local;
    }
}

inline void MergeIterator::close_child(size_t child) {
    if (_chunk_pool[child] == nullptr) {
        return;
    }
    _chunk_pool[child].reset();
    _merged_rows += _children[child]->merged_rows();
    _children[child]->close();
    // Closing can still count, e.g. the IO statistics a segment iterator collects from its files.
    merge_stats(child);
    _children[child].reset();
}

inline void MergeIterator::close() {
    DCHECK_EQ(_children.size(), _chunk_pool.size());
    for (size_t i = 0; i < _children.size(); i++) {
        close_child(i);
    }
    _children.clear();
    _chunk_pool.clear();
}

class HeapMergeIterator final : public MergeIterator {
public:
    explicit HeapMergeIterator(std::vector<ChunkIteratorPtr> children) : MergeIterator(std::move(children)) {}

    std::string merge_condition;

    // In PK table compaction, we need to get chunk and each row's rssid & rowid
    bool need_rssid_rowids = false;

protected:
    Status do_get_next(Chunk* chunk, std::vector<RowSourceMask>* source_masks,
                       std::vector<uint64_t>* rssid_rowids) override;
    Status do_get_next(Chunk* chunk) override { return do_get_next(chunk, nullptr, nullptr); }
    Status do_get_next(Chunk* chunk, std::vector<RowSourceMask>* source_masks) override {
        return do_get_next(chunk, source_masks, nullptr);
    }
    Status do_get_next(Chunk* chunk, std::vector<uint64_t>* rssid_rowids) override {
        return do_get_next(chunk, nullptr, rssid_rowids);
    }
    void fill_read(size_t child) override;
    Status fill_commit(size_t child) override;

private:
    template <typename T, typename Container = std::vector<T>>
    using MinPriorityQueue = std::priority_queue<T, Container, std::greater<T>>;
    using ChunkHeap = MinPriorityQueue<ComparableChunk>;

    // A run of rows picked from one child for the output chunk.
    struct Run {
        uint32_t child;
        uint32_t offset;
        uint32_t count;
    };
    // Appends the runs picked so far to `chunk`, in pick order. Must run before a child's chunk is refilled, since
    // the runs point into it.
    void flush_runs(Chunk* chunk);
    // Whether column `column` is cheap enough to copy twice for the two gathers of flush_runs().
    bool gather_column(size_t column) const;

    // rssid & rowid of each child's current chunk, from fill_read() to fill_commit(). Only used when
    // need_rssid_rowids is set, and then sized once before the first fill, so children read
    // concurrently never reallocate it.
    std::vector<std::shared_ptr<vector<uint64_t>>> _rssid_rowids;
    ChunkHeap _heap;
    // Set up from the schema on the first fill, once the schema and merge_condition are final.
    MergeKeys _keys;
    bool _keys_ready = false;
    // The runs picked for the output chunk and not copied yet, and the scratch index arrays of flush_runs().
    std::vector<Run> _runs;
    std::vector<uint32_t> _gather_rows;
    std::vector<uint32_t> _gather_perm;
};

inline Status HeapMergeIterator::do_get_next(Chunk* chunk, std::vector<RowSourceMask>* source_masks,
                                             std::vector<uint64_t>* rssid_rowids) {
    if (!_inited) {
        if (need_rssid_rowids) {
            _rssid_rowids.resize(_children.size());
        }
        RETURN_IF_ERROR(init());
    }
    size_t rows = 0;
    Status st;

    while (!_heap.empty() && rows < _chunk_size) {
        ComparableChunk min_chunk = _heap.top();
        _heap.pop();
        DCHECK_GT(min_chunk.remaining_rows(), 0);

        size_t offset = min_chunk.compared_row();
        size_t append_row_num = 0;
        bool less_than_all = _heap.empty() || min_chunk.less_than_all(_heap.top());

        if (less_than_all) {
            if (offset == 0) {
                // all keys in |min_chunk| are less than heap top and |min_chunk|'s current offset is 0,
                // so here we swap the whole min_chunk out.
                if (rows == 0) {
                    chunk->swap_chunk(*min_chunk._chunk);
                    if (rssid_rowids != nullptr && need_rssid_rowids) {
                        // insert into `rssid_rowids` only when need_rssid_rowids is true.
                        DCHECK(min_chunk._rssid_rowids != nullptr);
                        rssid_rowids->insert(rssid_rowids->end(), min_chunk._rssid_rowids->begin(),
                                             min_chunk._rssid_rowids->end());
                    }
                    if (source_masks) {
                        source_masks->insert(source_masks->end(), chunk->num_rows(),
                                             RowSourceMask{min_chunk._order, false});
                    }
                    return fill(min_chunk._order);
                } else {
                    // retrieve |min_chunk| next time to avoid memory copy.
                    _heap.push(min_chunk);
                    break;
                }
            } else {
                // all keys in |min_chunk| are less than heap top, but |min_chunk|'s current offset is larger than 0
                // here we append the remaining rows in |min_chunk| to the chunk.
                size_t remain_row_num = min_chunk.remaining_rows();
                if (rows + remain_row_num <= _chunk_size) {
                    append_row_num = remain_row_num;
                } else {
                    append_row_num = _chunk_size - rows;
                }
            }
        } else {
            // find the last row in |min_chunk| whose key is less than all values in _heap.top(),
            // subtract it with the offset to get the append_row_num
            append_row_num = min_chunk.last_row_less_than(_heap.top(), _chunk_size - rows) - offset;
        }

        DCHECK_GT(append_row_num, 0);

        // Copied by flush_runs(), once the rows of this output chunk are known.
        _runs.push_back(Run{min_chunk._order, static_cast<uint32_t>(offset), static_cast<uint32_t>(append_row_num)});
        if (rssid_rowids != nullptr && need_rssid_rowids) {
            // insert into `rssid_rowids` only when need_rssid_rowids is true.
            DCHECK(min_chunk._rssid_rowids != nullptr);
            rssid_rowids->insert(rssid_rowids->end(), min_chunk._rssid_rowids->begin() + offset,
                                 min_chunk._rssid_rowids->begin() + offset + append_row_num);
        }
        min_chunk.advance(append_row_num);
        rows += append_row_num;

        DCHECK_LE(rows, _chunk_size);

        if (source_masks) {
            source_masks->insert(source_masks->end(), append_row_num, RowSourceMask{min_chunk._order, false});
        }
        if (min_chunk.remaining_rows() > 0) {
            _heap.push(min_chunk);
        } else {
            // The child's chunk is about to be refilled: copy out what was picked from it first.
            flush_runs(chunk);
            st = fill(min_chunk._order);
            if (!st.ok()) {
                break;
            }
        }
    }
    flush_runs(chunk);
    if (!st.ok()) {
        return st;
    } else if (rows > 0) {
        return Status::OK();
    } else {
        return Status::EndOfFile("End of heap merge iterator");
    }
}

// When the children interleave closely, an output chunk is made of many short runs, and appending each run to every
// column costs a virtual call per column per run. Instead the runs are copied per column with two typed gathers: first
// the rows of each child, grouped by child, then a permutation back to pick order. Runs this long or longer on average
// are cheaper to append directly.
static constexpr uint32_t kMinAvgRunToAppend = 8;
// The gathers copy every value twice, so they only pay off for values that are cheap to copy: fixed-length values and
// strings up to this many bytes per row on average. Object (HLL, bitmap, percentile), JSON, array, map and struct
// values, and longer strings, are appended run by run.
static constexpr size_t kMaxGatherBytesPerRow = 64;

bool HeapMergeIterator::gather_column(size_t column) const {
    const Column* col = _chunk_pool[_runs.front().child]->get_column_by_index(column).get();
    if (col->is_nullable()) {
        col = down_cast<const NullableColumn*>(col)->data_column().get();
    }
    if (col->is_numeric() || col->is_decimal() || col->is_date() || col->is_timestamp()) {
        return true;
    }
    if (!col->is_binary()) {
        return false;
    }
    size_t bytes = 0;
    size_t rows = 0;
    for (const auto& child_chunk : _chunk_pool) {
        // An exhausted child is closed and its chunk released.
        if (child_chunk == nullptr) {
            continue;
        }
        const Column* src = child_chunk->get_column_by_index(column).get();
        bytes += src->byte_size();
        rows += src->size();
    }
    return bytes <= kMaxGatherBytesPerRow * rows;
}

void HeapMergeIterator::flush_runs(Chunk* chunk) {
    if (_runs.empty()) {
        return;
    }
    const uint32_t first_child = _runs.front().child;
    uint32_t total = 0;
    bool one_child = true;
    for (const Run& r : _runs) {
        total += r.count;
        one_child &= r.child == first_child;
    }
    if (one_child || total >= kMinAvgRunToAppend * _runs.size()) {
        for (const Run& r : _runs) {
            chunk->append(*_chunk_pool[r.child], r.offset, r.count);
        }
        _runs.clear();
        return;
    }
    // start[k]: where the rows of child k begin in the grouped order.
    const size_t num_children = _chunk_pool.size();
    std::vector<uint32_t> start(num_children + 1, 0);
    for (const Run& r : _runs) {
        start[r.child + 1] += r.count;
    }
    for (size_t k = 0; k < num_children; ++k) {
        start[k + 1] += start[k];
    }
    _gather_rows.resize(total);
    _gather_perm.resize(total);
    std::vector<uint32_t> next(start.begin(), start.end() - 1);
    uint32_t out = 0;
    for (const Run& r : _runs) {
        for (uint32_t i = 0; i < r.count; ++i) {
            _gather_rows[next[r.child]] = r.offset + i;
            _gather_perm[out++] = next[r.child]++;
        }
    }
    const size_t num_columns = chunk->num_columns();
    for (size_t c = 0; c < num_columns; ++c) {
        Column* dst = chunk->get_column_by_index(c)->as_mutable_raw_ptr();
        if (!gather_column(c)) {
            for (const Run& r : _runs) {
                dst->append(*_chunk_pool[r.child]->get_column_by_index(c), r.offset, r.count);
            }
            continue;
        }
        auto grouped = dst->clone_empty();
        grouped->reserve(total);
        for (size_t k = 0; k < num_children; ++k) {
            if (start[k + 1] > start[k]) {
                grouped->append_selective(*_chunk_pool[k]->get_column_by_index(c), _gather_rows.data(), start[k],
                                          start[k + 1] - start[k]);
            }
        }
        dst->append_selective(*grouped, _gather_perm.data(), 0, total);
    }
    _runs.clear();
}

inline void HeapMergeIterator::fill_read(size_t child) {
    Chunk* chunk = _chunk_pool[child].get();

    chunk->reset();

    if (need_rssid_rowids) {
        _rssid_rowids[child] = std::make_shared<vector<uint64_t>>();
        _fill_status[child] = _children[child]->get_next(chunk, _rssid_rowids[child].get());
    } else {
        _fill_status[child] = _children[child]->get_next(chunk);
    }
}

inline Status HeapMergeIterator::fill_commit(size_t child) {
    Chunk* chunk = _chunk_pool[child].get();
    const Status st = _fill_status[child];
    if (st.ok()) {
        size_t num_rows = chunk->num_rows();
        DCHECK_GT(num_rows, 0u);
        if (num_rows > max_merge_chunk_size) {
            return Status::InternalError(strings::Substitute(
                    "Merge iterator only supports merging chunks with rows less than $0", max_merge_chunk_size));
        }
        if (!_keys_ready) {
            _keys.key_columns = _schema.num_key_fields();
            _keys.sort_key_idxes = _schema.sort_key_idxes();
            _keys.sort_descs = _schema.sort_descs();
            _keys.merge_condition = merge_condition;
            _keys_ready = true;
        }
        if (need_rssid_rowids) {
            _heap.emplace(chunk, child, &_keys, std::move(_rssid_rowids[child]));
        } else {
            _heap.emplace(chunk, child, &_keys);
        }
    } else if (st.is_end_of_file()) {
        // ignore Status::EndOfFile.
        close_child(child);
    } else {
        close_child(child);
        return st;
    }
    return Status::OK();
}

ChunkIteratorPtr new_heap_merge_iterator(const std::vector<ChunkIteratorPtr>& children,
                                         const MergeIteratorOptions& opts) {
    DCHECK(!children.empty());
    if (children.size() == 1) {
        return children[0];
    }

    // The `ComparableChunk` is using `uint16_t` to save the chunk order, if the size of
    // children is greater than UINT16_MAX, the value of order will overflow.
    const static size_t kMaxChildrenSize = std::numeric_limits<uint16_t>::max();

    if (children.size() <= kMaxChildrenSize) {
        auto heapMergeIterator = std::make_shared<HeapMergeIterator>(children);
        heapMergeIterator->set_compaction_merge(opts.compaction_merge);
        return heapMergeIterator;
    }
    std::vector<ChunkIteratorPtr> sub_merge_iterators;
    sub_merge_iterators.reserve((children.size() + kMaxChildrenSize - 1) / kMaxChildrenSize);
    for (size_t i = 0; i < children.size(); i += kMaxChildrenSize) {
        size_t j = std::min(i + kMaxChildrenSize, children.size());
        std::vector<ChunkIteratorPtr> v(children.begin() + i, children.begin() + j);
        sub_merge_iterators.emplace_back(new_heap_merge_iterator(v, opts));
    }
    return new_heap_merge_iterator(sub_merge_iterators, opts);
}

ChunkIteratorPtr new_heap_merge_iterator(const std::vector<ChunkIteratorPtr>& children,
                                         const std::string& merge_condition, const MergeIteratorOptions& opts) {
    DCHECK(!children.empty());
    if (children.size() == 1) {
        return children[0];
    }

    // The `ComparableChunk` is using `uint16_t` to save the chunk order, if the size of
    // children is greater than UINT16_MAX, the value of order will overflow.
    const static size_t kMaxChildrenSize = std::numeric_limits<uint16_t>::max();

    if (children.size() <= kMaxChildrenSize) {
        auto heapMergeIterator = std::make_shared<HeapMergeIterator>(children);
        heapMergeIterator->merge_condition = merge_condition;
        heapMergeIterator->set_compaction_merge(opts.compaction_merge);
        return heapMergeIterator;
    }
    std::vector<ChunkIteratorPtr> sub_merge_iterators;
    sub_merge_iterators.reserve((children.size() + kMaxChildrenSize - 1) / kMaxChildrenSize);
    for (size_t i = 0; i < children.size(); i += kMaxChildrenSize) {
        size_t j = std::min(i + kMaxChildrenSize, children.size());
        std::vector<ChunkIteratorPtr> v(children.begin() + i, children.begin() + j);
        sub_merge_iterators.emplace_back(new_heap_merge_iterator(v, merge_condition, opts));
    }
    return new_heap_merge_iterator(sub_merge_iterators, merge_condition, opts);
}

ChunkIteratorPtr new_heap_merge_iterator(const std::vector<ChunkIteratorPtr>& children, const bool need_rssid_rowids,
                                         const MergeIteratorOptions& opts) {
    DCHECK(!children.empty());
    if (children.size() == 1) {
        return children[0];
    }

    // The `ComparableChunk` is using `uint16_t` to save the chunk order, if the size of
    // children is greater than UINT16_MAX, the value of order will overflow.
    const static size_t kMaxChildrenSize = std::numeric_limits<uint16_t>::max();

    if (children.size() <= kMaxChildrenSize) {
        auto heapMergeIterator = std::make_shared<HeapMergeIterator>(children);
        heapMergeIterator->need_rssid_rowids = need_rssid_rowids;
        heapMergeIterator->set_compaction_merge(opts.compaction_merge);
        return heapMergeIterator;
    }
    std::vector<ChunkIteratorPtr> sub_merge_iterators;
    sub_merge_iterators.reserve((children.size() + kMaxChildrenSize - 1) / kMaxChildrenSize);
    for (size_t i = 0; i < children.size(); i += kMaxChildrenSize) {
        size_t j = std::min(i + kMaxChildrenSize, children.size());
        std::vector<ChunkIteratorPtr> v(children.begin() + i, children.begin() + j);
        sub_merge_iterators.emplace_back(new_heap_merge_iterator(v, need_rssid_rowids, opts));
    }
    return new_heap_merge_iterator(sub_merge_iterators, need_rssid_rowids, opts);
}

// Merge iterator based on source masks.
// The order of rows is determinate by mask sequence.
class MaskMergeIterator final : public MergeIterator {
public:
    explicit MaskMergeIterator(std::vector<ChunkIteratorPtr> children, RowSourceMaskBuffer* mask_buffer,
                               RowSourceMaskBuffer* selection_buffer)
            : MergeIterator(std::move(children)),
              _chunks(_children.size()),
              _mask_buffer(mask_buffer),
              _selection_buffer(selection_buffer) {
        DCHECK(_mask_buffer);
    }

protected:
    Status do_get_next(Chunk* chunk) override { return do_get_next(chunk, nullptr); }
    Status do_get_next(Chunk* chunk, std::vector<RowSourceMask>* source_masks) override;
    void fill_read(size_t child) override;
    Status fill_commit(size_t child) override;

private:
    std::vector<MergingChunk> _chunks;
    RowSourceMaskBuffer* _mask_buffer = nullptr;
    // Optional row-selection stream aligned one-to-one with _mask_buffer. A non-zero
    // source number means keep the row; zero means consume it from the source iterator
    // without appending it. Vertical UNSHARE compaction records this stream while
    // processing the key group and replays it for every value group.
    RowSourceMaskBuffer* _selection_buffer = nullptr;
};

inline Status MaskMergeIterator::do_get_next(Chunk* chunk, std::vector<RowSourceMask>* source_masks) {
    if (!_inited) {
        RETURN_IF_ERROR(init());
    }
    size_t rows = 0;
    Status st;

    auto st_or = _mask_buffer->has_remaining();
    if (!st_or.ok()) {
        return st_or.status();
    }
    if (_selection_buffer != nullptr) {
        ASSIGN_OR_RETURN(bool selection_remaining, _selection_buffer->has_remaining());
        if (selection_remaining != st_or.value()) {
            return Status::InternalError("row-source mask and selection buffers have different lengths");
        }
    }
    while (st_or.value() && rows < _chunk_size) {
        RowSourceMask mask = _mask_buffer->current();
        uint16_t child = mask.get_source_num();
        auto& min_chunk = _chunks[child];
        if (min_chunk._chunk == nullptr) {
            return Status::InternalError(strings::Substitute(
                    "Mask buffer expects more rows from child $0, but child iterator is exhausted", child));
        }
        DCHECK_GT(min_chunk.remaining_rows(), 0);

        // A filtered row is still represented in the source mask so every value-group
        // child advances over exactly the same physical rows as the key group. It is not
        // emitted to the output chunk.
        if (_selection_buffer != nullptr && _selection_buffer->current().get_source_num() == 0) {
            min_chunk.advance(1);
            _mask_buffer->advance();
            _selection_buffer->advance();
            if (min_chunk.remaining_rows() == 0) {
                st = fill(child);
                if (!st.ok() && !st.is_end_of_file()) {
                    return st;
                }
            }
            st_or = _mask_buffer->has_remaining();
            if (!st_or.ok()) {
                return st_or.status();
            }
            ASSIGN_OR_RETURN(bool selection_remaining, _selection_buffer->has_remaining());
            if (selection_remaining != st_or.value()) {
                return Status::InternalError("row-source mask and selection buffers have different lengths");
            }
            continue;
        }

        size_t offset = min_chunk.compared_row();
        size_t min_chunk_num_rows = min_chunk._chunk->num_rows();
        size_t append_row_num = 0;
        size_t max_same_source_count = _mask_buffer->max_same_source_count(child, min_chunk.remaining_rows());
        if (_selection_buffer != nullptr) {
            max_same_source_count = std::min(max_same_source_count, _selection_buffer->max_same_source_count(
                                                                            /*source=*/1, max_same_source_count));
        }
        if (max_same_source_count == min_chunk_num_rows) {
            DCHECK(offset == 0);
            // all rows in |min_chunk| are from the same source chunk and |min_chunk|'s current offset is 0,
            // so here we swap the whole min_chunk out.
            if (rows == 0) {
                chunk->swap_chunk(*min_chunk._chunk);
                for (int i = 0; i < min_chunk_num_rows; ++i) {
                    if (source_masks) {
                        source_masks->emplace_back(_mask_buffer->current());
                    }
                    _mask_buffer->advance();
                    if (_selection_buffer != nullptr) {
                        _selection_buffer->advance();
                    }
                }
                return fill(child);
            } else {
                // retrieve |min_chunk| next time to avoid memory copy.
                break;
            }
        } else {
            // `max_same_source_count` rows in |min_chunk| are from the same source chunk,
            // here we append the `max_same_source_count` in |min_chunk| to the chunk.
            if (rows + max_same_source_count <= _chunk_size) {
                append_row_num = max_same_source_count;
            } else {
                append_row_num = _chunk_size - rows;
            }
        }

        DCHECK_GT(append_row_num, 0);
        chunk->append(*min_chunk._chunk, offset, append_row_num);
        min_chunk.advance(append_row_num);
        rows += append_row_num;
        for (size_t i = 0; i < append_row_num; ++i) {
            if (source_masks) {
                source_masks->emplace_back(_mask_buffer->current());
            }
            _mask_buffer->advance();
            if (_selection_buffer != nullptr) {
                _selection_buffer->advance();
            }
        }

        DCHECK_LE(rows, _chunk_size);

        if (min_chunk.remaining_rows() == 0) {
            st = fill(child);
            if (!st.ok()) {
                break;
            }
        }

        st_or = _mask_buffer->has_remaining();
        if (!st_or.ok()) {
            return st_or.status();
        }
        if (_selection_buffer != nullptr) {
            ASSIGN_OR_RETURN(bool selection_remaining, _selection_buffer->has_remaining());
            if (selection_remaining != st_or.value()) {
                return Status::InternalError("row-source mask and selection buffers have different lengths");
            }
        }
    }
    if (!st.ok()) {
        return st;
    } else if (rows > 0) {
        return Status::OK();
    } else {
        for (auto& chunk : _chunk_pool) {
            DCHECK(chunk == nullptr);
        }
        return Status::EndOfFile("End of mask merge iterator");
    }
}

inline void MaskMergeIterator::fill_read(size_t child) {
    Chunk* chunk = _chunk_pool[child].get();

    chunk->reset();

    _fill_status[child] = _children[child]->get_next(chunk);
}

inline Status MaskMergeIterator::fill_commit(size_t child) {
    Chunk* chunk = _chunk_pool[child].get();
    const Status st = _fill_status[child];
    if (st.ok()) {
        size_t num_rows = chunk->num_rows();
        DCHECK_GT(num_rows, 0u);
        if (num_rows > max_merge_chunk_size) {
            return Status::InternalError(strings::Substitute(
                    "Merge iterator only supports merging chunks with rows less than $0", max_merge_chunk_size));
        }
        _chunks[child] = MergingChunk(chunk);
    } else if (st.is_end_of_file()) {
        // ignore Status::EndOfFile.
        close_child(child);
        _chunks[child]._chunk = nullptr;
    } else {
        close_child(child);
        _chunks[child]._chunk = nullptr;
        return st;
    }
    return Status::OK();
}

ChunkIteratorPtr new_mask_merge_iterator(const std::vector<ChunkIteratorPtr>& children,
                                         RowSourceMaskBuffer* mask_buffer, RowSourceMaskBuffer* selection_buffer,
                                         const MergeIteratorOptions& opts) {
    if (children.size() == 1 && selection_buffer == nullptr) {
        return children[0];
    }
    DCHECK(!children.empty() && children.size() <= RowSourceMask::MAX_SOURCES);
    auto iter = std::make_shared<MaskMergeIterator>(children, mask_buffer, selection_buffer);
    iter->set_compaction_merge(opts.compaction_merge);
    return iter;
}

} // namespace starrocks
