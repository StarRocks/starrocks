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

#include "storage/compaction_task.h"

#include <sys/resource.h>

#include <new>
#include <sstream>

#include "base/debug/trace.h"
#include "base/testutil/sync_point.h"
#include "base/time/time.h"
#include "base/utility/scoped_cleanup.h"
#include "common/config_compaction_fwd.h"
#include "common/config_storage_fwd.h"
#include "common/system/mem_info.h"
#include "runtime/current_thread.h"
#include "runtime/mem_tracker.h"
#include "runtime/runtime_env.h"
#include "storage/compaction_manager.h"
#include "storage/rowset/rowset.h"
#include "storage/rowset/rowset_writer.h"
#include "storage/storage_engine.h"
#include "storage/storage_metrics.h"

namespace starrocks {

CompactionTask::~CompactionTask() {
    if (_mem_tracker) {
        delete _mem_tracker;
    }
}

void CompactionTask::run() {
    VLOG(1) << "start compaction. task_id:" << _task_info.task_id << ", tablet:" << _task_info.tablet_id
            << ", algorithm:" << CompactionUtils::compaction_algorithm_to_string(_task_info.algorithm)
            << ", compaction_type:" << starrocks::to_string(_task_info.compaction_type)
            << ", compaction_score:" << _task_info.compaction_score << ", output_version:" << _task_info.output_version
            << ", input rowsets size:" << _input_rowsets.size();
    _task_info.start_time = UnixMillis();
    scoped_refptr<Trace> trace(new Trace);
    SCOPED_CLEANUP({
        uint64_t time_s = _watch.elapsed_time() / 1000000000;
        if (time_s > config::compaction_trace_threshold) {
            try {
                LOG(INFO) << "Trace:" << std::endl << trace->DumpToString(Trace::INCLUDE_ALL);
            } catch (const std::bad_alloc&) {
            }
        }
    });
    ADOPT_TRACE(trace.get());
    TRACE("[Compaction] start to perform compaction. task_id:$0, tablet:$1, algorithm::$2, compaction_type:$3, "
          "compaction_score:$4",
          _task_info.task_id, _task_info.tablet_id,
          CompactionUtils::compaction_algorithm_to_string(_task_info.algorithm), _task_info.compaction_type,
          _task_info.compaction_score);
    std::stringstream ss;
    ss << "output version:" << _task_info.output_version << ", input versions size:" << _input_rowsets.size()
       << ", input versions:";

    for (int i = 0; i < _input_rowsets.size(); ++i) {
        if (i < 5) {
            ss << _input_rowsets[i]->version() << ";";
        }
        if (_input_rowsets[i]->rowset_meta()->gtid() > _task_info.gtid) {
            _task_info.gtid = _input_rowsets[i]->rowset_meta()->gtid();
        }
    }
    if (_input_rowsets.size() > 5) {
        ss << ".." << (*_input_rowsets.rbegin())->version();
    }
    TRACE("[Compaction] $0", ss.str());
    TRACE_COUNTER_INCREMENT("input_rowsets_count", _input_rowsets.size());
    TRACE_COUNTER_INCREMENT("input_rowsets_data_size", _task_info.input_rowsets_size);
    TRACE_COUNTER_INCREMENT("input_row_num", _task_info.input_rows_num);
    TRACE_COUNTER_INCREMENT("input_segments_num", _task_info.input_segments_num);
    SCOPED_THREAD_LOCAL_MEM_TRACKER_SETTER(_mem_tracker);

    bool is_finished = false;
    DeferOp op([&] {
        if (!is_finished) {
            set_compaction_task_state(COMPACTION_FAILED);
        }
        // reset compaction before judge need_compaction again
        // because if there is a compaction task for one compaction type in a tablet,
        // it will not be able to run another one for that type
        for (const auto& rowset : _input_rowsets) {
            rowset->set_is_compacting(false);
        }
        _task_info.end_time = UnixMillis();
        StorageEngine::instance()->compaction_manager()->unregister_task(this);
        // compaction context has been updated when commit
        // so do not update context here
        try {
            StorageEngine::instance()->compaction_manager()->update_tablet_async(_tablet);
        } catch (const std::bad_alloc&) {
        }
        try {
            TRACE("[Compaction] do compaction callback.");
            TRACE("[Compaction] $0", _task_info.to_string());
        } catch (const std::bad_alloc&) {
        }
    });
    if (should_stop()) {
        LOG(INFO) << "compaction task" << _task_info.task_id << " is stopped.";
        return;
    }

    set_compaction_task_state(COMPACTION_RUNNING);
    bool registered = StorageEngine::instance()->compaction_manager()->register_task(this);
    if (!registered) {
        LOG(WARNING) << "register compaction task failed. task_id:" << _task_info.task_id
                     << ", tablet:" << _task_info.tablet_id;
        return;
    }
    TRACE("[Compaction] compaction registered");

    DataDir* data_dir = _tablet->data_dir();
    if (data_dir->capacity_limit_reached(input_rowsets_size())) {
        std::ostringstream sstream;
        sstream << "compaction task:" << _task_info.task_id << " failed, skip tablet:" << _tablet->tablet_id()
                << " because data dir reaches capacity limit. input rowsets size:" << input_rowsets_size();
        Status st = Status::InternalError(sstream.str());
        _failure_callback(st);
        LOG(WARNING) << sstream.str();
        return;
    }

    _try_lock();
    if (!_compaction_lock.owns_lock()) {
        return;
    }
    TRACE("[Compaction] got compaction lock");

    Status status;
    bool alloc_failed_exception = false;
    try {
        status = run_impl();
    } catch (const std::bad_alloc&) {
        // An enclosing TRY_CATCH_BAD_ALLOC owns tracker cleanup and the memory limit error.
        if (CurrentThread::is_catched()) {
            throw;
        }
        alloc_failed_exception = true;
    }
    if (alloc_failed_exception) {
        // Record failure without allocating a Status so a secondary OOM cannot terminate the BE.
        _failure_callback(TStatusCode::MEM_ALLOC_FAILED);
    } else if (status.ok()) {
        _success_callback();
    } else {
        _failure_callback(status);
    }
    _watch.stop();
    _task_info.end_time = UnixMillis();
    // get elapsed_time in us
    _task_info.elapsed_time = _watch.elapsed_time() / 1000;
    is_finished = true;
    const bool mem_alloc_failed = alloc_failed_exception || status.is_mem_alloc_failed();
    try {
        TEST_SYNC_POINT("CompactionTask::run:before_finish_log");
        std::string msg = strings::Substitute(
                "compaction finish. status:$0, task info:$1",
                alloc_failed_exception ? std::string("Memory alloc failed: std::bad_alloc") : status.to_string(),
                _task_info.to_string());
        if (mem_alloc_failed) {
            // Sample only on failure, after the writer has released its buffers.
            auto soft_limit_bytes = [](auto resource) -> int64_t {
                struct rlimit limit;
                if (getrlimit(resource, &limit) != 0 || limit.rlim_cur == RLIM_INFINITY) {
                    return -1;
                }
                return static_cast<int64_t>(limit.rlim_cur);
            };
            const auto* process = RuntimeEnv::GetInstance()->process_mem_tracker();
            const auto* compaction = RuntimeEnv::GetInstance()->compaction_mem_tracker();
            LOG(WARNING) << msg << ", task_peak_bytes:" << (_mem_tracker ? _mem_tracker->peak_consumption() : -1)
                         << ", compaction_tracked_bytes:" << (compaction ? compaction->consumption() : -1)
                         << ", compaction_limit_bytes:" << (compaction ? compaction->limit() : -1)
                         << ", process_rss_bytes:" << MemInfo::process_resident_bytes()
                         << ", process_tracked_bytes:" << (process ? process->consumption() : -1)
                         << ", process_limit_bytes:" << (process ? process->limit() : -1)
                         << ", detected_memory_bytes:" << MemInfo::physical_mem()
                         << ", rlimit_as_bytes:" << soft_limit_bytes(RLIMIT_AS)
                         << ", rlimit_data_bytes:" << soft_limit_bytes(RLIMIT_DATA);
        } else if (!status.ok()) {
            LOG(WARNING) << msg;
        } else {
            LOG(INFO) << msg;
        }
    } catch (const std::bad_alloc&) {
        if (CurrentThread::is_catched()) {
            throw;
        }
        try {
            LOG(WARNING) << "compaction finish. status:MEM_ALLOC_FAILED, task_id:" << _task_info.task_id
                         << ", tablet:" << _task_info.tablet_id;
        } catch (const std::bad_alloc&) {
        }
    }
}

bool CompactionTask::should_stop() const {
    return StorageEngine::instance()->bg_worker_stopped() || BackgroundTask::should_stop();
}

Status CompactionTask::_commit_compaction() {
    std::stringstream input_stream_info;
    {
        std::unique_lock wrlock(_tablet->get_header_lock());
        // check input_rowsets exist. If not, tablet_meta maybe modify by some other thread, cancel this task
        for (auto& rowset : _input_rowsets) {
            if (_tablet->get_rowset_by_version(rowset->version()) == nullptr) {
                input_stream_info << "rowset:" << rowset->version()
                                  << " is not exist in tablet:" << _tablet->tablet_id()
                                  << ", maybe tablet meta is modify by other thread. cancel this compaction task";
                LOG(WARNING) << input_stream_info.str();
                return Status::InternalError(input_stream_info.str());
            }
        }

        // after one success compaction, low cardinality dict will be generated.
        // so we can enable shortcut compaction.
        _tablet->tablet_meta()->set_enable_shortcut_compaction(true);

        for (int i = 0; i < 5 && i < _input_rowsets.size(); ++i) {
            input_stream_info << _input_rowsets[i]->version() << ";";
        }
        if (_input_rowsets.size() > 5) {
            input_stream_info << ".." << (*_input_rowsets.rbegin())->version();
        }
        std::vector<RowsetSharedPtr> to_replace;
        _tablet->modify_rowsets_without_lock({_output_rowset}, _input_rowsets, &to_replace);
        _tablet->save_meta(config::skip_schema_in_rowset_meta);
        Rowset::close_rowsets(_input_rowsets);
        for (auto& rs : to_replace) {
            StorageEngine::instance()->add_unused_rowset(rs);
        }
    }
    VLOG(2) << "commit compaction. output version:" << _task_info.output_version
            << ", output rowset version:" << _output_rowset->version() << ", input rowsets:" << input_stream_info.str()
            << ", input rowsets size:" << _input_rowsets.size()
            << ", max_version:" << _tablet->max_continuous_version();

    return Status::OK();
}

void CompactionTask::_success_callback() {
    set_compaction_task_state(COMPACTION_SUCCESS);
    // for compatible, update compaction time
    int64_t cost_time = UnixMillis() - _task_info.start_time;
    if (_task_info.compaction_type == CUMULATIVE_COMPACTION) {
        _tablet->set_last_cumu_compaction_success_time(UnixMillis());
        _tablet->set_last_cumu_compaction_failure_status(TStatusCode::OK);
        if (_tablet->cumulative_layer_point() == _input_rowsets.front()->start_version()) {
            _tablet->set_cumulative_layer_point(_input_rowsets.back()->end_version() + 1);
        }
    } else {
        _tablet->set_last_base_compaction_success_time(UnixMillis());
    }

    // for compatible
    if (_task_info.compaction_type == CUMULATIVE_COMPACTION) {
        StorageMetrics::instance()->cumulative_compaction_deltas_total.increment(_input_rowsets.size());
        StorageMetrics::instance()->cumulative_compaction_bytes_total.increment(_task_info.input_rowsets_size);
        StorageMetrics::instance()->cumulative_compaction_task_cost_time_ms.set_value(cost_time);
        StorageMetrics::instance()->cumulative_compaction_task_byte_per_second.set_value(_task_info.input_rowsets_size /
                                                                                         (cost_time / 1000.0 + 1));
    } else {
        StorageMetrics::instance()->base_compaction_deltas_total.increment(_input_rowsets.size());
        StorageMetrics::instance()->base_compaction_bytes_total.increment(_task_info.input_rowsets_size);
        StorageMetrics::instance()->base_compaction_task_cost_time_ms.set_value(cost_time);
        StorageMetrics::instance()->base_compaction_task_byte_per_second.set_value(_task_info.input_rowsets_size /
                                                                                   (cost_time / 1000.0 + 1));
    }

    // preload the rowset
    // warm-up this rowset
    auto st = _output_rowset->load();
    if (!st.ok()) {
        // only log load failure
        LOG(WARNING) << "ignore load rowset error tablet:" << _tablet->tablet_id()
                     << ", rowset:" << _output_rowset->rowset_id() << ", status:" << st;
    }
}

void CompactionTask::_failure_callback(const Status& st) {
    _failure_callback(st.code());
}

void CompactionTask::_failure_callback(TStatusCode::type code) {
    set_compaction_task_state(COMPACTION_FAILED);
    if (_task_info.compaction_type == CUMULATIVE_COMPACTION) {
        _tablet->set_last_cumu_compaction_failure_time(UnixMillis());
        _tablet->set_last_cumu_compaction_failure_status(code);
        StorageMetrics::instance()->cumulative_compaction_request_failed.increment(1);
    } else {
        _tablet->set_last_base_compaction_failure_time(UnixMillis());
        StorageMetrics::instance()->base_compaction_request_failed.increment(1);
    }
}

Status CompactionTask::_shortcut_compact(Statistics* statistics) {
    // if there is only one rowset has data, we can shortcut compact
    // shortcut compact means hard link old rowset to new rowset directly
    // no need to read and write data
    std::vector<RowsetSharedPtr> data_rowsets;
    for (const auto& rowset : _input_rowsets) {
        if (rowset->num_rows() > 0) {
            // if rowset has data, we should compact it
            data_rowsets.emplace_back(rowset);
        } else if (rowset->rowset_meta()->has_delete_predicate()) {
            // if rowset has delete predicate, can not do shortcut compaction
            data_rowsets.clear();
            break;
        }
    }

    // if there is only one non-overlapping rowset, but the input rowset schema is different with output schema
    // we can not do shortcut compaction too.
    // the reason is after we support add/drop field for struct column, we need to make sure the rowset schema is
    // consistent with segment data because of some compatible issue. so we will skip shortcut compaction when we
    // found the scheam id is different.
    if (data_rowsets.size() == 1 && !data_rowsets.back()->rowset_meta()->is_segments_overlapping() &&
        _tablet->enable_shortcut_compaction() && data_rowsets[0]->schema()->id() == _tablet_schema->id()) {
        TRACE("[Compaction] start shortcut comapction data");
        int64_t max_rows_per_segment = CompactionUtils::get_segment_max_rows(
                config::max_segment_file_size, _task_info.input_rows_num, _task_info.input_rowsets_size);

        std::unique_ptr<RowsetWriter> output_rs_writer;
        RETURN_IF_ERROR(CompactionUtils::construct_output_rowset_writer(
                _tablet.get(), max_rows_per_segment, _task_info.algorithm, _task_info.output_version,
                data_rowsets.back()->rowset_meta()->gtid(), &output_rs_writer, _tablet_schema));
        Status status = output_rs_writer->add_rowset(data_rowsets.back());
        if (!status.ok()) {
            LOG(WARNING) << "fail to compact rowset."
                         << ", tablet=" << _tablet->full_name() << ", version=" << output_rs_writer->version();
            return status;
        }
        StatusOr<RowsetSharedPtr> build_res = output_rs_writer->build();
        if (!build_res.ok()) {
            LOG(WARNING) << "rowset writer build failed. compaction task_id:" << _task_info.task_id
                         << ", tablet:" << _task_info.tablet_id << " output_version=" << _task_info.output_version;
            return build_res.status();
        } else {
            _output_rowset = build_res.value();
        }
        _task_info.output_num_rows = _output_rowset->num_rows();
        _task_info.output_segments_num = _output_rowset->num_segments();
        _task_info.output_rowset_size = _output_rowset->data_disk_size();
        _task_info.is_shortcut_compaction = true;
        TRACE_COUNTER_INCREMENT("output_rowset_data_size", _output_rowset->data_disk_size());
        TRACE_COUNTER_INCREMENT("output_segments_num", _output_rowset->num_segments());
        TRACE("[Compaction] output rowset built");

        // collect statistics if necessary
        if (statistics) {
            statistics->output_rows = _output_rowset->num_rows();
            statistics->merged_rows = 0;
            statistics->filtered_rows = 0;
        }
    }

    return Status::OK();
}

} // namespace starrocks
