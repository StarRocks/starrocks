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

#include "exec/pipeline/fragment_context.h"

#include <atomic>
#include <chrono>
#include <future>
#include <memory>
#include <mutex>
#include <thread>

#include "common/logging.h"
#include "exec/data_sink.h"
#include "exec/pipeline/group_execution/execution_group.h"
#include "exec/pipeline/pipeline_driver_executor.h"
#include "exec/pipeline/schedule/pipeline_timer.h"
#include "exec/pipeline/schedule/timeout_tasks.h"
#include "exec/pipeline/stream_pipeline_driver.h"
#include "exec/workgroup/pipeline_executor_set.h"
#include "exec/workgroup/work_group.h"
#include "runtime/batch_write/batch_write_mgr.h"
#include "runtime/client_cache.h"
#include "runtime/data_stream_mgr.h"
#include "runtime/exec_env.h"
#include "runtime/stream_load/stream_load_context.h"
#include "runtime/stream_load/stream_load_pipe.h"
#include "runtime/stream_load/transaction_mgr.h"
#include "util/threadpool.h"
#include "util/thrift_rpc_helper.h"
#include "util/time.h"
#include "util/uid_util.h"

namespace starrocks::pipeline {

FragmentContext::FragmentContext() : _data_sink(nullptr) {}

FragmentContext::~FragmentContext() {
    // Wake readers before closing execution groups or waiting for scanners in the plan.
    for (const auto& pipe : _stream_load_pipes) {
        pipe->cancel(Status::Cancelled("Close the stream load pipe"));
    }
    _close_stream_load_contexts();
    _data_sink.reset();
    _runtime_filter_hub.close_all_in_filters(_runtime_state.get());
    close_all_execution_groups();
    if (_plan != nullptr) {
        _plan->close(_runtime_state.get());
    }
    clear_pipeline_timer();
}

size_t FragmentContext::total_dop() const {
    size_t total = 0;
    for (const auto& group : _execution_groups) {
        total += group->total_logical_dop();
    }
    return total;
}

void FragmentContext::close_all_execution_groups() {
    for (auto& group : _execution_groups) {
        group->close(_runtime_state.get());
    }
    _execution_groups.clear();
}

void FragmentContext::move_tplan(TPlan& tplan) {
    swap(_tplan, tplan);
}
void FragmentContext::set_data_sink(std::unique_ptr<DataSink> data_sink) {
    _data_sink = std::move(data_sink);
}

void FragmentContext::count_down_execution_group(size_t val) {
    // Note that _pipelines may be destructed after fetch_add
    // memory_order_seq_cst semantics ensure that previous code does not reorder after fetch_add
    size_t total_execution_groups = _execution_groups.size();
    bool all_groups_finished = _num_finished_execution_groups.fetch_add(val) + val == total_execution_groups;
    if (!all_groups_finished) {
        return;
    }
    // close fragment context states
    // clear all pipeline timers
    clear_pipeline_timer();

    // dump profile if necessary
    auto* state = runtime_state();
    auto* query_ctx = state->query_ctx();
    state->runtime_profile()->reverse_childs();
    if (config::pipeline_print_profile) {
        std::stringstream ss;
        // Print profile for this fragment
        state->runtime_profile()->compute_time_in_profile();
        state->runtime_profile()->pretty_print(&ss);
        LOG(INFO) << ss.str();
    }

    finish();
    auto status = final_status();
    _workgroup->executors()->driver_executor()->report_exec_state(query_ctx, this, status, true, true);

    if (_report_when_finish) {
        /// TODO: report fragment finish to BE coordinator
        TReportFragmentFinishResponse res;
        TReportFragmentFinishParams params;
        params.__set_query_id(query_id());
        params.__set_fragment_instance_id(fragment_instance_id());
        // params.query_id = query_id();
        // params.fragment_instance_id = fragment_instance_id();
        const auto& fe_addr = state->fragment_ctx()->fe_addr();

        class RpcRunnable : public Runnable {
        public:
            RpcRunnable(const TNetworkAddress& fe_addr, const TReportFragmentFinishResponse& res,
                        const TReportFragmentFinishParams& params)
                    : fe_addr(fe_addr), res(res), params(params) {}
            const TNetworkAddress fe_addr;
            TReportFragmentFinishResponse res;
            const TReportFragmentFinishParams params;

            void run() override {
                (void)ThriftRpcHelper::rpc<FrontendServiceClient>(
                        fe_addr.hostname, fe_addr.port,
                        [&](FrontendServiceConnection& client) { client->reportFragmentFinish(res, params); });
            }
        };
        //
        std::shared_ptr<Runnable> runnable;
        runnable = std::make_shared<RpcRunnable>(fe_addr, res, params);
        (void)state->exec_env()->streaming_load_thread_pool()->submit(runnable);
    }

    destroy_pass_through_chunk_buffer();

    query_ctx->count_down_fragments();
}

bool FragmentContext::need_report_exec_state() {
    auto* state = runtime_state();
    auto* query_ctx = state->query_ctx();
    if (!query_ctx->enable_profile()) {
        return false;
    }
    const auto now = MonotonicNanos();
    const auto interval_ns = query_ctx->get_runtime_profile_report_interval_ns();
    auto last_report_ns = _last_report_exec_state_ns.load();
    return now - last_report_ns >= interval_ns;
}

void FragmentContext::report_exec_state_if_necessary() {
    auto* state = runtime_state();
    auto* query_ctx = state->query_ctx();
    if (!query_ctx->enable_profile()) {
        return;
    }
    const auto now = MonotonicNanos();
    const auto interval_ns = query_ctx->get_runtime_profile_report_interval_ns();
    auto last_report_ns = _last_report_exec_state_ns.load();
    if (now - last_report_ns < interval_ns) {
        return;
    }

    int64_t normalized_report_ns;
    if (now - last_report_ns > 2 * interval_ns) {
        // Maybe the first time, then initialized it.
        normalized_report_ns = now;
    } else {
        // Fix the report interval regardless the noise.
        normalized_report_ns = last_report_ns + interval_ns;
    }

<<<<<<< HEAD:be/src/exec/pipeline/fragment_context.cpp
    // only report after prepare successfully
    bool allPrepared = true;
    iterate_pipeline([&allPrepared](const Pipeline* pipeline) {
        if (!allPrepared) return;
        for (const auto& driver : pipeline->drivers()) {
            if (!driver->local_prepare_is_done()) {
                allPrepared = false;
                break;
            }
        }
    });

    if (allPrepared && _last_report_exec_state_ns.compare_exchange_strong(last_report_ns, normalized_report_ns)) {
=======
    if (_fragment_runtime_state._last_report_exec_state_ns.compare_exchange_strong(last_report_ns,
                                                                                   normalized_report_ns)) {
>>>>>>> 6e947cd ([BugFix] Publish pipeline drivers after prepare to fix profile report SIGSEGV (#84680)):be/src/exec/runtime/fragment_context.cpp
        iterate_pipeline([](const Pipeline* pipeline) {
            if (!pipeline->is_drivers_prepared()) {
                return;
            }
            for (const auto& driver : pipeline->drivers()) {
                driver->runtime_report_action();
            }
        });
        _workgroup->executors()->driver_executor()->report_exec_state(query_ctx, this, Status::OK(), false, true);
    }
}

void FragmentContext::set_final_status(const Status& status) {
    if (_final_status.load() != nullptr) {
        return;
    }
    Status* old_status = nullptr;
    if (_final_status.compare_exchange_strong(old_status, &_s_status)) {
        _s_status = status;

        _driver_token.reset();

        auto detailed_message = _s_status.detailed_message();
        bool is_timeout = detailed_message == "TimeOut";
        if (is_timeout) {
            hook_on_query_timeout(_query_id, _runtime_state->query_ctx()->get_query_expire_seconds());
        }

        if (_s_status.is_cancelled()) {
            std::string cancel_msg =
                    fmt::format("[Driver] Canceled, query_id={}, instance_id={}, reason={}", print_id(_query_id),
                                print_id(_fragment_instance_id), detailed_message);
            if (detailed_message == "QueryFinished" || detailed_message == "LimitReach" ||
                detailed_message == "UserCancel" || is_timeout) {
                LOG(INFO) << cancel_msg;
            } else {
                LOG(WARNING) << cancel_msg;
            }

            const auto* executors = _workgroup != nullptr
                                            ? _workgroup->executors()
                                            : _runtime_state->exec_env()->workgroup_manager()->shared_executors();
            auto* executor = executors->driver_executor();
            if (executor == nullptr) {
                LOG(WARNING) << "[Driver] driver_executor is null, skip cancel drivers, query_id="
                             << print_id(_query_id);
            } else {
                iterate_drivers([executor](const DriverPtr& driver) { executor->cancel(driver.get()); });
            }
        }

        // cancel drivers in event scheduler
        iterate_drivers([is_timeout](const DriverPtr& driver) {
            driver->set_need_check_reschedule(true);
            if (driver->is_in_blocked()) {
                LOG_IF(WARNING, config::pipeline_timeout_diagnostic && is_timeout)
                        << "[Driver] Timeout" << driver->to_readable_string();
                driver->observer()->cancel_trigger();
            }
        });

        // finish() also reaches this path with OK. Let readers drain a finished pipe.
        if (!_s_status.ok()) {
            for (const auto& pipe : _stream_load_pipes) {
                pipe->cancel(_s_status);
            }
        }
        for (const auto& stream_load_context : _stream_load_contexts) {
            if (stream_load_context->body_sink) {
                stream_load_context->body_sink->cancel(_s_status);
            }
        }
    }
}

void FragmentContext::set_pipelines(ExecutionGroups&& exec_groups, Pipelines&& pipelines) {
    for (auto& group : exec_groups) {
        if (!group->is_empty()) {
            _execution_groups.emplace_back(std::move(group));
        }
    }
    _pipelines = std::move(pipelines);
}

Status FragmentContext::prepare_all_pipelines() {
    for (auto& group : _execution_groups) {
        RETURN_IF_ERROR(group->prepare_pipelines(_runtime_state.get()));
    }
    return Status::OK();
}

void FragmentContext::set_stream_load_contexts(const std::vector<StreamLoadContext*>& contexts) {
    _stream_load_contexts = std::move(contexts);
}

// Note: this function should be thread safe
void FragmentContext::cancel(const Status& status, bool cancelled_by_fe) {
    if (!status.ok() && _runtime_state != nullptr && _runtime_state->query_ctx() != nullptr) {
        _runtime_state->query_ctx()->release_workgroup_token_once();
        if (cancelled_by_fe) {
            _runtime_state->query_ctx()->set_cancelled_by_fe();
        }
    }

    _runtime_state->set_is_cancelled(true);
    set_final_status(status);

    const TQueryOptions& query_options = _runtime_state->query_options();
    if (query_options.query_type == TQueryType::LOAD && (query_options.load_job_type == TLoadJobType::BROKER ||
                                                         query_options.load_job_type == TLoadJobType::INSERT_QUERY ||
                                                         query_options.load_job_type == TLoadJobType::INSERT_VALUES)) {
        ExecEnv::GetInstance()->profile_report_worker()->unregister_pipeline_load(_query_id, _fragment_instance_id);
    }
}

FragmentContext* FragmentContextManager::get_or_register(const TUniqueId& fragment_id) {
    std::lock_guard<std::mutex> lock(_lock);
    auto it = _fragment_contexts.find(fragment_id);
    if (it != _fragment_contexts.end()) {
        return it->second.get();
    } else {
        auto&& ctx = std::make_unique<FragmentContext>();
        auto* raw_ctx = ctx.get();
        _fragment_contexts.emplace(fragment_id, std::move(ctx));
        raw_ctx->set_workgroup(ExecEnv::GetInstance()->workgroup_manager()->get_default_workgroup());
        return raw_ctx;
    }
}

Status FragmentContextManager::register_ctx(const TUniqueId& fragment_id, FragmentContextPtr fragment_ctx) {
    std::lock_guard<std::mutex> lock(_lock);

    if (_fragment_contexts.find(fragment_id) != _fragment_contexts.end()) {
        std::stringstream msg;
        msg << "Fragment " << fragment_id << " has been registered";
        LOG(WARNING) << msg.str();
        return Status::InternalError(msg.str());
    }

    // Only register profile report worker for broker load and insert into here,
    // for stream load and routine load, currently we don't need BE to report their progress regularly.
    const TQueryOptions& query_options = fragment_ctx->runtime_state()->query_options();
    if (query_options.query_type == TQueryType::LOAD && (query_options.load_job_type == TLoadJobType::BROKER ||
                                                         query_options.load_job_type == TLoadJobType::INSERT_QUERY ||
                                                         query_options.load_job_type == TLoadJobType::INSERT_VALUES)) {
        RETURN_IF_ERROR(ExecEnv::GetInstance()->profile_report_worker()->register_pipeline_load(
                fragment_ctx->query_id(), fragment_id));
    }
    _fragment_contexts.emplace(fragment_id, std::move(fragment_ctx));
    return Status::OK();
}

FragmentContextPtr FragmentContextManager::get(const TUniqueId& fragment_id) {
    std::lock_guard<std::mutex> lock(_lock);
    auto it = _fragment_contexts.find(fragment_id);
    if (it != _fragment_contexts.end()) {
        return it->second;
    } else {
        return nullptr;
    }
}

void FragmentContextManager::unregister(const TUniqueId& fragment_id) {
    std::lock_guard<std::mutex> lock(_lock);
    auto it = _fragment_contexts.find(fragment_id);
    if (it != _fragment_contexts.end()) {
        it->second->_finish_promise.set_value();

        const TQueryOptions& query_options = it->second->runtime_state()->query_options();
        if (query_options.query_type == TQueryType::LOAD &&
            (query_options.load_job_type == TLoadJobType::BROKER ||
             query_options.load_job_type == TLoadJobType::INSERT_QUERY ||
             query_options.load_job_type == TLoadJobType::INSERT_VALUES) &&
            !it->second->runtime_state()->is_cancelled()) {
            ExecEnv::GetInstance()->profile_report_worker()->unregister_pipeline_load(it->second->query_id(),
                                                                                      fragment_id);
        }
        _fragment_contexts.erase(it);
    }
}

void FragmentContextManager::cancel(const Status& status) {
    std::lock_guard<std::mutex> lock(_lock);
    for (auto& _fragment_context : _fragment_contexts) {
        _fragment_context.second->cancel(status);
    }
}
void FragmentContext::prepare_pass_through_chunk_buffer() {
    _runtime_state->exec_env()->stream_mgr()->prepare_pass_through_chunk_buffer(
            _query_id, _runtime_state->query_mem_tracker_ptr());
}
void FragmentContext::destroy_pass_through_chunk_buffer() {
    if (_runtime_state) {
        _runtime_state->exec_env()->stream_mgr()->destroy_pass_through_chunk_buffer(_query_id);
    }
}

Status FragmentContext::set_pipeline_timer(PipelineTimer* timer) {
    _pipeline_timer = timer;
    _timeout_task = std::make_shared<CheckFragmentTimeout>(this);
    timespec tm = butil::seconds_from_now(runtime_state()->query_ctx()->get_query_expire_seconds());
    RETURN_IF_ERROR(_pipeline_timer->schedule(_timeout_task.get(), tm));
    return Status::OK();
}

void FragmentContext::clear_pipeline_timer() {
    if (_pipeline_timer) {
        if (!_rf_timeout_tasks.empty()) {
            for (auto& [ignore, task] : _rf_timeout_tasks) {
                if (task) {
                    task->unschedule_and_wait(_pipeline_timer);
                    task.reset();
                }
            }
            _rf_timeout_tasks.clear();
        }
        if (_timeout_task) {
            _timeout_task->unschedule_and_wait(_pipeline_timer);
            _timeout_task.reset();
        }
    }
}

TQueryType::type FragmentContext::query_type() const {
    if (_runtime_state == nullptr) {
        return TQueryType::EXTERNAL;
    }
    return _runtime_state->query_options().query_type;
}

Status FragmentContext::reset_epoch() {
    _num_finished_epoch_pipelines = 0;
    const std::function<Status(Pipeline*)> caller = [this](Pipeline* pipeline) {
        RETURN_IF_ERROR(_runtime_state->reset_epoch());
        RETURN_IF_ERROR(pipeline->reset_epoch(_runtime_state.get()));
        return Status::OK();
    };
    return iterate_pipeline(caller);
}

void FragmentContext::count_down_epoch_pipeline(RuntimeState* state, size_t val) {
    size_t total_execution_groups = _execution_groups.size();
    bool all_groups_finished = _num_finished_epoch_pipelines.fetch_add(val) + val == total_execution_groups;
    if (!all_groups_finished) {
        return;
    }

    state->query_ctx()->stream_epoch_manager()->count_down_fragment_ctx(state, this);
}

void FragmentContext::init_jit_profile() {
    if (runtime_state() && runtime_state()->is_jit_enabled() && runtime_state()->runtime_profile()) {
        _jit_timer = ADD_TIMER(_runtime_state->runtime_profile(), "JITTotalCostTime");
        _jit_counter = ADD_COUNTER(_runtime_state->runtime_profile(), "JITCounter", TUnit::UNIT);
    }
}

void FragmentContext::update_jit_profile(int64_t time_ns) {
    if (_jit_counter != nullptr) {
        COUNTER_UPDATE(_jit_counter, 1);
    }

    if (_jit_timer != nullptr) {
        COUNTER_UPDATE(_jit_timer, time_ns);
    }
}
void FragmentContext::iterate_pipeline(const std::function<void(Pipeline*)>& call) {
    for (auto& group : _execution_groups) {
        group->for_each_pipeline(call);
    }
}

Status FragmentContext::iterate_pipeline(const std::function<Status(Pipeline*)>& call) {
    for (auto& group : _execution_groups) {
        RETURN_IF_ERROR(group->for_each_pipeline(call));
    }
    return Status::OK();
}

<<<<<<< HEAD:be/src/exec/pipeline/fragment_context.cpp
=======
void FragmentContext::iterate_drivers(const std::function<void(const DriverPtr&)>& call) {
    iterate_pipeline([&](const Pipeline* pipeline) {
        if (!pipeline->is_drivers_prepared()) {
            return;
        }
        for (const auto& driver : pipeline->drivers()) {
            call(driver);
        }
    });
}

>>>>>>> 6e947cd ([BugFix] Publish pipeline drivers after prepare to fix profile report SIGSEGV (#84680)):be/src/exec/runtime/fragment_context.cpp
Status FragmentContext::prepare_active_drivers() {
    auto* profile = runtime_state()->runtime_profile();
    auto* prepare_driver_timer =
            ADD_CHILD_TIMER_THESHOLD(profile, "prepare-pipeline-driver-global", "prepare-pipeline-driver", 10_ms);

    {
        // prepare all driver's state in one thread, this phase's prepare don't need to be thread-safe
        // But this is done in single thread so we can't put heavy task in this phase
        SCOPED_TIMER(prepare_driver_timer);
        for (auto& group : _execution_groups) {
            RETURN_IF_ERROR(group->prepare_drivers(_runtime_state.get()));
        }
    }

    auto* prepare_driver_local_timer =
            ADD_CHILD_TIMER_THESHOLD(profile, "prepare-pipeline-driver-local", "prepare-pipeline-driver", 10_ms);
    SCOPED_TIMER(prepare_driver_local_timer);

    size_t total_active_driver_size = 0;
    for (auto& group : _execution_groups) {
        total_active_driver_size += group->total_active_driver_size();
    }

    auto pipeline_prepare_pool = runtime_state()->exec_env()->pipeline_prepare_pool();
    // if prepare all drivers parallelly of this fragment will make queue too full, do not prepare parallelly
    if (!config::enable_pipeline_driver_parallel_prepare ||
        pipeline_prepare_pool->get_queue_size() + total_active_driver_size >=
                config::pipeline_prepare_thread_pool_queue_size / 2) {
        for (auto& group : _execution_groups) {
            RETURN_IF_ERROR(group->prepare_active_drivers_sequentially(_runtime_state.get()));
        }
<<<<<<< HEAD:be/src/exec/pipeline/fragment_context.cpp
        RETURN_IF_ERROR(submit_all_timer());
        return Status::OK();
    }

    // prepare pipeline-driver parallelly
    // only do prepare operation that is thread safe in prepare_operators_local_state
    // Use shared_ptr to manage sync context lifecycle to avoid use-after-free
    auto sync_ctx = std::make_shared<DriverPrepareSyncContext>();
    sync_ctx->pending_tasks = total_active_driver_size;

    for (auto& group : _execution_groups) {
        group->prepare_active_drivers_parallel(runtime_state(), sync_ctx);
    }

    // wait for all the tasks finished
    {
        std::unique_lock<std::mutex> lock(sync_ctx->mutex);
        sync_ctx->cv.wait(lock, [&sync_ctx] { return sync_ctx->pending_tasks.load() == 0; });
    }

    Status* error = sync_ctx->first_error.load();
    if (error != nullptr) {
        Status ret = *error;
        return ret;
    }
=======
    } else {
        // prepare pipeline-driver parallelly
        // only do prepare operation that is thread safe in prepare_operators_local_state
        // Use shared_ptr to manage sync context lifecycle to avoid use-after-free
        auto sync_ctx = std::make_shared<DriverPrepareSyncContext>();
        sync_ctx->pending_tasks = total_active_driver_size;

        for (auto& group : _execution_groups) {
            group->prepare_active_drivers_parallel(_runtime_state, pipeline_prepare_pool, sync_ctx);
        }

        // wait for all the tasks finished
        {
            std::unique_lock<std::mutex> lock(sync_ctx->mutex);
            sync_ctx->cv.wait(lock, [&sync_ctx] { return sync_ctx->pending_tasks.load() == 0; });
        }

        Status* error = sync_ctx->first_error.load();
        if (error != nullptr) {
            Status ret = *error;
            return ret;
        }
    }

    iterate_pipeline([](Pipeline* pipeline) {
        if (!pipeline->drivers().empty() && pipeline->source_operator_factory()->is_adaptive_group_initial_active()) {
            pipeline->set_drivers_prepared(true);
        }
    });
>>>>>>> 6e947cd ([BugFix] Publish pipeline drivers after prepare to fix profile report SIGSEGV (#84680)):be/src/exec/runtime/fragment_context.cpp

    RETURN_IF_ERROR(submit_all_timer());
    return Status::OK();
}

Status FragmentContext::submit_active_drivers(DriverExecutor* executor) {
    for (auto& group : _execution_groups) {
        group->attach_driver_executor(executor);
        group->submit_active_drivers();
    }
    return Status::OK();
}

void FragmentContext::acquire_runtime_filters() {
    iterate_pipeline([this](Pipeline* pipeline) { pipeline->acquire_runtime_filter(this->runtime_state()); });
}

void FragmentContext::_close_stream_load_contexts() {
    for (const auto& context : _stream_load_contexts) {
        context->body_sink->cancel(Status::Cancelled("Close the stream load pipe"));
        if (context->enable_batch_write) {
            _runtime_state->exec_env()->batch_write_mgr()->unregister_stream_load_pipe(context);
        } else {
            _runtime_state->exec_env()->stream_context_mgr()->remove_channel_context(context);
        }
    }
}

void FragmentContext::init_event_scheduler() {
    _event_scheduler = std::make_unique<EventScheduler>();
    runtime_state()->runtime_profile()->add_info_string("EnableEventScheduler",
                                                        enable_event_scheduler() ? "true" : "false");
}

void FragmentContext::add_timer_observer(PipelineObserver* observer, uint64_t timeout) {
    RFScanWaitTimeout* task;
    if (auto iter = _rf_timeout_tasks.find(timeout); iter != _rf_timeout_tasks.end()) {
        task = down_cast<RFScanWaitTimeout*>(iter->second.get());
    } else {
        auto timeoutTask = std::make_shared<RFScanWaitTimeout>();
        task = timeoutTask.get();
        _rf_timeout_tasks.emplace(timeout, timeoutTask);
    }
    task->add_observer(_runtime_state.get(), observer);
}

Status FragmentContext::submit_all_timer() {
    timespec tm = butil::microseconds_to_timespec(butil::gettimeofday_us());
    for (const auto& [delta_ns, task] : _rf_timeout_tasks) {
        timespec abstime = tm;
        abstime.tv_nsec += delta_ns;
        butil::timespec_normalize(&abstime);
        RETURN_IF_ERROR(_pipeline_timer->schedule(task.get(), abstime));
    }
    return Status::OK();
}

} // namespace starrocks::pipeline
