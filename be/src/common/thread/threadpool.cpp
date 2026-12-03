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

// This file is based on code available under the Apache license here:
//   https://github.com/apache/incubator-doris/blob/master/be/src/util/threadpool.cpp

// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

#include "common/thread/threadpool.h"

#include <bvar/bvar.h>

#include <algorithm>
#include <limits>
#include <optional>
#include <ostream>
#include <string_view>
#include <vector>

#include "base/testutil/sync_point.h"
#include "base/utility/defer_op.h"
#include "base/utility/scoped_cleanup.h"
#include "common/config_thread_fwd.h"
#include "common/logging.h"
#include "common/stack_util.h"
#include "common/system/cpu_info.h"
#include "common/thread/thread.h"
#include "gutil/macros.h"
#include "gutil/map_util.h"
#include "gutil/strings/substitute.h"
#include "gutil/sysinfo.h"

namespace starrocks {

namespace {
bvar::Adder<int64_t> g_threadpool_task_exception_total("threadpool_task_exception_total");

<<<<<<< HEAD
// What a finished wait reports when a shutdown discarded 'num_dropped_tasks' queued tasks. Built after the pool lock
// is released, since a non-OK status allocates.
Status dropped_tasks_status(int64_t num_dropped_tasks) {
    if (num_dropped_tasks > 0) {
        return Status::Aborted(strings::Substitute(
                "$0 queued tasks were dropped by a thread pool shutdown without running", num_dropped_tasks));
    }
    return Status::OK();
=======
// Logs a thread that failed to start after do_submit() accepted the task it was for, so it must not throw. The usual
// line needs memory (the Status as text, a stack trace), and memory may be what ran out: then a line made only of
// what is already in memory goes out instead, and only if that fails too is the failure left unlogged. 'status' is
// null when not even the Status describing the failure could be built.
void log_create_thread_failure(const std::string& pool_name, const Status* status) noexcept {
    if (status != nullptr) {
        try {
            // Lets a test throw here, which is what running out of memory while logging looks like.
            TEST_SYNC_POINT("ThreadPool::do_submit:log_create_thread_failure");
            const std::string reason = status->to_string();
            const std::string stack = get_stack_trace();
            LOG(ERROR) << "Thread pool failed to create thread: " << reason << "\n" << stack;
            return;
        } catch (...) {
        }
    }
    try {
        const std::string_view reason = status != nullptr ? status->message() : std::string_view("out of memory");
        LOG(ERROR) << "Thread pool failed to create thread: " << reason << ", pool=" << pool_name;
    } catch (...) {
    }
}

// Logs an exception thrown by a task when the pool carries on after it (enable_threadpool_catch_task_exception). It
// must not throw: the stack trace needs memory, which may be what ran out, and a second exception would leave the
// worker before its bookkeeping and end the process. 'what' is null for an exception of an unknown type.
void log_task_exception(const std::string& pool_name, const char* kind, const char* what) noexcept {
    try {
        // Lets a test throw here, which is what running out of memory while logging looks like.
        TEST_SYNC_POINT("ThreadPool::dispatch_thread:log_task_exception");
        // Built before the log message: glog still writes out a message that an exception destroys, and an exception
        // from writing it while this one is in flight would end the process.
        const std::string stack = get_stack_trace();
        if (what != nullptr) {
            LOG(ERROR) << "Thread pool task failed with " << kind << " in pool '" << pool_name << "': " << what << "\n"
                       << stack;
        } else {
            LOG(ERROR) << "Thread pool task failed with " << kind << " in pool '" << pool_name << "'\n" << stack;
        }
    } catch (...) {
    }
>>>>>>> b2601ac ([BugFix] Fix ThreadPool failure paths around thread creation and shutdown (#85036))
}
} // namespace

using std::string;
using strings::Substitute;

class FunctionRunnable : public Runnable {
public:
    explicit FunctionRunnable(std::function<void()> func) : _func(std::move(func)) {}

    void run() OVERRIDE { _func(); }

private:
    std::function<void()> _func;
};

ThreadPoolBuilder::ThreadPoolBuilder(string name)
        : _name(std::move(name)),

          _max_threads(CpuInfo::num_cores()),
          _max_queue_size(std::numeric_limits<int>::max()),
          _idle_timeout(MonoDelta::FromMilliseconds(ThreadPoolDefaultIdleTimeoutMS)) {}

ThreadPoolBuilder& ThreadPoolBuilder::set_min_threads(int min_threads) {
    CHECK_GE(min_threads, 0);
    _min_threads = min_threads;
    return *this;
}

ThreadPoolBuilder& ThreadPoolBuilder::set_max_threads(int max_threads) {
    CHECK_GT(max_threads, 0);
    _max_threads = max_threads;
    return *this;
}

ThreadPoolBuilder& ThreadPoolBuilder::set_max_queue_size(int max_queue_size) {
    _max_queue_size = max_queue_size;
    return *this;
}

ThreadPoolBuilder& ThreadPoolBuilder::set_idle_timeout(const MonoDelta& idle_timeout) {
    _idle_timeout = idle_timeout;
    return *this;
}

ThreadPoolBuilder& ThreadPoolBuilder::set_cpuids(const CpuUtil::CpuIds& cpuids) {
    _cpuids = cpuids;
    return *this;
}

ThreadPoolBuilder& ThreadPoolBuilder::set_borrowed_cpuids(const std::vector<CpuUtil::CpuIds>& borrowed_cpuids) {
    _borrowed_cpuids = borrowed_cpuids;
    return *this;
}

Status ThreadPoolBuilder::build(std::unique_ptr<ThreadPool>* pool) const {
    pool->reset(new ThreadPool(*this));
    RETURN_IF_ERROR((*pool)->init());
    return Status::OK();
}

ThreadPoolToken::ThreadPoolToken(ThreadPool* pool, ThreadPool::ExecutionMode mode) : _mode(mode), _pool(pool) {}

ThreadPoolToken::~ThreadPoolToken() {
    shutdown();
    // A token that ThreadPool::new_token() failed to register is not in the pool's set.
    if (_registered) {
        _pool->release_token(this);
    }
}

Status ThreadPoolToken::submit(std::shared_ptr<Runnable> r, ThreadPool::Priority pri) {
    return _pool->do_submit(std::move(r), this, pri);
}

Status ThreadPoolToken::submit_func(std::function<void()> f, ThreadPool::Priority pri) {
    return submit(std::make_shared<FunctionRunnable>(std::move(f)), pri);
}

void ThreadPoolToken::shutdown() {
    // Define the to_release queue before acquiring the lock, so that tasks in the queue
    // are destructed after the lock is released. This is important because the task's
    // destructors may acquire locks, etc., so this also prevents lock inversions.
    //
    // It is only made when there are tasks to release: even an empty PriorityQueue allocates (std::deque does), and
    // a token with nothing queued, such as one being destroyed, has to shut down when memory has run out.
    std::optional<PriorityQueue<ThreadPool::NUM_PRIORITY, ThreadPool::Task>> to_release;
    DeferOp defer([&]() {
        // PriorityQueue is not iterateable unless we pop the front element.
        // But it is safe to do that because to_release will be destroyed just
        // after the defer.
        if (to_release.has_value()) {
            ThreadPool::_pop_and_cancel_tasks_in_queue(*to_release);
        }
    });
    std::unique_lock l(_pool->_lock);
    _pool->check_not_pool_thread_unlocked();

<<<<<<< HEAD
    to_release = std::move(_entries);
    _pool->_total_queued_tasks -= to_release.size();
    _num_dropped_tasks += to_release.size();
=======
    if (!_entries.empty()) {
        // Built empty first, which allocates and may throw while nothing has changed yet, and then filled by move
        // assignment, which allocates nothing: the tasks move over whole or not at all. Moving them in by
        // construction would allocate once per priority, and a failure halfway would destroy the tasks already
        // moved without cancelling them.
        to_release.emplace();
        *to_release = std::move(_entries);
        _pool->_total_queued_tasks -= to_release->size();
    }
>>>>>>> b2601ac ([BugFix] Fix ThreadPool failure paths around thread creation and shutdown (#85036))

    switch (state()) {
    case State::IDLE:
        // There were no tasks outstanding; we can quiesce the token immediately.
        transition(State::QUIESCED);
        break;
    case State::RUNNING:
        // There were outstanding tasks. If any are still running, switch to
        // QUIESCING and wait for them to finish (the worker thread executing
        // the token's last task will switch the token to QUIESCED). Otherwise,
        // we can quiesce the token immediately.

        // Note: this is an O(n) operation, but it's expected to be infrequent.
        // Plus doing it this way (rather than switching to QUIESCING and waiting
        // for a worker thread to process the queue entry) helps retain state
        // transition symmetry with ThreadPool::shutdown.
        for (auto it = _pool->_queue.begin(); it != _pool->_queue.end();) {
            if (*it == this) {
                it = _pool->_queue.erase(it);
            } else {
                it++;
            }
        }

        if (_active_threads == 0) {
            transition(State::QUIESCED);
            break;
        }
        transition(State::QUIESCING);
        [[fallthrough]];
    case State::QUIESCING:
        // The token is already quiescing. Just wait for a worker thread to
        // switch it to QUIESCED.
        _not_running_cond.wait(l, [&]() { return state() == State::QUIESCED; });
        break;
    default:
        break;
    }
}

Status ThreadPoolToken::wait() {
    int64_t num_dropped_tasks = 0;
    {
        std::unique_lock l(_pool->_lock);
        _pool->check_not_pool_thread_unlocked();
        _not_running_cond.wait(l, [&]() { return !is_active(); });
        num_dropped_tasks = _num_dropped_tasks;
    }
    return dropped_tasks_status(num_dropped_tasks);
}

ThreadPoolToken::WaitResult ThreadPoolToken::wait_for(const MonoDelta& delta) {
    int64_t num_dropped_tasks = 0;
    {
        std::unique_lock l(_pool->_lock);
        _pool->check_not_pool_thread_unlocked();
        if (!_not_running_cond.wait_for(l, std::chrono::nanoseconds(delta.ToNanoseconds()),
                                        [&]() { return !is_active(); })) {
            return WaitResult{false, Status::OK()};
        }
        num_dropped_tasks = _num_dropped_tasks;
    }
    return WaitResult{true, dropped_tasks_status(num_dropped_tasks)};
}

void ThreadPoolToken::transition(State new_state) {
#ifndef NDEBUG
    CHECK_NE(_state, new_state);

    switch (_state) {
    case State::IDLE:
        CHECK(new_state == State::RUNNING || new_state == State::QUIESCED);
        if (new_state == State::RUNNING) {
            CHECK(!_entries.empty());
        } else {
            CHECK(_entries.empty());
            CHECK_EQ(_active_threads, 0);
        }
        break;
    case State::RUNNING:
        CHECK(new_state == State::IDLE || new_state == State::QUIESCING || new_state == State::QUIESCED);
        CHECK(_entries.empty());
        if (new_state == State::QUIESCING) {
            CHECK_GT(_active_threads, 0);
        }
        break;
    case State::QUIESCING:
        CHECK(new_state == State::QUIESCED);
        CHECK_EQ(_active_threads, 0);
        break;
    case State::QUIESCED:
        CHECK(false); // QUIESCED is a terminal state
        break;
    default:
        LOG(FATAL) << "Unknown token state: " << _state;
    }
#endif

    // Take actions based on the state we're entering.
    switch (new_state) {
    case State::IDLE:
    case State::QUIESCED:
        _not_running_cond.notify_all();
        break;
    default:
        break;
    }

    _state = new_state;
}

const char* ThreadPoolToken::state_to_string(State s) {
    switch (s) {
    case State::IDLE:
        return "IDLE";
    case State::RUNNING:
        return "RUNNING";
    case State::QUIESCING:
        return "QUIESCING";
    case State::QUIESCED:
        return "QUIESCED";
    }
    return "<cannot reach here>";
}

ThreadPool::ThreadPool(const ThreadPoolBuilder& builder)
        : _name(builder._name),
          _min_threads(builder._min_threads),
          _max_threads(builder._max_threads),
          _max_queue_size(builder._max_queue_size),
          _idle_timeout(builder._idle_timeout),
          _pool_status(Status::Uninitialized("The pool was not initialized.")),
          _shutdown_status(Status::ServiceUnavailable("The pool has been shut down.")),

          _tokenless(new_token(ExecutionMode::CONCURRENT)),
          _cpuids(builder._cpuids),
          _borrowed_cpuids(builder._borrowed_cpuids) {}

ThreadPool::~ThreadPool() noexcept {
    // There should only be one live token: the one used in tokenless submission.
    CHECK_EQ(1, _tokens.size()) << strings::Substitute("Threadpool $0 destroyed with $1 allocated tokens", _name,
                                                       _tokens.size());
    shutdown();
}

Status ThreadPool::init() {
    if (!_pool_status.is_uninitialized()) {
        return Status::NotSupported("The thread pool is already initialized");
    }
    _pool_status = Status::OK();
    _num_threads_pending_start = _min_threads;
    for (int i = 0; i < _min_threads; i++) {
        // If this thread does not start, neither will the ones not attempted yet, so nobody is going to take
        // their pending slots: give them up, or shutdown() waits for them forever. The threads created before
        // this one take theirs as they start, and exit once they see the pool shut down.
        auto give_up = [&]() {
            {
                std::lock_guard l(_lock);
                release_pending_threads_unlocked(_min_threads - i);
            }
            shutdown();
        };
        Status status;
        try {
            status = create_thread();
        } catch (...) {
            // create_thread() throws only when describing its failure runs out of memory; no thread was started.
            give_up();
            throw;
        }
        if (!status.ok()) {
            give_up();
            return status;
        }
    }
    return Status::OK();
}

bool ThreadPool::is_pool_status_ok() {
    std::unique_lock l(_lock);
    return _pool_status.ok();
}

void ThreadPool::shutdown() {
    // Define the to_release queue before acquiring the lock, so that tasks in the queue
    // are destructed after the lock is released. This is important because the task's
    // destructors may acquire locks, etc., so this also prevents lock inversions.
    //
    // A std::vector, which allocates nothing while empty, unlike a std::deque: a pool with no queued tasks (one
    // whose init() failed, one being destroyed after its clients stopped) has to shut down when memory has run out.
    std::vector<PriorityQueue<NUM_PRIORITY, Task>> to_release;
    DeferOp defer([&]() {
        // PriorityQueue is not iterateable unless we pop the front element.
        // But it is safe to do that because to_release will be destroyed just
        // after the defer.
        for (auto& pq : to_release) {
            ThreadPool::_pop_and_cancel_tasks_in_queue(pq);
        }
    });
    std::unique_lock l(_lock);
    check_not_pool_thread_unlocked();

    // Make room for the queued tasks before changing anything. Building the queues they move into allocates and may
    // throw, which leaves the pool as it was; moving them in below (move assignment) allocates nothing, so once the
    // pool turns new work away, shutting it down always gets as far as cancelling the tasks and waking the threads.
    size_t queues_to_release = 0;
    for (auto* t : _tokens) {
        if (!t->_entries.empty()) {
            queues_to_release++;
        }
    }
    to_release.resize(queues_to_release);

    // Note: this is the same error seen at submission if the pool is at
    // capacity, so clients can't tell them apart. This isn't really a practical
    // concern though because shutting down a pool typically requires clients to
    // be quiesced first, so there's no danger of a client getting confused.
    //
    // Moved in from _shutdown_status, as building it here would allocate. Only once: a second shutdown(), such as
    // the destructor's after an explicit one, keeps it.
    if (!_pool_status.is_service_unavailable()) {
        _pool_status = std::move(_shutdown_status);
    }
    _queue.clear();
    size_t queues_released = 0;
    for (auto* t : _tokens) {
        if (!t->_entries.empty()) {
<<<<<<< HEAD
            t->_num_dropped_tasks += t->_entries.size();
            to_release.emplace_back(std::move(t->_entries));
=======
            to_release[queues_released++] = std::move(t->_entries);
>>>>>>> b2601ac ([BugFix] Fix ThreadPool failure paths around thread creation and shutdown (#85036))
        }
        switch (t->state()) {
        case ThreadPoolToken::State::IDLE:
            // The token is idle; we can quiesce it immediately.
            t->transition(ThreadPoolToken::State::QUIESCED);
            break;
        case ThreadPoolToken::State::RUNNING:
            // The token has tasks associated with it. If they're merely queued
            // (i.e. there are no active threads), the tasks will have been removed
            // above and we can quiesce immediately. Otherwise, we need to wait for
            // the threads to finish.
            t->transition(t->_active_threads > 0 ? ThreadPoolToken::State::QUIESCING
                                                 : ThreadPoolToken::State::QUIESCED);
            break;
        default:
            break;
        }
    }

    // The queues are empty. Wake any sleeping worker threads and wait for all
    // of them to exit. Some worker threads will exit immediately upon waking,
    // while others will exit after they finish executing an outstanding task.
    _total_queued_tasks = 0;
    while (!_idle_threads.empty()) {
        _idle_threads.front().not_empty.notify_one();
        _idle_threads.pop_front();
    }
    _no_threads_cond.wait(l, [&]() { return _num_threads + _num_threads_pending_start <= 0; });

    // All the threads have exited. Check the state of each token.
    for (auto* t : _tokens) {
        DCHECK(t->state() == ThreadPoolToken::State::IDLE || t->state() == ThreadPoolToken::State::QUIESCED);
    }
}

std::unique_ptr<ThreadPoolToken> ThreadPool::new_token(ExecutionMode mode) {
    // Made before the pool lock is taken: registering it can throw (the set allocates), and the token is then destroyed
    // on the way out, after the lock is released. Its destructor takes the lock, and unregisters only a registered token.
    std::unique_ptr<ThreadPoolToken> t(new ThreadPoolToken(this, mode));
    std::lock_guard unique_lock(_lock);
    // Lets a test throw here, which is what running out of memory while registering looks like.
    TEST_SYNC_POINT("ThreadPool::new_token:register");
    InsertOrDie(&_tokens, t.get());
    t->_registered = true;
    return t;
}

void ThreadPool::release_token(ThreadPoolToken* t) {
    std::lock_guard unique_lock(_lock);
    CHECK(!t->is_active()) << strings::Substitute("Token with state $0 may not be released",
                                                  ThreadPoolToken::state_to_string(t->state()));
    CHECK_EQ(1, _tokens.erase(t));
}

Status ThreadPool::submit(std::shared_ptr<Runnable> r, Priority pri) {
    return do_submit(std::move(r), _tokenless.get(), pri);
}

Status ThreadPool::submit_func(std::function<void()> f, Priority pri) {
    return submit(std::make_shared<FunctionRunnable>(std::move(f)), pri);
}

Status ThreadPool::do_submit(std::shared_ptr<Runnable> r, ThreadPoolToken* token, Priority pri) {
    DCHECK(token);
    MonoTime submit_time = MonoTime::Now();

    std::unique_lock unique_lock(_lock);
    if (PREDICT_FALSE(!_pool_status.ok())) {
        return _pool_status;
    }

    if (PREDICT_FALSE(!token->may_submit_new_tasks())) {
        return Status::ServiceUnavailable("Thread pool token was shut down");
    }

    // Size limit check.
    int64_t capacity_remaining = 0;
    const int cur_max_threads = _max_threads.load(std::memory_order_acquire);
    if (cur_max_threads >= _active_threads) {
        capacity_remaining = static_cast<int64_t>(cur_max_threads) - _active_threads +
                             static_cast<int64_t>(_max_queue_size) - _total_queued_tasks;
    } else {
        // dynamic decrease _max_threads
        capacity_remaining = static_cast<int64_t>(_max_queue_size) - _total_queued_tasks;
    }
    TEST_SYNC_POINT_CALLBACK("ThreadPool::do_submit:1", &capacity_remaining);
    if (capacity_remaining < 1) {
        return Status::ServiceUnavailable(strings::Substitute(
                "Thread pool is at capacity ($0/$1 tasks running, $2/$3 tasks queued)",
                _num_threads + _num_threads_pending_start, _max_threads.load(std::memory_order_acquire),
                _total_queued_tasks, _max_queue_size));
    }

    // Should we create another thread?

    // We assume that each current inactive thread will grab one item from the
    // queue.  If it seems like we'll need another thread, we create one.
    //
    // Rather than creating the thread here, while holding the lock, we defer
    // it to down below. This is because thread creation can be rather slow
    // (hundreds of milliseconds in some cases) and we'd like to allow the
    // existing threads to continue to process tasks while we do so.
    //
    // In theory, a currently active thread could finish immediately after this
    // calculation but before our new worker starts running. This would mean we
    // created a thread we didn't really need. However, this race is unavoidable
    // and harmless.
    //
    // Of course, we never create more than _max_threads threads no matter what.
    int threads_from_this_submit = token->is_active() && token->mode() == ExecutionMode::SERIAL ? 0 : 1;
    int inactive_threads = _num_threads + _num_threads_pending_start - _active_threads;
    int additional_threads = static_cast<int>(_queue.size()) + threads_from_this_submit - inactive_threads;
    bool need_a_thread = false;
    bool sole_thread = false;
    if (additional_threads > 0 &&
        _num_threads + _num_threads_pending_start < _max_threads.load(std::memory_order_acquire)) {
        need_a_thread = true;
        _num_threads_pending_start++;
        sole_thread = (_num_threads + _num_threads_pending_start == 1);
    }

    // When this submit needs to create the very first thread for the pool
    // (sole_thread == true), create it while still holding the lock and BEFORE
    // enqueuing the task.
    //
    // Why create before enqueue?
    //   If thread creation fails and no threads exist, the caller receives an
    //   error and performs its own cleanup (e.g. counting down a latch). If the
    //   task were already in the queue, a later successful submit could spawn a
    //   thread that picks up the orphaned task, executing it against already-
    //   destroyed state — a use-after-free.
    //
    // Why hold the lock during thread creation?
    //   If we released the lock, a concurrent submitter could see our
    //   _num_threads_pending_start and assume a thread is available, enqueue
    //   its task without creating a thread, and then have that task stranded
    //   if our create_thread() fails. The pool has zero threads here, so no
    //   worker is blocked waiting for this lock.
    if (sole_thread) {
        Status status;
        try {
            status = create_thread();
        } catch (...) {
            // create_thread() throws only when describing its failure runs out of memory; the thread did not
            // start either. Nothing has been accepted yet, so the exception may leave submit(), but the slot
            // must not stay behind: it would read as a thread about to start, and the next submit would queue
            // its task for a thread that never comes.
            release_pending_threads_unlocked(1);
            throw;
        }
        if (!status.ok()) {
            release_pending_threads_unlocked(1);
            return status;
        }
    }

    TEST_SYNC_POINT_CALLBACK("ThreadPool::do_submit:replace_task", &r);

    Task task;
    task.runnable = std::move(r);
    task.submit_time = submit_time;

    // Add the task to the token's queue.
    //
    // This has to give the strong exception guarantee. Both pushes below allocate and can throw
    // std::bad_alloc, and a caller whose submit() threw takes that as "the runnable was never accepted"
    // and rolls back whatever the runnable was going to do (TabletParallelCompactionManager::
    // submit_subtasks_from_groups(), for one, unregisters the subtask and returns its limiter token).
    // A runnable left in the token's entries after such a throw would be dispatched by the next
    // submission through that token, against state that no longer exists. So the token goes onto the
    // dispatch queue first, where std::deque::pop_back() can always unwind it, and the entry is pushed
    // last: nothing is left behind if either push fails.
    ThreadPoolToken::State state = token->state();
    DCHECK(state == ThreadPoolToken::State::IDLE || state == ThreadPoolToken::State::RUNNING);
    const bool queue_token = state == ThreadPoolToken::State::IDLE || token->mode() == ExecutionMode::CONCURRENT;
    bool token_queued = false;
    try {
        if (queue_token) {
            _queue.emplace_back(token);
            token_queued = true;
        }
        // Lets a test throw here, i.e. once the token is queued but before its entry exists.
        TEST_SYNC_POINT_CALLBACK("ThreadPool::do_submit:before_push_entry", token);
        token->_entries.emplace_back(pri, std::move(task));
    } catch (...) {
        if (token_queued) {
            _queue.pop_back();
        }
        if (need_a_thread && !sole_thread) {
            // The thread this submit was about to create below is not going to be created.
            release_pending_threads_unlocked(1);
        }
        throw;
    }
    if (state == ThreadPoolToken::State::IDLE) {
        token->transition(ThreadPoolToken::State::RUNNING);
    }
    _total_queued_tasks++;

    // Wake up an idle thread for this task. Choosing the thread at the front of
    // the list ensures LIFO semantics as idling threads are also added to the front.
    //
    // If there are no idle threads, the new task remains on the queue and is
    // processed by an active thread (or a thread we're about to create) at some
    // point in the future.
    if (!_idle_threads.empty()) {
        _idle_threads.front().not_empty.notify_one();
        _idle_threads.pop_front();
    }
    unique_lock.unlock();

    if (need_a_thread && !sole_thread) {
        // The task has been accepted, so from here on submit() has to return OK and must not throw (see the
        // comment above the pushes). A thread that fails to start only costs parallelism: another one runs the
        // task, as the last running thread does not exit while a thread is being created (dispatch_thread()).
        // Reporting the failure needs memory, which may be what ran out: create_thread() throws when it cannot
        // build the Status describing the failure, and logging that Status can throw too. Either way the slot is
        // given back, and the failure is logged as far as memory allows.
        Status status;
        bool have_status = true;
        try {
            status = create_thread();
        } catch (...) {
            // No thread was started, and the Status that would say why could not be built.
            have_status = false;
        }
        if (!have_status || !status.ok()) {
            unique_lock.lock();
            release_pending_threads_unlocked(1);
            unique_lock.unlock();
            log_create_thread_failure(_name, have_status ? &status : nullptr);
        }
    }

    return Status::OK();
}

void ThreadPool::wait() {
    std::unique_lock l(_lock);
    check_not_pool_thread_unlocked();
    while (_total_queued_tasks > 0 || _active_threads > 0) {
        _idle_cond.wait(l);
    }
}

bool ThreadPool::wait_for(const MonoDelta& delta) {
    std::unique_lock l(_lock);
    check_not_pool_thread_unlocked();
    return _idle_cond.wait_for(l, std::chrono::nanoseconds(delta.ToNanoseconds()),
                               [&]() { return _total_queued_tasks <= 0 && _active_threads <= 0; });
}

Status ThreadPool::update_max_threads(int max_threads) {
    if (max_threads < this->_min_threads) {
        std::string err_msg = strings::Substitute("invalid max threads num $0 :  min threads num: $1",
                                                  std::to_string(max_threads), std::to_string(this->_min_threads));
        LOG(WARNING) << err_msg;
        return Status::InvalidArgument(err_msg);
    } else {
        _max_threads.store(max_threads, std::memory_order_release);
        LOG(INFO) << "ThreadPool " << _name << " update max threads : " << _max_threads.load(std::memory_order_acquire);
    }
    return Status::OK();
}

Status ThreadPool::update_min_threads(int min_threads) {
    if (min_threads > this->_max_threads) {
        std::string err_msg = strings::Substitute("invalid min threads num $0 :  max threads num: $1",
                                                  std::to_string(min_threads), std::to_string(this->_max_threads));
        LOG(WARNING) << err_msg;
        return Status::InvalidArgument(err_msg);
    } else {
        _min_threads.store(min_threads, std::memory_order_release);
        LOG(INFO) << "ThreadPool " << _name << " update min threads : " << _min_threads.load(std::memory_order_acquire);
    }
    return Status::OK();
}

static void _bind_cpus_inlock(Thread* thread, const size_t thread_index, const CpuUtil::CpuIds& cpuids,
                              const std::vector<CpuUtil::CpuIds>& borrowed_cpuids) {
    if (borrowed_cpuids.empty() || thread_index < cpuids.size()) {
        CpuUtil::bind_cpus(thread, cpuids);
        return;
    }

    // Assign the thread to all cpuids (including cpuids and borrowed_cpuids) in a round-robin manner
    // based on thread_index.

    size_t num_total_cpuids = cpuids.size();
    for (const auto& cur_borrowed_cpuids : borrowed_cpuids) {
        num_total_cpuids += cur_borrowed_cpuids.size();
    }

    if (num_total_cpuids == 0) {
        CpuUtil::bind_cpus(thread, cpuids);
        return;
    }

    const size_t normalized_thread_index = thread_index % num_total_cpuids;
    if (normalized_thread_index < cpuids.size()) {
        CpuUtil::bind_cpus(thread, cpuids);
        return;
    }
    size_t num_threads = cpuids.size();
    for (const auto& cur_borrowed_cpuids : borrowed_cpuids) {
        num_threads += cur_borrowed_cpuids.size();
        if (normalized_thread_index < num_threads) {
            CpuUtil::bind_cpus(thread, cur_borrowed_cpuids);
            return;
        }
    }
}

void ThreadPool::bind_cpus(const CpuUtil::CpuIds& cpuids, const std::vector<CpuUtil::CpuIds>& borrowed_cpuids) {
    std::lock_guard<std::mutex> lock(_lock);
    _cpuids = cpuids;
    _borrowed_cpuids = borrowed_cpuids;

    int i = 0;
    for (auto* thread : _threads) {
        _bind_cpus_inlock(thread, i++, cpuids, borrowed_cpuids);
    }
}

void ThreadPool::dispatch_thread() {
    std::unique_lock l(_lock);
    auto* current_thread = Thread::current_thread();
    InsertOrDie(&_threads, current_thread);
    DCHECK_GT(_num_threads_pending_start, 0);
    _num_threads++;
    _num_threads_pending_start--;
    // If we are one of the first '_min_threads' to start, we must be
    // a "permanent" thread.
    bool permanent = _num_threads <= _min_threads;

    // Owned by this worker thread and added/removed from _idle_threads as needed.
    IdleThread me;

    _bind_cpus_inlock(current_thread, _num_threads - 1, _cpuids, _borrowed_cpuids);

    while (true) {
        // Note: Status::Aborted() is used to indicate normal shutdown.
        if (!_pool_status.ok()) {
            // A failure to log must not end this thread before it has left the pool below.
            try {
                // Lets a test throw here, which is what running out of memory while logging looks like.
                TEST_SYNC_POINT("ThreadPool::dispatch_thread:log_exit");
                VLOG(2) << "DispatchThread exiting: " << _pool_status.message();
            } catch (...) {
            }
            break;
        }

        if (_queue.empty()) {
            current_thread->set_idle(true);
            // There's no work to do, let's go idle.
            //
            // Note: if FIFO behavior is desired, it's as simple as changing this to push_back().
            _idle_threads.push_front(me);
            SCOPED_CLEANUP({
                // For some wake ups (i.e. shutdown or do_submit) this thread is
                // guaranteed to be unlinked after being awakened. In others (i.e.
                // spurious wake-up or Wait timeout), it'll still be linked.
                if (me.is_linked()) {
                    _idle_threads.erase(_idle_threads.iterator_to(me));
                }
            });
            if (permanent) {
                me.not_empty.wait(l);
            } else {
                auto timeout = std::chrono::nanoseconds(_idle_timeout.ToNanoseconds());
                if (_num_threads == 1 && _num_threads_pending_start > 0) {
                    // This thread will stay after the timeout while another thread is being created (below). Wait
                    // at least a millisecond each time: with an idle timeout of zero it would spin on _lock until
                    // the creation is done.
                    timeout = std::max(timeout, std::chrono::nanoseconds(std::chrono::milliseconds(1)));
                }
                if (me.not_empty.wait_for(l, timeout) == std::cv_status::timeout) {
                    // Lets a test count how often an idle thread of this pool wakes up on its timeout.
                    TEST_SYNC_POINT_CALLBACK("ThreadPool::dispatch_thread:idle_timeout", this);
                    // After much investigation, it appears that pthread condition variables have
                    // a weird behavior in which they can return ETIMEDOUT from timed_wait even if
                    // another thread did in fact signal. Apparently after a timeout there is some
                    // brief period during which another thread may actually grab the internal mutex
                    // protecting the state, signal, and release again before we get the mutex. So,
                    // we'll recheck the empty queue case regardless.
                    //
                    // The last running thread also stays while another thread is being created. A submit
                    // counts that one as a thread that will run its task (do_submit()), so if the creation
                    // fails, a task queued in the meantime would be left with no thread to run it.
                    if (_queue.empty() && (_num_threads > 1 || _num_threads_pending_start == 0)) {
                        // A failure to log must not end this thread before it has left the pool below.
                        try {
                            TEST_SYNC_POINT("ThreadPool::dispatch_thread:log_exit");
                            VLOG(3) << "Releasing worker thread from pool " << _name << " after "
                                    << _idle_timeout.ToMilliseconds() << "ms of idle time.";
                        } catch (...) {
                        }
                        break;
                    }
                }
            }
            continue;
        }

        // Get the next token and task to execute.
        current_thread->set_idle(false);
        ThreadPoolToken* token = _queue.front();
        _queue.pop_front();
        DCHECK_EQ(ThreadPoolToken::State::RUNNING, token->state());
        DCHECK(!token->_entries.empty());
        Task task = std::move(token->_entries.front());
        token->_entries.pop_front();
        token->_active_threads++;
        --_total_queued_tasks;
        ++_active_threads;

        l.unlock();

        MonoTime start_time = MonoTime::Now();
        // Execute the task.
        //
        // Whether an exception thrown by the task is swallowed is selected by
        // enable_threadpool_catch_task_exception, default false.
        //
        // The flag deliberately selects between "there is an enclosing catch clause" and
        // "there is none" rather than between two behaviours inside a single catch clause,
        // and the difference is observable. A catch(...) always matches, so its mere presence
        // makes phase 1 of unwinding find a handler and phase 2 run cleanups on the way out:
        // DeferOp and task destructors execute, and any CountDownLatch they release lets a
        // waiter proceed - and possibly report success - before a rethrow from inside the
        // handler could abort the process. With no enclosing catch clause the exception finds
        // no handler and terminates at the throw point without unwinding, so no completion
        // signal is ever delivered. Only the latter is the fail-stop behaviour we want by
        // default, so the flag must be tested here and not inside a catch block.
        if (!config::enable_threadpool_catch_task_exception) {
            task.runnable->run();
        } else {
            // Catching here only prevents the worker thread from dying. It does NOT make the
            // task exception safe: a task that signals completion from a DeferOp or from its
            // destructor while its result write is skipped will be reported to its waiter as
            // success, because an unset Status/StatusPB reads as OK. That combination silently
            // produces wrong results rather than a failure, which is why this is opt-in.
            //
            // The task's destructor runs via task.runnable.reset() below and cleans up
            // RAII-managed resources; non-RAII resources must be managed by the task itself.
            //
            // The counter goes first and the logging cannot throw (log_task_exception()): a second exception
            // from in here would end the process, which is what the setting is there to avoid. The counter still
            // allocates on its first update in a thread (bvar gives each thread its own agent), but no catched scope
            // is active here, so that fails only when the allocator itself does, which the BE does not survive anyway.
            try {
                task.runnable->run();
            } catch (const std::bad_alloc& e) {
                g_threadpool_task_exception_total << 1;
                log_task_exception(_name, "std::bad_alloc", e.what());
            } catch (const std::exception& e) {
                g_threadpool_task_exception_total << 1;
                log_task_exception(_name, "exception", e.what());
            } catch (...) {
                g_threadpool_task_exception_total << 1;
                log_task_exception(_name, "unknown exception", nullptr);
            }
        }
        current_thread->inc_finished_tasks();

        // Destruct the task while we do not hold the lock.
        //
        // The task's destructor may be expensive if it has a lot of bound
        // objects, and we don't want to block submission of the threadpool.
        // In the worst case, the destructor might even try to do something
        // with this threadpool, and produce a deadlock.
        //
        // This will clean up any RAII-managed resources in the task, even if the task
        // threw an exception. However, if the task is not exception-safe (e.g., uses
        // raw pointers, manual lock/unlock, etc.), resources may still be leaked.
        task.runnable.reset();
        MonoTime finish_time = MonoTime::Now();

        _total_executed_tasks.increment(1);
        _total_pending_time_ns.increment(start_time.GetDeltaSince(task.submit_time).ToNanoseconds());
        _total_execute_time_ns.increment(finish_time.GetDeltaSince(start_time).ToNanoseconds());

        l.lock();
        _last_active_timestamp = MonoTime::Now();

        // Possible states:
        // 1. The token was shut down while we ran its task. Transition to QUIESCED.
        // 2. The token has no more queued tasks. Transition back to IDLE.
        // 3. The token has more tasks. Requeue it and transition back to RUNNABLE.
        ThreadPoolToken::State state = token->state();
        DCHECK(state == ThreadPoolToken::State::RUNNING || state == ThreadPoolToken::State::QUIESCING);
        if (--token->_active_threads == 0) {
            if (state == ThreadPoolToken::State::QUIESCING) {
                DCHECK(token->_entries.empty());
                token->transition(ThreadPoolToken::State::QUIESCED);
            } else if (token->_entries.empty()) {
                token->transition(ThreadPoolToken::State::IDLE);
            } else if (token->mode() == ExecutionMode::SERIAL) {
                _queue.emplace_back(token);
            }
        }
        if (--_active_threads == 0) {
            _idle_cond.notify_all();
        }
    }

    // It's important that we hold the lock between exiting the loop and dropping
    // _num_threads. Otherwise it's possible someone else could come along here
    // and add a new task just as the last running thread is about to exit.
    CHECK(l.owns_lock());

    CHECK_EQ(_threads.erase(Thread::current_thread()), 1);
    _num_threads--;
    if (_num_threads + _num_threads_pending_start == 0) {
        _no_threads_cond.notify_all();

        // Sanity check: if we're the last thread exiting, the queue ought to be
        // empty. Otherwise it will never get processed.
        CHECK(_queue.empty());
        DCHECK_EQ(0, _total_queued_tasks);
    }
    current_thread->set_idle(true);
}

Status ThreadPool::create_thread() {
    // Thread::create() allocates (a new Thread object among other things) and can throw std::bad_alloc.
    // do_submit() calls this both before a task is accepted, where a throw would leave
    // _num_threads_pending_start incremented and shutdown() waiting for it forever, and after, where
    // submit() must not throw any more: the caller would take the exception as "the task was never
    // accepted" and roll back what the queued task is about to do. Report the failure as a Status, so
    // both call sites settle the pending-thread count the way they do for any other creation failure.
    //
    // Building that Status needs memory as well. When that runs out too, the exception does leave here,
    // and no thread was started then either (Thread::create() reports success once the thread runs):
    // init() and do_submit() give the slot back in that case as well, and do_submit() keeps the
    // exception to itself once it has accepted the task.
    try {
        Status status;
        TEST_SYNC_POINT_CALLBACK("ThreadPool::create_thread", &status);
        if (!status.ok()) {
            return status;
        }
        return Thread::create("thread pool", _name, &ThreadPool::dispatch_thread, this, nullptr);
    } catch (const std::exception& e) {
        // Lets a test throw here, which is what running out of memory while describing the failure looks like.
        TEST_SYNC_POINT("ThreadPool::create_thread:describe_failure");
        return Status::RuntimeError(strings::Substitute("Failed to create thread for pool $0: $1", _name, e.what()));
    } catch (...) {
        return Status::RuntimeError(
                strings::Substitute("Failed to create thread for pool $0: unknown exception", _name));
    }
}

void ThreadPool::release_pending_threads_unlocked(int count) {
    DCHECK_GE(_num_threads_pending_start, count);
    _num_threads_pending_start -= count;
    if (_num_threads + _num_threads_pending_start == 0) {
        _no_threads_cond.notify_all();
    }
}

void ThreadPool::check_not_pool_thread_unlocked() {
    Thread* current = Thread::current_thread();
    if (ContainsKey(_threads, current)) {
        LOG(FATAL) << strings::Substitute(
                "Thread belonging to thread pool '$0' with "
                "name '$1' called pool function that would result in deadlock",
                _name, current->name());
    }
}

void ThreadPool::_pop_and_cancel_tasks_in_queue(PriorityQueue<ThreadPool::NUM_PRIORITY, ThreadPool::Task>& pq) {
    while (!pq.empty()) {
        try {
            (pq.front().runnable)->cancel();
        } catch (...) {
            LOG(WARNING) << "Exception while cancelling runnable";
        }
        pq.pop_front();
    }
}

Status ConcurrencyLimitedThreadPoolToken::submit(std::shared_ptr<Runnable> task,
                                                 std::chrono::system_clock::time_point deadline) {
    if (!_sem->try_acquire_until(deadline)) {
        auto t = MilliSecondsSinceEpochFromTimePoint(deadline);
        return Status::TimedOut(fmt::format("acquire semaphore reached deadline={}", t));
    }
    // The permit goes back unless the pool accepts the task, which then releases it when the task runs or is
    // cancelled. That includes a throw from building or submitting the task; otherwise the token would lose the
    // permit for good.
    auto release_permit = MakeScopedCleanup([this]() { _sem->release(); });
    auto runnable_task = std::move(task); // Disable compilation warnings
    // Once accepted, the task gives the permit back however it ends, also when run() or cancel() throws and the
    // pool is set to carry on after a task exception (enable_threadpool_catch_task_exception).
    auto token_task = std::make_shared<CancellableRunnable>(
            [t = runnable_task, sem = _sem] {
                SCOPED_CLEANUP({ sem->release(); });
                t->run();
            },
            [t = runnable_task, sem = _sem] {
                SCOPED_CLEANUP({ sem->release(); });
                t->cancel();
            });
    auto st = _pool->submit(std::move(token_task));
    if (st.ok()) {
        release_permit.cancel();
    }
    return st;
}

Status ConcurrencyLimitedThreadPoolToken::submit_func(std::function<void()> f,
                                                      std::chrono::system_clock::time_point deadline) {
    return submit(std::make_shared<FunctionRunnable>(std::move(f)), deadline);
}

std::ostream& operator<<(std::ostream& o, ThreadPoolToken::State s) {
    return o << ThreadPoolToken::state_to_string(s);
}

} // namespace starrocks
