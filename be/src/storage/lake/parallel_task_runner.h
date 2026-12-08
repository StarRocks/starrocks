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

#include <cstdint>
#include <functional>
#include <mutex>

#include "base/concurrency/countdown_latch.h"
#include "common/status.h"
#include "fs/remote_read_context.h"

namespace starrocks {
class ThreadPoolToken;
class Trace;
} // namespace starrocks

namespace starrocks::lake {

// One fan-out/join for a loop that spreads its iterations over a thread-pool token.
//
// Every parallel step in the primary-key publish path had the same shape written out by hand:
// iterate the work items on the caller thread, run each one either on a token or inline, join, then
// check a single aggregated status. Nine copies of that shape had drifted apart in two ways that
// this class settles:
//
//   * Submit failure. Two copies ran the task inline instead; the rest recorded the submit error and
//     failed the publish. Running inline is strictly more robust -- the task is going to run either
//     way, and a token only refuses while it is shutting down -- so that is what happens here.
//   * Trace propagation. TRACE_COUNTER_* reads a thread-local current trace that pool workers do not
//     inherit, so a counter incremented inside a submitted task is silently dropped (the macro is a
//     no-op with no current trace). Only two of the nine copies adopted the caller's trace. This
//     always does, which is why counters such as `multi_get_us` now survive a parallel PK-index read.
//   * Remote read attribution. The caller's remote read context (a publish's LOAD scope) is just as
//     thread-local, so each submitted task adopts it too; without it the files a task opens -- the
//     source segments a column-mode partial update reads, say -- were read with no attribution.
//
// `token == nullptr` means run everything inline on the caller thread. That is how every caller
// degrades when the work is too small to be worth a pool round-trip, so it is a first-class mode
// rather than an error.
//
// A task the token accepted but never ran fails join(). ThreadPool::shutdown() and
// ThreadPoolToken::shutdown() discard queued tasks without running them and still let the token's
// wait() return. Each task is therefore submitted as a CancellableRunnable and counted on a latch, like
// the publish tasks in LakeServiceImpl::publish_version: the task counts the latch down when it runs or
// when it is cancelled, and wait() returns only once the latch reaches zero. Waiting on the token alone
// is not enough, because ThreadPool::shutdown() wakes the token's waiters before it cancels the tasks it
// dropped.
//
// A task that fails does not cancel the tasks after it: several callers depend on side effects --
// releasing per-segment state, accumulating IO stats -- that must still happen on a publish that is
// going to fail. The first error is kept and returned from join().
//
// run() may be called concurrently by multiple producers. Finish all producers before calling
// join() or destroying the runner; otherwise a new task could be submitted after the wait returns.
// When producers and their tasks share a pool, join from outside that pool after the producers
// finish, so no worker waits for queued work in its own pool. The runner must outlive its tasks;
// the destructor waits for them to keep them from writing into a destroyed mutex.
class ParallelTaskRunner {
public:
    // `token` may be null (inline mode). When non-null it must outlive this runner.
    explicit ParallelTaskRunner(ThreadPoolToken* token);

    // Waits for any still-running task (wait(), not join()). Prefer calling join() explicitly so the
    // error is observed.
    ~ParallelTaskRunner();

    ParallelTaskRunner(const ParallelTaskRunner&) = delete;
    ParallelTaskRunner& operator=(const ParallelTaskRunner&) = delete;

    // Run one task, on the token when there is one, inline otherwise. Captured state must stay alive
    // until join() returns.
    void run(std::function<Status()> task);

    // Wait for every task submitted so far and return the first error, or OK. Idempotent. Returns
    // Aborted when some task the token accepted did not run to completion: one a pool or token shutdown
    // cancelled, or one that threw on a pool that catches task exceptions.
    Status join();

    // Wait until every task submitted so far has run or been cancelled, and nothing else: it builds no
    // status, so it does not allocate. For cleanup that only needs the tasks gone before their captured
    // state is destroyed (the destructor, scope guards that run while unwinding); callers that use the
    // results call join().
    void wait();

private:
    void record(const Status& st);
    // Marks one accepted task as gone: it ran (`completed`), was cancelled, or threw. Allocates nothing,
    // because it also runs from Runnable::cancel(), whose exceptions the pool swallows. Counts the latch
    // down last: once it reaches zero, wait() may return and the runner may be destroyed.
    void task_done(bool completed);

    ThreadPoolToken* _token;
    // The caller thread's trace, re-adopted inside each submitted task. Null when the caller is not
    // tracing, which ScopedAdoptTrace handles.
    Trace* _trace;
    // The caller thread's remote read context, likewise; unset when the caller has none.
    RemoteReadContext _remote_read;
    std::mutex _mutex;
    Status _status;
    // Counts the tasks the token accepted that have neither run nor been cancelled yet.
    CountDownLatch _pending{0};
    // Accepted tasks that did not run to completion: cancelled by a shutdown, or ended by an exception.
    // Guarded by _mutex.
    int64_t _not_completed = 0;
};

} // namespace starrocks::lake
