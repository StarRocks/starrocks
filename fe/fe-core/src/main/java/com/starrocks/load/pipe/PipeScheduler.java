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

package com.starrocks.load.pipe;

import com.starrocks.common.Config;
import com.starrocks.common.util.LeaderDaemon;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

/**
 * PipeScheduler: the leader's round over every type of pipe, run one type after another
 */
public class PipeScheduler extends LeaderDaemon {

    /**
     * The scheduling of one type of pipe. Each round runs the handlers in order on this daemon's thread; one that
     * throws does not stop the others, and a stopping leader starts no further handler.
     */
    public interface Handler {
        /** One round. */
        void runCycle(long nowMs);

        /** Leadership has ended: drop what this leader term kept, so the next one starts clean. */
        void onLeaderStopped();
    }

    private static final Logger LOG = LogManager.getLogger(PipeScheduler.class);

    private final PipeManager pipeManager;

    public PipeScheduler(PipeManager pm) {
        super("pipe-scheduler", Config.pipe_scheduler_interval_millis);
        this.pipeManager = pm;
    }

    @Override
    protected void runAfterLeaseValid() {
        for (Handler handler : pipeManager.getScheduleHandlers()) {
            if (isStopRequested()) {
                return;
            }
            try {
                handler.runCycle(System.currentTimeMillis());
            } catch (Throwable e) {
                LOG.warn("Failed to process one round of {}", handler.getClass().getSimpleName(), e);
            }
        }
    }

    @Override
    protected void onStopped() {
        for (Handler handler : pipeManager.getScheduleHandlers()) {
            try {
                handler.onLeaderStopped();
            } catch (Throwable e) {
                LOG.warn("Failed to stop {} for leader handoff", handler.getClass().getSimpleName(), e);
            }
        }
    }
}
