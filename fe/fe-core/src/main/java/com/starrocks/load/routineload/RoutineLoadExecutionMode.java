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

package com.starrocks.load.routineload;

import com.starrocks.common.AnalysisException;
import com.starrocks.common.Config;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.Locale;

/**
 * How the rounds of a routine load job are executed, set by the job property execution_mode. A job created before
 * execution modes existed has no such property and runs CLASSIC.
 */
public enum RoutineLoadExecutionMode {
    // Each task consumes some of the partitions on one BE, which commits the task's transaction.
    CLASSIC(5000, 10),
    // Each round is one transaction over the partitions with new data, planned and committed by FE and executed by
    // several instances on several nodes.
    COORDINATED(200, 1);

    public static final String PROPERTY = "execution_mode";

    private static final Logger LOG = LogManager.getLogger(RoutineLoadExecutionMode.class);

    private final long minLoadIntervalMs;
    private final long defaultLoadIntervalSecond;

    RoutineLoadExecutionMode(long minLoadIntervalMs, long defaultLoadIntervalSecond) {
        this.minLoadIntervalMs = minLoadIntervalMs;
        this.defaultLoadIntervalSecond = defaultLoadIntervalSecond;
    }

    public long getMinLoadIntervalMs() {
        return minLoadIntervalMs;
    }

    // the same minimum for the legacy max_batch_interval, which is in whole seconds
    public long getMinLoadIntervalSecond() {
        return (minLoadIntervalMs + 999) / 1000;
    }

    // the interval of a job that sets none; the legacy max_batch_interval keeps whole seconds
    public long getDefaultLoadIntervalSecond() {
        return defaultLoadIntervalSecond;
    }

    public String toPropertyValue() {
        return name().toLowerCase(Locale.ROOT);
    }

    public static RoutineLoadExecutionMode parse(String value) throws AnalysisException {
        for (RoutineLoadExecutionMode mode : values()) {
            if (mode.toPropertyValue().equalsIgnoreCase(value == null ? null : value.trim())) {
                return mode;
            }
        }
        throw new AnalysisException(PROPERTY + " should be classic or coordinated, but is " + value);
    }

    /**
     * Returns the mode a job property holds. A job without the property, or with a value this FE does not know,
     * runs CLASSIC.
     */
    public static RoutineLoadExecutionMode fromJobProperty(String value) {
        if (value == null) {
            return CLASSIC;
        }
        try {
            return parse(value);
        } catch (AnalysisException e) {
            return CLASSIC;
        }
    }

    /**
     * Returns the mode of a new Kafka job that does not set one. An invalid config value falls back to CLASSIC, the
     * behavior before execution modes existed.
     */
    public static RoutineLoadExecutionMode defaultForNewJob() {
        try {
            return parse(Config.routine_load_default_execution_mode);
        } catch (AnalysisException e) {
            LOG.warn("invalid routine_load_default_execution_mode {}, new jobs use classic",
                    Config.routine_load_default_execution_mode);
            return CLASSIC;
        }
    }
}
