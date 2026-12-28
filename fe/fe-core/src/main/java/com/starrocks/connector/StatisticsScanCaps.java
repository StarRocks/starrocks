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

package com.starrocks.connector;

import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.SessionVariable;

import java.util.List;
import java.util.function.Function;

// Bounded-cost statistics-scan budgets (design 2.2/2.4): the external ANALYZE job stashes the caps on the
// session variable so they ride the normal query path to the connector without a bespoke ANALYZE->connector
// channel. These variables are INVISIBLE but NOT read-only (the job must set them at runtime), so a user could
// SET/SET GLOBAL them; a truncated scan on an ordinary query would silently drop rows. Only honor the budget
// inside a statistics-collection context so a plain SELECT can never be capped.
public final class StatisticsScanCaps {
    private StatisticsScanCaps() {
    }

    // Copies the active statistics-scan caps onto a scan's remote-files request. Leaves the request untouched
    // outside a statistics-collection context or when no cap is configured.
    public static void apply(GetRemoteFilesParams.Builder builder, ConnectContext connectContext) {
        if (connectContext == null || !connectContext.isStatisticsConnection()) {
            return;
        }
        SessionVariable sessionVariable = connectContext.getSessionVariable();
        builder.setScanBytesCap(sessionVariable.getExternalStatsScanBytesCap());
        builder.setScanFilesCap(sessionVariable.getExternalStatsScanFilesCap());
        builder.setScanRowsCap(sessionVariable.getExternalStatsScanRowsCap());
    }

    // The statistics sample of the tasks a connector has already listed in full (its SDK plans a scan in one call), for
    // a connector that cannot stop listing early. Returns the tasks as they are outside a statistics-collection
    // context or when no cap is configured.
    public static <T> List<T> sample(List<T> tasks, Function<T, ScanBudgetSampler.Task> view,
                                     ConnectContext connectContext) {
        if (connectContext == null || !connectContext.isStatisticsConnection()) {
            return tasks;
        }
        SessionVariable sessionVariable = connectContext.getSessionVariable();
        long bytesCap = sessionVariable.getExternalStatsScanBytesCap();
        long filesCap = sessionVariable.getExternalStatsScanFilesCap();
        long rowsCap = sessionVariable.getExternalStatsScanRowsCap();
        if (bytesCap <= 0 && filesCap <= 0 && rowsCap <= 0) {
            return tasks;
        }
        return ScanBudgetSampler.pickSampleTasks(tasks.iterator(), view, bytesCap, filesCap, rowsCap, 0);
    }
}
