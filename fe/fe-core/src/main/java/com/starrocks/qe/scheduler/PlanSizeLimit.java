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

package com.starrocks.qe.scheduler;

import com.starrocks.common.AnalysisException;
import com.starrocks.common.util.DebugUtil;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.SessionVariable;
import com.starrocks.thrift.TUniqueId;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

/**
 * Rejects a query whose plan is too large for the FE to hold before deploying it, see
 * {@link SessionVariable#PLAN_FRAGMENT_NUM_LIMIT}. The limit is checked before any scan range is listed or
 * fragment serialized and sent, which is where such a plan otherwise fills the FE heap.
 */
public final class PlanSizeLimit {
    private static final Logger LOG = LogManager.getLogger(PlanSizeLimit.class);

    private PlanSizeLimit() {
    }

    /**
     * Thrown when the limit is exceeded. It is raised after planning, so StmtExecutor maps it explicitly to an
     * analysis error instead of an internal one.
     */
    public static class ExceededException extends AnalysisException {
        public ExceededException(String msg) {
            super(msg);
        }
    }

    public static void checkFragmentNum(ConnectContext context, TUniqueId queryId, int fragmentNum)
            throws ExceededException {
        if (context == null) {
            return;
        }
        int limit = context.getSessionVariable().getPlanFragmentNumLimit();
        if (limit <= 0 || fragmentNum <= limit) {
            return;
        }
        String msg = "Exceeded the limit of number of plan fragments of a query. Number of fragments allowed: "
                + limit + ", number of fragments in the plan: " + fragmentNum
                + ". A view referenced many times is inlined once per reference; consider rewriting it as a CTE, "
                + "or change the limit by set variable " + SessionVariable.PLAN_FRAGMENT_NUM_LIMIT + ".";
        LOG.warn("{} queryId: {}", msg, queryId == null ? "" : DebugUtil.printId(queryId));
        throw new ExceededException(msg);
    }
}
