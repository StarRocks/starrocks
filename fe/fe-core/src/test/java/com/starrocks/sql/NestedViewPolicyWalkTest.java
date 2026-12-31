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

package com.starrocks.sql;

import com.starrocks.catalog.View;
import com.starrocks.qe.ConnectContext;
import com.starrocks.sql.analyzer.PlannerMetaLocker;
import com.starrocks.sql.analyzer.PreResolvedState;
import com.starrocks.sql.analyzer.PreResolvedViewBodies;
import com.starrocks.sql.ast.QueryStatement;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.ast.TableRelation;
import com.starrocks.sql.plan.PlanTestBase;
import mockit.Invocation;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Before the lock is taken, the planner walks the statement for what the policies of its external
 * tables read (PlannerMetaLocker#addTablesReadByExternalTablePolicies), following each view
 * reference into a body: the one parsed for that reference, else every body the pre-pass filed for
 * the view, one per reference to it in the statement. Walking all of those at each reference, and
 * again at each level of nesting, grew faster than the references: five levels of a view named
 * twice in the next one walked over a million bodies for 63 references. The walk is to reach no
 * more view references than the statement has.
 *
 * Only the case falling back to the pre-pass's bodies reproduces that growth, and fails without the
 * fix. With a body per reference, the walk already reached each reference once before the fix: that
 * case guards against a regression. That each table's policies are looked up once is tested in
 * WholePhaseLockPolicyTest#testLockSetLooksPoliciesUpOncePerTable.
 */
public class NestedViewPolicyWalkTest extends PlanTestBase {
    private static final int DEPTH = 5;
    // pw_vk names pw_v(k-1) twice: 2^(DEPTH+1) - 1 view references in all
    private static final int REFERENCES = (1 << (DEPTH + 1)) - 1;

    @AfterEach
    public void dropViews() throws Exception {
        for (int depth = DEPTH; depth >= 0; depth--) {
            try {
                starRocksAssert.dropView("test.pw_v" + depth);
            } catch (Exception ignored) {
                // created by the test
            }
        }
    }

    @Test
    public void testWalkReachesEachViewReferenceOnce() throws Exception {
        assertWalkReachesEachViewReferenceOnce(true);
    }

    /**
     * As on a branch without per-reference bodies: every reference falls back to all the bodies of
     * the view.
     */
    @Test
    public void testWalkReachesEachViewReferenceOnceWithoutPerReferenceBodies() throws Exception {
        assertWalkReachesEachViewReferenceOnce(false);
    }

    private void assertWalkReachesEachViewReferenceOnce(boolean perReferenceBodies) throws Exception {
        AtomicBoolean inWalk = new AtomicBoolean();
        AtomicLong viewBodyLookups = new AtomicLong();
        Thread planner = Thread.currentThread();
        new MockUp<PlannerMetaLocker>() {
            @Mock
            public void addTablesReadByExternalTablePolicies(Invocation invocation, ConnectContext session,
                                                             StatementBase statement) {
                inWalk.set(true);
                try {
                    invocation.proceed(session, statement);
                } finally {
                    inWalk.set(false);
                }
            }
        };
        // The walk asks for the bodies of a view at each reference it reaches: the one parsed for
        // the reference, else the pre-pass's.
        new MockUp<PreResolvedState>() {
            @Mock
            public QueryStatement parsedViewBody(Invocation invocation, TableRelation reference, View view) {
                if (Thread.currentThread() != planner) {
                    return invocation.proceed(reference, view);
                }
                if (!perReferenceBodies) {
                    // then the pre-pass files the bodies it parses, and the walk takes them all
                    return null;
                }
                if (inWalk.get()) {
                    viewBodyLookups.incrementAndGet();
                }
                return invocation.proceed(reference, view);
            }
        };
        new MockUp<PreResolvedViewBodies>() {
            @Mock
            public List<QueryStatement> peek(Invocation invocation, View view) {
                if (inWalk.get() && Thread.currentThread() == planner && !perReferenceBodies) {
                    viewBodyLookups.incrementAndGet();
                }
                return invocation.proceed(view);
            }
        };

        starRocksAssert.withView("CREATE VIEW test.pw_v0 AS SELECT v1 FROM test.t0");
        for (int depth = 1; depth <= DEPTH; depth++) {
            starRocksAssert.withView(String.format("CREATE VIEW test.pw_v%d AS SELECT v1 FROM test.pw_v%d "
                    + "UNION ALL SELECT v1 FROM test.pw_v%d", depth, depth - 1, depth - 1));
        }
        viewBodyLookups.set(0);
        String plan = getFragmentPlan("SELECT v1 FROM test.pw_v" + DEPTH);
        assertContains(plan, "UNION");
        Assertions.assertTrue(viewBodyLookups.get() > 0, "the walk did not follow any view: not testing it");
        Assertions.assertTrue(viewBodyLookups.get() <= REFERENCES,
                "the walk reached " + viewBodyLookups.get() + " view references for " + REFERENCES);
    }
}
