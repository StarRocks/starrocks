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

package com.starrocks.sql.optimizer.statistics.scan;

import com.starrocks.connector.statistics.TableChangesSince;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class CollectedFreshnessRuleTest {
    private static PartitionRowsEstimate estimate(double rows, TableChangesSince changes, boolean reaches,
                                                  boolean severalColumns) {
        return new PartitionRowsEstimate(rows, List.of(), Set.of("c1"), false,
                new PartitionRowsEstimate.AnalyzedPartitionFreshness(changes, reaches, severalColumns));
    }

    private static void assertDeclined(DeclineReason reason, PartitionRowsEstimate estimate) {
        assertFalse(PartitionRowsEstimate.answers(estimate));
        assertEquals(reason, estimate.declinedReason());
        assertTrue(estimate.appliedConjuncts().isEmpty());
    }

    @Test
    public void testDeclinedPassesThrough() {
        PartitionRowsEstimate declined = PartitionRowsEstimate.declined(DeclineReason.NO_PARTITION_SUMMARY);
        assertSame(declined, CollectedFreshnessRule.apply(declined));
        assertEquals(DeclineReason.STALE_UNKNOWN,
                CollectedFreshnessRule.declineReason(TableChangesSince.UNKNOWN, true, false));
        assertEquals(DeclineReason.STALE_PARTITIONS,
                CollectedFreshnessRule.declineReason(TableChangesSince.appended(5), true, false));
        assertNull(CollectedFreshnessRule.declineReason(TableChangesSince.UNCHANGED, true, true));
    }

    @Test
    public void testUnchanged() {
        PartitionRowsEstimate unchanged = estimate(10, TableChangesSince.UNCHANGED, false, true);
        assertSame(unchanged, CollectedFreshnessRule.apply(unchanged));
        // no analyzed partition matches and nothing was written since: nothing can
        assertEquals(1, CollectedFreshnessRule.apply(estimate(0, TableChangesSince.UNCHANGED, false, true)).rows());
        assertNull(CollectedFreshnessRule.apply(null));
        assertFalse(CollectedFreshnessRule.declines(TableChangesSince.UNCHANGED, true, true));
    }

    @Test
    public void testAppendedRows() {
        TableChangesSince appended = TableChangesSince.appended(500);
        // inside the analyzed values: the count stands
        PartitionRowsEstimate inside = estimate(10, appended, false, false);
        assertSame(inside, CollectedFreshnessRule.apply(inside));
        assertDeclined(DeclineReason.NO_MATCH, CollectedFreshnessRule.apply(estimate(0, appended, false, false)));
        // past them: all the appended rows are added, and the count is an estimate
        PartitionRowsEstimate past = CollectedFreshnessRule.apply(estimate(10, appended, true, false));
        assertEquals(510, past.rows(), 1e-9);
        assertTrue(past.rowsEstimated());
        assertEquals(500, CollectedFreshnessRule.apply(estimate(0, appended, true, false)).rows(), 1e-9);
        // several partition columns: a partition added inside every column's analyzed values goes unnoticed
        assertTrue(CollectedFreshnessRule.declines(appended, true, false));
        assertFalse(CollectedFreshnessRule.declines(appended, false, true));
        assertDeclined(DeclineReason.STALE_PARTITIONS,
                CollectedFreshnessRule.apply(estimate(10, appended, false, true)));
    }

    @Test
    public void testUnknownChangesOnlyInsideOneAnalyzedColumn() {
        PartitionRowsEstimate inside = estimate(10, TableChangesSince.UNKNOWN, false, false);
        assertSame(inside, CollectedFreshnessRule.apply(inside));
        assertDeclined(DeclineReason.STALE_UNKNOWN,
                CollectedFreshnessRule.apply(estimate(10, TableChangesSince.UNKNOWN, true, false)));
        assertDeclined(DeclineReason.STALE_UNKNOWN,
                CollectedFreshnessRule.apply(estimate(10, TableChangesSince.UNKNOWN, false, true)));
        assertDeclined(DeclineReason.NO_MATCH,
                CollectedFreshnessRule.apply(estimate(0, TableChangesSince.UNKNOWN, false, false)));
        assertTrue(CollectedFreshnessRule.declines(TableChangesSince.UNKNOWN, true, false));
        assertTrue(CollectedFreshnessRule.declines(TableChangesSince.UNKNOWN, false, true));
        assertFalse(CollectedFreshnessRule.declines(TableChangesSince.UNKNOWN, false, false));
    }
}
