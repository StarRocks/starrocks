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

import com.starrocks.catalog.Column;
import com.starrocks.connector.ScanRuntimeFilterSummaries.ValueBounds;
import com.starrocks.planner.SlotDescriptor;
import com.starrocks.planner.SlotId;
import com.starrocks.planner.TupleDescriptor;
import com.starrocks.planner.TupleId;
import com.starrocks.proto.PScanRuntimeFilterSummary;
import com.starrocks.thrift.TExprMinMaxValue;
import com.starrocks.thrift.TExprNodeType;
import com.starrocks.type.Type;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.Set;

import static com.starrocks.type.FloatType.DOUBLE;
import static com.starrocks.type.IntegerType.BIGINT;
import static com.starrocks.type.IntegerType.INT;
import static com.starrocks.type.VarcharType.VARCHAR;

public class ScanRuntimeFilterSummariesTest {

    private static PScanRuntimeFilterSummary rf(int filterId, int slotId, Long min, Long max, boolean hasNull,
                                                boolean empty) {
        PScanRuntimeFilterSummary summary = new PScanRuntimeFilterSummary();
        summary.nodeId = 0;
        summary.filterId = filterId;
        summary.slotId = slotId;
        summary.minValue = min;
        summary.maxValue = max;
        summary.hasNull = hasNull;
        summary.empty = empty;
        return summary;
    }

    private static PScanRuntimeFilterSummary rfString(int filterId, int slotId, String min, String max,
                                                      boolean hasNull) {
        PScanRuntimeFilterSummary summary = rf(filterId, slotId, null, null, hasNull, false);
        summary.minStringValue = min.getBytes(StandardCharsets.UTF_8);
        summary.maxStringValue = max.getBytes(StandardCharsets.UTF_8);
        return summary;
    }

    private static ValueBounds bound(long min, long max, boolean hasNull) {
        return ValueBounds.ofLongs(min, max, hasNull);
    }

    private static ValueBounds bound(String min, String max, boolean hasNull) {
        return ValueBounds.ofBytes(min.getBytes(StandardCharsets.UTF_8), max.getBytes(StandardCharsets.UTF_8), hasNull);
    }

    // A row passes a filter when its value is in [min, max], or it is null and the filter has null: a file is
    // skipped only when no row of it can pass.
    @Test
    public void testSkipsOnlyWhenNoRowCanPass() {
        PScanRuntimeFilterSummary range = rf(1, 1, 5L, 10L, false, false);
        Assertions.assertTrue(ScanRuntimeFilterSummaries.skips(range, bound(1, 4, false)));
        Assertions.assertTrue(ScanRuntimeFilterSummaries.skips(range, bound(11, 20, false)));
        // inclusive at both ends
        Assertions.assertFalse(ScanRuntimeFilterSummaries.skips(range, bound(1, 5, false)));
        Assertions.assertFalse(ScanRuntimeFilterSummaries.skips(range, bound(10, 20, false)));
        Assertions.assertFalse(ScanRuntimeFilterSummaries.skips(range, bound(6, 7, false)));
        // the nulls of a file pass a filter with null only
        Assertions.assertTrue(ScanRuntimeFilterSummaries.skips(range, bound(1, 4, true)));
        Assertions.assertFalse(ScanRuntimeFilterSummaries.skips(rf(1, 1, 5L, 10L, true, false), bound(1, 4, true)));
        Assertions.assertTrue(ScanRuntimeFilterSummaries.skips(rf(1, 1, 5L, 10L, true, false), bound(1, 4, false)));
        // an empty filter passes no value
        Assertions.assertTrue(ScanRuntimeFilterSummaries.skips(rf(1, 1, null, null, false, true), bound(1, 4, true)));
        Assertions.assertFalse(ScanRuntimeFilterSummaries.skips(rf(1, 1, null, null, true, true), bound(1, 4, true)));
        Assertions.assertTrue(ScanRuntimeFilterSummaries.skips(rf(1, 1, null, null, true, true), bound(1, 4, false)));
        // a file of only nulls (an exact null partition value)
        Assertions.assertTrue(ScanRuntimeFilterSummaries.skips(range, ValueBounds.onlyNulls()));
        Assertions.assertFalse(ScanRuntimeFilterSummaries.skips(rf(1, 1, 5L, 10L, true, false), ValueBounds.onlyNulls()));
    }

    // Strings compare as unsigned bytes: the order of the BE's filter and of UTF-8 code points.
    @Test
    public void testStringBoundsCompareAsUnsignedBytes() {
        PScanRuntimeFilterSummary range = rfString(1, 1, "tenant_b", "tenant_d", false);
        Assertions.assertTrue(ScanRuntimeFilterSummaries.skips(range, bound("tenant_a", "tenant_a", false)));
        Assertions.assertTrue(ScanRuntimeFilterSummaries.skips(range, bound("tenant_e", "tenant_z", false)));
        Assertions.assertFalse(ScanRuntimeFilterSummaries.skips(range, bound("tenant_a", "tenant_b", false)));
        Assertions.assertFalse(ScanRuntimeFilterSummaries.skips(range, bound("tenant_d", "tenant_x", false)));
        // a prefix sorts first: "tenant_" < "tenant_b"
        Assertions.assertTrue(ScanRuntimeFilterSummaries.skips(range, bound("tenant", "tenant_", false)));
        // a multi-byte character sorts after ASCII: 'é' (0xC3 0xA9) > 'z' (0x7A), as a signed compare would not say
        PScanRuntimeFilterSummary accented = rfString(1, 1, "é", "é", false);
        Assertions.assertTrue(ScanRuntimeFilterSummaries.skips(accented, bound("a", "z", false)));
        Assertions.assertFalse(ScanRuntimeFilterSummaries.skips(accented, bound("a", "ÿ", false)));
        Assertions.assertTrue(ScanRuntimeFilterSummaries.skips(rfString(1, 1, "a", "z", false), bound("é", "ü", false)));
    }

    // Without usable bounds, or with bounds of the other kind, a file is always kept.
    @Test
    public void testKeepsFileWithoutUsableBounds() {
        PScanRuntimeFilterSummary range = rf(1, 1, 5L, 10L, false, false);
        Assertions.assertFalse(ScanRuntimeFilterSummaries.skips(range, null));
        // a file of only nulls by its column statistics: skipped unless the filter has null
        ValueBounds allNull = ValueBounds.fromThrift(new TExprMinMaxValue(TExprNodeType.NULL_LITERAL, true, true));
        Assertions.assertTrue(ScanRuntimeFilterSummaries.skips(range, allNull));
        Assertions.assertFalse(ScanRuntimeFilterSummaries.skips(rf(1, 1, 5L, 10L, true, false), allNull));
        TExprMinMaxValue floats = new TExprMinMaxValue(TExprNodeType.FLOAT_LITERAL, false, false);
        floats.setMin_float_value(1);
        floats.setMax_float_value(2);
        Assertions.assertNull(ValueBounds.fromThrift(floats));
        Assertions.assertNull(ValueBounds.fromThrift(new TExprMinMaxValue(TExprNodeType.INT_LITERAL, false, false)));
        Assertions.assertFalse(ScanRuntimeFilterSummaries.skips(rf(1, 1, null, null, false, false),
                bound(1, 4, false)));
        Assertions.assertFalse(ScanRuntimeFilterSummaries.skips(range, bound("a", "b", false)));
        Assertions.assertFalse(ScanRuntimeFilterSummaries.skips(rfString(1, 1, "x", "y", false), bound(1, 4, false)));
    }

    private static SlotDescriptor slot(TupleDescriptor desc, int id, String name, Type type) {
        SlotDescriptor slot = new SlotDescriptor(new SlotId(id), desc);
        slot.setType(type);
        slot.setColumn(new Column(name, type));
        desc.addSlot(slot);
        return slot;
    }

    @Test
    public void testAddKeepsOnlyFiltersOnProbedSlotsOfSupportedTypes() {
        TupleDescriptor desc = new TupleDescriptor(new TupleId(1));
        slot(desc, 1, "c1", INT);
        slot(desc, 2, "c2", BIGINT);
        slot(desc, 3, "c3", VARCHAR);
        slot(desc, 4, "c4", DOUBLE);

        ScanRuntimeFilterSummaries summaries = new ScanRuntimeFilterSummaries();
        summaries.setEnabled(true);
        Assertions.assertFalse(summaries.isActive());
        // a slot the scan does not probe, a slot of a type the BE does not report, an unknown slot
        summaries.add(rf(1, 2, 5L, 10L, false, false), desc, Set.of(1, 3));
        summaries.add(rf(2, 4, 5L, 10L, false, false), desc, Set.of(1, 3, 4));
        summaries.add(rf(3, 9, 5L, 10L, false, false), desc, Set.of(1, 3, 9));
        Assertions.assertFalse(summaries.isActive());

        summaries.add(rf(4, 1, 5L, 10L, false, false), desc, Set.of(1, 3));
        // the same filter reported again by another instance is kept once
        summaries.add(rf(4, 1, 0L, 100L, false, false), desc, Set.of(1, 3));
        Assertions.assertTrue(summaries.isActive());
        Assertions.assertEquals(1, summaries.getSlots().size());
        Assertions.assertTrue(summaries.skips(Map.of(1, bound(1, 4, false))));
        Assertions.assertFalse(summaries.skips(Map.of(2, bound(1, 4, false))));

        // a string slot
        summaries.add(rfString(5, 3, "m", "n", false), desc, Set.of(1, 3));
        Assertions.assertEquals(2, summaries.getSlots().size());
        Assertions.assertTrue(summaries.skips(Map.of(3, bound("a", "b", false))));

        summaries.setEnabled(false);
        Assertions.assertFalse(summaries.isActive());
    }
}
