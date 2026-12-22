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

import com.google.common.annotations.VisibleForTesting;
import com.starrocks.common.profile.Tracers;
import com.starrocks.planner.SlotDescriptor;
import com.starrocks.planner.TupleDescriptor;
import com.starrocks.proto.PScanRuntimeFilterSummary;
import com.starrocks.thrift.TExprMinMaxValue;
import com.starrocks.thrift.TExprNodeType;
import com.starrocks.type.PrimitiveType;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import static com.starrocks.common.profile.Tracers.Module.EXTERNAL;

/**
 * The join runtime filters that the BEs report to have arrived at a scan, with the replies to its incremental scan
 * range deployments, so that the scan range source skips the files no row of which can pass them before it builds
 * and ships their scan ranges.
 *
 * <p>The BE reports only a filter holding every build key (the filter of a broadcast or replicated join), as the min
 * and max of its values: on a slot of an integer, DATE or DATETIME type in the encoding of an INT_LITERAL
 * {@link TExprMinMaxValue} (a date as days and a datetime as microseconds since the Unix epoch), on a VARCHAR slot as
 * the bytes. Such a filter holds every build key of an equi-join, so a probe row can match a build row only if its
 * value is in [min, max], or it is null and the filter has null (a null-safe join); for numbers this is also the
 * MinMaxPredicate the BE prunes files by. A file is skipped only when its values of the slot, given by
 * {@link ValueBounds} (an exact partition value, or the file's column bounds), have no value that can match: a
 * skipped file changes no result. Strings compare as unsigned bytes, the order of the BE's filter (memcmp) and of
 * UTF-8 code points.
 *
 * <p>Filters are added by the thread waiting for the deployments and read by the thread building the scan ranges.
 */
public class ScanRuntimeFilterSummaries {
    private static final Logger LOG = LogManager.getLogger(ScanRuntimeFilterSummaries.class);

    // the slot types the BE reports filters of
    private static final Set<PrimitiveType> SUPPORTED_TYPES = Set.of(PrimitiveType.TINYINT, PrimitiveType.SMALLINT,
            PrimitiveType.INT, PrimitiveType.BIGINT, PrimitiveType.DATE, PrimitiveType.DATETIME, PrimitiveType.VARCHAR);

    /**
     * The values of one slot in a file: numbers (in the encoding of the filter) or bytes between a min and a max,
     * maybe with nulls, or only nulls. Bounds that are not exact must contain every value.
     */
    public static final class ValueBounds {
        private final boolean hasNull;
        // every value is null
        private final boolean allNull;
        private final Long minLong;
        private final Long maxLong;
        private final byte[] minBytes;
        private final byte[] maxBytes;

        private ValueBounds(boolean hasNull, boolean allNull, Long minLong, Long maxLong, byte[] minBytes,
                            byte[] maxBytes) {
            this.hasNull = hasNull;
            this.allNull = allNull;
            this.minLong = minLong;
            this.maxLong = maxLong;
            this.minBytes = minBytes;
            this.maxBytes = maxBytes;
        }

        public static ValueBounds ofLongs(long min, long max, boolean hasNull) {
            return new ValueBounds(hasNull, false, min, max, null, null);
        }

        public static ValueBounds ofBytes(byte[] min, byte[] max, boolean hasNull) {
            return new ValueBounds(hasNull, false, null, null, min, max);
        }

        public static ValueBounds onlyNulls() {
            return new ValueBounds(true, true, null, null, null, null);
        }

        // the integer bounds sent to the BE for its own file pruning (all_null: every value of the file is null);
        // null for any other
        public static ValueBounds fromThrift(TExprMinMaxValue value) {
            if (value == null) {
                return null;
            }
            if (value.isAll_null()) {
                return onlyNulls();
            }
            if (value.getType() != TExprNodeType.INT_LITERAL || !value.isSetMin_int_value() ||
                    !value.isSetMax_int_value()) {
                return null;
            }
            return ofLongs(value.getMin_int_value(), value.getMax_int_value(), value.isHas_null());
        }
    }

    // filter id -> filter
    private final Map<Integer, PScanRuntimeFilterSummary> summaries = new ConcurrentHashMap<>();
    // the slots of the filters
    private volatile List<SlotDescriptor> slots = List.of();
    private volatile boolean enabled = false;
    private final long createTimeNs = System.nanoTime();
    // files turned into scan ranges so far
    private final AtomicLong listedFiles = new AtomicLong();

    // enable_runtime_filter_scan_range_pruning and enable_dynamic_prune_scan_range, the switch of the BE's pruning
    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    // Whether a file may be skipped at all; call skips() only then.
    public boolean isActive() {
        return enabled && !summaries.isEmpty();
    }

    // The slots whose file bounds skips() needs.
    public List<SlotDescriptor> getSlots() {
        return slots;
    }

    public void onFileListed() {
        listedFiles.incrementAndGet();
    }

    public void onFileSkipped() {
        Tracers.count(EXTERNAL, "RuntimeFilter.skippedFiles", 1);
    }

    /**
     * Keeps a reported filter if it probes one of `probeSlotIds`, a slot of `desc` of a supported type. A filter id
     * is kept once: every instance reports the same filter.
     */
    public void add(PScanRuntimeFilterSummary summary, TupleDescriptor desc, Set<Integer> probeSlotIds) {
        if (summary.filterId == null || summary.slotId == null || summaries.containsKey(summary.filterId) ||
                !probeSlotIds.contains(summary.slotId)) {
            return;
        }
        SlotDescriptor slot = desc.getSlots().stream()
                .filter(s -> s.getId().asInt() == summary.slotId && s.getColumn() != null)
                .findFirst().orElse(null);
        if (slot == null || !SUPPORTED_TYPES.contains(slot.getType().getPrimitiveType())) {
            return;
        }
        if (summaries.putIfAbsent(summary.filterId, summary) != null) {
            return;
        }
        synchronized (this) {
            if (!slots.contains(slot)) {
                List<SlotDescriptor> newSlots = new ArrayList<>(slots);
                newSlots.add(slot);
                slots = newSlots;
            }
        }
        Tracers.count(EXTERNAL, "RuntimeFilter.arrived", 1);
        Tracers.count(EXTERNAL, "RuntimeFilter.arrivedMs", TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - createTimeNs));
        Tracers.count(EXTERNAL, "RuntimeFilter.filesBeforeArrival", listedFiles.get());
        LOG.debug("runtime filter {} on slot {} arrived at the scan: has_null={}, empty={}, min={}, max={}, " +
                        "{} files listed before it", summary.filterId, summary.slotId, summary.hasNull, summary.empty,
                summary.minValue != null ? summary.minValue : bytesForLog(summary.minStringValue),
                summary.maxValue != null ? summary.maxValue : bytesForLog(summary.maxStringValue), listedFiles.get());
    }

    private static String bytesForLog(byte[] bytes) {
        return bytes == null ? null : new String(bytes, StandardCharsets.UTF_8);
    }

    /**
     * Whether no row of a file can pass the filters. `bounds`: slot id -> the file's values of the slot. A slot
     * without bounds keeps the file.
     */
    public boolean skips(Map<Integer, ValueBounds> bounds) {
        for (PScanRuntimeFilterSummary rf : summaries.values()) {
            if (skips(rf, bounds.get(rf.slotId))) {
                return true;
            }
        }
        return false;
    }

    @VisibleForTesting
    static boolean skips(PScanRuntimeFilterSummary rf, ValueBounds bounds) {
        if (bounds == null) {
            return false;
        }
        boolean filterHasNull = Boolean.TRUE.equals(rf.hasNull);
        // only nulls: they pass a filter with null only
        if (bounds.allNull) {
            return !filterHasNull;
        }
        // a null passes a filter with null
        if (filterHasNull && bounds.hasNull) {
            return false;
        }
        // no value passes an empty filter
        if (Boolean.TRUE.equals(rf.empty)) {
            return true;
        }
        if (rf.minValue != null && rf.maxValue != null && bounds.minLong != null && bounds.maxLong != null) {
            return bounds.maxLong < rf.minValue || bounds.minLong > rf.maxValue;
        }
        if (rf.minStringValue != null && rf.maxStringValue != null && bounds.minBytes != null &&
                bounds.maxBytes != null) {
            return Arrays.compareUnsigned(bounds.maxBytes, rf.minStringValue) < 0 ||
                    Arrays.compareUnsigned(bounds.minBytes, rf.maxStringValue) > 0;
        }
        // the filter and the bounds are of different kinds
        return false;
    }
}
