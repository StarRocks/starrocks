// Copyright 2021-present StarRocks, Inc. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License").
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


package com.starrocks.sql.common.mv;

import com.starrocks.sql.common.PCellSortedSet;
import com.starrocks.type.PrimitiveType;

import static com.starrocks.sql.common.TimeUnitUtils.DAY;
import static com.starrocks.sql.common.TimeUnitUtils.TIME_MAP;

/**
 * {@link MVRangePartitionMapper} is used to map the partition range of the base table to the partition range of mv,
 * It's for the mv with partition expr(e.g. {@code date_trunc(granularity, dt)}).
 * </p>
 * Why are there several different implementations of {@link MVRangePartitionMapper}?
 * * Eager mode, which will map/unroll the base table partition range by the granularity of mv partition expr.
 * * Lazy mode, which will use the base table partition range directly and make the mv's range mapping continuous.
 * * Mirror mode, which mirrors the base table's actual partition boundaries (snapped to the mv granularity) without
 *   unrolling them, so mixed-granularity base tables (merged months + recent days) keep mixed-granularity mv
 *   partitions. It's only enabled when the MV table property {@code enable_mv_mirror_base_partition} is on.
 * </p>
 * But eager mode may generate too many partitions when the granularity is {@code minute or hour}, so distinguish them
 * by granularity: sub-day granularities always use lazy, day and coarser use eager by default (or mirror if enabled).
 */
public abstract class MVRangePartitionMapper {
    /**
     * Generate the mapping ranges of mv partition by the base table partition range.
     * @param baseRangeMap base ref table's partition range map
     * @param granularity mv partition expr's granularity
     * @param partitionType mv partition expr's type
     * @return mv partition range map
     */
    public abstract PCellSortedSet toMappingRanges(PCellSortedSet baseRangeMap,
                                                   String granularity,
                                                   PrimitiveType partitionType);

    /**
     * Get the mv range partition mapper instance.
     * @param granularity mv partition expr's granularity
     * @return mv range partition mapper instance according to the granularity
     */
    public static MVRangePartitionMapper getInstance(String granularity) {
        return getInstance(granularity, false);
    }

    /**
     * Get the mv range partition mapper instance.
     * @param granularity mv partition expr's granularity
     * @param mirrorBasePartition whether the MV has {@code enable_mv_mirror_base_partition} enabled
     * @return mv range partition mapper instance according to the granularity and mirror setting
     */
    public static MVRangePartitionMapper getInstance(String granularity, boolean mirrorBasePartition) {
        if (granularity != null && TIME_MAP.containsKey(granularity) && TIME_MAP.get(granularity) < TIME_MAP.get(DAY)) {
            return MVLazyRangePartitionMapper.INSTANCE;
        }
        if (mirrorBasePartition) {
            // day and coarser: mirror the base table's actual (possibly mixed) partition boundaries.
            return MVMirrorRangePartitionMapper.INSTANCE;
        }
        return MVEagerRangePartitionMapper.INSTANCE;
    }
}
