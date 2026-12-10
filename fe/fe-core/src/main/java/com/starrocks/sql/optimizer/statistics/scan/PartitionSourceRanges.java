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

import com.starrocks.common.Pair;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.Map;
import java.util.function.Supplier;

/**
 * The value range each partition source column covers in the queried table version, read at most once per scan and
 * only when a step needs them. A failed read is logged once and leaves every step that needs the ranges unchanged
 * ({@code null}).
 */
final class PartitionSourceRanges implements Supplier<Map<String, Pair<Double, Double>>> {
    private static final Logger LOG = LogManager.getLogger(PartitionSourceRanges.class);

    private final ScanStatsRequest request;
    private final ScanStatsSources sources;
    private boolean read;
    private Map<String, Pair<Double, Double>> ranges;

    PartitionSourceRanges(ScanStatsRequest request, ScanStatsSources sources) {
        this.request = request;
        this.sources = sources;
    }

    // null when the read failed
    @Override
    public Map<String, Pair<Double, Double>> get() {
        if (!read) {
            read = true;
            try {
                ranges = sources.partitionSourceColumnRanges(request);
            } catch (Exception e) {
                LOG.warn("Failed to get partition source column ranges of {}.{}", request.catalogName(),
                        request.table().getName(), e);
                ranges = null;
            }
        }
        return ranges;
    }
}
