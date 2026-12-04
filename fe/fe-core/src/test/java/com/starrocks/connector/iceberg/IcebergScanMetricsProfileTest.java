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

package com.starrocks.connector.iceberg;

import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.metrics.CounterResult;
import org.apache.iceberg.metrics.ImmutableScanMetricsResult;
import org.apache.iceberg.metrics.ImmutableScanReport;
import org.apache.iceberg.metrics.MetricsContext;
import org.apache.iceberg.metrics.ScanReport;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;

public class IcebergScanMetricsProfileTest {

    @Test
    public void testScanMetricsValue() {
        ScanReport report = ImmutableScanReport.builder()
                .tableName("iceberg.db1.t1")
                .snapshotId(42)
                .filter(Expressions.alwaysTrue())
                .schemaId(0)
                .projectedFieldNames(List.of("c1", "c3"))
                .scanMetrics(ImmutableScanMetricsResult.builder()
                        .resultDataFiles(CounterResult.of(MetricsContext.Unit.COUNT, 1))
                        .scannedDataManifests(CounterResult.of(MetricsContext.Unit.COUNT, 3))
                        .build())
                .build();

        String value = IcebergMetadata.scanMetricsValue(report, 2, 14);
        // the scan report comes first, unchanged, and the cache counters follow it
        Assertions.assertEquals(report + ", CachedDataManifests=2, CachedDataFileEntries=14", value);
        Assertions.assertTrue(value.contains("scannedDataManifests=CounterResult{unit=COUNT, value=3}"), value);
        Assertions.assertTrue(value.contains("resultDataFiles=CounterResult{unit=COUNT, value=1}"), value);
    }
}
