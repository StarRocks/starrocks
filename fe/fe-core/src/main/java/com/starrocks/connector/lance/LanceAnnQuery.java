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

package com.starrocks.connector.lance;

import com.starrocks.catalog.LanceTable;
import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.thrift.TLanceAnnQuery;

import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;

/** A pinned vector search. Each scan range searches one segment, never a fragment subset. */
public record LanceAnnQuery(String column, String metric, List<Float> values, int k, List<String> segments,
                            int nprobes, int refineFactor) {
    public LanceAnnQuery(String column, String metric, List<Float> values, int k, List<String> segments) {
        this(column, metric, values, k, segments, 0, 0);
    }

    public LanceAnnQuery {
        values = List.copyOf(values);
        segments = List.copyOf(segments);
    }

    // Selecting explicit segments skips the SDK's flat scan of unindexed fragments. A missing,
    // stale or overlapping coverage bitmap must therefore disable the rewrite for the whole scan.
    public static LanceAnnQuery select(LanceTable table, String column, String metric, List<Float> values, int k) {
        return select(table, column, metric, values, k, 0, 0);
    }

    public static LanceAnnQuery select(LanceTable table, String column, String metric, List<Float> values,
                                       int k, int nprobes, int refineFactor) {
        if (table.getDatasetVersion() <= 0 || !table.hasFragmentMetadata() || table.getFragmentIds().isEmpty()
                || table.getColumn("_distance") != null) {
            return null;
        }
        List<LanceIndex> available;
        try {
            available = table.getLanceIndexes();
        } catch (StarRocksConnectorException unavailable) {
            // Index discovery is optional. A regular scan can still read the pinned manifest.
            return null;
        }
        List<LanceIndex> indexes = available.stream()
                .filter(i -> i.columns().equals(List.of(column)) && metric.equals(i.metric()))
                .filter(i -> i.type().startsWith("IVF") || i.type().equals("VECTOR"))
                .toList();
        if (indexes.size() != 1 || indexes.get(0).segments().isEmpty()) {
            return null;
        }
        Set<Long> remaining = new HashSet<>(table.getFragmentIds());
        Set<String> selected = new HashSet<>();
        for (var segment : indexes.get(0).segments()) {
            String uuid = segment.uuid();
            if (!isCanonicalUuid(uuid) || !selected.add(uuid) || segment.fragmentIds().isEmpty()) {
                return null;
            }
            for (long fragment : segment.fragmentIds()) {
                if (!remaining.remove(fragment)) {
                    return null;
                }
            }
        }
        return remaining.isEmpty() ? new LanceAnnQuery(column, metric, values, k, selected.stream().sorted().toList(),
                nprobes, refineFactor) : null;
    }

    private static boolean isCanonicalUuid(String uuid) {
        try {
            return uuid != null && UUID.fromString(uuid).toString().equals(uuid);
        } catch (IllegalArgumentException e) {
            return false;
        }
    }

    public TLanceAnnQuery toThrift() {
        TLanceAnnQuery request = new TLanceAnnQuery();
        request.setVector_column(column);
        request.setMetric(metric);
        request.setQuery_vector(values.stream().map(Float::doubleValue).toList());
        request.setCandidate_k(k);
        if (nprobes > 0) {
            request.setNprobes(nprobes);
        }
        if (refineFactor > 0) {
            request.setRefine_factor(refineFactor);
        }
        return request;
    }
}
