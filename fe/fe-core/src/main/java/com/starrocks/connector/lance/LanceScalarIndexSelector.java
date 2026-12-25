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
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/** Choose one grouping index. The SDK selects the actual access path for the filter. */
public final class LanceScalarIndexSelector {
    private static final Logger LOG = LogManager.getLogger(LanceScalarIndexSelector.class);
    private static final Set<String> SCALAR_TYPES = Set.of("SCALAR", "BTREE", "BITMAP", "ZONEMAP", "NGRAM", "LABEL_LIST");

    private LanceScalarIndexSelector() {
    }

    public record Grouping(String index, List<List<Long>> segments, List<Long> uncovered) {
    }

    public static Optional<Grouping> select(LanceTable table, Map<String, Set<String>> candidates, String column) {
        if (table.getFragmentIds().isEmpty() || (candidates.isEmpty() && column.isBlank())) {
            return Optional.empty();
        }
        List<LanceIndex> indexes;
        try {
            indexes = table.getLanceIndexes();
        } catch (StarRocksConnectorException e) {
            // Index metadata is optional. Older extensions may only supply the pinned manifest.
            LOG.debug("Lance scalar index discovery unavailable, using ordinary fragment ranges");
            return Optional.empty();
        }
        Set<Long> live = new HashSet<>(table.getFragmentIds());
        return indexes.stream().filter(index -> {
            if (index.columns().size() != 1 || !SCALAR_TYPES.contains(index.type())) {
                return false;
            }
            String name = index.columns().get(0);
            return column.isBlank() ? candidates.getOrDefault(name, Set.of()).contains(index.type())
                    : column.equalsIgnoreCase(name);
        }).sorted(Comparator.comparingLong(LanceIndex::coveredRows).reversed().thenComparing(LanceIndex::name))
                .map(index -> group(index, table.getFragmentIds(), live))
                .flatMap(Optional::stream).findFirst();
    }

    private static Optional<Grouping> group(LanceIndex index, List<Long> ids, Set<Long> live) {
        Map<Long, String> owners = new LinkedHashMap<>();
        for (LanceIndex.Segment segment : index.segments()) {
            if (segment.fragmentIds().isEmpty()) {
                return Optional.empty();
            }
            for (long id : segment.fragmentIds()) {
                if (live.contains(id) && owners.putIfAbsent(id, segment.uuid()) != null) {
                    // Incomplete or overlapping coverage cannot define a partition of this snapshot.
                    return Optional.empty();
                }
            }
        }
        if (owners.isEmpty()) {
            return Optional.empty();
        }
        // Walk the pinned manifest exactly once, preserving its order within each group.
        Map<String, List<Long>> groups = new LinkedHashMap<>();
        List<Long> uncovered = new ArrayList<>();
        for (long id : ids) {
            String owner = owners.get(id);
            if (owner == null) {
                uncovered.add(id);
            } else {
                groups.computeIfAbsent(owner, ignored -> new ArrayList<>()).add(id);
            }
        }
        return Optional.of(new Grouping(index.name(), List.copyOf(groups.values()), uncovered));
    }
}
