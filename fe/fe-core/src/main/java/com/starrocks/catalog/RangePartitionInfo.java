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

// This file is based on code available under the Apache license here:
//   https://github.com/apache/incubator-doris/blob/master/fe/fe-core/src/main/java/org/apache/doris/catalog/RangePartitionInfo.java

// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package com.starrocks.catalog;

import com.google.common.base.Preconditions;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Range;
import com.google.gson.annotations.SerializedName;
import com.google.protobuf.ByteString;
import com.starrocks.common.AnalysisException;
import com.starrocks.common.DdlException;
import com.starrocks.common.Pair;
import com.starrocks.common.util.RangeUtils;
import com.starrocks.lake.DataCacheInfo;
import com.starrocks.persist.RangePartitionPersistInfo;
import com.starrocks.persist.image.InvalidImageRangeException;
import com.starrocks.persist.proto.ColumnPB;
import com.starrocks.persist.proto.PartitionInfoPB;
import com.starrocks.persist.proto.RangePartitionInfoCorePB;
import com.starrocks.persist.proto.RangePartitionInfoPB;
import com.starrocks.server.RunMode;
import com.starrocks.sql.ast.PartitionDesc;
import com.starrocks.sql.ast.PartitionKeyDesc;
import com.starrocks.sql.ast.SingleRangePartitionDesc;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.ExprToSql;
import com.starrocks.sql.common.MetaUtils;
import com.starrocks.thrift.TStorageMedium;
import com.starrocks.type.PrimitiveType;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInput;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.function.LongPredicate;
import java.util.stream.Collectors;

public class RangePartitionInfo extends PartitionInfo {
    private static final Logger LOG = LogManager.getLogger(RangePartitionInfo.class);

    @SerializedName(value = "partitionColumns")
    @Deprecated // Use partitionColumnIds to get columns, this is reserved for rollback compatibility only.
    protected List<Column> deprecatedColumns = Lists.newArrayList();

    @SerializedName("colIds")
    protected List<ColumnId> partitionColumnIds = Lists.newArrayList();

    // formal partition id -> partition range
    private Map<Long, Range<PartitionKey>> idToRange = Maps.newConcurrentMap();
    // temp partition id -> partition range
    private Map<Long, Range<PartitionKey>> idToTempRange = Maps.newConcurrentMap();

    // Orders ranges by lower endpoint, putting an empty range before a non-empty one that starts at the same key.
    // That tie only happens for an automatic partition table's shadow range [k, k): it does not overlap [k, x), so
    // both may exist, and VALUES LESS THAN derives its lower bound from the shadow's upper endpoint. Two non-empty
    // formal ranges cannot share a lower endpoint (they would intersect), and a map holds at most one shadow, so this
    // orders every pair of distinct formal ranges strictly. Temporary ranges may repeat, see tempRangeIndex.
    private static final Comparator<Range<PartitionKey>> BY_LOWER_THEN_EMPTY =
            Comparator.comparing((Range<PartitionKey> range) -> range.lowerEndpoint())
                    .thenComparing(Range::isEmpty, Comparator.reverseOrder());

    // Sorted views of idToRange / idToTempRange. Not serialized: rebuilt after load and restore.
    private transient ConcurrentSkipListMap<Range<PartitionKey>, Map.Entry<Long, Range<PartitionKey>>> rangeIndex =
            new ConcurrentSkipListMap<>(BY_LOWER_THEN_EMPTY);
    // Unlike formal partitions, several temporary partitions may hold one range: concurrent INSERT OVERWRITE of a
    // partition each load their own and swap it in when they commit, the last commit winning (see
    // InsertOverwriteJobRunner). So a key maps to all the temporary partitions starting there, ordered by id. Their
    // ranges are equal unless a job added one without a range check (static overwrite copies its source partition's
    // range); the key is then the widest of them, the one a range check must not cross.
    private transient ConcurrentSkipListMap<Range<PartitionKey>, List<Map.Entry<Long, Range<PartitionKey>>>>
            tempRangeIndex = new ConcurrentSkipListMap<>(BY_LOWER_THEN_EMPTY);

    // partitionId -> serialized Range<PartitionKey>
    // because Range<PartitionKey> and PartitionKey can not be serialized by gson
    // ATTN: call preSerialize before serialization and postDeserialized after deserialization
    @SerializedName(value = "serializedIdToRange")
    private Map<Long, byte[]> serializedIdToRange;

    // partitionId -> serialized Range<PartitionKey>
    // because Range<PartitionKey> and PartitionKey can not be serialized by gson
    // ATTN: call preSerialize before serialization and postDeserialized after deserialization
    @SerializedName(value = "serializedIdToTempRange")
    private Map<Long, byte[]> serializedIdToTempRange;

    public RangePartitionInfo() {
        // for persist
        super();
    }

    public RangePartitionInfo(List<Column> partitionColumns) {
        super(PartitionType.RANGE);
        this.deprecatedColumns = Objects.requireNonNull(partitionColumns, "partitionColumns is null");
        this.partitionColumnIds = partitionColumns.stream().map(Column::getColumnId).collect(Collectors.toList());
        this.isMultiColumnPartition = partitionColumns.size() > 1;
    }

    public RangePartitionInfo(RangePartitionInfo other) {
        super(other.type);
        this.deprecatedColumns = Lists.newArrayList(other.deprecatedColumns);
        this.partitionColumnIds = deprecatedColumns.stream().map(Column::getColumnId).collect(Collectors.toList());
        this.idToRange.putAll(other.idToRange);
        this.idToTempRange.putAll(other.idToTempRange);
        this.rangeIndex.putAll(other.rangeIndex);
        this.tempRangeIndex.putAll(other.tempRangeIndex);
        this.isMultiColumnPartition = deprecatedColumns.size() > 1;
    }

    @Override
    public List<Column> getPartitionColumns(Map<ColumnId, Column> idToColumn) {
        return MetaUtils.getColumnsByColumnIds(idToColumn, partitionColumnIds);
    }

    @Override
    public int getPartitionColumnsSize() {
        return partitionColumnIds.size();
    }

    @Override
    public void dropPartition(long partitionId) {
        super.dropPartition(partitionId);
        removeRangeInternal(partitionId, false);
        removeRangeInternal(partitionId, true);
    }

    public void addPartition(long partitionId, boolean isTemp, Range<PartitionKey> range, DataProperty dataProperty,
                             short replicationNum, DataCacheInfo dataCacheInfo) {
        addPartition(partitionId, dataProperty, replicationNum, dataCacheInfo);
        setRangeInternal(partitionId, isTemp, range);
    }

    public void addPartition(long partitionId, boolean isTemp, Range<PartitionKey> range, DataProperty dataProperty,
                             short replicationNum) {
        this.addPartition(partitionId, isTemp, range, dataProperty, replicationNum, null);
    }

    public Range<PartitionKey> checkAndCreateRange(Map<ColumnId, Column> schema, SingleRangePartitionDesc desc, boolean isTemp)
            throws DdlException {
        Range<PartitionKey> newRange = isTemp
                ? checkAndCreateTempRange(schema, desc, tempRangeIndex)
                : checkAndCreateRange(schema, desc, rangeIndex);
        Preconditions.checkNotNull(newRange);
        return newRange;
    }

    /**
     * Checks the range of a new temporary partition against ranges, keyed like tempRangeIndex, and returns it.
     *
     * <p>A dynamic overwrite's temporary partition may hold exactly the range of an existing temporary partition:
     * concurrent INSERT OVERWRITE of one partition each load their own, and the last commit wins. That is a desc the
     * FE generates for the overwrite (a system desc) named txn&lt;txn_id&gt;_&lt;name&gt;. A temporary partition added
     * by hand never shares a range, whatever its name: a non-strict REPLACE PARTITION checks the incoming ranges only
     * against the remaining formal partitions. Any other overlap still fails, since a temporary partition with other
     * bounds belongs to a job that changes the partition boundaries, such as a partition merge, which an overwrite
     * swapping its partitions in by name must not race. Which overwrite holds a range is not checked here: the analyzer
     * hands an overwrite the temporary partition it already holds for a range (AlterTableClauseAnalyzer), and the
     * commit refuses to swap in two that overlap (OlapTable.checkReplaceMatchPartitions).
     */
    private Range<PartitionKey> checkAndCreateTempRange(Map<ColumnId, Column> schema, SingleRangePartitionDesc desc,
                                                        NavigableMap<Range<PartitionKey>, ?> ranges)
            throws DdlException {
        if (desc.isSystem() && CatalogUtils.extractTxnPrefix(desc.getPartitionName()) != null) {
            Range<PartitionKey> newRange = toClosedOpenRange(schema, desc.getPartitionKeyDesc());
            Range<PartitionKey> sameStart = newRange == null ? null : ranges.ceilingKey(newRange);
            if (sameStart != null && sameStart.equals(newRange)) {
                // As in createAndCheckNewRange, only the neighbours of a range can overlap it.
                Range<PartitionKey> before = ranges.lowerKey(sameStart);
                if (before != null) {
                    RangeUtils.checkRangeIntersect(newRange, before);
                }
                Range<PartitionKey> after = ranges.higherKey(sameStart);
                if (after != null) {
                    RangeUtils.checkRangeIntersect(newRange, after);
                }
                return newRange;
            }
        }
        return checkAndCreateRange(schema, desc, ranges);
    }

    // [lower, upper) of partKeyDesc, or null when it has no lower values (VALUES LESS THAN).
    private Range<PartitionKey> toClosedOpenRange(Map<ColumnId, Column> schema, PartitionKeyDesc partKeyDesc)
            throws DdlException {
        if (!partKeyDesc.hasLowerValues()) {
            return null;
        }
        try {
            List<Column> partitionColumns = getPartitionColumns(schema);
            PartitionKey lowKey = PartitionKey.createPartitionKey(partKeyDesc.getLowerValues(), partitionColumns);
            PartitionKey upperKey;
            if (partKeyDesc.isMax()) {
                upperKey = PartitionKey.createInfinityPartitionKey(partitionColumns, true);
            } else {
                upperKey = PartitionKey.createPartitionKey(partKeyDesc.getUpperValues(), partitionColumns);
            }
            return Range.closedOpen(lowKey, upperKey);
        } catch (AnalysisException e) {
            throw new DdlException("Invalid range value format: " + e.getMessage());
        }
    }

    // create a new range and check it. Only the keys of sortedRanges are read.
    private Range<PartitionKey> createAndCheckNewRange(
            Map<ColumnId, Column> schema, PartitionKeyDesc partKeyDesc,
            NavigableMap<Range<PartitionKey>, ?> sortedRanges)
            throws AnalysisException, DdlException {
        List<Column> partitionColumns = getPartitionColumns(schema);
        // create upper values for new range
        PartitionKey newRangeUpper;
        if (partKeyDesc.isMax()) {
            newRangeUpper = PartitionKey.createInfinityPartitionKey(partitionColumns, true);
        } else {
            newRangeUpper = PartitionKey.createPartitionKey(partKeyDesc.getUpperValues(), partitionColumns);
        }
        if (newRangeUpper.isMinValue()) {
            throw new DdlException("Partition's upper value should not be MIN VALUE: " + partKeyDesc);
        }

        // currentRange is the first range whose upper endpoint >= newRangeUpper, lastRange its predecessor; when no
        // range qualifies both are the last range. Ranges never overlap, so only the one starting just below
        // newRangeUpper can qualify.
        Range<PartitionKey> lastRange = null;
        Range<PartitionKey> currentRange;
        // The probe is the empty range at newRangeUpper, so it sorts before any range starting there: lowerEntry
        // returns the greatest range whose lower endpoint is below newRangeUpper.
        var below = sortedRanges.lowerEntry(Range.closedOpen(newRangeUpper, newRangeUpper));
        if (below == null) {
            currentRange = rangeOf(sortedRanges.firstEntry());
        } else if (rangeOf(below).upperEndpoint().compareTo(newRangeUpper) >= 0) {
            currentRange = rangeOf(below);
            lastRange = rangeOf(sortedRanges.lowerEntry(below.getKey()));
        } else {
            lastRange = rangeOf(below);
            Range<PartitionKey> above = rangeOf(sortedRanges.higherEntry(below.getKey()));
            currentRange = above == null ? lastRange : above;
        }
        return checkNewRange(partitionColumns, partKeyDesc, newRangeUpper, lastRange, currentRange);
    }

    private static Range<PartitionKey> rangeOf(Map.Entry<Range<PartitionKey>, ?> entry) {
        return entry == null ? null : entry.getKey();
    }

    private Range<PartitionKey> checkNewRange(List<Column> partitionColumns, PartitionKeyDesc partKeyDesc,
                                              PartitionKey newRangeUpper, Range<PartitionKey> lastRange,
                                              Range<PartitionKey> currentRange)
            throws AnalysisException, DdlException {
        Range<PartitionKey> newRange;
        PartitionKey lowKey = null;
        if (partKeyDesc.hasLowerValues()) {
            lowKey = PartitionKey.createPartitionKey(partKeyDesc.getLowerValues(), partitionColumns);
        } else {
            if (lastRange == null) {
                lowKey = PartitionKey.createInfinityPartitionKey(partitionColumns, false);
            } else {
                lowKey = lastRange.upperEndpoint();
            }
        }
        // check: [left, right), error if left equal right
        if (lowKey.compareTo(newRangeUpper) >= 0) {
            throw new AnalysisException("The lower values must smaller than upper values");
        }
        newRange = Range.closedOpen(lowKey, newRangeUpper);

        if (lastRange != null) {
            RangeUtils.checkRangeIntersect(newRange, lastRange);
        }

        if (currentRange != null) {
            // check if range intersected
            RangeUtils.checkRangeIntersect(newRange, currentRange);
        }
        return newRange;
    }

    public Range<PartitionKey> handleNewSinglePartitionDesc(Map<ColumnId, Column> schema, SingleRangePartitionDesc desc,
                                                            long partitionId, boolean isTemp) throws DdlException {
        Range<PartitionKey> range;
        try {
            range = checkAndCreateRange(schema, desc, isTemp);
            setRangeInternal(partitionId, isTemp, range);
        } catch (IllegalArgumentException e) {
            // Range.closedOpen may throw this if (lower > upper)
            throw new DdlException("Invalid key range: " + e.getMessage());
        }
        super.addPartition(partitionId, desc.getPartitionDataProperty(), desc.getReplicationNum(),
                desc.getDataCacheInfo());
        return range;
    }

    @Override
    public void createAutomaticShadowPartition(List<Column> schema, long partitionId, String replicateNum) throws DdlException {
        Range<PartitionKey> range = null;
        try {
            PartitionKey shadowPartitionKey = PartitionKey.createShadowPartitionKey(
                    getPartitionColumns(MetaUtils.buildIdToColumn(schema)));
            range = Range.closedOpen(shadowPartitionKey, shadowPartitionKey);
            setRangeInternal(partitionId, false, range);
        } catch (IllegalArgumentException e) {
            // Range.closedOpen may throw this if (lower > upper)
            throw new DdlException("Invalid key range: " + e.getMessage());
        } catch (AnalysisException e) {
            throw new DdlException("Invalid key range: " + e.getMessage());
        }
        super.addPartition(partitionId, new DataProperty(TStorageMedium.HDD), Short.valueOf(replicateNum),
                new DataCacheInfo(true, false));
    }

    public Map<Long, Range<PartitionKey>> checkNewRangePartitionDescs(Map<ColumnId, Column> schema,
                                             List<Pair<Partition, PartitionDesc>> partitionList,
                                             boolean isTemp) throws DdlException {
        Map<Long, Range<PartitionKey>> newRanges = Maps.newHashMap();
        // linear copy; later descs in the batch must see the earlier ones. The checks read only the keys.
        TreeMap<Range<PartitionKey>, Object> tmpRanges;
        if (isTemp) {
            tmpRanges = new TreeMap<>(tempRangeIndex);
        } else {
            tmpRanges = new TreeMap<>(rangeIndex);
        }
        for (Pair<Partition, PartitionDesc> entry : partitionList) {
            Partition partition = entry.first;
            long partitionId = partition.getId();
            try {
                SingleRangePartitionDesc desc = (SingleRangePartitionDesc) entry.second;
                Range<PartitionKey> range = isTemp
                        ? checkAndCreateTempRange(schema, desc, tmpRanges)
                        : checkAndCreateRange(schema, desc, tmpRanges);
                newRanges.put(partitionId, range);
                // a temporary range may equal one already there, which then keeps its key
                tmpRanges.putIfAbsent(range, partitionId);
            } catch (IllegalArgumentException e) {
                // Range.closedOpen may throw this if (lower > upper)
                throw new DdlException("Invalid key range: " + e.getMessage());
            }
        }
        return newRanges;
    }

    private Range<PartitionKey> checkAndCreateRange(
            Map<ColumnId, Column> schema, SingleRangePartitionDesc desc, NavigableMap<Range<PartitionKey>, ?> ranges)
            throws DdlException {
        PartitionKeyDesc partitionKeyDesc = desc.getPartitionKeyDesc();
        try {
            return createAndCheckNewRange(schema, partitionKeyDesc, ranges);
        } catch (AnalysisException e) {
            throw new DdlException("Invalid range value format: " + e.getMessage());
        }
    }


    public void unprotectHandleNewSinglePartitionDesc(long partitionId, boolean isTemp, Range<PartitionKey> range,
                                                      DataProperty dataProperty, short replicationNum) {
        setRangeInternal(partitionId, isTemp, range);
        super.addPartition(partitionId, dataProperty, replicationNum);
    }

    /**
     * @param info
     * @TODO This method may be used in future
     */
    public void unprotectHandleNewSinglePartitionDesc(RangePartitionPersistInfo info) {
        Partition partition = info.getPartition();
        long partitionId = partition.getId();
        setRangeInternal(partitionId, info.isTempPartition(), info.getRange());
        super.addPartition(partitionId, info.getDataProperty(), info.getReplicationNum(), info.getDataCacheInfo());
    }

    public void setRange(long partitionId, boolean isTemp, Range<PartitionKey> range) {
        setRangeInternal(partitionId, isTemp, range);
    }

    public Map<Long, Range<PartitionKey>> getIdToRange(boolean isTemp) {
        if (isTemp) {
            return idToTempRange;
        } else {
            return idToRange;
        }
    }

    // return ranges without empty ranges, like shadow partition range
    public Map<Long, Range<PartitionKey>> getNonEmptyRanges(boolean isTemp) {
        Set<Map.Entry<Long, Range<PartitionKey>>> entrySet = null;
        if (isTemp) {
            entrySet = idToTempRange.entrySet();
        } else {
            entrySet = idToRange.entrySet();
        }
        return entrySet.stream().filter(x -> !x.getValue().isEmpty())
                .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
    }

    public Range<PartitionKey> getRange(long partitionId) {
        Range<PartitionKey> range = idToRange.get(partitionId);
        if (range == null) {
            range = idToTempRange.get(partitionId);
        }
        return range;
    }

    public static void checkRangeColumnType(Column column) throws AnalysisException {
        PrimitiveType type = column.getPrimitiveType();
        if (!type.isFixedPointType() && !type.isDateType()) {
            throw new AnalysisException("Column[" + column.getName() + "] type[" + type
                    + "] cannot be a range partition key.");
        }
    }

    public static void checkExpressionRangeColumnType(Column column, Expr expr) throws AnalysisException {
        PrimitiveType type = column.getPrimitiveType();
        if (!type.isFixedPointType() && !type.isDateType()) {
            throw new AnalysisException("Expr[" + ExprToSql.toSql(expr) + "] type[" + type
                    + "] cannot be a range partition key.");
        }
    }

    public List<Map.Entry<Long, Range<PartitionKey>>> getSortedRangeMap(boolean isTemp) {
        if (isTemp) {
            List<Map.Entry<Long, Range<PartitionKey>>> entries = Lists.newArrayList();
            tempRangeIndex.values().forEach(entries::addAll);
            return entries;
        }
        return Lists.newArrayList(rangeIndex.values());
    }

    public List<Map.Entry<Long, Range<PartitionKey>>> getSortedRangeMap(Set<Long> partitionIds)
            throws AnalysisException {
        Map<Long, Range<PartitionKey>> tmpMap = Maps.newHashMap();
        for (long partitionId : partitionIds) {
            Range<PartitionKey> range = getRange(partitionId);
            if (range == null) {
                throw new AnalysisException("partition does not exist. id: " + partitionId);
            }
            tmpMap.put(partitionId, range);
        }
        List<Map.Entry<Long, Range<PartitionKey>>> sortedList = Lists.newArrayList(tmpMap.entrySet());
        Collections.sort(sortedList, RangeUtils.RANGE_MAP_ENTRY_COMPARATOR);
        return sortedList;
    }

    @Override
    public List<Long> getSortedPartitions(boolean asc) {
        return (asc ? rangeIndex.values() : rangeIndex.descendingMap().values()).stream()
                .map(Map.Entry::getKey)
                .collect(Collectors.toList());
    }

    /**
     * For RangePartition, NULL value would be put in the MIN_VALUE partition but not a real NULL.
     * It's a little bit tricky, as that partition might contain NULL, or might not.
     */
    @Override
    public Set<Long> getNullValuePartitions() {
        return idToRange.entrySet().stream()
                .filter(x -> x.getValue().lowerEndpoint().isMinValue())
                .map(Map.Entry::getKey)
                .collect(Collectors.toSet());
    }

    // get a sorted range list, exclude partitions which ids are in 'excludePartitionIds'
    public List<Range<PartitionKey>> getRangeList(Set<Long> excludePartitionIds, boolean isTemp) {
        Map<Long, Range<PartitionKey>> tmpMap = idToRange;
        if (isTemp) {
            tmpMap = idToTempRange;
        }
        List<Range<PartitionKey>> resultList = Lists.newArrayList();
        for (Map.Entry<Long, Range<PartitionKey>> entry : tmpMap.entrySet()) {
            if (!excludePartitionIds.contains(entry.getKey())) {
                resultList.add(entry.getValue());
            }
        }
        return resultList;
    }

    // return any range intersect with the newRange.
    // return null if no range intersect.
    public Range<PartitionKey> getAnyIntersectRange(Range<PartitionKey> newRange, boolean isTemp) {
        Map<Long, Range<PartitionKey>> tmpMap = idToRange;
        if (isTemp) {
            tmpMap = idToTempRange;
        }
        for (Range<PartitionKey> range : tmpMap.values()) {
            if (range.isConnected(newRange)) {
                Range<PartitionKey> intersection = range.intersection(newRange);
                if (!intersection.isEmpty()) {
                    return range;
                }
            }
        }
        return null;
    }

    public long getEnclosingPartitionId(Map<ColumnId, Column> schema,
                                        SingleRangePartitionDesc desc,
                                        boolean isTemp) throws DdlException {
        return getEnclosingPartitionId(schema, desc, isTemp, partitionId -> true);
    }

    // The id of a partition whose range encloses desc's and that passes accepts, or -1 if there is none.
    public long getEnclosingPartitionId(Map<ColumnId, Column> schema,
                                        SingleRangePartitionDesc desc,
                                        boolean isTemp,
                                        LongPredicate accepts) throws DdlException {
        Range<PartitionKey> newRange = toClosedOpenRange(schema, desc.getPartitionKeyDesc());
        if (newRange == null) {
            return -1;
        }
        Map<Long, Range<PartitionKey>> tmpMap = isTemp ? idToTempRange : idToRange;
        for (Map.Entry<Long, Range<PartitionKey>> entry : tmpMap.entrySet()) {
            if (entry.getValue().encloses(newRange) && accepts.test(entry.getKey())) {
                return entry.getKey();
            }
        }
        return -1;
    }

    /**
     * The formal partition whose range contains {@code key}, as (partition id, its range), or null when no formal
     * partition contains it. O(log n) on the concurrent range index, so it may run without the table lock, where it
     * can miss a partition that changes meanwhile.
     */
    public Map.Entry<Long, Range<PartitionKey>> getFormalPartitionContaining(PartitionKey key) {
        // Ranges never overlap, so only the range starting at or right below the key can contain it. The probe
        // [key, key] sorts with a non-empty range that starts at the key, and after an empty (shadow) one there.
        Map.Entry<Range<PartitionKey>, Map.Entry<Long, Range<PartitionKey>>> floor =
                rangeIndex.floorEntry(Range.closed(key, key));
        // Check the entry's own range: on a table whose ranges already overlap, two of them can share a lower
        // endpoint, and then the index keeps the key of one and the entry of the other.
        while (floor != null && floor.getValue().getValue().isEmpty()) {
            floor = rangeIndex.lowerEntry(floor.getKey());
        }
        return floor != null && floor.getValue().getValue().contains(key) ? floor.getValue() : null;
    }

    private void rebuildRangeIndexes() {
        rangeIndex.clear();
        tempRangeIndex.clear();
        idToRange.forEach((id, range) -> rangeIndex.put(range, Maps.immutableEntry(id, range)));
        idToTempRange.forEach(this::indexTempRange);
    }

    private void indexTempRange(long partitionId, Range<PartitionKey> range) {
        List<Map.Entry<Long, Range<PartitionKey>>> entries = Lists.newArrayList();
        List<Map.Entry<Long, Range<PartitionKey>>> holders = tempRangeIndex.get(range);
        if (holders != null) {
            entries.addAll(holders);
        }
        entries.add(Maps.immutableEntry(partitionId, range));
        putTempRanges(range, entries);
    }

    private void unindexTempRange(long partitionId, Range<PartitionKey> range) {
        List<Map.Entry<Long, Range<PartitionKey>>> holders = tempRangeIndex.get(range);
        if (holders == null) {
            return;
        }
        List<Map.Entry<Long, Range<PartitionKey>>> entries = Lists.newArrayList();
        for (Map.Entry<Long, Range<PartitionKey>> entry : holders) {
            if (entry.getKey() != partitionId) {
                entries.add(entry);
            }
        }
        if (entries.isEmpty()) {
            tempRangeIndex.remove(range);
        } else {
            putTempRanges(range, entries);
        }
    }

    // Stores entries, which start where range starts, under the widest of their ranges (see tempRangeIndex).
    private void putTempRanges(Range<PartitionKey> range, List<Map.Entry<Long, Range<PartitionKey>>> entries) {
        entries.sort(Map.Entry.comparingByKey());
        Range<PartitionKey> widest = entries.get(0).getValue();
        for (Map.Entry<Long, Range<PartitionKey>> entry : entries) {
            if (reachesFurther(entry.getValue(), widest)) {
                widest = entry.getValue();
            }
        }
        // A put under an equal key keeps the key already there, so drop that key first when it is not the widest.
        Range<PartitionKey> key = tempRangeIndex.ceilingKey(range);
        if (key != null && BY_LOWER_THEN_EMPTY.compare(key, range) == 0 && !key.equals(widest)) {
            tempRangeIndex.remove(key);
        }
        tempRangeIndex.put(widest, Collections.unmodifiableList(entries));
    }

    private static boolean reachesFurther(Range<PartitionKey> range, Range<PartitionKey> than) {
        if (!than.hasUpperBound()) {
            return false;
        }
        return !range.hasUpperBound() || range.upperEndpoint().compareTo(than.upperEndpoint()) > 0;
    }

    private void setRangeInternal(long partitionId, boolean isTemp, Range<PartitionKey> range) {
        if (isTemp) {
            // re-setting an existing partition moves it: drop the entry under its old range
            Range<PartitionKey> previous = idToTempRange.put(partitionId, range);
            if (previous != null) {
                unindexTempRange(partitionId, previous);
            }
            indexTempRange(partitionId, range);
        } else {
            Range<PartitionKey> previous = idToRange.put(partitionId, range);
            if (previous != null) {
                rangeIndex.remove(previous);
            }
            rangeIndex.put(range, Maps.immutableEntry(partitionId, range));
        }
    }

    private void removeRangeInternal(long partitionId, boolean isTemp) {
        if (isTemp) {
            Range<PartitionKey> removed = idToTempRange.remove(partitionId);
            if (removed != null) {
                unindexTempRange(partitionId, removed);
            }
        } else {
            Range<PartitionKey> removed = idToRange.remove(partitionId);
            if (removed != null) {
                rangeIndex.remove(removed);
            }
        }
    }

    public void moveRangeFromTempToFormal(long tempPartitionId) {
        Range<PartitionKey> range = idToTempRange.remove(tempPartitionId);
        if (range != null) {
            unindexTempRange(tempPartitionId, range);
            idToRange.put(tempPartitionId, range);
            rangeIndex.put(range, Maps.immutableEntry(tempPartitionId, range));
        }
    }

    byte[] serializeRange(Range<PartitionKey> range) throws IOException {
        ByteArrayOutputStream stream = new ByteArrayOutputStream();
        DataOutputStream dos = new DataOutputStream(stream);
        RangeUtils.writeRange(dos, range);
        return stream.toByteArray();
    }

    Range<PartitionKey> deserializeRange(byte[] serializedRange) throws IOException {
        InputStream inputStream = new ByteArrayInputStream(serializedRange);
        DataInput dataInput = new DataInputStream(inputStream);
        Range<PartitionKey> range = RangeUtils.readRange(dataInput);
        return range;
    }

    /** The fields declared by this class, shared with the expression subclasses. */
    protected RangePartitionInfoCorePB toRangeCoreProto() throws IOException {
        RangePartitionInfoCorePB.Builder builder = RangePartitionInfoCorePB.newBuilder();
        if (deprecatedColumns != null) {
            for (Column column : deprecatedColumns) {
                builder.addPartitionColumns(column.toProto());
            }
        }
        if (partitionColumnIds != null) {
            for (ColumnId columnId : partitionColumnIds) {
                builder.addPartitionColumnIds(columnId.getId());
            }
        }
        // Same encoding as gsonPreProcess.
        for (Map.Entry<Long, Range<PartitionKey>> entry : idToRange.entrySet()) {
            builder.putIdToRange(entry.getKey(), ByteString.copyFrom(serializeRange(entry.getValue())));
        }
        for (Map.Entry<Long, Range<PartitionKey>> entry : idToTempRange.entrySet()) {
            builder.putIdToTempRange(entry.getKey(), ByteString.copyFrom(serializeRange(entry.getValue())));
        }
        return builder.build();
    }

    protected void fillFromRangeCoreProto(RangePartitionInfoCorePB pb) throws IOException {
        deprecatedColumns = new ArrayList<>();
        for (ColumnPB column : pb.getPartitionColumnsList()) {
            deprecatedColumns.add(Column.fromProto(column));
        }
        partitionColumnIds = new ArrayList<>();
        for (String columnId : pb.getPartitionColumnIdsList()) {
            partitionColumnIds.add(ColumnId.create(columnId));
        }
        // Same decoding as gsonPostProcess; the serialized maps stay null, as they do after a GSON load.
        idToRange = Maps.newConcurrentMap();
        for (Map.Entry<Long, ByteString> entry : pb.getIdToRangeMap().entrySet()) {
            idToRange.put(entry.getKey(), readImageRangeEntry(entry));
        }
        idToTempRange = Maps.newConcurrentMap();
        for (Map.Entry<Long, ByteString> entry : pb.getIdToTempRangeMap().entrySet()) {
            idToTempRange.put(entry.getKey(), readImageRangeEntry(entry));
        }
        rebuildRangeIndexes();
    }

    @Override
    protected void fillProtoVariant(PartitionInfoPB.Builder builder) throws IOException {
        builder.setKind(PartitionInfoPB.Kind.KIND_RANGE)
                .setRange(RangePartitionInfoPB.newBuilder().setRange(toRangeCoreProto()));
    }

    void fillFromVariantProto(RangePartitionInfoPB pb) throws IOException {
        fillFromRangeCoreProto(pb.getRange());
    }

    @Override
    public void gsonPreProcess() throws IOException {
        super.gsonPreProcess();
        serializedIdToRange = Maps.newConcurrentMap();
        for (Map.Entry<Long, Range<PartitionKey>> entry : idToRange.entrySet()) {
            byte[] serializedRange = serializeRange(entry.getValue());
            serializedIdToRange.put(entry.getKey(), serializedRange);
        }

        serializedIdToTempRange = Maps.newConcurrentMap();
        for (Map.Entry<Long, Range<PartitionKey>> entry : idToTempRange.entrySet()) {
            byte[] serializedRange = serializeRange(entry.getValue());
            serializedIdToTempRange.put(entry.getKey(), serializedRange);
        }
    }

    @Override
    public void gsonPostProcess() throws IOException {
        super.gsonPostProcess();
        idToRange = Maps.newConcurrentMap();
        if (serializedIdToRange != null && !serializedIdToRange.isEmpty()) {
            for (Map.Entry<Long, byte[]> entry : serializedIdToRange.entrySet()) {
                idToRange.put(entry.getKey(), deserializeRange(entry.getValue()));
            }
            serializedIdToRange = null;
        }
        idToTempRange = Maps.newConcurrentMap();
        if (serializedIdToTempRange != null && !serializedIdToTempRange.isEmpty()) {
            for (Map.Entry<Long, byte[]> entry : serializedIdToTempRange.entrySet()) {
                idToTempRange.put(entry.getKey(), deserializeRange(entry.getValue()));
            }
            serializedIdToTempRange = null;
        }
        if (partitionColumnIds == null || partitionColumnIds.size() <= 0) {
            partitionColumnIds = deprecatedColumns.stream().map(Column::getColumnId).collect(Collectors.toList());
        }
        rebuildRangeIndexes();
    }

    @Override
    public String toSql(OlapTable table, List<Long> partitionId) {
        StringBuilder sb = new StringBuilder();
        sb.append("PARTITION BY RANGE(");
        int idx = 0;
        for (Column column : getPartitionColumns(table.getIdToColumn())) {
            if (idx != 0) {
                sb.append(", ");
            }
            sb.append("`").append(column.getName()).append("`");
            idx++;
        }
        sb.append(")\n(");

        // sort range
        List<Map.Entry<Long, Range<PartitionKey>>> entries = Lists.newArrayList(rangeIndex.values());

        idx = 0;
        PartitionInfo tblPartitionInfo = table.getPartitionInfo();

        String replicationNumStr = table.getTableProperty().getProperties().get("replication_num");
        short replicationNum;
        if (replicationNumStr == null) {
            replicationNum = RunMode.defaultReplicationNum();
        } else {
            replicationNum = Short.parseShort(replicationNumStr);
        }

        for (Map.Entry<Long, Range<PartitionKey>> entry : entries) {
            Partition partition = table.getPartition(entry.getKey());
            String partitionName = partition.getName();
            Range<PartitionKey> range = entry.getValue();

            // print all partitions' range is fixed range, even if some of them is created by less than range
            sb.append("PARTITION ").append(partitionName).append(" VALUES [");
            sb.append(range.lowerEndpoint().toSql());
            sb.append(", ").append(range.upperEndpoint().toSql()).append(")");

            if (partitionId != null) {
                partitionId.add(entry.getKey());
                break;
            }
            short curPartitionReplicationNum = tblPartitionInfo.getReplicationNum(entry.getKey());
            if (curPartitionReplicationNum != replicationNum) {
                sb.append("(").append("\"replication_num\" = \"").append(curPartitionReplicationNum).append("\")");
            }
            if (idx != entries.size() - 1) {
                sb.append(",\n");
            }
            idx++;
        }
        sb.append(")");
        return sb.toString();
    }

    public boolean isPartitionedBy(Table table, PrimitiveType type) {
        if (partitionColumnIds.size() != 1) {
            return false;
        }
        Column column = getPartitionColumns(table.getIdToColumn()).get(0);
        return column != null && column.getType().getPrimitiveType() == type;
    }

    @Override
    protected Object clone() {
        RangePartitionInfo info = (RangePartitionInfo) super.clone();
        info.deprecatedColumns = Lists.newArrayList(this.deprecatedColumns);
        info.partitionColumnIds = Lists.newArrayList(this.partitionColumnIds);
        info.idToRange = new ConcurrentHashMap<>(this.idToRange);
        info.idToTempRange = new ConcurrentHashMap<>(this.idToTempRange);
        info.rangeIndex = new ConcurrentSkipListMap<>(this.rangeIndex);
        info.tempRangeIndex = new ConcurrentSkipListMap<>(this.tempRangeIndex);
        info.isMultiColumnPartition = partitionColumnIds.size() > 1;
        return info;
    }

    @Override
    public void setPartitionIdsForRestore(Map<Long, Long> partitionOldIdToNewId) {
        super.setPartitionIdsForRestore(partitionOldIdToNewId);

        Map<Long, Range<PartitionKey>> oldIdToRange = this.idToRange;
        Map<Long, Range<PartitionKey>> oldIdToTempRange = this.idToTempRange;

        this.idToRange = new ConcurrentHashMap<>();
        this.idToTempRange = new ConcurrentHashMap<>();

        for (Map.Entry<Long, Long> entry : partitionOldIdToNewId.entrySet()) {
            Long oldId = entry.getKey();
            Long newId = entry.getValue();

            Range<PartitionKey> range = oldIdToRange.get(oldId);
            if (range != null) {
                this.idToRange.put(newId, range);
            }
            Range<PartitionKey> tempRange = oldIdToTempRange.get(oldId);
            if (tempRange != null) {
                this.idToTempRange.put(newId, tempRange);
            }
        }
        rebuildRangeIndexes();
    }

    static Range<PartitionKey> fromProtoRange(ByteString bytes) {
        try {
            return RangeUtils.readRange(new DataInputStream(bytes.newInput()));
        } catch (IOException | IllegalArgumentException e) {
            throw new InvalidImageRangeException("invalid binary partition range", e);
        }
    }

    private static Range<PartitionKey> readImageRangeEntry(Map.Entry<Long, ByteString> entry) {
        Range<PartitionKey> range = fromProtoRange(entry.getValue());
        if (range == null) {
            throw new InvalidImageRangeException("missing range for partition " + entry.getKey());
        }
        return range;
    }
}
