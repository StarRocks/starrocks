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
package com.starrocks.connector.partitiontraits;

import com.google.common.base.Preconditions;
import com.google.common.collect.Lists;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.IcebergPartitionKey;
import com.starrocks.catalog.IcebergTable;
import com.starrocks.catalog.NullablePartitionKey;
import com.starrocks.catalog.PartitionKey;
import com.starrocks.common.AnalysisException;
import com.starrocks.common.tvr.TvrTableSnapshot;
import com.starrocks.common.tvr.TvrVersionRange;
import com.starrocks.connector.ConnectorMetadataRequestContext;
import com.starrocks.connector.PartitionInfo;
import com.starrocks.connector.iceberg.IcebergPartitionUtils;
import com.starrocks.connector.iceberg.Partition;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.ast.expression.LiteralExpr;
import com.starrocks.sql.ast.expression.LiteralExprFactory;
import com.starrocks.sql.ast.expression.NullLiteral;
import com.starrocks.type.Type;
import org.apache.iceberg.PartitionField;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotSummary;

import java.time.Clock;
import java.time.Instant;
import java.time.LocalDateTime;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

public class IcebergPartitionTraits extends DefaultTraits {
    @Override
    public boolean isSupportPCTRefresh() {
        return true;
    }

    @Override
    public String getTableName() {
        return table.getCatalogTableName();
    }

    @Override
    public PartitionKey createEmptyKey() {
        return new IcebergPartitionKey();
    }

    @Override
    public List<PartitionInfo> getPartitions(List<String> partitionNames) {
        IcebergTable icebergTable = (IcebergTable) table;
        if (pinnedVersionRange != null) {
            ConnectorMetadataRequestContext ctx = new ConnectorMetadataRequestContext();
            ctx.setTableVersionRange(pinnedVersionRange);
            return GlobalStateMgr.getCurrentState().getMetadataMgr().
                    getPartitions(icebergTable.getCatalogName(), table, partitionNames, ctx);
        }
        return GlobalStateMgr.getCurrentState().getMetadataMgr().
                getPartitions(icebergTable.getCatalogName(), table, partitionNames);
    }

    @Override
    public Map<String, Long> getPartitionRowCounts(List<String> partitionNames) {
        // The Iceberg PARTITIONS metadata table carries per-partition row/delete counts, so one metadata scan
        // yields all totals without opening data files (see IcebergCatalog#getPartitions).
        Map<String, Long> result = new HashMap<>();
        // An equality delete written under an unpartitioned spec applies to every partition but is counted under
        // the unpartitioned entry only, so a partition's own counts cannot rule it out: give up on the whole table
        // when the snapshot read reports equality deletes. A snapshot without the counter falls back to the
        // per-partition check below.
        if (snapshotHasEqualityDeletes(readSnapshot())) {
            return result;
        }
        List<PartitionInfo> partitions = getPartitions(partitionNames);
        for (int i = 0; i < partitionNames.size() && i < partitions.size(); i++) {
            PartitionInfo info = partitions.get(i);
            if (!(info instanceof Partition)) {
                continue;
            }
            Partition partition = (Partition) info;
            long liveTotal = liveRowCountForExtrapolation(partition.getRecordCount(),
                    partition.getPositionDeleteRecordCount(), partition.getEqualityDeleteRecordCount());
            if (liveTotal > 0) {
                result.put(partitionNames.get(i), liveTotal);
            }
        }
        return result;
    }

    @Override
    public Map<String, long[]> getPartitionScanSizes(List<String> partitionNames) {
        Map<String, long[]> result = new HashMap<>();
        List<PartitionInfo> partitions = getPartitions(partitionNames);
        for (int i = 0; i < partitionNames.size() && i < partitions.size(); i++) {
            if (partitions.get(i) instanceof Partition partition
                    && partition.getDataFileCount() >= 0 && partition.getDataFileSizeInBytes() >= 0) {
                result.put(partitionNames.get(i),
                        new long[] {partition.getDataFileCount(), partition.getDataFileSizeInBytes(),
                                partition.getRecordCount()});
            }
        }
        return result;
    }

    // Exact live row count per partition, only for partitions without any delete: record_count is then the number
    // of rows a read returns. A partition with a position or equality delete, or whose counts are unknown, is left
    // out - record_count minus deletes is only a lower bound (see liveRowCountForExtrapolation) - and so is every
    // partition when the snapshot reports equality deletes, which may apply across partitions.
    public Map<String, Long> getExactPartitionRowCounts(List<String> partitionNames) {
        Map<String, Long> result = new HashMap<>();
        if (snapshotHasEqualityDeletes(readSnapshot())) {
            return result;
        }
        List<PartitionInfo> partitions = getPartitions(partitionNames);
        for (int i = 0; i < partitionNames.size() && i < partitions.size(); i++) {
            if (partitions.get(i) instanceof Partition partition) {
                long rows = exactRowCount(partition.getRecordCount(), partition.getPositionDeleteRecordCount(),
                        partition.getEqualityDeleteRecordCount());
                if (rows > 0) {
                    result.put(partitionNames.get(i), rows);
                }
            }
        }
        return result;
    }

    // Whether the snapshot this table reads carries equality deletes.
    public boolean readsEqualityDeletes() {
        return snapshotHasEqualityDeletes(readSnapshot());
    }

    // Package-private for unit testing. record_count when both delete counts are known to be zero, else -1.
    static long exactRowCount(long recordCount, long positionDeleteRecordCount, long equalityDeleteRecordCount) {
        return positionDeleteRecordCount == 0 && equalityDeleteRecordCount == 0 && recordCount > 0 ? recordCount : -1;
    }

    private Snapshot readSnapshot() {
        Optional<Long> snapshotId = readVersionRange().end();
        return snapshotId.map(id -> ((IcebergTable) table).getNativeTable().snapshot(id)).orElse(null);
    }

    // Package-private for unit testing. True only when the snapshot summary reports equality deletes; a missing
    // snapshot or counter proves nothing either way, so it does not block extrapolation.
    static boolean snapshotHasEqualityDeletes(Snapshot snapshot) {
        if (snapshot == null || snapshot.summary() == null) {
            return false;
        }
        String count = snapshot.summary().get(SnapshotSummary.TOTAL_EQ_DELETES_PROP);
        return count != null && !count.equals("0");
    }

    // Package-private for unit testing. Returns a lower bound of the live-row total for extrapolation, or -1
    // when no bound can be derived, in which case the caller stores the raw sample instead.
    //
    // record_count from the PARTITIONS table is pre-delete, while a MOR read returns post-delete rows. Each
    // position delete removes at most one row (a dangling delete, e.g. left behind by compaction, removes
    // none), so record_count - position_delete_record_count never exceeds the live total, whatever the delete
    // ratio. Extrapolation only scales a truncated sample up to this total and never above the sample itself,
    // so a lower bound cannot inflate statistics: an untruncated sample (already >= the bound) is kept as-is,
    // and a truncated one is raised towards the real total.
    //
    // Returns -1 when:
    //  - record_count is unknown; or
    //  - any equality deletes are present: equality_delete_record_count counts delete predicates, not rows
    //    removed - one predicate can match many rows - so record_count minus deletes is not a lower bound; or
    //  - the position deletes may remove every row: a read that returns none is then no contradiction, and
    //    the partition is recorded with zero rows instead of failing every time it is collected.
    static long liveRowCountForExtrapolation(long recordCount, long positionDeleteRecordCount,
                                             long equalityDeleteRecordCount) {
        if (recordCount <= 0) {
            return -1;
        }
        if (equalityDeleteRecordCount > 0) {
            return -1;
        }
        long posDelete = Math.max(0, positionDeleteRecordCount);
        if (posDelete >= recordCount) {
            return -1;
        }
        return Math.max(1, recordCount - posDelete);
    }

    @Override
    public Optional<Long> maxPartitionRefreshTs() {
        IcebergTable icebergTable = (IcebergTable) table;
        return Optional.ofNullable(icebergTable.getNativeTable().currentSnapshot()).map(Snapshot::timestampMillis);
    }

    @Override
    public List<String> getPartitionNames() {
        if (table.isUnPartitioned()) {
            return Lists.newArrayList(table.getName());
        }

        ConnectorMetadataRequestContext requestContext = new ConnectorMetadataRequestContext();
        requestContext.setQueryMVRewrite(isQueryMVRewrite());
        requestContext.setTableVersionRange(readVersionRange());
        return GlobalStateMgr.getCurrentState().getMetadataMgr().listPartitionNames(
                table.getCatalogName(), getCatalogDBName(), getTableName(), requestContext);
    }

    /** The pinned range, else the snapshot this table object is at: an unpinned read follows the object. */
    private TvrVersionRange readVersionRange() {
        if (pinnedVersionRange != null) {
            return pinnedVersionRange;
        }
        Optional<Long> snapshotId = Optional.ofNullable(((IcebergTable) table).getNativeTable().currentSnapshot())
                .map(Snapshot::snapshotId);
        return TvrTableSnapshot.of(snapshotId);
    }

    /**
     * Two equal Iceberg tables can sit at different snapshots: the refresh re-resolves the live table under its
     * lock, which may be newer than the one prefetched. Key on the snapshot actually read.
     */
    @Override
    protected Object partitionInfoSnapshot() {
        return readVersionRange();
    }

    @Override
    public PartitionKey createPartitionKey(List<String> partitionValues, List<Column> partitionColumns)
            throws AnalysisException {
        Preconditions.checkState(partitionValues.size() == partitionColumns.size(),
                "columns size is %s, but values size is %s", partitionColumns.size(),
                partitionValues.size());

        IcebergTable icebergTable = (IcebergTable) table;
        List<PartitionField> partitionFields = Lists.newArrayList();
        for (Column column : partitionColumns) {
            for (PartitionField field : icebergTable.getNativeTable().spec().fields()) {
                String partitionFieldName = icebergTable.getNativeTable().schema().findColumnName(field.sourceId());
                if (partitionFieldName.equalsIgnoreCase(column.getName())) {
                    partitionFields.add(field);
                }
            }
        }
        Preconditions.checkState(partitionFields.size() == partitionColumns.size(),
                "columns size is %s, but partitionFields size is %s", partitionColumns.size(), partitionFields.size());

        PartitionKey partitionKey = createEmptyKey();

        // change string value to LiteralExpr,
        for (int i = 0; i < partitionValues.size(); i++) {
            String rawValue = partitionValues.get(i);
            Column column = partitionColumns.get(i);
            PartitionField field = partitionFields.get(i);
            LiteralExpr exprValue;
            // rawValue could be null for delta table
            if (rawValue == null) {
                rawValue = "null";
            }
            if (((NullablePartitionKey) partitionKey).nullPartitionValueList().contains(rawValue)) {
                partitionKey.setNullPartitionValue(rawValue);
                exprValue = NullLiteral.create(column.getType());
            } else {
                // transform year/month/day/hour dedup name is time
                if (field.transform().dedupName().equalsIgnoreCase("time")) {
                    rawValue = IcebergPartitionUtils.normalizeTimePartitionName(rawValue, field,
                            icebergTable.getNativeTable().schema(), column.getType());
                    exprValue = LiteralExprFactory.create(rawValue, column.getType());
                } else {
                    exprValue = LiteralExprFactory.create(rawValue, column.getType());
                }
            }
            partitionKey.pushColumn(exprValue, column.getType().getPrimitiveType());
        }
        return partitionKey;
    }

    @Override
    public LocalDateTime getTableLastUpdateTime(int extraSeconds) {
        IcebergTable icebergTable = (IcebergTable) table;
        Optional<Snapshot> snapshot = Optional.ofNullable(icebergTable.getNativeTable().currentSnapshot());
        return snapshot.map(value -> LocalDateTime.ofInstant(Instant.ofEpochMilli(value.timestampMillis()).
                plusSeconds(extraSeconds), Clock.systemDefaultZone().getZone())).orElse(null);
    }

    @Override
    public PartitionKey createPartitionKeyWithType(List<String> values, List<Type> types) throws AnalysisException {
        Preconditions.checkState(values.size() == types.size(),
                "columns size is %s, but values size is %s", types.size(), values.size());

        PartitionKey partitionKey = createEmptyKey();
        for (int i = 0; i < values.size(); i++) {
            String rawValue = values.get(i);
            Type type = types.get(i);
            LiteralExpr exprValue;
            if (rawValue == null) {
                exprValue = NullLiteral.create(type);
            } else {
                exprValue = LiteralExprFactory.create(rawValue, type);
            }
            partitionKey.pushColumn(exprValue, type.getPrimitiveType());
        }

        for (int i = 0; i < types.size(); i++) {
            LiteralExpr exprValue = partitionKey.getKeys().get(i);
            if (exprValue.getType().isDecimalV3()) {
                exprValue.setType(types.get(i)); //keep the precision and scale.
            }
        }
        return partitionKey;
    }
}

