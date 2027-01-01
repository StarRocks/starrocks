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

package com.starrocks.catalog;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Joiner;
import com.google.common.base.Preconditions;
import com.google.common.base.Strings;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import com.google.common.util.concurrent.Uninterruptibles;
import com.google.gson.annotations.SerializedName;
import com.starrocks.alter.AlterMVJobExecutor;
import com.starrocks.authentication.AuthenticationMgr;
import com.starrocks.authorization.PrivilegeBuiltinConstants;
import com.starrocks.backup.Status;
import com.starrocks.backup.mv.MvBaseTableBackupInfo;
import com.starrocks.backup.mv.MvRestoreContext;
import com.starrocks.catalog.constraint.ForeignKeyConstraint;
import com.starrocks.catalog.constraint.GlobalConstraintManager;
import com.starrocks.catalog.mv.MVPlanValidationResult;
import com.starrocks.common.Config;
import com.starrocks.common.DdlException;
import com.starrocks.common.FeConstants;
import com.starrocks.common.MaterializedViewExceptions;
import com.starrocks.common.Pair;
import com.starrocks.common.TimeoutWatcher;
import com.starrocks.common.io.DeepCopy;
import com.starrocks.common.tvr.TvrVersionRange;
import com.starrocks.common.util.DateUtils;
import com.starrocks.common.util.PropertyAnalyzer;
import com.starrocks.common.util.SqlCredentialRedactor;
import com.starrocks.common.util.TimeUtils;
import com.starrocks.common.util.concurrent.lock.AutoCloseableLock;
import com.starrocks.common.util.concurrent.lock.LockType;
import com.starrocks.connector.ConnectorPartitionTraits;
import com.starrocks.connector.ConnectorTableInfo;
import com.starrocks.connector.PartitionUtil;
import com.starrocks.metric.MaterializedViewMetricsRegistry;
import com.starrocks.mv.analyzer.MVPartitionExpr;
import com.starrocks.persist.AlterMaterializedViewBaseTableInfosLog;
import com.starrocks.persist.ExpressionSerializedObject;
import com.starrocks.persist.gson.GsonPostProcessable;
import com.starrocks.persist.gson.GsonPreProcessable;
import com.starrocks.persist.gson.GsonUtils;
import com.starrocks.persist.image.ProtoEnums;
import com.starrocks.persist.image.ProtoLists;
import com.starrocks.persist.image.ProtoMaps;
import com.starrocks.persist.proto.AsyncRefreshContextPB;
import com.starrocks.persist.proto.BasePartitionInfoPB;
import com.starrocks.persist.proto.BaseTableInfoListPB;
import com.starrocks.persist.proto.BaseTableInfoPB;
import com.starrocks.persist.proto.BaseTableInfoTvrVersionRangePB;
import com.starrocks.persist.proto.BaseTableInfoVisibleVersionsPB;
import com.starrocks.persist.proto.BaseTableVisibleVersionsPB;
import com.starrocks.persist.proto.MaterializedViewCorePB;
import com.starrocks.persist.proto.MaterializedViewPB;
import com.starrocks.persist.proto.MvPartitionRefBaseTablePartitionsPB;
import com.starrocks.persist.proto.MvRefreshSchemePB;
import com.starrocks.persist.proto.PartitionExprMappingPB;
import com.starrocks.persist.proto.PartitionVisibleVersionPB;
import com.starrocks.persist.proto.TablePB;
import com.starrocks.planner.DescriptorTable.ReferencedPartitionInfo;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.SqlModeHelper;
import com.starrocks.scheduler.Task;
import com.starrocks.scheduler.TaskBuilder;
import com.starrocks.scheduler.TaskManager;
import com.starrocks.scheduler.mv.MVTimelinessMgr;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.LocalMetastore;
import com.starrocks.server.RunMode;
import com.starrocks.server.WarehouseManager;
import com.starrocks.sql.analyzer.AnalyzeState;
import com.starrocks.sql.analyzer.ExpressionAnalyzer;
import com.starrocks.sql.analyzer.Field;
import com.starrocks.sql.analyzer.MaterializedViewAnalyzer;
import com.starrocks.sql.analyzer.RelationFields;
import com.starrocks.sql.analyzer.RelationId;
import com.starrocks.sql.analyzer.Scope;
import com.starrocks.sql.analyzer.SelectAnalyzer;
import com.starrocks.sql.analyzer.mv.RowIdStrategy;
import com.starrocks.sql.ast.AstTraverser;
import com.starrocks.sql.ast.KeysType;
import com.starrocks.sql.ast.ParseNode;
import com.starrocks.sql.ast.TableRelation;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.ExprToSql;
import com.starrocks.sql.ast.expression.ExprUtils;
import com.starrocks.sql.ast.expression.SlotRef;
import com.starrocks.sql.optimizer.CachingMvPlanContextBuilder;
import com.starrocks.sql.optimizer.MvRewritePreprocessor;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.rule.ivm.common.IvmOpUtils;
import com.starrocks.sql.optimizer.rule.mv.MVUtils;
import com.starrocks.sql.optimizer.rule.transformation.materialization.MvUtils;
import com.starrocks.sql.parser.CaseInsensitiveStream;
import com.starrocks.sql.parser.SqlParser;
import com.starrocks.sql.parser.StarRocksLexer;
import com.starrocks.statistic.StatsConstants;
import com.starrocks.thrift.TTableDescriptor;
import com.starrocks.thrift.TTableType;
import com.starrocks.type.InvalidType;
import com.starrocks.type.Type;
import com.starrocks.warehouse.Warehouse;
import org.antlr.v4.runtime.CharStreams;
import org.antlr.v4.runtime.Token;
import org.apache.commons.collections.CollectionUtils;
import org.apache.commons.collections4.ListUtils;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.IOException;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

import static com.starrocks.backup.mv.MVRestoreUpdater.checkMvDefinedQuery;
import static com.starrocks.backup.mv.MVRestoreUpdater.restoreBaseTableInfoIfNoRestored;
import static com.starrocks.backup.mv.MVRestoreUpdater.restoreBaseTableInfoIfRestored;

/**
 * A Materialized View is a database object that contains the results of a query.
 * - Base tables are the tables that are referenced in the view definition.
 * - Ref base tables are some special base tables of a materialized view that are referenced by mv's partition expression.
 * </p>
 * In our partition-change-tracking mechanism, we need to track the partition change of ref base tables to refresh the associated
 * partitions of the materialized view.
 * </p>
 * NOTE:
 * - A Materialized View can have multi base-tables which are tables that are referenced in the view definition.
 * - A Materialized View can have multi ref-base-tables which are tables that are referenced by mv's partition expression.
 * - A Materialized View's partition expressions can be range partitioned or list partitioned:
 * - If mv is range partitioned, it must only have one partition column.
 * - If mv is list partitioned, it can have multi partition columns.
 */
public class MaterializedView extends OlapTable implements GsonPreProcessable, GsonPostProcessable {
    private static final Logger LOG = LogManager.getLogger(MaterializedView.class);

    public enum RefreshMoment {
        IMMEDIATE,
        DEFERRED
    }

    /**
     * Strategy for selecting candidate partitions to refresh during materialized view refresh.
     */
    public enum PartitionRefreshStrategy {
        /**
         * FORCE: Force strategy.
         * always refresh all partitions regardless of their last refresh time.
         */
        FORCE,

        /**
         * STRICT: Traditional strategy.
         * Selects a fixed number of candidate partitions based on partition_refresh_number.
         */
        STRICT,

        /**
         * ADAPTIVE: Adaptive strategy.
         * Selects candidate partitions based on thresholds mv_max_rows_per_refresh and mv_max_bytes_per_refresh.
         * Stops selecting more partitions once either threshold is reached.
         */
        ADAPTIVE;

        public static PartitionRefreshStrategy defaultValue() {
            return ADAPTIVE;
        }

        public static PartitionRefreshStrategy of(String val) {
            try {
                return PartitionRefreshStrategy.valueOf(val.trim().toUpperCase());
            } catch (Exception e) {
                LOG.warn("Failed to get partition refresh strategy, use default value", e);
                return PartitionRefreshStrategy.defaultValue();
            }
        }
    }

    /**
     * Refresh mode for materialized view.
     */
    public enum RefreshMode {
        /**
         * AUTO: Automatically determine the refresh mode based on the materialized view's properties.
         */
        AUTO,
        /**
         * PCT: Partition-based refresh mode(partition-change-tracking), only refresh the partitions that have changed since
         * the last refresh.
         */
        PCT,
        /**
         * INCREMENTAL: Incremental refresh mode, only refresh the incremental changed rows since the last refresh.
         */
        INCREMENTAL;

        public static RefreshMode defaultValue() {
            return PCT;
        }

        public boolean isAuto() {
            return this == AUTO;
        }

        public boolean isIncremental() {
            return this == INCREMENTAL;
        }

        public boolean isIncrementalOrAuto() {
            return this == INCREMENTAL || this == AUTO;
        }
    }

    /**
     * Reason for materialized view being inactive.
     * @param isActive whether the materialized view is active
     * @param reason the reason for being inactive
     */
    public record InactiveReason(boolean isActive, String reason) {
        public static InactiveReason ofInactive(String reason) {
            return new InactiveReason(false, reason);
        }
        public static InactiveReason ofActive() {
            return new InactiveReason(true, null);
        }
    }

    @Override
    public boolean getUseFastSchemaEvolution() {
        return true;
    }

    @Override
    public void setUseFastSchemaEvolution(boolean useFastSchemaEvolution) {
    }

    public static class BasePartitionInfo {

        @SerializedName(value = "id")
        private final long id;

        @SerializedName(value = "version")
        private final long version;

        @SerializedName(value = "lastRefreshTime")
        private final long lastRefreshTime;

        // last modified time of partition data path
        @SerializedName(value = "lastFileModifiedTime")
        private long extLastFileModifiedTime;

        // file number in the partition data path
        @SerializedName(value = "fileNumber")
        private int fileNumber;

        public BasePartitionInfo(long id, long version, long lastRefreshTime) {
            this.id = id;
            this.version = version;
            this.lastRefreshTime = lastRefreshTime;
            this.extLastFileModifiedTime = -1;
            this.fileNumber = -1;
        }

        // Store the connector-native modified-time unit (OLAP/JDBC/Paimon millis, Hive epoch seconds,
        // Iceberg micros). External change detection compares this exactly against the live raw modified
        // time from the same connector, so it must not be lossily converted here (e.g. micros -> millis
        // would truncate). The staleness rollback guard in isStalenessSatisfied() normalizes by magnitude
        // at comparison time instead.
        public static BasePartitionInfo fromExternalTable(com.starrocks.connector.PartitionInfo info) {
            return new BasePartitionInfo(-1, info.getVersion(), info.getModifiedTime());
        }

        public static BasePartitionInfo fromOlapTable(Partition partition) {
            return new BasePartitionInfo(partition.getId(), partition.getDefaultPhysicalPartition().getVisibleVersion(), -1);
        }

        public long getId() {
            return id;
        }

        public long getVersion() {
            return version;
        }

        public long getLastRefreshTime() {
            return lastRefreshTime;
        }

        public long getExtLastFileModifiedTime() {
            return extLastFileModifiedTime;
        }

        public void setExtLastFileModifiedTime(long extLastFileModifiedTime) {
            this.extLastFileModifiedTime = extLastFileModifiedTime;
        }

        public int getFileNumber() {
            return fileNumber;
        }

        public void setFileNumber(int fileNumber) {
            this.fileNumber = fileNumber;
        }

        @Override
        public String toString() {
            return "BasePartitionInfo{" +
                    "id=" + id +
                    ", version=" + version +
                    ", lastRefreshTime=" + lastRefreshTime +
                    ", lastFileModifiedTime=" + extLastFileModifiedTime +
                    ", fileNumber=" + fileNumber +
                    '}';
        }

        public static BasePartitionInfo fromProto(BasePartitionInfoPB pb) {
            BasePartitionInfo info = new BasePartitionInfo(pb.getId(), pb.hasVersion() ? pb.getVersion() : 0,
                    pb.hasLastRefreshTime() ? pb.getLastRefreshTime() : 0);
            if (pb.hasExtLastFileModifiedTime()) {
                info.extLastFileModifiedTime = pb.getExtLastFileModifiedTime();
            }
            if (pb.hasFileNumber()) {
                info.fileNumber = pb.getFileNumber();
            }
            return info;
        }

        public BasePartitionInfoPB toProto() {
            return BasePartitionInfoPB.newBuilder()
                    .setId(id)
                    .setVersion(version)
                    .setLastRefreshTime(lastRefreshTime)
                    .setExtLastFileModifiedTime(extLastFileModifiedTime)
                    .setFileNumber(fileNumber)
                    .build();
        }
    }

    public static class AsyncRefreshContext {
        // Olap base table refreshed meta infos
        // base table id -> (partition name -> partition info (id, version))
        // partition id maybe changed after insert overwrite, so use partition name as key.
        // partition id which in BasePartitionInfo can be used to check partition is changed
        @SerializedName("baseTableVisibleVersionMap")
        private final Map<Long, Map<String, BasePartitionInfo>> baseTableVisibleVersionMap;

        // External base table refreshed meta infos
        @SerializedName("baseTableInfoVisibleVersionMap")
        private final Map<BaseTableInfo, Map<String, BasePartitionInfo>> baseTableInfoVisibleVersionMap;

        // Materialized view partition is updated/added associated with ref-base-table partitions. This meta
        // is kept to track materialized view's partition change and update associated ref-base-table partitions
        // at the same time.
        @SerializedName("mvPartitionNameRefBaseTablePartitionMap")
        private final Map<String, Set<String>> mvPartitionNameRefBaseTablePartitionMap;

        @SerializedName("baseTableInfoTvrVersionRangeMap")
        private final Map<BaseTableInfo, TvrVersionRange> baseTableInfoTvrDeltaMap = Maps.newConcurrentMap();

        @SerializedName("tempBaseTableInfoTvrVersionRangeMap")
        private final Map<BaseTableInfo, TvrVersionRange> tempBaseTableInfoTvrDeltaMap = Maps.newConcurrentMap();

        // Identifies which refresh job (by START_TASK_RUN_ID) owns the current temp TVR data.
        // Used by pinned PCT mode to detect stale batches from superseded jobs.
        @SerializedName("tempTvrOwnerStartTaskRunId")
        private String tempTvrOwnerStartTaskRunId;

        @SerializedName(value = "defineStartTime")
        private boolean defineStartTime;

        @SerializedName(value = "starTime")
        private long startTime;

        @SerializedName(value = "step")
        private long step;

        @SerializedName(value = "timeUnit")
        private String timeUnit;

        public AsyncRefreshContext() {
            this.baseTableVisibleVersionMap = Maps.newConcurrentMap();
            this.baseTableInfoVisibleVersionMap = Maps.newConcurrentMap();
            this.mvPartitionNameRefBaseTablePartitionMap = Maps.newConcurrentMap();
            this.defineStartTime = false;
            this.startTime = Utils.getLongFromDateTime(LocalDateTime.now());
            this.step = 0;
            this.timeUnit = null;
        }

        public Map<Long, Map<String, BasePartitionInfo>> getBaseTableVisibleVersionMap() {
            return baseTableVisibleVersionMap;
        }

        public Map<BaseTableInfo, Map<String, BasePartitionInfo>> getBaseTableInfoVisibleVersionMap() {
            return baseTableInfoVisibleVersionMap;
        }

        public Map<String, BasePartitionInfo> getBaseTableRefreshInfo(BaseTableInfo info) {
            return getBaseTableInfoVisibleVersionMap()
                    .computeIfAbsent(info, k -> Maps.newHashMap());
        }

        public Map<String, Set<String>> getMvPartitionNameRefBaseTablePartitionMap() {
            return mvPartitionNameRefBaseTablePartitionMap;
        }

        public Map<BaseTableInfo, TvrVersionRange> getBaseTableInfoTvrVersionRangeMap() {
            return baseTableInfoTvrDeltaMap;
        }

        public Map<BaseTableInfo, TvrVersionRange> getTempBaseTableInfoTvrDeltaMap() {
            return tempBaseTableInfoTvrDeltaMap;
        }

        public String getTempTvrOwnerStartTaskRunId() {
            return tempTvrOwnerStartTaskRunId;
        }

        /**
         * Atomically replace the temp TVR delta map and set the owner tag.
         * The owner identifies which refresh job (by START_TASK_RUN_ID) owns this pending state.
         */
        public void replaceTempBaseTableInfoTvrDeltaMap(
                String ownerStartTaskRunId,
                Map<BaseTableInfo, TvrVersionRange> tvrMap) {
            this.tempBaseTableInfoTvrDeltaMap.clear();
            this.tempBaseTableInfoTvrDeltaMap.putAll(tvrMap);
            this.tempTvrOwnerStartTaskRunId = ownerStartTaskRunId;
        }

        /**
         * Clear both the temp TVR delta map and its owner tag.
         * Replaces the old clearTempBaseTableInfoTvrDeltaMap() which only cleared the map.
         */
        public void clearTempBaseTableInfoTvrDeltaState() {
            this.tempBaseTableInfoTvrDeltaMap.clear();
            this.tempTvrOwnerStartTaskRunId = null;
        }

        public void clearVisibleVersionMap() {
            LOG.info("Clear materialized view's version map");
            this.baseTableInfoVisibleVersionMap.clear();
            this.baseTableVisibleVersionMap.clear();
            this.mvPartitionNameRefBaseTablePartitionMap.clear();
        }

        public void clearVisibleVersionMapByMVPartitions(Set<String> mvPartitionNames) {
            if (CollectionUtils.isEmpty(mvPartitionNames)) {
                return;
            }
            LOG.info("Clear materialized view's version map by mv partitions: {}", mvPartitionNames);

            Set<String> associatedBasePartitionNames = Sets.newHashSet();
            for (String mvPartitionName : mvPartitionNames) {
                Set<String> associatedPartitions = this.mvPartitionNameRefBaseTablePartitionMap.remove(mvPartitionName);
                if (CollectionUtils.isNotEmpty(associatedPartitions)) {
                    associatedBasePartitionNames.addAll(associatedPartitions);
                }
            }

            for (Map<String, BasePartitionInfo> partitionInfos : this.baseTableVisibleVersionMap.values()) {
                clearPartitionInfosByMVPartitions(partitionInfos, mvPartitionNames, associatedBasePartitionNames);
            }
            for (Map<String, BasePartitionInfo> partitionInfos : this.baseTableInfoVisibleVersionMap.values()) {
                clearPartitionInfosByMVPartitions(partitionInfos, mvPartitionNames, associatedBasePartitionNames);
            }
        }

        private static void clearPartitionInfosByMVPartitions(Map<String, BasePartitionInfo> partitionInfos,
                                                              Set<String> mvPartitionNames,
                                                              Set<String> associatedBasePartitionNames) {
            if (MapUtils.isEmpty(partitionInfos)) {
                return;
            }
            partitionInfos.entrySet().removeIf(entry ->
                    mvPartitionNames.contains(entry.getKey()) || associatedBasePartitionNames.contains(entry.getKey()));
        }

        public boolean isDefineStartTime() {
            return defineStartTime;
        }

        public void setDefineStartTime(boolean defineStartTime) {
            this.defineStartTime = defineStartTime;
        }

        public long getStartTime() {
            return startTime;
        }

        public void setStartTime(long startTime) {
            this.startTime = startTime;
        }

        public long getStep() {
            return step;
        }

        public void setStep(long step) {
            this.step = step;
        }

        public String getTimeUnit() {
            return timeUnit;
        }

        public void setTimeUnit(String timeUnit) {
            this.timeUnit = timeUnit;
        }

        @Override
        public String toString() {
            return "AsyncRefreshContext{" +
                    "baseTableVisibleVersionMap=" + baseTableVisibleVersionMap +
                    ", baseTableInfoVisibleVersionMap=" + baseTableInfoVisibleVersionMap +
                    ", defineStartTime=" + defineStartTime +
                    ", startTime=" + startTime +
                    ", step=" + step +
                    ", timeUnit='" + timeUnit + '\'' +
                    '}';
        }

        public AsyncRefreshContext copy() {
            AsyncRefreshContext arc = new AsyncRefreshContext();
            arc.baseTableVisibleVersionMap.putAll(this.baseTableVisibleVersionMap);
            arc.baseTableInfoVisibleVersionMap.putAll(this.baseTableInfoVisibleVersionMap);
            arc.baseTableInfoTvrDeltaMap.putAll(this.baseTableInfoTvrDeltaMap);
            arc.tempBaseTableInfoTvrDeltaMap.putAll(this.tempBaseTableInfoTvrDeltaMap);
            arc.tempTvrOwnerStartTaskRunId = this.tempTvrOwnerStartTaskRunId;
            arc.mvPartitionNameRefBaseTablePartitionMap.putAll(this.mvPartitionNameRefBaseTablePartitionMap);
            arc.defineStartTime = this.defineStartTime;
            arc.startTime = this.startTime;
            arc.step = this.step;
            arc.timeUnit = this.timeUnit;
            return arc;
        }

        private static Map<String, BasePartitionInfo> partitionVersionsFromProto(List<PartitionVisibleVersionPB> versions) {
            // Insertion-ordered, as GSON delivers it.
            Map<String, BasePartitionInfo> result = Maps.newLinkedHashMap();
            for (PartitionVisibleVersionPB partition : versions) {
                if (!partition.hasPartitionName() || !partition.hasInfo()) {
                    LOG.warn("Skipping MV partition version with a missing name or version info");
                    continue;
                }
                result.put(partition.getPartitionName(), BasePartitionInfo.fromProto(partition.getInfo()));
            }
            return result;
        }

        private static List<PartitionVisibleVersionPB> partitionVersionsToProto(Map<String, BasePartitionInfo> versions) {
            List<PartitionVisibleVersionPB> result = new ArrayList<>(versions.size());
            for (Map.Entry<String, BasePartitionInfo> entry : ProtoMaps.withoutNullValues(versions).entrySet()) {
                result.add(PartitionVisibleVersionPB.newBuilder().setPartitionName(entry.getKey())
                        .setInfo(entry.getValue().toProto()).build());
            }
            return result;
        }

        public static AsyncRefreshContext fromProto(AsyncRefreshContextPB pb) {
            // The same constructor GSON uses; the maps it creates are filled in place.
            AsyncRefreshContext context = new AsyncRefreshContext();
            for (BaseTableVisibleVersionsPB versions : pb.getBaseTableVisibleVersionMapList()) {
                context.baseTableVisibleVersionMap.put(versions.getBaseTableId(),
                        partitionVersionsFromProto(versions.getPartitionsList()));
            }
            for (BaseTableInfoVisibleVersionsPB versions : pb.getBaseTableInfoVisibleVersionMapList()) {
                if (!versions.hasBaseTable()) {
                    LOG.warn("Skipping MV partition versions without a base table");
                    continue;
                }
                context.baseTableInfoVisibleVersionMap.put(BaseTableInfo.fromProto(versions.getBaseTable()),
                        partitionVersionsFromProto(versions.getPartitionsList()));
            }
            for (MvPartitionRefBaseTablePartitionsPB partitions : pb.getMvPartitionNameRefBaseTablePartitionMapList()) {
                context.mvPartitionNameRefBaseTablePartitionMap.put(partitions.getMvPartitionName(),
                        Sets.newLinkedHashSet(partitions.getBaseTablePartitionNamesList()));
            }
            restoreVersionRanges(pb.getBaseTableInfoTvrVersionRangeMapList(), context.baseTableInfoTvrDeltaMap);
            restoreVersionRanges(pb.getTempBaseTableInfoTvrVersionRangeMapList(), context.tempBaseTableInfoTvrDeltaMap);
            if (pb.hasTempTvrOwnerStartTaskRunId()) {
                context.tempTvrOwnerStartTaskRunId = pb.getTempTvrOwnerStartTaskRunId();
            }
            if (pb.hasDefineStartTime()) {
                context.defineStartTime = pb.getDefineStartTime();
            }
            if (pb.hasStartTime()) {
                context.startTime = pb.getStartTime();
            }
            if (pb.hasStep()) {
                context.step = pb.getStep();
            }
            if (pb.hasTimeUnit()) {
                context.timeUnit = pb.getTimeUnit();
            }
            return context;
        }

        public AsyncRefreshContextPB toProto() {
            AsyncRefreshContextPB.Builder builder = AsyncRefreshContextPB.newBuilder()
                    .setDefineStartTime(defineStartTime)
                    .setStartTime(startTime)
                    .setStep(step);
            for (Map.Entry<Long, Map<String, BasePartitionInfo>> entry :
                    ProtoMaps.withoutNullValues(baseTableVisibleVersionMap).entrySet()) {
                BaseTableVisibleVersionsPB.Builder versions = BaseTableVisibleVersionsPB.newBuilder()
                        .setBaseTableId(entry.getKey());
                for (PartitionVisibleVersionPB partition : partitionVersionsToProto(entry.getValue())) {
                    versions.addPartitions(partition);
                }
                builder.addBaseTableVisibleVersionMap(versions);
            }
            for (Map.Entry<BaseTableInfo, Map<String, BasePartitionInfo>> entry :
                    ProtoMaps.withoutNullValues(baseTableInfoVisibleVersionMap).entrySet()) {
                BaseTableInfoVisibleVersionsPB.Builder versions = BaseTableInfoVisibleVersionsPB.newBuilder()
                        .setBaseTable(entry.getKey().toProto());
                for (PartitionVisibleVersionPB partition : partitionVersionsToProto(entry.getValue())) {
                    versions.addPartitions(partition);
                }
                builder.addBaseTableInfoVisibleVersionMap(versions);
            }
            for (Map.Entry<String, Set<String>> entry :
                    ProtoMaps.withoutNullValues(mvPartitionNameRefBaseTablePartitionMap).entrySet()) {
                builder.addMvPartitionNameRefBaseTablePartitionMap(MvPartitionRefBaseTablePartitionsPB.newBuilder()
                        .setMvPartitionName(entry.getKey())
                        .addAllBaseTablePartitionNames(ProtoLists.nonNullValues(entry.getValue())));
            }
            for (Map.Entry<BaseTableInfo, TvrVersionRange> entry :
                    ProtoMaps.withoutNullValues(baseTableInfoTvrDeltaMap).entrySet()) {
                builder.addBaseTableInfoTvrVersionRangeMap(BaseTableInfoTvrVersionRangePB.newBuilder()
                        .setBaseTable(entry.getKey().toProto())
                        .setRange(entry.getValue().toProto()));
            }
            for (Map.Entry<BaseTableInfo, TvrVersionRange> entry :
                    ProtoMaps.withoutNullValues(tempBaseTableInfoTvrDeltaMap).entrySet()) {
                builder.addTempBaseTableInfoTvrVersionRangeMap(BaseTableInfoTvrVersionRangePB.newBuilder()
                        .setBaseTable(entry.getKey().toProto())
                        .setRange(entry.getValue().toProto()));
            }
            if (tempTvrOwnerStartTaskRunId != null) {
                builder.setTempTvrOwnerStartTaskRunId(tempTvrOwnerStartTaskRunId);
            }
            if (timeUnit != null) {
                builder.setTimeUnit(timeUnit);
            }
            return builder.build();
        }

        private static void restoreVersionRanges(List<BaseTableInfoTvrVersionRangePB> entries,
                                                 Map<BaseTableInfo, TvrVersionRange> target) {
            for (BaseTableInfoTvrVersionRangePB entry : entries) {
                if (!entry.hasBaseTable() || !entry.hasRange()) {
                    LOG.warn("Skipping MV version range without a base table or range");
                    continue;
                }
                target.put(BaseTableInfo.fromProto(entry.getBaseTable()), TvrVersionRange.fromProto(entry.getRange()));
            }
        }
    }

    public static class MvRefreshScheme {
        @SerializedName(value = "moment")
        private RefreshMoment moment;
        @SerializedName(value = "type")
        private MaterializedViewRefreshType type;
        // when type is ASYNC
        // asyncRefreshContext is used to store refresh context
        @SerializedName(value = "asyncRefreshContext")
        private AsyncRefreshContext asyncRefreshContext;
        @SerializedName(value = "lastRefreshTime")
        private long lastRefreshTime;
        // Wall-clock confirm time of the last successful refresh run, not the base-table data version (see lastRefreshTime).
        @SerializedName(value = "lastFreshnessConfirmedAt")
        private long lastFreshnessConfirmedAt;

        public MvRefreshScheme() {
            this.moment = RefreshMoment.IMMEDIATE;
            this.type = MaterializedViewRefreshType.ASYNC;
            this.asyncRefreshContext = new AsyncRefreshContext();
            this.lastRefreshTime = 0;
        }

        public MvRefreshScheme(MaterializedViewRefreshType type) {
            this.type = type;
            this.moment = RefreshMoment.IMMEDIATE;
            this.asyncRefreshContext = new AsyncRefreshContext();
            this.lastRefreshTime = 0;
        }

        public boolean isIncremental() {
            return this.type.equals(MaterializedViewRefreshType.INCREMENTAL);
        }

        public boolean isSync() {
            return this.type.equals(MaterializedViewRefreshType.SYNC);
        }

        public boolean isAsync() {
            return type.equals(MaterializedViewRefreshType.ASYNC);
        }

        public RefreshMoment getMoment() {
            return moment;
        }

        public void setMoment(RefreshMoment moment) {
            this.moment = moment;
        }

        public MaterializedViewRefreshType getType() {
            return type;
        }

        public void setType(MaterializedViewRefreshType type) {
            this.type = type;
        }

        public AsyncRefreshContext getAsyncRefreshContext() {
            return asyncRefreshContext;
        }

        public void setAsyncRefreshContext(AsyncRefreshContext asyncRefreshContext) {
            this.asyncRefreshContext = asyncRefreshContext;
        }

        public long getLastRefreshTime() {
            return lastRefreshTime;
        }

        public void setLastRefreshTime(long lastRefreshTime) {
            this.lastRefreshTime = lastRefreshTime;
        }

        public long getLastFreshnessConfirmedAt() {
            return lastFreshnessConfirmedAt;
        }

        public void setLastFreshnessConfirmedAt(long lastFreshnessConfirmedAt) {
            this.lastFreshnessConfirmedAt = lastFreshnessConfirmedAt;
        }

        /**
         * Forgets what the MV's data was confirmed against: the visible version maps, and the freshness a staleness
         * window would otherwise trust in place of them (see isStalenessSatisfied).
         */
        public void clearVersionState() {
            if (asyncRefreshContext != null) {
                asyncRefreshContext.clearVisibleVersionMap();
            }
            lastFreshnessConfirmedAt = 0;
        }

        public MvRefreshScheme copy() {
            MvRefreshScheme res = new MvRefreshScheme();
            res.moment = this.moment;
            res.type = this.type;
            res.lastRefreshTime = this.lastRefreshTime;
            res.lastFreshnessConfirmedAt = this.lastFreshnessConfirmedAt;
            if (this.asyncRefreshContext != null) {
                res.asyncRefreshContext = this.asyncRefreshContext.copy();
            }
            return res;
        }

        @Override
        public String toString() {
            return "MvRefreshScheme{" +
                    "moment=" + moment +
                    ", type=" + type +
                    ", asyncRefreshContext=" + asyncRefreshContext +
                    ", lastRefreshTime=" + lastRefreshTime +
                    ", lastFreshnessConfirmedAt=" + lastFreshnessConfirmedAt +
                    '}';
        }

        public static MvRefreshScheme fromProto(MvRefreshSchemePB pb) {
            // The same constructor GSON uses.
            MvRefreshScheme scheme = new MvRefreshScheme();
            if (pb.hasMoment()) {
                scheme.moment = ProtoEnums.fromProto(pb.getMoment(), pb.getMomentValue(),
                        RefreshMoment.class, scheme.moment);
            }
            if (pb.hasType()) {
                scheme.type = ProtoEnums.fromProto(pb.getType(), pb.getTypeValue(),
                        MaterializedViewRefreshType.class, scheme.type);
            }
            if (pb.hasAsyncRefreshContext()) {
                scheme.asyncRefreshContext = AsyncRefreshContext.fromProto(pb.getAsyncRefreshContext());
            }
            if (pb.hasLastRefreshTime()) {
                scheme.lastRefreshTime = pb.getLastRefreshTime();
            }
            if (pb.hasLastFreshnessConfirmedAt()) {
                scheme.lastFreshnessConfirmedAt = pb.getLastFreshnessConfirmedAt();
            }
            return scheme;
        }

        public MvRefreshSchemePB toProto() {
            MvRefreshSchemePB.Builder builder = MvRefreshSchemePB.newBuilder()
                    .setLastRefreshTime(lastRefreshTime)
                    .setLastFreshnessConfirmedAt(lastFreshnessConfirmedAt);
            if (moment != null) {
                builder.setMoment(ProtoEnums.toProto(moment, MvRefreshSchemePB.Moment.class));
            }
            if (type != null) {
                builder.setType(ProtoEnums.toProto(type, MvRefreshSchemePB.RefreshType.class));
            }
            if (asyncRefreshContext != null) {
                builder.setAsyncRefreshContext(asyncRefreshContext.toProto());
            }
            return builder.build();
        }
    }

    @SerializedName(value = "dbId")
    private long dbId;

    @SerializedName(value = "refreshScheme")
    private MvRefreshScheme refreshScheme;

    @SerializedName(value = "baseTableIds")
    private Set<Long> baseTableIds;

    // baseTableInfos is used to store the base table info of the materialized view.
    // NOTE: If the materialized view contains views(olap view or iceberg view), the view is also considered as a base table.
    @SerializedName(value = "baseTableInfos")
    private List<BaseTableInfo> baseTableInfos;

    @SerializedName(value = "active")
    private boolean active;

    @SerializedName(value = "inactiveReason")
    private String inactiveReason;

    // This is a normalized view define SQL by AstToSQLBuilder#toSQL, which is used for show create mv, constructing a refresh job
    // (insert into select)
    @SerializedName(value = "viewDefineSql")
    private String viewDefineSql;
    // This is a normalized view define SQL by AstToSQLBuilder#buildSimple.
    @SerializedName(value = "simpleDefineSql")
    private String simpleDefineSql;
    // This is the original user's view define SQL which can be used to generate ast key in text based rewrite.
    @SerializedName(value = "originalViewDefineSql")
    private String originalViewDefineSql;
    // This is the rewritten view define SQL which is used to generate IVM refresh tasks.
    @SerializedName(value = "ivmDefineSql")
    private String ivmDefineSql;
    // This is the original database name when the mv is created.
    private String originalDBName;
    // Deprecated field which is used to store single partition ref table exprs of the mv in old version.
    @Deprecated
    @SerializedName(value = "partitionRefTableExprs")
    private List<ExpressionSerializedObject> serializedPartitionRefTableExprs;
    @Deprecated
    private List<Expr> partitionRefTableExprs;

    // NOTE: The `maxMVRewriteStaleness` option helps you achieve consistently high performance
    // with controlled costs when processing large, frequently changing datasets.
    //
    // MV's Refresh Time = max(BaseTables' Refresh Time)
    // MV's Staleness    = now() - MV's Refresh Time
    // If MV's Staleness <= maxMVRewriteStaleness: returns data directly from the MV without reading the base tables.
    // otherwise:  reads data from the base tables.
    @SerializedName(value = "maxMVRewriteStaleness")
    private int maxMVRewriteStaleness = 0;

    // Multi ref base table partition expression and ref slot ref map.
    @SerializedName(value = "partitionExprMaps")
    private Map<ExpressionSerializedObject, ExpressionSerializedObject> serializedPartitionExprMaps;
    // Use LinedHashMap to keep the order of partition exprs by the user's defined order which can be used when mv contains multi
    // partition columns.
    private LinkedHashMap<Expr, SlotRef> partitionExprMaps;

    /**
     * What {@link #analyzePartitionExprs} derives about the ref base tables, all empty until it has run:
     * ref base table to partition exprs, to partition column slot refs and to partition columns, and every base
     * table to its info, used to re-get an Iceberg/Delta table for each query ({@link #refreshBaseTable}).
     *
     * <p>Published, reset and read as one immutable unit, because the analysis runs outside every lock while
     * {@link #resetMetadataCache} can land at any time: a reader must never pair the partition maps of one
     * derivation with the table infos of another, or with the empty ones a reset leaves.
     */
    private record RefBaseTablePartitionInfo(Map<Table, List<Expr>> exprs,
                                             Map<Table, List<SlotRef>> slots,
                                             Map<Table, List<Column>> columns,
                                             Map<Table, BaseTableInfo> tableToBaseTableInfo) {
        // A new instance each time, so that a publication can tell a reset happened since it started.
        static RefBaseTablePartitionInfo unanalyzed() {
            return new RefBaseTablePartitionInfo(Map.of(), Map.of(), Map.of(), Map.of());
        }
    }

    private transient volatile RefBaseTablePartitionInfo refBaseTablePartitionInfo =
            RefBaseTablePartitionInfo.unanalyzed();
    // partition retention expr which is used to filter out the partitions that need to be retained.
    private transient volatile Optional<Expr> retentionConditionExprOpt = Optional.empty();
    // partition retention scalar operator which is used to filter out the partitions that need to be retained.
    private transient volatile Optional<ScalarOperator> retentionConditionScalarOpOpt = Optional.empty();

    // Materialized view's output columns may be different from defined query's output columns.
    // Record the indexes based on materialized view's column output.
    // eg: create materialized view mv as select col1, col2, col3 from tbl
    //  desc mv             :  col2, col1, col3
    //  queryOutputIndexes  :  1, 0, 2
    // which means 0th of query output column is in 1th mv's output columns, and 1th -> 0th, 2th -> 2th.
    @SerializedName(value = "queryOutputIndices")
    protected List<Integer> queryOutputIndices = Lists.newArrayList();

    @SerializedName(value = "warehouseId")
    private long warehouseId = WarehouseManager.DEFAULT_WAREHOUSE_ID;

    protected volatile ParseNode defineQueryParseNode = null;

    // current refresh mode means the actual refresh mode of the mv,
    // it may be different from the defined refresh mode since we only support limited auto mode now.
    @SerializedName(value = "currentRefreshMode")
    private RefreshMode currentRefreshMode = RefreshMode.PCT;

    // this is the version for encode row id algorithm which must be consistent along with the mv's lifecycle,
    // otherwise the incremental refresh may cause incorrect result.
    // Keys of IvmOpUtils.ENCODE_ROW_ID_FUNCTION_MAP, chosen by IvmOpUtils.deduceEncodeRowIdVersion():
    // 0 is encode_sort_key, 1 is encode_fingerprint_sha256, 2 is encode_fingerprint_sha256_v2.
    // "No row id" is not a value here -- it is expressed by the mv having no __ROW_ID__ column, so the
    // default 0 is indistinguishable from an append-only mv. Test for the column, not for this field.
    @SerializedName(value = "encodeRowIdVersion")
    private int encodeRowIdVersion = 0;

    // Use a flag to prevent MV reload too many times while recursively reloading every mv at FE start time
    // and in each round of checkpoint
    private static final int RELOAD_STATE_NOT = -1;
    private static final int RELOAD_STATE_ING = 0;
    private static final int RELOAD_STATE_DONE = 1;
    private AtomicInteger reloadState = new AtomicInteger(RELOAD_STATE_NOT);
    // Bumped by every active/inactive transition, guarded by this. Lets an asynchronous verdict tell
    // whether the status it was computed for is still the current one, see activateOnReplay.
    private long statusEpoch = 0;
    // Bumped twice by a version map reset: before the maps are cleared and again after, so it is odd exactly while a
    // reset is in flight. A refresh run compares it with the value it saw at its start before publishing version
    // entries, and publishes none if that value was odd or has changed, see MVVersionManager#persistRefreshScheme.
    private final AtomicLong versionMapResetEpoch = new AtomicLong();
    // Whether this mv should end up active, as loaded from the image. Set while the mv waits for its layer of
    // the startup activation, cleared once a reload of it is done; see prepareForStartupActivation.
    private volatile Boolean startupDesiredActive = null;
    // statusEpoch right after the handover, guarded by this: once they differ, another path has changed this mv's
    // status since, and startupDesiredActive no longer holds.
    private long startupHandoverEpoch = 0;
    // Completed once the reload in progress is done; a new one is set, guarded by this, when a reload starts while
    // none is in progress. Lets the startup activation wait for a reload another path is running, see
    // activateOnStartup.
    private volatile CompletableFuture<Void> reloadDone = CompletableFuture.completedFuture(null);

    // Keep the status epoch consistent with an active-to-inactive transition. An already inactive MV keeps
    // its epoch so that a replayed activation being derived for it is not mistaken for stale.
    private synchronized void markInactiveForReload() {
        if (active) {
            this.active = false;
            this.statusEpoch++;
        }
    }

    public MaterializedView() {
        super(TableType.MATERIALIZED_VIEW);
        this.state = OlapTableState.NORMAL;
        this.active = true;
    }

    public MaterializedView(long id, long dbId, String mvName, List<Column> baseSchema, KeysType keysType,
                            PartitionInfo partitionInfo, DistributionInfo defaultDistributionInfo,
                            MvRefreshScheme refreshScheme) {
        super(id, mvName, baseSchema, keysType, partitionInfo, defaultDistributionInfo, null, TableType.MATERIALIZED_VIEW);
        this.dbId = dbId;
        this.refreshScheme = refreshScheme;
        this.active = true;

        // Assign unique ids for columns
        initUniqueId();
    }

    // Used for sync mv
    public MaterializedView(Database db, String mvName,
                            MaterializedIndexMeta indexMeta, OlapTable baseTable,
                            PartitionInfo partitionInfo, DistributionInfo distributionInfo,
                            MvRefreshScheme refreshScheme) {
        this(indexMeta.getIndexMetaId(), db.getId(), mvName, indexMeta.getSchema(), indexMeta.getKeysType(),
                partitionInfo, distributionInfo, refreshScheme);
        Preconditions.checkState(baseTable.getIndexMetaIdByName(mvName) != null);
        long indexMetaId = indexMeta.getIndexMetaId();
        this.state = baseTable.state;
        this.baseIndexMetaId = indexMetaId;

        this.indexNameToMetaId.put(baseTable.getIndexNameByMetaId(indexMetaId), indexMetaId);
        this.indexMetaIdToMeta.put(indexMetaId, indexMeta);

        this.baseTableInfos = Lists.newArrayList();
        this.baseTableInfos.add(
                new BaseTableInfo(db.getId(), db.getFullName(), baseTable.getName(), baseTable.getId()));

        Map<Long, Partition> idToPartitions = new HashMap<>(baseTable.idToPartition.size());
        Map<String, Partition> nameToPartitions = Maps.newTreeMap(String.CASE_INSENSITIVE_ORDER);
        for (Map.Entry<Long, Partition> kv : baseTable.idToPartition.entrySet()) {
            // TODO: only copy mv's partition index.
            Partition copiedPartition = kv.getValue().shallowCopy();
            if (copiedPartition.getDistributionInfo().getType() != distributionInfo.getType()) {
                copiedPartition.setDistributionInfo(distributionInfo);
            }
            idToPartitions.put(kv.getKey(), copiedPartition);
            nameToPartitions.put(kv.getValue().getName(), copiedPartition);
        }
        this.idToPartition = idToPartitions;
        this.nameToPartition = nameToPartitions;
        this.tableProperty = baseTable.tableProperty.copy();
    }

    public MvId getMvId() {
        return new MvId(getDbId(), id);
    }

    public long getDbId() {
        return dbId;
    }

    public void setDbId(long dbId) {
        this.dbId = dbId;
    }

    /**
     * The database and table ids of the lock that guards this MV's partitions. A synchronous MV that MV rewrite builds
     * over a rollup index carries the index's id and shares its base table's partitions: its base table's lock.
     */
    public Pair<Long, Long> getPartitionLockTarget() {
        if (refreshScheme != null && refreshScheme.getType() == MaterializedViewRefreshType.SYNC
                && baseTableInfos != null && baseTableInfos.size() == 1
                && GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(getDbId(), getId()) == null) {
            BaseTableInfo baseTable = baseTableInfos.get(0);
            return Pair.create(baseTable.getDbId(), baseTable.getTableId());
        }
        return Pair.create(getDbId(), getId());
    }

    public synchronized boolean isActive() {
        return active;
    }

    public long getVersionMapResetEpoch() {
        return versionMapResetEpoch.get();
    }

    /**
     * Clears the visible version maps so that the next refresh recomputes everything, because the data the MV
     * holds no longer matches what its definition reads (a base table or view it depends on changed). Callers do
     * not hold the MV lock, so a refresh run may be about to publish a copy of the scheme it took before the
     * clear; the epoch, bumped on both sides of the clear, lets that run notice and drop its version entries.
     */
    public void resetVisibleVersionMap() {
        markVersionMapReset();
        refreshScheme.clearVersionState();
        markVersionMapReset();
    }

    /**
     * Bumps the reset epoch. {@link #resetVisibleVersionMap} does it on both sides of the clear; a caller that
     * clears the scheme in a journal write's applier must do the same, the second bump in a finally block so that the
     * epoch never stays odd.
     */
    public void markVersionMapReset() {
        versionMapResetEpoch.incrementAndGet();
    }

    /**
     * active the materialized again & reload the state.
     */
    public synchronized void setActive() {
        LOG.info("set {} to active", name);
        this.active = true;
        this.inactiveReason = null;
        this.statusEpoch++;
        // reset mv rewrite cache when it is active again
        CachingMvPlanContextBuilder.getInstance().cacheMaterializedView(this);
    }

    /**
     * Marks this mv inactive and drops it from the rewrite caches. Callers hold a metadata lock --
     * AlterJobMgr's replay paths, LocalMetastore#replayAlterMaterializedViewProperties, backup and
     * restore -- so nothing here may wait on an external system: `evictMaterializedViewCache` used to
     * rebuild this mv's ast keys, which re-analyzed the define query and resolved every base table
     * through the connector, and now walks the cache instead.
     * @param reason the reason for being inactive
     */
    public synchronized void setInactiveAndReason(String reason) {
        LOG.warn("set {} to inactive because of {}", name, reason);
        this.active = false;
        this.inactiveReason = reason;
        this.statusEpoch++;
        // reset cached variables
        resetMetadataCache();
        // evict mv rewrite cache when it is inactive
        CachingMvPlanContextBuilder.getInstance().evictMaterializedViewCache(this);
    }

    /**
     * Marks this mv inactive only if it is still active at the status epoch {@code seen} was read at, i.e. no
     * active/inactive transition happened since. A check that observed the mv's metadata at {@code seen} may then
     * act on it without bumping the status epoch of an mv that is already inactive -- which would fail a concurrent
     * ALTER MATERIALIZED VIEW ... ACTIVE that pre-resolved against that epoch -- and without inactivating an mv
     * that has been re-activated meanwhile.
     *
     * <p>{@code seen.active()} need not be checked: every activation ({@link #setActive}) bumps the status epoch, so
     * an mv that was inactive at {@code seen} and still has its epoch is still inactive, and {@code !active} skips it.
     * {@code active} itself must be checked, since not every write of it bumps the epoch.
     *
     * @return whether this call marked the mv inactive
     */
    public synchronized boolean setInactiveAndReasonIfUnchanged(StatusSnapshot seen, String reason) {
        if (!active || statusEpoch != seen.epoch()) {
            LOG.info("skip setting {} to inactive because of {}: status changed or already inactive", name, reason);
            return false;
        }
        setInactiveAndReason(reason);
        return true;
    }

    /**
     * Reset cached metadata when mv's meta has changed.
     */
    public synchronized void resetMetadataCache() {
        refBaseTablePartitionInfo = RefBaseTablePartitionInfo.unanalyzed();
    }

    public synchronized String getInactiveReason() {
        return inactiveReason;
    }

    public String getViewDefineSql() {
        return viewDefineSql;
    }

    public void setViewDefineSql(String viewDefineSql) {
        this.viewDefineSql = viewDefineSql;
    }

    public String getSimpleDefineSql() {
        return simpleDefineSql;
    }

    public void setSimpleDefineSql(String simple) {
        this.simpleDefineSql = simple;
    }

    public String getOriginalViewDefineSql() {
        return originalViewDefineSql;
    }

    public void setOriginalViewDefineSql(String originalViewDefineSql) {
        // redact credentials in the original view define sql to avoid persisting sensitive information
        this.originalViewDefineSql = SqlCredentialRedactor.redact(originalViewDefineSql);
    }

    public String setIvmDefineSql(String ivmDefineSql) {
        this.ivmDefineSql = ivmDefineSql;
        return this.ivmDefineSql;
    }

    public String getIvmDefineSql() {
        return ivmDefineSql;
    }

    public String getOriginalDBName() {
        return originalDBName;
    }

    public void setOriginalDBName(String originalDBName) {
        this.originalDBName = originalDBName;
    }

    public String getMVQueryDefinedSql() {
        if (Strings.isNullOrEmpty(ivmDefineSql)) {
            return getViewDefineSql();
        } else {
            return getIvmDefineSql();
        }
    }

    public String getTaskDefinition() {
        return formatInsertSql("insert overwrite");
    }

    public String getTaskDefinition(String selectSql) {
        return formatInsertSql("insert overwrite", selectSql);
    }

    public String getIVMTaskDefinition(String selectSql) {
        return formatInsertSql("INSERT INTO", selectSql);
    }

    /**
     * Build an INSERT SQL for this MV. Uses an explicit column list only when the schema
     * has storage-filled columns (AUTO_INCREMENT) that the query doesn't produce. Otherwise
     * uses positional form — matching pre-existing behavior for MVs with generated columns,
     * which {@code InsertAnalyzer} rejects if listed explicitly.
     */
    private String formatInsertSql(String insertKeyword) {
        return formatInsertSql(insertKeyword, getMVQueryDefinedSql());
    }

    private String formatInsertSql(String insertKeyword, String selectSql) {
        String targetSpec = hasAutoIncrementColumn()
                ? String.format("`%s` (%s)", getName(), queryProducedColumnList())
                : String.format("`%s`", getName());
        return String.format("%s %s %s", insertKeyword, targetSpec, selectSql);
    }

    /**
     * Schema columns in <strong>query projection order</strong>, excluding columns the storage
     * engine fills in itself (AUTO_INCREMENT / generated). Sort-key reorder may permute schema
     * order; a column list paired with the defined query must follow the query's SELECT order
     * so values line up correctly.
     */
    private List<Column> queryProducedColumns() {
        // getOrderedOutputColumns(true) returns query-output-order columns, already excluding
        // generated (via baseSchemaWithoutGeneratedColumn) and AUTO_INCREMENT columns (which
        // are marked NO_QUERY_OUTPUT in queryOutputIndices). Defensive !isAutoIncrement
        // filter covers the identity-queryOutputIndices edge case.
        return getOrderedOutputColumns(true).stream()
                .filter(col -> !col.isAutoIncrement())
                .collect(Collectors.toList());
    }

    private String queryProducedColumnList() {
        return queryProducedColumns().stream()
                .map(col -> "`" + col.getName() + "`")
                .collect(Collectors.joining(", "));
    }

    /**
     * Get the base table ids of the materialized view which can contain views of the defined query.
     */
    public List<BaseTableInfo> getBaseTableInfos() {
        return baseTableInfos;
    }

    /**
     * Get the base table infos of the materialized view which are not views which views should be excluded in checking mv's
     * partition info.
     */
    public List<BaseTableInfo> getBaseTableInfosWithoutView() {
        return baseTableInfos.stream()
                .filter(baseTableInfo -> !(MvUtils.getTableChecked(baseTableInfo).isView()))
                .collect(Collectors.toList());
    }

    public void setBaseTableInfos(List<BaseTableInfo> baseTableInfos) {
        this.baseTableInfos = baseTableInfos;
    }

    /**
     * Get the base tables of the materialized view.
     */
    public List<Table> getBaseTables() {
        if (CollectionUtils.isEmpty(baseTableInfos)) {
            return Lists.newArrayList();
        }
        return baseTableInfos.stream()
                .map(tableInfo -> MvUtils.getTableChecked(tableInfo))
                .collect(Collectors.toList());
    }

    /**
     * Get the base table types of the materialized view.
     */
    public List<TableType> getBaseTableTypes() {
        return getBaseTables().stream()
                .map(table -> table.getType())
                .collect(Collectors.toList());
    }

    public void setPartitionRefTableExprs(List<Expr> partitionRefTableExprs) {
        this.partitionRefTableExprs = partitionRefTableExprs;
    }

    public List<Expr> getPartitionRefTableExprs() {
        return partitionRefTableExprs;
    }

    public MvRefreshScheme getRefreshScheme() {
        return refreshScheme;
    }

    public void setRefreshScheme(MvRefreshScheme refreshScheme) {
        this.refreshScheme = refreshScheme;
    }

    // Per-base-table data version time as a JSON map {catalog.db.table: datetime}, vs LAST_REFRESH_TIME which is
    // their single MAX. External/lake base tables report the partition source modified time; OLAP base tables report
    // the visible-version commit time. "{}" when no base table has a recorded time.
    public String getBaseTableRefreshVersionTimesJson() {
        MvRefreshScheme scheme = getRefreshScheme();
        if (scheme == null || scheme.getAsyncRefreshContext() == null) {
            return "{}";
        }
        AsyncRefreshContext ctx = scheme.getAsyncRefreshContext();
        Map<String, String> result = new LinkedHashMap<>();
        // External/lake base tables, keyed by BaseTableInfo; stored time is the connector's native unit.
        for (Map.Entry<BaseTableInfo, Map<String, BasePartitionInfo>> entry :
                ctx.getBaseTableInfoVisibleVersionMap().entrySet()) {
            long maxRefreshTime = maxPartitionRefreshTime(entry.getValue());
            if (maxRefreshTime > 0) {
                result.put(entry.getKey().getReadableString(),
                        TimeUtils.longToTimeString(TimeUtils.normalizeToEpochMillis(maxRefreshTime)));
            }
        }
        // OLAP base tables, keyed by table id; stored time is the partition visible-version commit time (millis).
        List<BaseTableInfo> baseTableInfos = getBaseTableInfos();
        if (baseTableInfos != null) {
            Map<Long, BaseTableInfo> idToBaseTableInfo = new HashMap<>();
            for (BaseTableInfo baseTableInfo : baseTableInfos) {
                idToBaseTableInfo.put(baseTableInfo.getTableId(), baseTableInfo);
            }
            for (Map.Entry<Long, Map<String, BasePartitionInfo>> entry :
                    ctx.getBaseTableVisibleVersionMap().entrySet()) {
                BaseTableInfo baseTableInfo = idToBaseTableInfo.get(entry.getKey());
                long maxRefreshTime = maxPartitionRefreshTime(entry.getValue());
                if (baseTableInfo != null && maxRefreshTime > 0) {
                    result.put(baseTableInfo.getReadableString(),
                            TimeUtils.longToTimeString(TimeUtils.normalizeToEpochMillis(maxRefreshTime)));
                }
            }
        }
        return result.isEmpty() ? "{}" : GsonUtils.GSON.toJson(result);
    }

    private static long maxPartitionRefreshTime(Map<String, BasePartitionInfo> partitionInfos) {
        return partitionInfos.values().stream()
                .mapToLong(BasePartitionInfo::getLastRefreshTime)
                .filter(t -> t > 0)
                .max()
                .orElse(0L);
    }

    public void setWarehouseId(long warehouseId) {
        this.warehouseId = warehouseId;
    }

    public long getWarehouseId() {
        return warehouseId;
    }

    /**
     * Get the warehouse name of the materialized view.
     */
    public String getWarehouseName() {
        if (warehouseId == WarehouseManager.DEFAULT_WAREHOUSE_ID) {
            return WarehouseManager.DEFAULT_WAREHOUSE_NAME;
        }
        Warehouse warehouse = GlobalStateMgr.getCurrentState().getWarehouseMgr()
                .getWarehouse(warehouseId);
        if (warehouse != null) {
            return warehouse.getName();
        }
        return "";
    }

    public int getMaxMVRewriteStaleness() {
        return maxMVRewriteStaleness;
    }

    public void setMaxMVRewriteStaleness(int maxMVRewriteStaleness) {
        this.maxMVRewriteStaleness = maxMVRewriteStaleness;
    }

    @VisibleForTesting
    public Map<Expr, SlotRef> getPartitionExprMaps() {
        return partitionExprMaps;
    }

    public void setPartitionExprMaps(LinkedHashMap<Expr, SlotRef> partitionExprMaps) {
        this.partitionExprMaps = partitionExprMaps;
    }

    public List<Integer> getQueryOutputIndices() {
        return queryOutputIndices;
    }

    public void setQueryOutputIndices(List<Integer> queryOutputIndices) {
        this.queryOutputIndices = queryOutputIndices;
    }

    public boolean hasReloaded() {
        return reloadState.get() == RELOAD_STATE_DONE;
    }

    public int getReloadState() {
        return  reloadState.get();
    }

    public void changeReloadState(int state) {
        this.reloadState.set(state);
    }

    public RefreshMode getRefreshMode() {
        if (StringUtils.isEmpty(tableProperty.getMvRefreshMode())) {
            return RefreshMode.PCT;
        }
        return RefreshMode.valueOf(tableProperty.getMvRefreshMode().toUpperCase(Locale.ROOT));
    }

    public RefreshMode getCurrentRefreshMode() {
        if (this.currentRefreshMode == null) {
            return RefreshMode.PCT;
        }
        return this.currentRefreshMode;
    }

    public void setCurrentRefreshMode(RefreshMode currentRefreshMode) {
        this.currentRefreshMode = currentRefreshMode;
    }

    public int getEncodeRowIdVersion() {
        return encodeRowIdVersion;
    }

    public void setEncodeRowIdVersion(int encodeRowIdVersion) {
        this.encodeRowIdVersion = encodeRowIdVersion;
    }

    /** Derived from the schema: {@code null} for non-IVM MVs, otherwise based on {@code __ROW_ID__}'s auto-increment flag. */
    public RowIdStrategy getRowIdStrategy() {
        Column rowIdCol = getColumn(IvmOpUtils.COLUMN_ROW_ID);
        if (rowIdCol == null) {
            return null;
        }
        return rowIdCol.isAutoIncrement()
                ? RowIdStrategy.AUTO_INCREMENT
                : RowIdStrategy.QUERY_COMPUTED;
    }

    /**
     * Return the partition column of the materialized view.
     * NOTE: Only supports range partition mv for now, because range partition mv only supports one partition column.
     */
    public Optional<Column> getRangePartitionFirstColumn() {
        List<Column> partitionCols = partitionInfo.getPartitionColumns(this.idToColumn);
        if (CollectionUtils.isEmpty(partitionCols)) {
            return Optional.empty();
        }
        Preconditions.checkState(partitionInfo.isRangePartition(), "Only range partition is supported now");
        return Optional.of(partitionCols.get(0));
    }

    /**
     * Return the partition expr of the range partitioned materialized view.
     * NOTE: Only supports range partition mv for now, because range partition mv only supports one partition column.
     */
    public Optional<Expr> getRangePartitionFirstExpr() {
        if (partitionRefTableExprs == null) {
            return Optional.empty();
        }
        Preconditions.checkState(partitionInfo.isRangePartition(), "Only range partition is supported now");
        Expr partitionExpr = partitionRefTableExprs.get(0);
        if (partitionExpr == null) {
            return Optional.empty();
        }
        if (partitionExpr.getType() == InvalidType.INVALID) {
            Optional<Column> partitionColOpt = getRangePartitionFirstColumn();
            if (partitionColOpt.isEmpty()) {
                return Optional.empty();
            }
            Type partitionColType = partitionColOpt.get().getType();
            partitionExpr.setType(partitionColType);
        }
        return Optional.of(partitionExpr);
    }

    /**
     * Return the updated partition names of the base table of the materialized view.
     *
     * @param baseTable:      The base table of the materialized view to check the updated partition names
     * @param isQueryRewrite: Whether it's for query rewrite or not
     * @return: Return the updated partition names of the base table
     */
    public Set<String> getUpdatedPartitionNamesOfOlapTable(OlapTable baseTable, boolean isQueryRewrite) {
        if (isQueryRewrite && isStalenessSatisfied()) {
            return Sets.newHashSet();
        }

        return ConnectorPartitionTraits.build(this, baseTable).getUpdatedPartitionNames(
                this.getBaseTableInfos(),
                this.getRefreshScheme().getAsyncRefreshContext());
    }

    /**
     * @return Return max timestamp of all table's max refresh timestamp
     * which is computed by checking all its partitions' modified time.
     */
    public Optional<Long> maxBaseTableRefreshTimestamp() {
        long maxRefreshTimestamp = -1;
        List<BaseTableInfo> baseTableInfos = this.getBaseTableInfosWithoutView();
        for (BaseTableInfo baseTableInfo : baseTableInfos) {
            Table baseTable = MvUtils.getTableChecked(baseTableInfo);

            if (baseTable instanceof View) {
                continue;
            } else if (baseTable instanceof MaterializedView) {
                MaterializedView mv = (MaterializedView) baseTable;
                if (!mv.isStalenessSatisfied()) {
                    return Optional.empty();
                }
            }
            Optional<Long> baseTableTs = ConnectorPartitionTraits.build(this, baseTable).maxPartitionRefreshTs();
            if (!baseTableTs.isPresent()) {
                return Optional.empty();
            }
            maxRefreshTimestamp = Math.max(maxRefreshTimestamp, baseTableTs.get());
        }
        return Optional.of(maxRefreshTimestamp);
    }

    public long getLastRefreshTime() {
        return refreshScheme.getLastRefreshTime();
    }

    public long getMaxPartitionRowCount() {
        long maxRowCount = 0;
        for (Map.Entry<Long, Partition> entry : idToPartition.entrySet()) {
            for (PhysicalPartition partition : entry.getValue().getSubPartitions()) {
                maxRowCount = Math.max(maxRowCount, partition.getQueryableBaseIndex().getRowCount());
            }
        }
        return maxRowCount;
    }

    /**
     * Check whether this materialized view's staleness is satisfied for query rewrite.
     *
     * Staleness baseline: the start time of the last COMPLETE refresh batch whose freshness was
     * confirmed ({@code lastFreshnessConfirmedAt}), NOT {@code lastRefreshTime}. The latter is
     * overwritten by every task run with the max visible version time of the base partitions that
     * run consumed, so a chained partial run refreshing one recently-committed partition would keep
     * renewing the whole MV's freshness while other partitions lag beyond the tolerance
     * (cross-partition staleness masking).
     */
    @VisibleForTesting
    public boolean isStalenessSatisfied() {
        if (this.maxMVRewriteStaleness <= 0) {
            return false;
        }
        Optional<Long> baseTableRefreshTimestampOpt = maxBaseTableRefreshTimestamp();
        // If we can not find the base table's refresh timestamp, just return false directly.
        if (!baseTableRefreshTimestampOpt.isPresent()) {
            return false;
        }
        long baseTableRefreshTimestamp = baseTableRefreshTimestampOpt.get();
        ZoneId currentTimeZoneId = TimeUtils.getTimeZone().toZoneId();
        // The live max (maxBaseTableRefreshTimestamp()) is epoch millis by the maxPartitionRefreshTs()
        // contract, but the recorded getLastRefreshTime() is kept in each base table's native unit
        // (OLAP/JDBC/Paimon millis, Hive epoch seconds, Iceberg micros) so per-partition change detection
        // can compare it exactly against the live raw modified time. Normalize both to epoch millis by
        // magnitude here (comparison only; nothing is persisted).
        long baseRefreshTimestampMillis =
                TimeUtils.inferEpochUnit(baseTableRefreshTimestamp).toMillis(baseTableRefreshTimestamp);
        long lastRefreshTime = getLastRefreshTime();
        long lastRefreshTimeMillis = lastRefreshTime <= 0 ? lastRefreshTime
                : TimeUtils.inferEpochUnit(lastRefreshTime).toMillis(lastRefreshTime);
        // A base table's refresh timestamp regressed below what the MV has absorbed (e.g. after an
        // Iceberg rollback_to_snapshot/rollback_to_timestamp, or after dropping the newest base
        // partitions): treat as outdated rather than trusting the staleness window, otherwise the MV
        // could serve rows removed from the base table. On a normal timeline the base timestamp is >=
        // what the MV absorbed, so this guard fires only on a genuine regression, for every connector.
        // LIMITATION (multi-base-table MVs with mixed timestamp units): both operands are GLOBAL
        // scalars -- maxBaseTableRefreshTimestamp() is the latest real instant across tables (each
        // table normalized to epoch millis), while getLastRefreshTime() is a native-unit max
        // dominated by the base table with the numerically largest raw value (e.g. Iceberg micros
        // over Hive seconds), so the two can reflect DIFFERENT tables and a rollback of the
        // unit-dominant table may be masked by another table whose real instant is later.
        // Single-table and same-unit multi-table MVs are unaffected. This pre-existing
        // global-scalar limitation (#75924) is tracked for a per-base-table check in #77023.
        if (baseRefreshTimestampMillis < lastRefreshTimeMillis) {
            LOG.debug("MV is outdated because base tables' refresh timestamp {} regressed below MV's "
                            + "lastRefreshTime {}",
                    DateUtils.formatTimeStampInMill(baseRefreshTimestampMillis, currentTimeZoneId),
                    DateUtils.formatTimeStampInMill(lastRefreshTimeMillis, currentTimeZoneId));
            return false;
        }
        long lastFreshnessConfirmedAt = refreshScheme.getLastFreshnessConfirmedAt();
        // Freshness has never been confirmed by a complete refresh (new MV, only partial refreshes so
        // far, or an upgraded FE before its first complete refresh finished): be conservative and fall
        // back to per-partition change checks.
        if (lastFreshnessConfirmedAt <= 0) {
            LOG.debug("MV's staleness is not satisfied because its freshness has never been confirmed "
                    + "by a complete refresh");
            return false;
        }
        // A negative gap is the quiet-MV common case: no base commits since the confirmed batch
        // started, so the MV is fresh.
        long mvStaleness = (baseTableRefreshTimestamp - lastFreshnessConfirmedAt) / 1000;
        if (mvStaleness > this.maxMVRewriteStaleness) {
            LOG.debug("MV is outdated because MV's staleness {}s (baseTables' max refresh timestamp {} "
                            + "- MV's lastFreshnessConfirmedAt {}) is greater than the staleness config {}s",
                    mvStaleness,
                    DateUtils.formatTimeStampInMill(baseTableRefreshTimestamp, currentTimeZoneId),
                    DateUtils.formatTimeStampInMill(lastFreshnessConfirmedAt, currentTimeZoneId),
                    maxMVRewriteStaleness);
            return false;
        }
        return true;
    }

    public Map<String, BasePartitionInfo> getBaseTableRefreshInfo(BaseTableInfo baseTable) {
        return getRefreshScheme()
                .getAsyncRefreshContext()
                .getBaseTableRefreshInfo(baseTable);
    }

    public List<BasePartitionInfo> getBaseTableLatestPartitionInfo(Table baseTable) {
        if (baseTable.isNativeTableOrMaterializedView()) {
            return baseTable.getPartitions().stream()
                    .map(BasePartitionInfo::fromOlapTable).collect(Collectors.toList());
        }

        return MapUtils.emptyIfNull(PartitionUtil.getPartitionNameWithPartitionInfo(baseTable)).values()
                .stream().map(BasePartitionInfo::fromExternalTable).collect(Collectors.toList());
    }

    public Set<String> getUpdatedPartitionNamesOfExternalTable(Table baseTable, boolean isQueryRewrite) {
        return getUpdatedPartitionNamesOfExternalTable(baseTable, isQueryRewrite, null);
    }

    /**
     * Get the updated partition names of the external base table of the materialized view.
     *
     * @param baseTable:      the external base table of the materialized view to check the updated partition names
     * @param isQueryRewrite: whether it's for query rewrite or not
     * @param pinnedVersionRange: the frozen snapshot to compare against, null to compare against the live table
     * @return: the updated partition names of the external base table
     */
    public Set<String> getUpdatedPartitionNamesOfExternalTable(Table baseTable, boolean isQueryRewrite,
                                                               TvrVersionRange pinnedVersionRange) {
        Set<String> result = Sets.newHashSet();
        // NOTE: For query dump replay, ignore updated partition infos only to check mv can rewrite query or not.
        // Ignore partitions when mv 's last refreshed time period is less than `maxMVRewriteStaleness`
        if (FeConstants.isReplayFromQueryDump || (isQueryRewrite && isStalenessSatisfied())) {
            return result;
        }

        ConnectorPartitionTraits traits = ConnectorPartitionTraits.build(this, baseTable, pinnedVersionRange);
        traits.setQueryMVRewrite(isQueryRewrite);
        return traits.getUpdatedPartitionNames(
                this.getBaseTableInfos(),
                this.refreshScheme.getAsyncRefreshContext());
    }

    @Override
    public TTableDescriptor toThrift(List<ReferencedPartitionInfo> partitions) {
        return new TTableDescriptor(id, TTableType.MATERIALIZED_VIEW,
                fullSchema.size(), 0, getName(), "");
    }

    @Override
    public void copyOnlyForQuery(OlapTable olapTable) {
        super.copyOnlyForQuery(olapTable);
        MaterializedView mv = (MaterializedView) olapTable;
        mv.dbId = this.dbId;
        mv.active = this.active;
        mv.refreshScheme = this.refreshScheme.copy();
        mv.maxMVRewriteStaleness = this.maxMVRewriteStaleness;
        mv.viewDefineSql = this.viewDefineSql;
        mv.warehouseId = this.warehouseId;
        if (this.baseTableIds != null) {
            mv.baseTableIds = Sets.newHashSet(this.baseTableIds);
        }
        if (this.baseTableInfos != null) {
            mv.baseTableInfos = Lists.newArrayList(this.baseTableInfos);
        }
        if (this.partitionRefTableExprs != null) {
            mv.partitionRefTableExprs = Lists.newArrayList(this.partitionRefTableExprs);
        }
        if (!queryOutputIndices.isEmpty()) {
            mv.setQueryOutputIndices(Lists.newArrayList(queryOutputIndices));
        }
        if (this.partitionExprMaps != null) {
            mv.partitionExprMaps = this.partitionExprMaps;
        }
        mv.refBaseTablePartitionInfo = this.refBaseTablePartitionInfo;
        mv.defineQueryParseNode = this.defineQueryParseNode;
        mv.reloadState = this.reloadState;
    }

    @Override
    public MaterializedView selectiveCopy(Collection<String> reservedPartitions, boolean resetState,
                                          MaterializedIndex.IndexExtState extState) {
        MaterializedView copied = DeepCopy.copyWithGson(this, MaterializedView.class);
        if (copied == null) {
            LOG.warn("failed to copy materialized view: " + getName());
            return null;
        }
        return ((MaterializedView) selectiveCopyInternal(copied, reservedPartitions, resetState, extState));
    }

    public static SlotRef getMvPartitionSlotRef(Expr expr) {
        if (expr instanceof SlotRef) {
            return ((SlotRef) expr);
        } else {
            List<SlotRef> slotRefs = Lists.newArrayList();
            expr.collect(SlotRef.class, slotRefs);
            Preconditions.checkState(slotRefs.size() == 1);
            return slotRefs.get(0);
        }
    }

    @Override
    public void dropPartition(long dbId, String partitionName, boolean isForceDrop) {
        dropPartition(dbId, partitionName, isForceDrop, 0L);
    }

    /**
     * A force drop of an mv partition always keeps its tablets for a while: for `retentionPeriod` seconds
     * when the caller gives one (e.g. partition TTL), otherwise for partition_recycle_retention_period_secs.
     */
    @Override
    public void dropPartition(long dbId, String partitionName, boolean isForceDrop, long retentionPeriod) {
        if (isForceDrop) {
            long period = retentionPeriod > 0 ? retentionPeriod : Config.partition_recycle_retention_period_secs;
            super.dropPartitionWithRetention(dbId, partitionName, period);
        } else {
            super.dropPartition(dbId, partitionName, false);
        }

        // if mv's partition is dropped, we need to update mv's timeliness.
        GlobalStateMgr.getCurrentState().getMaterializedViewMgr()
                .triggerTimelessInfoEvent(this, MVTimelinessMgr.MVChangeEvent.MV_PARTITION_DROPPED);

        // Update schema update time to invalidate cached plans
        lastSchemaUpdateTime.set(System.nanoTime());
    }

    @Override
    public void onDrop(Database db, boolean force, boolean replay) {
        super.onDrop(db, force, replay);

        // NOTE: since super#onDrop will drop all partitions, we need to ensure to doDropImpl without exception,
        // otherwise it may cause inconsistent state with multi FEs.
        try {
            onDropImpl(db, replay);
        } catch (Exception e) {
            LOG.warn("failed to drop materialized view {}", this.name, e);
        }
    }

    private static void removeConnectorRelatedMaterializedView(BaseTableInfo baseTableInfo, MvId mvId) {
        GlobalStateMgr.getCurrentState().getConnectorTblMetaInfoMgr().
                removeConnectorTableInfo(baseTableInfo.getCatalogName(),
                        baseTableInfo.getDbName(),
                        baseTableInfo.getTableIdentifier(),
                        ConnectorTableInfo.builder().setRelatedMaterializedViews(
                                Sets.newHashSet(mvId)).build());
    }

    private void unlinkFromBaseTables(MvId mvId) {
        List<BaseTableInfo> baseTableInfos = getBaseTableInfos();
        for (BaseTableInfo baseTableInfo : ListUtils.emptyIfNull(baseTableInfos)) {
            unlinkFromBaseTable(baseTableInfo, mvId);
        }
    }

    private static void unlinkFromBaseTable(BaseTableInfo baseTableInfo, MvId mvId) {
        if (!baseTableInfo.isInternalCatalog()) {
            // An external base table is not resolved here, on purpose. The authoritative record of this
            // relationship is ConnectorTblMetaInfoMgr, not the Table object: MetadataMgr#getTable
            // re-applies the entry onto whatever instance the connector cache hands back, see
            // ConnectorTableInfo#seTableInfoForConnectorTable. So resolving the table only to strip one
            // cached projection of that entry is a connector round trip bought for nothing -- and every
            // caller of onDrop holds the database write lock (Database#unprotectDropTable), including the
            // rollback of a failed CREATE, where the catalog is by definition the one that just failed.
            //
            // Dropping the authoritative entry is the whole job, and it is also exactly what this code
            // already fell back to whenever the resolve threw, which is the case an unreachable external
            // system produced anyway.
            //
            // Known gap, deliberately left: a Table instance the connector already has cached keeps this
            // MvId until it is evicted, because ConnectorTableInfo#seTableInfoForConnectorTable only ever
            // adds. Making it reconcile instead was tried and does not work yet -- the store is looked up
            // by Table#getTableIdentifier, which does not reliably match the identifier the relationship
            // was recorded under, so "no entry" cannot be read as "no related MVs" without emptying sets
            // that are the only copy (it breaks mv rewrite over external tables outright). What is left
            // behind is the same shape as the create-side window documented on Table#onCreateAfterUnlock:
            // not persisted, and skipped by every consumer that resolves the id -- and not seen at all by
            // AnalyzerUtils.CopyUnsafeTablesCollector, which returns before counting for a table in an
            // external catalog. Fixing the keying is its own change.
            removeConnectorRelatedMaterializedView(baseTableInfo, mvId);
            return;
        }

        Optional<Table> baseTableOpt;
        try {
            // Internal catalog only: a local metastore lookup, not I/O.
            baseTableOpt = MvUtils.getTableWithIdentifier(baseTableInfo);
        } catch (Exception e) {
            LOG.error("Failed to get base table: {}", baseTableInfo, e);
            return;
        }

        if (baseTableOpt.isPresent()) {
            Table baseTable = baseTableOpt.get();
            baseTable.removeRelatedMaterializedView(mvId);
            if (!baseTable.isNativeTableOrMaterializedView()) {
                // remove relatedMaterializedViews for connector table
                removeConnectorRelatedMaterializedView(baseTableInfo, mvId);
            }
        }
    }

    private void onDropImpl(Database db, boolean replay) {
        MvId mvId = new MvId(db.getId(), getId());

        // remove materialized view metrics from MetricsRepository
        MaterializedViewMetricsRegistry.getInstance().remove(mvId);

        // 1. Remove from plan cache
        CachingMvPlanContextBuilder.getInstance().evictMaterializedViewCache(this);

        // 2. Remove from base tables
        unlinkFromBaseTables(mvId);

        // 3. Remove relevant tasks
        TaskManager taskManager = GlobalStateMgr.getCurrentState().getTaskManager();
        Task refreshTask = taskManager.getTask(TaskBuilder.getMvTaskName(getId()));
        if (refreshTask != null) {
            List<Long> taskIds = Lists.newArrayList(refreshTask.getId());
            if (replay) {
                taskManager.replayDropTasks(taskIds);
            } else {
                taskManager.dropTasks(taskIds);
            }
        }
    }

    @Override
    public void onReload() {
        onReload(false);
    }

    /**
     * Suppressed here, and done in {@link #onCreateAfterUnlock} instead. {@link Table#onCreate} runs under
     * the database write lock and an MV reload is the single most expensive thing on the create path:
     * {@link #onReloadImplHeavy} analyzes the partition exprs and {@link #checkIsActiveOnLoadBlocking}
     * resolves every base table, both of which go through {@code MetadataMgr#getTable} and are remote calls
     * for an external base table. Every waiter on that database's lock used to pay for them.
     */
    @Override
    protected void reloadOnCreate() {
    }

    /**
     * This is method is called in mv creating, if error is met, throw exception to fail the creating operation.
     * Runs after {@link com.starrocks.server.LocalMetastore#onCreate} has released the database write lock;
     * a failure here rolls the creation back, see {@link Table#onCreateAfterUnlock}.
     * @param database database where the table is created
     * @throws DdlException
     */
    @Override
    public void onCreateAfterUnlock(Database database) throws DdlException {
        onReload(false, isActive(), true);
        inactivateIfBaseTableDroppedMeanwhile(getStatusSnapshot().epoch());
    }

    /**
     * The activation above links this mv into its base tables without any lock, so a DROP TABLE of a base
     * table can interleave with it. So does ALTER MATERIALIZED VIEW ... ACTIVE, which relinks under this
     * mv's lock only, and runs this once that lock is released (see AlterMVJobExecutor). The drop unregisters
     * the table and inactivates the mvs linked to it in one critical section under its database write lock
     * ({@link Database#unprotectDropTable}); if that ran before the link, nothing inactivates this mv, and it
     * stays active over a table that is gone -- on every FE, since followers replay the drop without
     * inactivating anything and only follow the leader's journal.
     *
     * <p>Rechecking each internal base table under its lock after the verdict is published closes that. The
     * drop's critical section is then either wholly before the recheck, which finds the table gone and does what
     * the drop missed, or wholly after it, and finds the link and this mv already active, so the drop journals
     * the inactivation itself. Only map lookups run under the lock. Must not be called holding this mv's lock:
     * the base table's lock is taken first.
     *
     * <p>The verdict is only acted on for the activation it was taken for: once the lock is released, the drop may
     * have inactivated this mv and another ALTER ... ACTIVE relinked it to a table recreated since, and journaling an
     * inactivation for the old table then would undo that. Any status change bumps the status epoch.
     *
     * @param activatedAtEpoch this mv's status epoch right after the activation being checked
     */
    public void inactivateIfBaseTableDroppedMeanwhile(long activatedAtEpoch) {
        if (!isActive() || baseTableInfos == null) {
            return;
        }
        LocalMetastore metastore = GlobalStateMgr.getCurrentState().getLocalMetastore();
        for (BaseTableInfo baseTableInfo : baseTableInfos) {
            if (!baseTableInfo.isInternalCatalog()) {
                continue;
            }
            boolean dropped;
            try (AutoCloseableLock ignored = new AutoCloseableLock(baseTableInfo.getDbId(),
                    baseTableInfo.getTableId(), LockType.READ)) {
                Database baseDb = metastore.getDb(baseTableInfo.getDbId());
                dropped = baseDb == null || baseDb.getTable(baseTableInfo.getTableId()) == null;
            }
            if (dropped) {
                String reason = MaterializedViewExceptions.inactiveReasonForBaseTableNotExists(
                        baseTableInfo.getTableName());
                try (AutoCloseableLock ignored = new AutoCloseableLock(dbId, id, LockType.WRITE)) {
                    StatusSnapshot status = getStatusSnapshot();
                    if (status.active() && status.epoch() == activatedAtEpoch && isInCatalog()) {
                        AlterMVJobExecutor.inactiveMvAndLog(this, reason);
                    }
                }
                return;
            }
        }
    }

    /**
     * Reload the materialized view with original active state.
     * @param isReloadAsync whether reload mv asynchronously when it is desired to be active.
     * @return the activation completion, used by the startup coordinator to wait for a whole layer
     */
    public CompletableFuture<?> onReload(boolean isReloadAsync) {
        return onReload(isReloadAsync, null, false);
    }

    /**
     * Hand this mv over to the layered startup activation, see
     * {@link com.starrocks.server.MvStartupActivationCoordinator}. Called on the image loading thread for every mv
     * before any of them is reloaded.
     * <p>
     * The mv turns inactive right away, as it did when every mv was reloaded at once: until its activation has
     * run, nothing may treat it as usable. Its reload state stays {@code NOT} until its own layer is submitted,
     * so a reload that reaches it earlier -- the replay of a {@code CREATE MATERIALIZED VIEW} on top of it, say --
     * reloads it in place instead of waiting for a layer that has not started.
     * <p>
     * The decision whether it should end up active is taken here, from the image, and kept until a reload of it is
     * done: marking it inactive would otherwise make every later reload entry read that decision as false and
     * leave the mv inactive for good. It is only kept while nothing else changes the mv's status: once the journal
     * replayed since the handover activates or inactivates it, its current status is the decision instead.
     * <p>
     * An mv that has already been reloaded, or is being reloaded, is left alone: {@link #activateOnStartup} skips it,
     * so marking it inactive here would leave it inactive.
     */
    public void prepareForStartupActivation() {
        if (getReloadState() != RELOAD_STATE_NOT) {
            return;
        }
        synchronized (this) {
            this.startupDesiredActive = active;
            markInactiveForReload();
            this.startupHandoverEpoch = statusEpoch;
        }
    }

    /**
     * Run the startup activation of this mv; the activator the startup coordinator applies to each mv of a layer.
     * An mv another path has already reloaded is skipped, and so is an mv dropped by the journal replayed since the
     * handover. An mv another path is reloading right now is waited for instead: its layer is only over once that
     * reload is, or the next layer's checks would wait for it on mv-plan-cache threads.
     *
     * @return the future of the asynchronous activation task, or of the reload in progress; an already completed
     *         future when skipped or when the mv is not desired to be active
     */
    public CompletableFuture<?> activateOnStartup() {
        int reloadState = getReloadState();
        if (reloadState == RELOAD_STATE_ING) {
            // Another path -- the replay of a CREATE MATERIALIZED VIEW on top of it, say -- is reloading it in place.
            // Bounded like waitForReloaded, so that a reload that never ends cannot hold the layers back for good.
            LOG.info("mv {} is being reloaded by another path, its startup activation waits for that reload", getName());
            return reloadDone.copy().orTimeout(Config.mv_async_reload_wait_timeout_second, TimeUnit.SECONDS);
        }
        if (reloadState != RELOAD_STATE_NOT) {
            LOG.info("skip the startup activation of mv {}, it has already been reloaded by another path, " +
                    "reload state: {}", getName(), reloadState);
            return CompletableFuture.completedFuture(null);
        }
        if (!isInCatalog()) {
            LOG.info("skip the startup activation of mv {}({}), it was dropped after the image was loaded",
                    getName(), getId());
            return CompletableFuture.completedFuture(null);
        }
        return onReload(true, null, false);
    }

    private synchronized boolean resolveDesiredActive() {
        Boolean desired = startupDesiredActive;
        // A status change since the handover -- a replayed ALTER ... ACTIVE or INACTIVE, say -- is newer than what
        // the image said.
        return desired != null && statusEpoch == startupHandoverEpoch ? desired : active;
    }

    private void markReloadDone() {
        // Clear the startup decision first: whoever sees DONE must not pick up a stale one.
        startupDesiredActive = null;
        changeReloadState(RELOAD_STATE_DONE);
        reloadDone.complete(null);
    }

    /**
     * `isReLoadAsync` is used to distinct wether it's called after FE's image loading process,
     * such as FE startup or checkpointing.
     * <p>
     * Note!! The `onReload` method is called in some other scenarios such as - schema change of a materialize view.
     * The reloaded flag was introduced only to increase the speed of FE startup and checkpointing.
     * It shouldn't affect the behavior of other operations which might indeed need to do a reload process.
     *
     * @param isReloadAsync whether this reload is called after FE's image loading process.
     * @param desiredActive whether the materialized view should be active after reload, or null to take the
     *                      startup decision, see {@link #resolveDesiredActive}.
     */
    private CompletableFuture<?> onReload(boolean isReloadAsync,
                                          Boolean desiredActive,
                                          boolean isThrowException) {
        // Only skip reload during FE startup/checkpoint scenarios (isReloadAsync=true).
        if (isReloadAsync && hasReloaded()) {
            return CompletableFuture.completedFuture(null);
        }
        final boolean desired;
        final long epoch;
        synchronized (this) {
            // One step, so that a status change replayed concurrently is either part of the decision or newer than
            // the epoch the asynchronous verdict must still find, see checkAndSetActive.
            desired = desiredActive != null ? desiredActive : resolveDesiredActive();
            // set inactive first to avoid inconsistent state during reloading
            markInactiveForReload();
            epoch = statusEpoch;
            // before the state turns ING below, so that whoever sees ING finds the future of this reload
            if (reloadDone.isDone()) {
                reloadDone = new CompletableFuture<>();
            }
        }
        CompletableFuture<?> activationTask = CompletableFuture.completedFuture(null);
        try {
            // set reload first
            this.changeReloadState(RELOAD_STATE_ING);
            // reload mv required metadata synchronously
            onReloadImpl();
            // if desired to be active, check whether you can be active
            activationTask = checkAndSetActive(isReloadAsync, desired, epoch);
        } catch (Throwable e) {
            LOG.error("reload mv failed: {}", this, e);
            // only set inactive when it is desired to be active
            if (desired) {
                setInActiveReason(InactiveReason.ofInactive("reload failed: " + e.getMessage()));
            }
            if (isThrowException) {
                throw e;
            }
        } finally {
            if (!isReloadAsync || !desired) {
                LOG.info("finish reloading mv {}. current active state: {}", getName(), isActive());
                markReloadDone();
            }
        }
        return activationTask;
    }

    private CompletableFuture<?> checkAndSetActive(boolean isReloadAsync, boolean desiredActive, long epoch) {
        // to avoid blocking the main replay thread and reduce fe restart time, check isActive asynchronously,
        // this method is time costing because:
        // - if mv contains external base tables, it may need to connect external systems to check table existence
        // - if mv contains hierarchical mvs, it may need to recursively reload base mvs
        // so we submit an async task to do this check
        if (isReloadAsync) {
            // A status change replayed while the check runs (an INACTIVE from the leader) wins over its verdict,
            // which was computed for the status before, as in activateOnReplay. The epoch is the one noted together
            // with the decision in onReload, so the synchronous reload in between is covered too.
            // The coordinator waits on this future before submitting the next layer. Plan cache building stays
            // queued separately by the setActive() hook and is not part of this task.
            return CachingMvPlanContextBuilder.submitAsyncTask(buildTaskName("MVCheckIsActive"), () -> {
                try {
                    onReloadImplHeavy();

                    if (desiredActive) {
                        InactiveReason reason = checkIsActiveOnLoadBlocking();
                        setInActiveReasonUnlessChanged(reason, epoch);
                    }
                } catch (Throwable e) {
                    LOG.error("check and set active failed for mv: {}", this, e);
                    setInActiveReasonUnlessChanged(
                            InactiveReason.ofInactive("check and set active failed: " + e.getMessage()), epoch);
                } finally {
                    markReloadDone();
                }
                // As in activateOnReplay: a DROP replayed while this check ran must not be undone by what it published.
                if (!isInCatalog()) {
                    undoActivationOfDroppedMv("dropped while its activation was being checked");
                }
                return null;
            });
        } else {
            onReloadImplHeavy();

            if (desiredActive) {
                InactiveReason reason = checkIsActiveOnLoadBlocking();
                setInActiveReason(reason);
            }
            return CompletableFuture.completedFuture(null);
        }
    }

    private String buildTaskName(String prefix) {
        return String.format("%s-%s-%d", prefix, getName(), getId());
    }

    private void setInActiveReason(InactiveReason reason) {
        if (!reason.isActive) {
            setInactiveAndReason(reason.reason);
        } else {
            setActive();
        }
    }

    /** Apply an asynchronous verdict only if the status it was computed for, {@code epoch}, is still current. */
    private synchronized void setInActiveReasonUnlessChanged(InactiveReason reason, long epoch) {
        if (statusEpoch != epoch) {
            LOG.info("status of mv {} changed while it was being checked for activation, dropping the stale verdict",
                    getName());
            return;
        }
        setInActiveReason(reason);
    }

    /**
     * Try to fix relationship between base table and mv.
     * It will set the state to inactive if it finds any issues
     * <p>
     * NOTE: caller need to hold the db lock
     */
    public void fixRelationship() {
        onReload(false, true, false);
    }

    /**
     * This mv's active flag and status epoch, read together.
     */
    public record StatusSnapshot(boolean active, long epoch) {
    }

    public synchronized StatusSnapshot getStatusSnapshot() {
        return new StatusSnapshot(active, statusEpoch);
    }

    public boolean isInCatalog() {
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbId);
        return db != null && db.getTable(id) == this;
    }

    /**
     * Replay an ACTIVE transition the leader journaled together with the base-table infos it activated
     * with. The leader only journals ACTIVE once the activation succeeded, so the persisted state is adopted
     * as is: no define-query re-analysis, which resolved every base table through the connector while the
     * replay thread held the MV lock, and made a checkpoint image depend on an external catalog being
     * reachable.
     *
     * <p>What {@link #fixRelationship} derives on top -- the analyzed partition exprs, the constraints and
     * the base tables' links back to this mv -- still needs the connector, so it runs asynchronously, off
     * the replay thread and outside the caller's lock, like the post-image reload. The mv turns active once
     * that succeeds. A negative verdict is applied only if no other status change was replayed meanwhile.
     *
     * <p>On the checkpoint thread the mv is set active right away and nothing is derived: the image only
     * keeps the persisted state, and loading it reloads every mv anyway.
     *
     * <p>NOTE: caller need to hold the mv write lock; the returned future does not.
     */
    public CompletableFuture<?> activateOnReplay(List<BaseTableInfo> journaledBaseTableInfos) {
        if (MvUtils.isSameBaseTables(ListUtils.emptyIfNull(baseTableInfos), journaledBaseTableInfos)) {
            this.baseTableInfos = journaledBaseTableInfos;
        } else {
            // the leader's activation found the defined query reading other base tables, see
            // AlterJobMgr#rebuildRelationshipForActivate; the relinking below covers the new ones
            adoptRedefinedBaseTableInfos(journaledBaseTableInfos);
        }
        if (GlobalStateMgr.isCheckpointThread()) {
            setActive();
            return CompletableFuture.completedFuture(null);
        }
        return rebuildRelationshipOnReplay("MVReplayActivate", "replayed activation", "replay active failed: ",
                true);
    }

    /**
     * Replay the leader adopting the base tables of a redefined connector view, see {@link #replaceBaseTableInfos}.
     * The journal already carries the resolved base tables, so they are adopted, and the versions of the old ones
     * cleared, right away. What {@link #fixRelationship} derives on top resolves every base table through its
     * connector, so it runs asynchronously, off the replay thread and outside the caller's lock, as for
     * {@link #activateOnReplay}: a slow or unreachable external catalog must not hold up the journals replayed after
     * this one, or the checkpoint. Until then, rewrite does not use the mv, which has no versions of its new base
     * tables.
     *
     * <p>On the checkpoint thread nothing is derived: the image only keeps the persisted state.
     *
     * <p>NOTE: caller need to hold the mv write lock; the returned future does not.
     */
    public CompletableFuture<?> replaceBaseTableInfosOnReplay(List<BaseTableInfo> journaledBaseTableInfos) {
        adoptRedefinedBaseTableInfos(journaledBaseTableInfos);
        if (GlobalStateMgr.isCheckpointThread()) {
            return CompletableFuture.completedFuture(null);
        }
        return rebuildRelationshipOnReplay("MVReplayRedefinedBaseTables", "replayed base-table redefinition",
                "replay base-table redefinition failed: ", false);
    }

    /**
     * Rebuild what {@link #fixRelationship} derives from the persisted state a replay adopted, asynchronously, and
     * apply its verdict only if no other status change was replayed meanwhile.
     *
     * @param leaderVerifiedActive whether the leader journaled the entry only once the mv was active, so that a
     *                             negative verdict here is a divergence from the leader
     */
    private CompletableFuture<?> rebuildRelationshipOnReplay(String taskName, String replayed,
                                                             String failureReasonPrefix,
                                                             boolean leaderVerifiedActive) {
        final long epoch;
        synchronized (this) {
            epoch = statusEpoch;
        }
        return CachingMvPlanContextBuilder.submitAsyncTask(buildTaskName(taskName), () -> {
            InactiveReason reason;
            try {
                onReloadImplHeavy();
                reason = checkIsActiveOnLoadBlocking();
            } catch (Throwable e) {
                LOG.warn("rebuild the relationship of {} failed for mv: {}", replayed, this, e);
                reason = InactiveReason.ofInactive(failureReasonPrefix + e.getMessage());
            }
            boolean stale;
            synchronized (this) {
                stale = statusEpoch != epoch;
                if (stale) {
                    LOG.info("status of mv {} changed while its {} was being rebuilt, dropping the stale verdict",
                            getName(), replayed);
                } else {
                    setInActiveReason(reason);
                }
            }
            // A DROP replayed meanwhile cleaned up before, or while, this task re-published the constraints,
            // the base-table links and the rewrite cache. DROP takes the mv out of the catalog before it
            // cleans up, so checking after every side effect above means one of the two always runs last.
            if (!isInCatalog()) {
                undoActivationOfDroppedMv("dropped while its " + replayed + " was being rebuilt");
                return null;
            }
            if (leaderVerifiedActive && !stale && !reason.isActive) {
                // The leader journals ACTIVE only once the activation actually succeeded, so failing to
                // reproduce it here is a real divergence between this FE and the leader.
                LOG.error("replayed ACTIVE for materialized view {} but could not rebuild its base-table "
                        + "relationship, so this FE's metadata has diverged from the leader's: {}",
                        getName(), reason.reason);
            }
            return null;
        });
    }

    /**
     * Undo what an asynchronous activation published -- the constraints, the base-table links, the rewrite cache
     * and the metrics -- for an mv a DROP took out of the catalog while that activation ran. DROP takes the mv out
     * of the catalog before it cleans up, so a caller that checks after every side effect of its own always runs
     * last.
     */
    private void undoActivationOfDroppedMv(String reason) {
        LOG.info("mv {} was {}, undoing its activation", getName(), reason);
        setInactiveAndReason(reason);
        unlinkFromBaseTables(getMvId());
        GlobalStateMgr.getCurrentState().getGlobalConstraintManager().unRegisterConstraint(this);
        // the reload registers them, see onReloadImpl
        MaterializedViewMetricsRegistry.getInstance().remove(getMvId());
    }

    /**
     * On reload implementation.
     *
     * NOTE: this method only implements the necessary reloading logic and it should not connect other external systems
     * which may block the main replay thread.
     */
    private void onReloadImpl() {
        long startMillis = System.currentTimeMillis();
        // register into mv metrics
        try {
            MaterializedViewMetricsRegistry.getInstance().registerMetricsEntity(getMvId());
        } catch (Exception e) {
            // log and continue
            LOG.warn("failed to register mv metrics for mv: {}", this, e);
        }

        // log reload cost
        long duration = System.currentTimeMillis() - startMillis;
        LOG.info("finish reloading mv {} in {}ms, total base table count: {}", getName(), duration, baseTableInfos.size());
    }

    /**
     * This method needs to visit external catalog to analyze partition exprs,
     * so it should be called in an async load thread.
     */
    private void onReloadImplHeavy() {
        // analyze partition info
        analyzePartitionInfo();

        // analyze mv partition exprs
        analyzePartitionExprs();

        if (tableProperty != null) {
            tableProperty.buildConstraint();
        }

        // register constraints from global state manager
        GlobalConstraintManager globalConstraintManager = GlobalStateMgr.getCurrentState().getGlobalConstraintManager();
        globalConstraintManager.registerConstraint(this);
    }

    /**
     * Check whether this materialized view can be active on load, since this method may
     * visit external systems and recursively reload base mvs, it may cost some time.
     *
     * @return InactiveReason, which contains whether this mv is active and the reason if not active.
     */
    private InactiveReason checkIsActiveOnLoadBlocking() {
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbId);
        if (db == null) {
            LOG.warn("db:{} do not exist. materialized view id:{} name:{} should not exist", dbId, id, name);
            return InactiveReason.ofInactive(MaterializedViewExceptions.inactiveReasonForDbNotExists(dbId));
        }
        if (baseTableInfos == null) {
            baseTableInfos = Lists.newArrayList();
            if (baseTableIds != null) {
                // for compatibility
                for (long tableId : baseTableIds) {
                    Table table = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getId(), tableId);
                    if (table == null) {
                        return InactiveReason.ofInactive(MaterializedViewExceptions
                                .inactiveReasonForBaseTableNotExists(tableId));
                    }
                    baseTableInfos.add(new BaseTableInfo(dbId, db.getFullName(), table.getName(), tableId));
                }
            } else {
                active = false;
                return InactiveReason.ofInactive("Base table infos and base table ids are both null");
            }
        } else {
            // for compatibility
            if (baseTableInfos.stream().anyMatch(t -> Strings.isNullOrEmpty(t.getTableName()))) {
                // fill table name for base table info.
                List<BaseTableInfo> newBaseTableInfos = Lists.newArrayList();
                for (BaseTableInfo baseTableInfo : baseTableInfos) {
                    Optional<Table> table = MvUtils.getTableWithIdentifier(baseTableInfo);
                    if (!table.isPresent()) {
                        return InactiveReason.ofInactive(MaterializedViewExceptions.inactiveReasonForBaseTableNotExists(
                                baseTableInfo.getTableId()));
                    }
                    Table baseTable = table.get();
                    newBaseTableInfos.add(
                            new BaseTableInfo(dbId, db.getFullName(), baseTable.getName(), baseTable.getId()));
                }
                this.baseTableInfos = newBaseTableInfos;
            }
        }

        InactiveReason res = InactiveReason.ofActive();
        for (BaseTableInfo baseTableInfo : baseTableInfos) {
            Table table = null;
            try {
                Optional<Table> optTable = MvUtils.getTableWithIdentifier(baseTableInfo);
                if (optTable.isPresent()) {
                    table = optTable.get();
                }
            } catch (Exception e) {
                LOG.warn("failed to get base table {} of MV {}", baseTableInfo, this, e);
            }
            if (table == null) {
                res = InactiveReason.ofInactive(MaterializedViewExceptions
                        .inactiveReasonForBaseTableNotExists(baseTableInfo.getTableName()));
                continue;
            } else if (table.isMaterializedView()) {
                MaterializedView baseMV = (MaterializedView) table;
                if (baseMV.hasReloaded()) {
                    LOG.info("baseMv: {} has reloaded before, skip reload it again", baseMV.getName());
                } else {
                    if (baseMV.getReloadState() == RELOAD_STATE_ING) {
                        LOG.info("baseMv: {} is reloading, wait it to be reloaded first", baseMV.getName());
                        baseMV.waitForReloaded();
                        LOG.info("baseMv: {} has been reloaded, continue to check mv: {}", baseMV.getName(), getName());
                    } else {
                        // recursive reload MV, to guarantee the order of hierarchical MV
                        baseMV.onReload(false);
                    }
                }

                if (!baseMV.isActive()) {
                    LOG.warn("tableName :{} is invalid. set materialized view:{} to invalid",
                            baseTableInfo.getTableName(), id);
                    res = InactiveReason.ofInactive(
                            MaterializedViewExceptions.inactiveReasonForBaseTableInActive(baseTableInfo.getTableName()));
                }
            }

            // Build the relationship
            MvId mvId = getMvId();
            table.addRelatedMaterializedView(mvId);
            if (!table.isNativeTableOrMaterializedView() && !table.isView()) {
                GlobalStateMgr.getCurrentState().getConnectorTblMetaInfoMgr().addConnectorTableInfo(
                        baseTableInfo.getCatalogName(), baseTableInfo.getDbName(),
                        baseTableInfo.getTableIdentifier(),
                        ConnectorTableInfo.builder().setRelatedMaterializedViews(
                                Sets.newHashSet(mvId)).build()
                );
            }
        }
        return res;
    }

    /**
     * Wait until the materialized view has reloaded.
     */
    public void waitForReloaded() {
        if (hasReloaded()) {
            return;
        }
        long maxWaitMillis = Config.mv_async_reload_wait_timeout_second * 1000L;
        TimeoutWatcher timeoutWatcher = new TimeoutWatcher(maxWaitMillis);
        while (!hasReloaded() && !isActive()) {
            if (timeoutWatcher.isTimedOut()) {
                LOG.warn("Timeout waiting for MV [{}] reload (waited {} ms), continuing.",
                        getName(), maxWaitMillis);
                break;
            }
            Uninterruptibles.sleepUninterruptibly(100, TimeUnit.MICROSECONDS);
        }
        LOG.info("MV [{}] reload finished, isActive: {}, hasReloaded: {}, duration(ms): {}",
                getName(), isActive(), hasReloaded(), timeoutWatcher.getElapsedMillis());
    }

    private void analyzePartitionInfo() {
        if (partitionInfo.isUnPartitioned()) {
            return;
        }
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbId);
        // analyze expression, because it converts to sql for serialize
        ConnectContext connectContext = ConnectContext.buildInner();
        connectContext.setOnlyReadIcebergCache(true);
        connectContext.setDatabase(db.getFullName());
        // set privilege
        connectContext.setQualifiedUser(AuthenticationMgr.ROOT_USER);
        connectContext.setCurrentUserIdentity(UserIdentity.ROOT);
        connectContext.setCurrentRoleIds(Sets.newHashSet(PrivilegeBuiltinConstants.ROOT_ROLE_ID));
        // currently, mv only supports one expression
        if (partitionInfo.isExprRangePartitioned()) {
            ExpressionRangePartitionInfo expressionRangePartitionInfo = (ExpressionRangePartitionInfo) partitionInfo;
            Expr partitionExpr = expressionRangePartitionInfo.getPartitionExprs(idToColumn).get(0);
            // for Partition slot ref, type/nullable are not serialized, so should recover them here.
            // The type and nullable information will be used by toThrift, which influences the execution process.
            List<SlotRef> slotRefs = Lists.newArrayList();
            partitionExpr.collect(SlotRef.class, slotRefs);
            Preconditions.checkState(slotRefs.size() == 1);
            SlotRef slotRef = slotRefs.get(0);
            // Recover type/nullable (not serialized in metadata).
            for (Column column : fullSchema) {
                if (column.getName().equalsIgnoreCase(slotRef.getColumnName())) {
                    slotRef.setType(column.getType());
                    slotRef.setNullable(column.isAllowNull());
                    break;
                }
            }
            TableName tableName =
                    new TableName(InternalCatalog.DEFAULT_INTERNAL_CATALOG_NAME, db.getFullName(), this.name);
            ExpressionAnalyzer.analyzeExpression(partitionExpr, new AnalyzeState(),
                    new Scope(RelationId.anonymous(),
                            new RelationFields(this.getBaseSchema().stream()
                                    .map(col -> new Field(col.getName(), col.getType(), tableName, null))
                                    .collect(Collectors.toList()))), connectContext);
        }
    }

    /**
     * Refresh the materialized view if the following conditions are met:
     * 1. Refresh type of materialized view is ASYNC
     * 2. timeunit and step not set for AsyncRefreshContext
     *
     * @return
     */
    public boolean isLoadTriggeredRefresh() {
        AsyncRefreshContext asyncRefreshContext = this.refreshScheme.asyncRefreshContext;
        return this.refreshScheme.getType() == MaterializedViewRefreshType.ASYNC &&
                asyncRefreshContext.step == 0 && null == asyncRefreshContext.timeUnit;
    }

    public String getRefreshTriggerString() {
        if (refreshScheme == null) {
            return "NONE";
        }
        MaterializedViewRefreshType type = refreshScheme.getType();
        if (type == MaterializedViewRefreshType.SYNC) {
            return "NONE";
        }
        if (type == MaterializedViewRefreshType.MANUAL) {
            return "MANUAL";
        }
        return isLoadTriggeredRefresh() ? "ON_BASE_TABLE_CHANGE" : "SCHEDULED";
    }

    public String getRefreshPolicyString() {
        if (refreshScheme == null) {
            return "NONE";
        }
        MaterializedViewRefreshType type = refreshScheme.getType();
        if (type == MaterializedViewRefreshType.SYNC) {
            return "NONE";
        }
        if (type == MaterializedViewRefreshType.MANUAL) {
            return "MANUAL";
        }
        if (isLoadTriggeredRefresh()) {
            return "ON_BASE_TABLE_CHANGE";
        }
        StringBuilder sb = new StringBuilder();
        appendAsyncRefreshSchedule(sb, refreshScheme.getAsyncRefreshContext());
        return sb.toString().trim();
    }

    private void appendAsyncRefreshSchedule(StringBuilder sb, AsyncRefreshContext asyncRefreshContext) {
        if (asyncRefreshContext.isDefineStartTime()) {
            sb.append(" START(\"").append(Utils.getDatetimeFromLong(asyncRefreshContext.getStartTime())
                            .format(DateUtils.DATE_TIME_FORMATTER))
                    .append("\")");
        }
        if (asyncRefreshContext.getTimeUnit() != null) {
            sb.append(" EVERY(INTERVAL ").append(asyncRefreshContext.getStep()).append(" ")
                    .append(asyncRefreshContext.getTimeUnit()).append(")");
        }
    }

    public String getResourceGroupString() {
        TableProperty tableProperty = getTableProperty();
        String resourceGroup = tableProperty == null ? null : tableProperty.getResourceGroup();
        return Strings.isNullOrEmpty(resourceGroup) ? ResourceGroup.DEFAULT_MV_RESOURCE_GROUP_NAME : resourceGroup;
    }

    /**
     * Return the partition refresh strategy of the materialized view.
     */
    public PartitionRefreshStrategy getPartitionRefreshStrategy() {
        TableProperty tableProperty = getTableProperty();

        // otherwise, use `partition_refresh_strategy` property.
        PartitionRefreshStrategy partitionRefreshStrategy =
                PartitionRefreshStrategy.of(tableProperty.getPartitionRefreshStrategy());
        if (tableProperty.isSetPartitionRefreshStrategy()
                && !PartitionRefreshStrategy.STRICT.equals(partitionRefreshStrategy)) {
            return partitionRefreshStrategy;
        } else {
            // if mv has `partition_refresh_number` property, use it first.
            // for compatibility, if `partition_refresh_number` is set and not equal to 1,
            if (tableProperty.isSetPartitionRefreshNumber()) {
                return PartitionRefreshStrategy.STRICT;
            } else {
                return PartitionRefreshStrategy.defaultValue();
            }
        }
    }

    /**
     * Whether this mv can be used for mv rewrite configured by {@code enable_query_rewrite} table property.
     *
     * @return: true if it is configured to enable mv rewrite, otherwise false.
     */
    public boolean isEnableRewrite() {
        if (!isActive()) {
            return false;
        }
        TableProperty tableProperty = getTableProperty();
        return tableProperty.getMvQueryRewriteSwitch().isEnable();
    }

    /**
     * Whether this mv can be used for transparent rewrite configured by.
     *
     * @return: true if it is configured to enable transparent rewrite, otherwise false.
     */
    public boolean isEnableTransparentRewrite() {
        if (!isActive()) {
            return false;
        }
        TableProperty tableProperty = getTableProperty();
        return tableProperty.getMvTransparentRewriteMode().isEnable();
    }

    /**
     * @return the transparent rewrite mode of the materialized view
     */
    public TableProperty.MVTransparentRewriteMode getTransparentRewriteMode() {
        TableProperty tableProperty = getTableProperty();
        return tableProperty.getMvTransparentRewriteMode();
    }

    public boolean shouldTriggeredRefreshBy(String dbName, String tableName) {
        if (!isLoadTriggeredRefresh()) {
            return false;
        }
        TableProperty tableProperty = getTableProperty();
        List<TableName> excludedTriggerTables = tableProperty.getExcludedTriggerTables();
        return matchTable(excludedTriggerTables, dbName, tableName);
    }

    public boolean shouldRefreshTable(String dbName, String tableName) {
        TableProperty tableProperty = getTableProperty();
        List<TableName> excludedRefreshTables = tableProperty.getExcludedRefreshTables();
        return matchTable(excludedRefreshTables, dbName, tableName);
    }

    private boolean matchTable(List<TableName> excludedRefreshBaseTables, String dbName, String tableName) {
        if (excludedRefreshBaseTables == null) {
            return true;
        }
        for (TableName tables : excludedRefreshBaseTables) {
            if (tables.getDb() == null) {
                if (tables.getTbl().equals(tableName)) {
                    return false;
                }
            } else {
                if (tables.getDb().equals(dbName) && tables.getTbl().equals(tableName)) {
                    return false;
                }
            }
        }
        return true;
    }

    protected void appendUniqueProperties(StringBuilder sb) {
        Preconditions.checkNotNull(sb);

        // storageMedium
        sb.append(StatsConstants.TABLE_PROPERTY_SEPARATOR)
                .append(PropertyAnalyzer.PROPERTIES_STORAGE_MEDIUM).append("\" = \"");
        sb.append(getStorageMedium()).append("\"");

    }

    public String getMaterializedViewDdlStmt(boolean simple) {
        return getMaterializedViewDdlStmt(simple, false);
    }

    public String getMaterializedViewDdlStmt(boolean simple, boolean isReplay) {
        StringBuilder sb = new StringBuilder();
        sb.append("CREATE MATERIALIZED VIEW `").append(getName()).append("` (");
        List<String> colDef = Lists.newArrayList();

        // NOTE: only output non-generated columns, in query-output order.
        // ALTER ... ACTIVE re-analyzes this DDL, and the analyzer requires one listed column per
        // query output field, then re-appends storage-filled ones (AUTO_INCREMENT __ROW_ID__ on
        // non-aggregate IVM) itself — listing those here breaks the round trip.
        // The simple form, shown to users, leaves an incremental mv's hidden columns for the analyzer to regenerate.
        boolean omitHiddenColumns = simple && getCurrentRefreshMode().isIncrementalOrAuto();
        for (Column column : queryProducedColumns()) {
            if (omitHiddenColumns && column.isHidden()) {
                continue;
            }
            StringBuilder colSb = new StringBuilder();
            // Since mv supports complex expressions as the output column, add `` to support to replay it.
            colSb.append("`" + column.getName() + "`");
            if (!Strings.isNullOrEmpty(column.getComment())) {
                colSb.append(" COMMENT ").append("\"").append(column.getDisplayComment()).append("\"");
            }
            colDef.add(colSb.toString());
        }
        sb.append(Joiner.on(", ").join(colDef));

        // bitmapIndex
        if (CollectionUtils.isNotEmpty(getIndexes())) {
            for (Index index : getIndexes()) {
                sb.append(",\n");
                sb.append("  ").append(index.toSql(this));
            }
        }

        sb.append(")");
        if (!Strings.isNullOrEmpty(this.getComment())) {
            sb.append("\nCOMMENT \"").append(this.getDisplayComment()).append("\"");
        }

        // partition
        PartitionInfo partitionInfo = this.getPartitionInfo();
        if (!partitionInfo.isUnPartitioned()) {
            // NOTE: This part of the code is mainly for compatibility with existing materialized views, explicitly by using
            // isAutomaticPartition.
            // If isAutoMaticPartition is false, it may generate bad partition sql which will cause error in replay.
            if (partitionInfo instanceof ListPartitionInfo) {
                ListPartitionInfo listPartitionInfo = (ListPartitionInfo) partitionInfo;
                String sql = listPartitionInfo.toSql(this, true, false);
                sb.append("\n").append(sql);
            } else {
                sb.append("\n").append(partitionInfo.toSql(this, null));
            }
        }

        // distribution
        DistributionInfo distributionInfo = this.getDefaultDistributionInfo();
        sb.append("\n").append(distributionInfo.toSql(this.getIdToColumn()));

        // order by
        if (CollectionUtils.isNotEmpty(getTableProperty().getMvSortKeys())) {
            String str = Joiner.on(",").join(getTableProperty().getMvSortKeys());
            sb.append("\nORDER BY (").append(str).append(")");
        }

        // refresh scheme
        MvRefreshScheme refreshScheme = this.getRefreshScheme();
        if (refreshScheme == null) {
            sb.append("\nREFRESH ").append("UNKNOWN");
        } else {
            // Must stay parseable by the current grammar: AlterJobMgr.recreateMVQuery renders the MV
            // back to DDL and re-parses it when activating, driven by the MVActiveChecker daemon.
            String typeName = refreshScheme.getType().name();
            if (refreshScheme.getType() == MaterializedViewRefreshType.ASYNC) {
                typeName = refreshScheme.getAsyncRefreshContext().getTimeUnit() != null
                        ? "SCHEDULE" : "ON_CHANGE";
            }
            if (refreshScheme.getMoment().equals(RefreshMoment.DEFERRED)) {
                sb.append(String.format("\nREFRESH %s %s", refreshScheme.getMoment(), typeName));
            } else {
                sb.append("\nREFRESH ").append(typeName);
            }
        }
        if (refreshScheme != null && refreshScheme.getType() == MaterializedViewRefreshType.ASYNC) {
            appendAsyncRefreshSchedule(sb, refreshScheme.getAsyncRefreshContext());
        }

        // properties
        sb.append("\nPROPERTIES (\n");
        boolean first = true;
        Map<String, String> properties = this.getTableProperty().getProperties();
        boolean hasStorageMedium = false;
        for (Map.Entry<String, String> entry : properties.entrySet()) {
            String name = entry.getKey();
            String value = entry.getValue();

            // It's invisible
            if (name.equalsIgnoreCase(PropertyAnalyzer.PROPERTY_MV_SORT_KEYS)) {
                continue;
            }
            // warehouse is handled separately below
            if (name.equalsIgnoreCase(PropertyAnalyzer.PROPERTIES_WAREHOUSE)) {
                continue;
            }

            if (!first) {
                sb.append(",\n");
            }
            first = false;
            if (name.equalsIgnoreCase(PropertyAnalyzer.PROPERTIES_FOREIGN_KEY_CONSTRAINT)) {
                sb.append("\"")
                        .append(PropertyAnalyzer.PROPERTIES_FOREIGN_KEY_CONSTRAINT)
                        .append("\" = \"")
                        .append(ForeignKeyConstraint.getShowCreateTableConstraintDesc(this, getForeignKeyConstraints()))
                        .append("\"");
            } else if (name.equalsIgnoreCase(PropertyAnalyzer.PROPERTIES_STORAGE_COOLDOWN_TIME)) {
                sb.append("\"").append(PropertyAnalyzer.PROPERTIES_STORAGE_COOLDOWN_TIME)
                        .append("\" = \"")
                        .append(TimeUtils.longToTimeString(
                                Long.parseLong(properties.get(PropertyAnalyzer.PROPERTIES_STORAGE_COOLDOWN_TIME))))
                        .append("\"");
            } else if (name.equalsIgnoreCase(PropertyAnalyzer.PROPERTIES_STORAGE_MEDIUM)) {
                // handled in appendUniqueProperties
                hasStorageMedium = true;
                sb.append("\"").append(PropertyAnalyzer.PROPERTIES_STORAGE_MEDIUM)
                        .append("\" = \"")
                        .append(getStorageMedium())
                        .append("\"");
            } else {
                sb.append("\"").append(name).append("\"");
                sb.append(" = ");
                sb.append("\"").append(value).append("\"");
            }
        }
        // NOTE: why not append unique properties when replaying ?
        // Actually we don't need any properties of MV when replaying, but only the schema information
        // And in ShareData mode, the storage_volume property cannot be retrieved in the Checkpointer thread
        if (!hasStorageMedium && !isReplay) {
            appendUniqueProperties(sb);
        }
        // bloom filter
        Set<String> bfColumnNames = getBfColumnNames();
        if (bfColumnNames != null) {
            sb.append(StatsConstants.TABLE_PROPERTY_SEPARATOR).append(PropertyAnalyzer.PROPERTIES_BF_COLUMNS)
                    .append("\" = \"");
            sb.append(Joiner.on(", ").join(bfColumnNames)).append("\"");
        }

        // per-column ZSTD compression. ALTER TABLE mv SET (...) accepts this property and rewrites
        // the MV's tablets, so leaving it out here would make the setting invisible and lose it in
        // any flow that recreates the view from this DDL.
        String zstdCompressionColumns =
                getCommonProperties().get(PropertyAnalyzer.PROPERTIES_ZSTD_COMPRESSION_COLUMNS);
        if (zstdCompressionColumns != null) {
            sb.append(StatsConstants.TABLE_PROPERTY_SEPARATOR)
                    .append(PropertyAnalyzer.PROPERTIES_ZSTD_COMPRESSION_COLUMNS)
                    .append("\" = \"").append(zstdCompressionColumns).append("\"");
        }

        // file_bundling, whichever way it is set. A shared-data MV created before the property applied to materialized
        // views has no entry for it and reads as false; left out, it would fall back to Config.enable_file_bundling
        // when this DDL is replayed, and the new MV would use another publish path and metadata format.
        if (isCloudNativeMaterializedView()
                && properties.keySet().stream().noneMatch(PropertyAnalyzer.PROPERTIES_FILE_BUNDLING::equalsIgnoreCase)) {
            sb.append(StatsConstants.TABLE_PROPERTY_SEPARATOR).append(PropertyAnalyzer.PROPERTIES_FILE_BUNDLING)
                    .append("\" = \"").append(isFileBundling()).append("\"");
        }

        // colocate_with
        String colocateGroup = getColocateGroup();
        if (colocateGroup != null) {
            sb.append(StatsConstants.TABLE_PROPERTY_SEPARATOR).append(PropertyAnalyzer.PROPERTIES_COLOCATE_WITH)
                    .append("\" = \"");
            sb.append(colocateGroup).append("\"");
        }

        // append warehouse
        if (RunMode.getCurrentRunMode() == RunMode.SHARED_DATA) {
            sb.append(",\n");
            sb.append("\"").append(PropertyAnalyzer.PROPERTIES_WAREHOUSE)
                    .append("\" = \"");
            Warehouse warehouse = GlobalStateMgr.getCurrentState().getWarehouseMgr().getWarehouseAllowNull(this.warehouseId);
            if (warehouse != null) {
                sb.append(warehouse.getName()).append("\"");
            } else {
                sb.append("null").append("\"");
            }
        }
        sb.append("\n)");

        // use originalViewDefineSql first which it's user's original defined ddl which it is because original
        // defined ddl may contain some comments or formatting that we want to preserve.
        String define = this.getOriginalViewDefineSql();
        if (StringUtils.isEmpty(define) || originalDefinitionHasTabletClause()) {
            define = this.getViewDefineSql();
        }
        if (StringUtils.isEmpty(define) || !simple) {
            define = this.getViewDefineSql();
        }
        sb.append("\nAS ").append(define);
        sb.append(";");
        return sb.toString();
    }

    private static final ImmutableSet<String> NEED_SHOW_PROPS;

    static {
        NEED_SHOW_PROPS = new ImmutableSet.Builder<String>()
                .add(PropertyAnalyzer.PROPERTIES_STORAGE_COOLDOWN_TIME)
                .add(PropertyAnalyzer.PROPERTIES_PARTITION_TTL_NUMBER)
                .add(PropertyAnalyzer.PROPERTIES_PARTITION_TTL)
                .add(PropertyAnalyzer.PROPERTIES_AUTO_REFRESH_PARTITIONS_LIMIT)
                .add(PropertyAnalyzer.PROPERTIES_PARTITION_REFRESH_NUMBER)
                .add(PropertyAnalyzer.PROPERTIES_EXCLUDED_TRIGGER_TABLES)
                .add(PropertyAnalyzer.PROPERTIES_PARTITION_REFRESH_STRATEGY)
                .build();
    }

    public Map<String, String> getMaterializedViewPropMap() {

        Map<String, String> propsMap = new HashMap<>();
        // replicationNum
        Short replicationNum = this.getDefaultReplicationNum();
        propsMap.put(PropertyAnalyzer.PROPERTIES_REPLICATION_NUM, String.valueOf(replicationNum));

        // storageMedium
        String storageMedium = this.getStorageMedium();
        propsMap.put(PropertyAnalyzer.PROPERTIES_STORAGE_MEDIUM, storageMedium);
        Map<String, String> properties = this.getTableProperty().getProperties();

        // maxMVRewriteStaleness
        propsMap.put(PropertyAnalyzer.PROPERTIES_MV_REWRITE_STALENESS_SECOND, String.valueOf(maxMVRewriteStaleness));

        // NEED_SHOW_PROPS
        NEED_SHOW_PROPS.forEach(prop -> {
            if (properties.containsKey(prop)) {
                if (prop.equals(PropertyAnalyzer.PROPERTIES_STORAGE_COOLDOWN_TIME)) {
                    propsMap.put(prop, TimeUtils.longToTimeString(
                            Long.parseLong(properties.get(prop))));
                } else {
                    propsMap.put(prop, properties.get(prop));
                }
            }
        });

        if (RunMode.isSharedDataMode()) {
            String sv = GlobalStateMgr.getCurrentState().getStorageVolumeMgr().getStorageVolumeNameOfTable(this.getId());
            propsMap.put(PropertyAnalyzer.PROPERTIES_STORAGE_VOLUME, sv);
        }
        return propsMap;
    }

    public boolean containsBaseTable(TableName tableName) {
        for (BaseTableInfo baseTableInfo : baseTableInfos) {
            if (tableName.getDb() == null) {
                if (tableName.getTbl().equals(baseTableInfo.getTableName())) {
                    return true;
                }
            } else {
                if (tableName.getTbl().equals(baseTableInfo.getTableName()) &&
                        tableName.getDb().equals(baseTableInfo.getDbName())) {
                    return true;
                }
            }
        }
        return false;
    }

    public Optional<Expr> getRetentionConditionExpr() {
        return retentionConditionExprOpt;
    }

    public Optional<ScalarOperator> getRetentionConditionScalarOp() {
        return retentionConditionScalarOpOpt;
    }

    /**
     * NOTE: The ref-base-table partition expressions' order is guaranteed as the order of mv's defined partition columns' order.
     *
     * @return table to the partition expr map, multi values if mv contains multi ref base tables, empty if it's un-partitioned
     */
    public Map<Table, List<Expr>> getRefBaseTablePartitionExprs() {
        RefBaseTablePartitionInfo info = refBaseTablePartitionInfo;
        return refreshBaseTable(info.exprs(), info.tableToBaseTableInfo());
    }

    /**
     * Get table to the partition slot ref map of the materialized view.
     * </p>
     * NOTE: The ref-base-table slot refs' order is guaranteed as the order of mv's defined partition columns' order.
     * </p>
     *
     * @return table to the partition slot ref map, multi values if mv contains multi ref base tables, empty if it's
     * un-partitioned
     */
    public Map<Table, List<SlotRef>> getRefBaseTablePartitionSlots() {
        RefBaseTablePartitionInfo info = refBaseTablePartitionInfo;
        return refreshBaseTable(info.slots(), info.tableToBaseTableInfo());
    }

    /** The number of ref base tables, from the cached analysis: unlike the getters above, it resolves no table. */
    public int getRefBaseTableCount() {
        return refBaseTablePartitionInfo.columns().size();
    }

    /**
     * Get the related partition table and column of the materialized view since one mv can contain multi ref base tables.
     * NOTE: The ref-base-table columns' order is guaranteed as the order of mv's defined partition columns' order.
     */
    public Map<Table, List<Column>> getRefBaseTablePartitionColumns() {
        RefBaseTablePartitionInfo info = refBaseTablePartitionInfo;
        return refreshBaseTable(info.columns(), info.tableToBaseTableInfo());
    }

    private Map<Table, List<Column>> getBaseTablePartitionColumnMapImpl(Map<Table, List<SlotRef>> baseTablePartitionSlotMap) {
        Map<Table, List<Column>> result = Maps.newHashMap();
        if (partitionExprMaps == null || partitionExprMaps.isEmpty()) {
            return result;
        }

        // find the partition column for each base table
        List<BaseTableInfo> baseTableInfos = getBaseTableInfosWithoutView();
        for (BaseTableInfo baseTableInfo : baseTableInfos) {
            Table baseTable = MvUtils.getTableChecked(baseTableInfo);
            if (!baseTablePartitionSlotMap.containsKey(baseTable)) {
                continue;
            }
            // ref table's partition columns
            List<Column> basePartitionColumns = PartitionUtil.getPartitionColumns(baseTable);
            if (basePartitionColumns.isEmpty()) {
                continue;
            }
            // If the partition column is the same with the slot ref, put it into the result.
            // We can guarantee that output column orders are same with ref-base table's columns.
            List<SlotRef> baseSlotRefs = baseTablePartitionSlotMap.get(baseTable);
            List<Column> refPartitionColumns = Lists.newArrayList();
            for (SlotRef slotRef : baseSlotRefs) {
                Optional<Column> partitionColumnOpt = MvUtils.getColumnBySlotRef(basePartitionColumns, slotRef);
                if (partitionColumnOpt.isEmpty()) {
                    LOG.warn("Partition slot ref {} is not in the base table {}, baseTablePartitionSlotMap:{}", slotRef,
                            baseTable.getName(), baseTablePartitionSlotMap);
                    continue;
                }
                refPartitionColumns.add(partitionColumnOpt.get());
            }
            if (!refPartitionColumns.isEmpty()) {
                result.put(baseTable, refPartitionColumns);
            }
        }
        if (result.isEmpty()) {
            throw new RuntimeException(String.format("Can not find partition column map for mv:%s on base tables:%s", name,
                    MvUtils.formatBaseTableInfos(baseTableInfos)));
        }
        return result;
    }

    /**
     * Infer the distribution info based on tables and MV query.
     * Currently is max{bucket_num of base_table}
     * TODO: infer the bucket number according to MV pattern and cardinality
     */
    @Override
    public void inferDistribution(DistributionInfo info) throws DdlException {
        inferDistribution(info, getDefaultReplicationNum());
    }

    /**
     * Same specialization as {@link #inferDistribution(DistributionInfo)}, but sizes the empty-MV
     * backend fallback with the caller-supplied replication_num (e.g. partition RF on ADD PARTITION).
     * Must override the two-arg form: callers that pass RF would otherwise hit
     * {@link OlapTable#inferDistribution(DistributionInfo, short)} and skip base-table inference.
     */
    @Override
    public void inferDistribution(DistributionInfo info, short replicationNum) throws DdlException {
        if (info.getBucketNum() == 0) {
            // if mv has been already refreshed, deduce bucket num from existing tablets
            boolean hasRefreshed = getVisiblePartitions().stream().anyMatch(Partition::hasData);
            if (hasRefreshed) {
                int numBucket = CatalogUtils.calAvgBucketNumOfRecentPartitions(this,
                        FeConstants.DEFAULT_INFER_BUCKET_NUM_RECENT_PARTITION_NUM,
                        Config.enable_auto_tablet_distribution,
                        replicationNum);
                // use the numBucket only when it's greater than 1, otherwise skip
                if (numBucket > 1) {
                    info.setBucketNum(numBucket);
                    return;
                }
            }

            int inferredBucketNum = 0;
            for (BaseTableInfo base : getBaseTableInfos()) {
                // Only native base tables contribute a bucket number. Resolving an external one would be a
                // connector round trip, made under the lock the partition-adding caller holds, for nothing.
                if (!base.isInternalCatalog()) {
                    continue;
                }
                Optional<Table> optTable = MvUtils.getTable(base);
                if (optTable.isEmpty()) {
                    continue;
                }
                Table table = optTable.get();
                if (table.isNativeTableOrMaterializedView()) {
                    OlapTable olapTable = (OlapTable) table;
                    // deduce bucket num from base table rather than use its distribution info
                    int numBucket = CatalogUtils.calAvgBucketNumOfRecentPartitions(olapTable,
                            FeConstants.DEFAULT_INFER_BUCKET_NUM_RECENT_PARTITION_NUM,
                            Config.enable_auto_tablet_distribution);
                    inferredBucketNum = Math.max(inferredBucketNum, numBucket);
                }
            }
            if (inferredBucketNum == 0) {
                inferredBucketNum = CatalogUtils.calBucketNumAccordingToBackends(this, replicationNum);
            }
            info.setBucketNum(inferredBucketNum);
        }
    }

    /**
     * Return the query rewrite status enum name: VALID, INVALID, or UNKNOWN.
     */
    public String getQueryRewriteStatus() {
        return getMvPlanValidationResult().getStatus().name();
    }

    public String getQueryRewriteStatusReason() {
        return getMvPlanValidationResult().getReasonCode().name();
    }

    public MVPlanValidationResult getMvPlanValidationResult() {
        // since check mv valid to rewrite query is a heavy operation, we only check it when it's in the plan cache.
        ConnectContext context = ConnectContext.get() == null ? ConnectContext.build() : ConnectContext.get();
        return MvRewritePreprocessor.isMVValidToRewriteQuery(context,
                this, Sets.newHashSet(), false, true,
                context.getSessionVariable().getOptimizerExecuteTimeout());
    }

    @Override
    public Map<String, String> getProperties() {
        Map<String, String> properties = super.getProperties();
        return properties;
    }

    /**
     * Get session properties from materialized view's table property.
     *
     * @return session properties that are ensured to be not null
     */
    public Map<String, String> getSessionProperties() {
        Map<String, String> properties = Maps.newHashMap();
        // For materialized view, add into session variables into properties.
        if (super.getTableProperty() != null && super.getTableProperty().getProperties() != null) {
            for (Map.Entry<String, String> entry : super.getTableProperty().getProperties().entrySet()) {
                if (entry.getKey().startsWith(PropertyAnalyzer.PROPERTIES_MATERIALIZED_VIEW_SESSION_PREFIX)) {
                    String varKey = entry.getKey().substring(
                            PropertyAnalyzer.PROPERTIES_MATERIALIZED_VIEW_SESSION_PREFIX.length());
                    properties.put(varKey, entry.getValue());
                }
            }
        }
        return properties;
    }

    @Override
    public void gsonPreProcess() throws IOException {
        this.serializedPartitionRefTableExprs = new ArrayList<>();
        if (partitionRefTableExprs != null) {
            for (Expr partitionExpr : partitionRefTableExprs) {
                if (partitionExpr != null) {
                    serializedPartitionRefTableExprs.add(
                            new ExpressionSerializedObject(ExprToSql.toSql(partitionExpr)));
                }
            }
        }
        this.serializedPartitionExprMaps = Maps.newLinkedHashMap();
        if (partitionExprMaps != null) {
            for (Map.Entry<Expr, SlotRef> entry : partitionExprMaps.entrySet()) {
                if (entry.getKey() != null && entry.getValue() != null) {
                    serializedPartitionExprMaps.put(
                            new ExpressionSerializedObject(ExprToSql.toSql(entry.getKey())),
                            new ExpressionSerializedObject(ExprToSql.toSql(entry.getValue()))
                    );
                }
            }
        }
    }

    @Override
    public void gsonPostProcess() throws IOException {
        super.gsonPostProcess();
        restoreRewriteStalenessFromProperties();
        rebuildPartitionExprs();
    }

    private void restoreRewriteStalenessFromProperties() {
        // The property is authoritative: images checkpointed before ALTER replay applied it carry a stale field.
        if (tableProperty != null) {
            String staleness = tableProperty.getProperties().get(PropertyAnalyzer.PROPERTIES_MV_REWRITE_STALENESS_SECOND);
            if (staleness != null) {
                maxMVRewriteStaleness = Integer.parseInt(staleness);
            }
        }
    }

    /**
     * Analyze partition exprs in mv's structures.
     * NOTE: This method should be only called once in FE restart phase.
     */
    private void analyzePartitionExprs() {
        // Don't use try-catch here, so can inactive mv if analyze failed, see #onReload()
        final RefBaseTablePartitionInfo analyzedFrom = refBaseTablePartitionInfo;

        // initialize table to base table info cache
        List<BaseTableInfo> baseTableInfos = getBaseTableInfosWithoutView();
        Map<Table, BaseTableInfo> tableToBaseTableInfo = Maps.newHashMap();
        for (BaseTableInfo tableInfo : baseTableInfos) {
            tableToBaseTableInfo.put(MvUtils.getTableChecked(tableInfo), tableInfo);
        }
        // analyze partition exprs for ref base tables
        Map<Table, List<Expr>> exprs = analyzeRefBaseTablePartitionExprs(baseTableInfos);
        // analyze partition exprs
        Map<Table, List<Expr>> refBaseTablePartitionExprs = refreshBaseTable(exprs, tableToBaseTableInfo);
        ConnectContext connectContext = ConnectContext.buildInner();
        connectContext.setOnlyReadIcebergCache(true);
        for (BaseTableInfo baseTableInfo : baseTableInfos) {
            Optional<Table> refBaseTableOpt = MvUtils.getTable(baseTableInfo);
            if (refBaseTableOpt.isEmpty()) {
                continue;
            }
            Table refBaseTable = refBaseTableOpt.get();
            if (!refBaseTablePartitionExprs.containsKey(refBaseTable)) {
                continue;
            }
            List<Expr> partitionExprs = refBaseTablePartitionExprs.get(refBaseTable);
            TableName tableName = new TableName(baseTableInfo.getCatalogName(),
                    baseTableInfo.getDbName(), baseTableInfo.getTableName());
            for (Expr partitionExpr : partitionExprs) {
                analyzePartitionExpr(connectContext, refBaseTable, tableName, partitionExpr);
            }
        }
        // analyze partition slots for ref base tables
        Map<Table, List<SlotRef>> slots = analyzeRefBaseTablePartitionSlots(exprs, baseTableInfos);
        // analyze partition columns for ref base tables
        Map<Table, List<Column>> columns = getBaseTablePartitionColumnMapImpl(slots);

        // add a check for partition columns to ensure they are not empty if the table is partitioned.
        // throw exception is ok which will make mv inactive to avoid using it in query rewrite.
        boolean isPartitioned = partitionExprMaps != null && !partitionExprMaps.isEmpty();
        if (isPartitioned) {
            Preconditions.checkArgument(!columns.isEmpty(), String.format("Ref base table " +
                    "partition columns should not be empty:%s", columns));
            Preconditions.checkArgument(!exprs.isEmpty(), String.format("Ref base table " +
                    "partition exprs should not be empty:%s", exprs));
            Preconditions.checkArgument(!slots.isEmpty(), String.format("Ref base table " +
                    "partition column slots should not be empty:%s", slots));
        }

        // Publish only if nothing reset it since this analysis started: a reset means the mv's metadata changed
        // under it -- a replayed inactivation, say, while a replayed activation was being rebuilt -- so this
        // result may describe the old state, and whatever activates the mv next analyzes again.
        synchronized (this) {
            if (refBaseTablePartitionInfo != analyzedFrom) {
                LOG.info("The partition info of materialized view {} was reset while it was being analyzed, "
                        + "dropping the stale result", name);
                return;
            }
            refBaseTablePartitionInfo = new RefBaseTablePartitionInfo(exprs, slots, columns, tableToBaseTableInfo);
        }
        // analyze partition retention condition
        analyzeAndSetMVRetentionCondition(connectContext);

        if (isPartitioned) {
            LOG.info("Materialized view {} ref base table partition summary: columns={}, exprs={}, slots={}",
                    name, formatPartitionColumns(columns), formatPartitionExprs(exprs), formatPartitionSlots(slots));
        } else {
            LOG.info("Materialized view {} is un-partitioned", name);
        }
    }

    private static String formatPartitionColumns(Map<Table, List<Column>> columns) {
        return columns.entrySet().stream()
                .map(entry -> entry.getKey().getName() + "=[" +
                        entry.getValue().stream().map(Column::getName).collect(Collectors.joining(", ")) + "]")
                .collect(Collectors.joining("; "));
    }

    private static String formatPartitionExprs(Map<Table, List<Expr>> exprs) {
        return exprs.entrySet().stream()
                .map(entry -> entry.getKey().getName() + "(" + entry.getValue().size() + ")")
                .collect(Collectors.joining("; "));
    }

    private static String formatPartitionSlots(Map<Table, List<SlotRef>> slots) {
        return slots.entrySet().stream()
                .map(entry -> entry.getKey().getName() + "(" + entry.getValue().size() + ")")
                .collect(Collectors.joining("; "));
    }

    public synchronized Pair<Optional<Expr>, Optional<ScalarOperator>> analyzeMVRetentionCondition(
            ConnectContext connectContext, String retentionCondition) {
        PartitionInfo partitionInfo = getPartitionInfo();
        if (partitionInfo.isUnPartitioned()) {
            return null;
        }

        final Map<Table, List<Column>> refBaseTablePartitionColumns = getRefBaseTablePartitionColumns();
        if (refBaseTablePartitionColumns == null || refBaseTablePartitionColumns.size() != 1) {
            return null;
        }
        Table refBaseTable = refBaseTablePartitionColumns.keySet().iterator().next();
        Optional<Expr> retentionConditionExprOpt =
                MaterializedViewAnalyzer.analyzeMVRetentionCondition(connectContext, this, refBaseTable, retentionCondition);
        Optional<ScalarOperator> retentionConditionScalarOpOpt = MaterializedViewAnalyzer.analyzeMVRetentionConditionOperator(
                connectContext, this, refBaseTable, retentionConditionExprOpt);
        return Pair.create(retentionConditionExprOpt, retentionConditionScalarOpOpt);
    }

    public void setMVRetentionCondition(Optional<Expr> retentionConditionExprOpt,
                                        Optional<ScalarOperator> retentionConditionScalarOpOpt) {
        this.retentionConditionExprOpt = retentionConditionExprOpt;
        this.retentionConditionScalarOpOpt = retentionConditionScalarOpOpt;
    }

    public synchronized void analyzeAndSetMVRetentionCondition(ConnectContext connectContext) {
        PartitionInfo partitionInfo = getPartitionInfo();
        if (partitionInfo.isUnPartitioned()) {
            return;
        }
        String retentionCondition = getTableProperty().getPartitionRetentionCondition();
        if (Strings.isNullOrEmpty(retentionCondition)) {
            return;
        }

        final Map<Table, List<Column>> refBaseTablePartitionColumns = getRefBaseTablePartitionColumns();
        if (refBaseTablePartitionColumns == null || refBaseTablePartitionColumns.size() != 1) {
            return;
        }
        Table refBaseTable = refBaseTablePartitionColumns.keySet().iterator().next();
        this.retentionConditionExprOpt =
                MaterializedViewAnalyzer.analyzeMVRetentionCondition(connectContext, this, refBaseTable, retentionCondition);
        this.retentionConditionScalarOpOpt = MaterializedViewAnalyzer.analyzeMVRetentionConditionOperator(
                connectContext, this, refBaseTable, this.retentionConditionExprOpt);
    }

    /**
     * The outcome of re-getting one external ref base table ahead of time: the table (empty when it is not
     * found), or the failure the lookup threw.
     */
    private record RefreshedBaseTable(Optional<Table> table, RuntimeException failure) {
        Optional<Table> get() {
            if (failure != null) {
                throw failure;
            }
            return table;
        }
    }

    /**
     * External ref base tables re-got ahead of time, consulted by {@link #refreshBaseTable} on this thread only.
     * Set by {@link PreResolvedRefBaseTables#enter()}.
     */
    private static final ThreadLocal<Map<BaseTableInfo, RefreshedBaseTable>> PRE_RESOLVED_REF_BASE_TABLES =
            new ThreadLocal<>();

    /**
     * Re-gets every external ref base table that {@link #refreshBaseTable} would re-get, so a caller about
     * to take a metadata lock can make the connector round trips first and then run the analysis under the
     * lock inside {@link PreResolvedRefBaseTables#enter()}.
     *
     * <p>A failed lookup is kept, not thrown: refreshBaseTable rethrows it where the original lookup would
     * have thrown, so errors surface at the same point and in the same order as without pre-resolving.
     */
    public PreResolvedRefBaseTables preResolveRefBaseTables() {
        Map<BaseTableInfo, RefreshedBaseTable> resolved = Maps.newHashMap();
        RefBaseTablePartitionInfo info = refBaseTablePartitionInfo;
        for (Map<Table, ?> refMap : List.of(info.exprs(), info.slots(), info.columns())) {
            for (Table table : refMap.keySet()) {
                BaseTableInfo baseTableInfo = info.tableToBaseTableInfo().get(table);
                if (!isRefreshedPerQuery(table)
                        || baseTableInfo == null || resolved.containsKey(baseTableInfo)) {
                    continue;
                }
                try {
                    resolved.put(baseTableInfo, new RefreshedBaseTable(MvUtils.getTable(baseTableInfo), null));
                } catch (RuntimeException e) {
                    resolved.put(baseTableInfo, new RefreshedBaseTable(null, e));
                }
            }
        }
        return new PreResolvedRefBaseTables(resolved);
    }

    public static final class PreResolvedRefBaseTables {
        private final Map<BaseTableInfo, RefreshedBaseTable> tables;

        private PreResolvedRefBaseTables(Map<BaseTableInfo, RefreshedBaseTable> tables) {
            this.tables = tables;
        }

        /**
         * Makes refreshBaseTable on the current thread use these tables until the returned scope is closed.
         */
        public Scope enter() {
            Map<BaseTableInfo, RefreshedBaseTable> previous = PRE_RESOLVED_REF_BASE_TABLES.get();
            PRE_RESOLVED_REF_BASE_TABLES.set(tables);
            return () -> {
                if (previous == null) {
                    PRE_RESOLVED_REF_BASE_TABLES.remove();
                } else {
                    PRE_RESOLVED_REF_BASE_TABLES.set(previous);
                }
            };
        }

        public interface Scope extends AutoCloseable {
            @Override
            void close();
        }
    }

    /**
     * Whether a cached ref base table is re-got from its catalog for each query ({@link #refreshBaseTable}); the
     * pre-resolve ({@link #preResolveRefBaseTables}) must cover exactly these.
     */
    private static boolean isRefreshedPerQuery(Table table) {
        return table instanceof IcebergTable || table instanceof DeltaLakeTable;
    }

    /**
     * Since the table is cached in the Optional, needs to refresh it again for each query.
     */
    private static <K> Map<Table, K> refreshBaseTable(Map<Table, K> cached,
                                                      Map<Table, BaseTableInfo> tableToBaseTableInfo) {
        Map<Table, K> result = Maps.newHashMap();
        Map<BaseTableInfo, RefreshedBaseTable> preResolved = PRE_RESOLVED_REF_BASE_TABLES.get();
        for (Map.Entry<Table, K> e : cached.entrySet()) {
            Table table = e.getKey();
            if (isRefreshedPerQuery(table)) {
                Preconditions.checkState(tableToBaseTableInfo.containsKey(table));
                // TODO: get table from current context rather than metadata catalog
                // it's fine to re-get table from metadata catalog again since metadata catalog should cache
                // the newest table info.
                // NOTE: use getTable rather getTableChecked to avoid throwing exception when table has changed/recreated.
                // If the table has changed, MVPCTMetaRepairer will handle it rather than throwing exception here.
                BaseTableInfo baseTableInfo = tableToBaseTableInfo.get(table);
                RefreshedBaseTable refreshed = preResolved == null ? null : preResolved.get(baseTableInfo);
                Optional<Table> refreshedTableOpt = refreshed != null ? refreshed.get() : MvUtils.getTable(baseTableInfo);
                // when meets a table that has been dropped, no throw exception here so that
                if (refreshedTableOpt.isEmpty()) {
                    LOG.warn("The table {} is not found in metadata catalog", table.getName());
                    result.put(table, e.getValue());
                } else {
                    result.put(refreshedTableOpt.get(), e.getValue());
                }
            } else {
                result.put(table, e.getValue());
            }
        }
        return result;
    }

    private Map<Table, List<Expr>> analyzeRefBaseTablePartitionExprs(List<BaseTableInfo> baseTableInfos) {
        Map<Table, List<Expr>> refBaseTablePartitionExprMap = Maps.newHashMap();
        for (BaseTableInfo tableInfo : baseTableInfos) {
            Table table = MvUtils.getTableChecked(tableInfo);
            List<MVPartitionExpr> mvPartitionExprs = MvUtils.getMvPartitionExpr(partitionExprMaps, table);
            if (CollectionUtils.isEmpty(mvPartitionExprs)) {
                LOG.debug("Base table {} contains no partition expr, skip", table.getName());
                continue;
            }

            List<Expr> exprs = mvPartitionExprs.stream().map(MVPartitionExpr::getExpr).collect(Collectors.toList());
            refBaseTablePartitionExprMap.put(table, exprs);
        }
        LOG.debug("The refBaseTablePartitionExprMap of mv {} is {}", getName(), refBaseTablePartitionExprMap);
        return refBaseTablePartitionExprMap;
    }

    private Map<Table, List<SlotRef>> analyzeRefBaseTablePartitionSlots(
            Map<Table, List<Expr>> refBaseTablePartitionExprMap, List<BaseTableInfo> baseTableInfos) {
        Map<Table, List<SlotRef>> refBaseTablePartitionSlotMap = Maps.newHashMap();
        for (BaseTableInfo tableInfo : baseTableInfos) {
            Table table = MvUtils.getTableChecked(tableInfo);
            List<Expr> mvPartitionExprs = refBaseTablePartitionExprMap.get(table);
            if (CollectionUtils.isEmpty(mvPartitionExprs)) {
                LOG.debug("Base table {} contains no partition expr, skip", table.getName());
                continue;
            }
            List<SlotRef> slotRefs = Lists.newArrayList();
            for (Expr expr : mvPartitionExprs) {
                List<SlotRef> exprSlotRefs = ExprUtils.collectAllSlotRefs(expr);
                if (exprSlotRefs.size() != 1) {
                    LOG.warn("The partition expr {} of table {} contains more than one slot ref, skip", expr, table.getName());
                    continue;
                }
                slotRefs.add(exprSlotRefs.get(0));
            }
            refBaseTablePartitionSlotMap.put(table, slotRefs);
        }
        LOG.debug("The refBaseTablePartitionSlotMap of mv {} is {}", getName(), refBaseTablePartitionSlotMap);
        return refBaseTablePartitionSlotMap;
    }

    /**
     * Analyze partition expr for ref base table based on mv's partition expr.
     */
    public static void analyzePartitionExpr(ConnectContext connectContext,
                                            Table refBaseTable,
                                            TableName tableName,
                                            Expr partitionExpr) {
        if (partitionExpr == null) {
            return;
        }
        if (tableName == null) {
            return;
        }
        SelectAnalyzer.SlotRefTableNameCleaner visitor = MVUtils.buildSlotRefTableNameCleaner(
                connectContext, refBaseTable, tableName);
        partitionExpr.accept(visitor, null);
        ExpressionAnalyzer.analyzeExpression(partitionExpr, new AnalyzeState(),
                new Scope(RelationId.anonymous(),
                        new RelationFields(refBaseTable.getBaseSchema().stream()
                                .map(col -> new Field(col.getName(), col.getType(),
                                        tableName, null))
                                .collect(Collectors.toList()))), connectContext);

    }

    /**
     * Parse partition expr from sql
     *
     * @param sql serialized partition expr sql
     * @return parsed and unanalyzed partition expr
     */
    private Expr parsePartitionExpr(String sql) {
        if (Strings.isNullOrEmpty(sql)) {
            return null;
        }
        return SqlParser.parseSqlToExpr(sql, SqlModeHelper.MODE_DEFAULT);
    }

    public String inspectMeta() {
        return GsonUtils.GSON.toJson(this);
    }

    /**
     * Post actions after restore. Rebuild the materialized view by using table name instead of table ids
     * because the table ids have changed since the restore.
     *
     * @return : rebuild status, ok if success other error status.
     */
    @Override
    public Status doAfterRestore(MvRestoreContext mvRestoreContext, Set<MvId> rebuiltMvs) throws DdlException {
        // The rebuild rewrites the base table infos and version map in place, so it must run once per restore.
        // Record the mv only when the rebuild does not throw, so a failed rebuild is retried (and the restore job
        // sets the mv inactive) when the job walks the mv itself.
        MvId mvId = new MvId(dbId, id);
        if (rebuiltMvs.contains(mvId)) {
            return Status.OK;
        }
        Status status = rebuildAfterRestore(mvRestoreContext, rebuiltMvs);
        rebuiltMvs.add(mvId);
        return status;
    }

    private Status rebuildAfterRestore(MvRestoreContext mvRestoreContext, Set<MvId> rebuiltMvs) throws DdlException {
        // Rebuild this mv before the mvs built on it: activating an mv reloads it, which sets it inactive again
        // when its base mv is still inactive.
        Status status = rebuildSelfAfterRestore(mvRestoreContext);
        super.doAfterRestore(mvRestoreContext, rebuiltMvs);
        return status;
    }

    private Status rebuildSelfAfterRestore(MvRestoreContext mvRestoreContext) throws DdlException {
        if (baseTableInfos == null) {
            setInactiveAndReason(MaterializedViewExceptions.inactiveReasonForBaseInfoMissed());
            return new Status(Status.ErrCode.NOT_FOUND,
                    String.format("Materialized view %s's base info is not found", this.name));
        }

        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbId);
        if (db == null) {
            return new Status(Status.ErrCode.NOT_FOUND,
                    String.format("Materialized view %s's db %s is not found", this.name, this.dbId));
        }
        List<BaseTableInfo> newBaseTableInfos = Lists.newArrayList();

        boolean isSetInactive = false;
        Map<TableName, MvBaseTableBackupInfo> mvBaseTableToBackupTableInfo = mvRestoreContext.getMvBaseTableToBackupTableInfo();
        Map<TableName, TableName> remoteToLocalTableName = Maps.newHashMap();
        MvId oldMvId = null;
        boolean isWriteBaseTableInfoChangeEditLog = false;
        for (BaseTableInfo baseTableInfo : baseTableInfos) {
            String remoteDbName = baseTableInfo.getDbName();
            String remoteTableName = baseTableInfo.getTableName();
            TableName remoteDbTblName = new TableName(remoteDbName, remoteTableName);
            if (!mvBaseTableToBackupTableInfo.containsKey(remoteDbTblName)) {
                // baseTableInfo's db/table is not found in the `mvBaseTableToBackupTableInfo`: the base table may not
                // be backed up and restored before.
                LOG.info(String.format("Materialized view %s can not find the base table from mvBaseTableToBackupTableInfo, " +
                        "old base table name:%s, try to find in current env", this.name, remoteDbTblName));
                if (!restoreBaseTableInfoIfNoRestored(this, baseTableInfo, newBaseTableInfos)) {
                    isSetInactive = true;
                }
            } else {
                LOG.info(String.format("Materialized view %s can find the base table from mvBaseTableToBackupTableInfo, " +
                        "old base table name:%s", this.name, remoteDbTblName));
                MvBaseTableBackupInfo mvBaseTableBackupInfo = mvBaseTableToBackupTableInfo.get(remoteDbTblName);

                Pair<Boolean, Optional<MvId>> resetResult = restoreBaseTableInfoIfRestored(mvRestoreContext, this,
                        mvBaseTableBackupInfo, baseTableInfo, remoteToLocalTableName, newBaseTableInfos);
                if (!resetResult.first) {
                    isSetInactive = true;
                    continue;
                }
                if (resetResult.second.isPresent() && oldMvId == null) {
                    oldMvId = resetResult.second.get();
                }
                // Only write edit log when base table also backed up and restored.
                isWriteBaseTableInfoChangeEditLog = true;
            }
        }

        // set it inactive if its base table infos are not complete.
        if (isSetInactive) {
            String errorMsg = String.format("Cannot active the materialized view %s after restore, please check whether " +
                            "its base table has already been backup or restore:%s", name,
                    baseTableInfos.stream().map(x -> x.toString()).collect(Collectors.joining(",")));
            LOG.warn(errorMsg);
            setInactiveAndReason(errorMsg);
            return new Status(Status.ErrCode.NOT_FOUND, errorMsg);
        }

        // Check whether the materialized view's defined sql can be analyzed and built task again.
        Pair<String, String> newDefinedQueries = Pair.create("", "");
        Pair<Status, Boolean> result = checkMvDefinedQuery(this, remoteToLocalTableName, newDefinedQueries);
        if (!result.first.ok()) {
            String createMvSql = getMaterializedViewDdlStmt(false);
            String errorMsg = String.format("Can not active materialized view [%s]" +
                    " because analyze materialized view define sql: \n\n%s", name, createMvSql);
            setInactiveAndReason(errorMsg);
            return result.first;
        }
        if (result.second) {
            if (!Strings.isNullOrEmpty(newDefinedQueries.first)) {
                this.viewDefineSql = newDefinedQueries.first;
            }
            if (!Strings.isNullOrEmpty(newDefinedQueries.second)) {
                this.simpleDefineSql = newDefinedQueries.second;
            }
        }

        String oldBaseTableInfosStr = baseTableInfos.stream().map(x -> x.toString()).collect(Collectors.joining(","));
        String newBaseTableInfosStr = newBaseTableInfos.stream().map(x -> x.toString()).collect(Collectors.joining(","));
        LOG.info("restore materialized view {} succeed, old baseTableInfo {} to new baseTableInfo {}",
                getName(), oldBaseTableInfosStr, newBaseTableInfosStr);
        Preconditions.checkArgument(this.baseTableInfos.size() == newBaseTableInfos.size(),
                String.format("New baseTableInfos' size should be qual to old baseTableInfos, baseTableInfos:%s," +
                        "newBaseTableInfos:%s", oldBaseTableInfosStr, newBaseTableInfosStr));
        this.baseTableInfos = newBaseTableInfos;

        // change ExpressionRangePartitionInfo because mv's db may be changed.
        if (partitionInfo.isExprRangePartitioned()) {
            ExpressionRangePartitionInfo expressionRangePartitionInfo = (ExpressionRangePartitionInfo) partitionInfo;
            Preconditions.checkState(expressionRangePartitionInfo.getPartitionExprsSize() == 1);
            expressionRangePartitionInfo.renameTableName(db.getFullName(), this.name);
        }

        setActive();

        fixRelationship();

        // write edit log
        if (isWriteBaseTableInfoChangeEditLog) {
            AlterMaterializedViewBaseTableInfosLog alterMaterializedViewBaseTableInfos =
                    new AlterMaterializedViewBaseTableInfosLog(oldMvId, this);
            GlobalStateMgr.getCurrentState().getEditLog().logAlterMvBaseTableInfos(alterMaterializedViewBaseTableInfos);
        }

        // rebuild mv tasks to be scheduled in TaskManager.
        TaskBuilder.rebuildMVTask(db.getFullName(), this);

        // clear baseTable ids if it exists
        if (this.baseTableIds != null) {
            this.baseTableIds.clear();
        }

        return Status.OK;
    }

    /**
     * Replace the base tables once the defined query resolves to different ones, e.g. because an external view was
     * redefined in its catalog. Base tables no longer read lose their relation to this mv. All base tables lose their
     * refreshed versions, since the mv's data still reflects the old definition, e.g. still holds the rows of a
     * dropped UNION ALL branch. So the next refresh rebuilds the mv even if the tables still read are unchanged, and
     * rewrite does not consider the mv fresh until then: clearing the versions also clears the confirmed freshness,
     * which keeps the staleness shortcut of rewrite, see #isStalenessSatisfied, from serving the old data, also
     * while the rebuild runs or after it failed. The last refresh time is reset as well, the mv was never refreshed
     * from its current base tables.
     * <p>
     * NOTE: caller need to hold the mv's write lock
     */
    public void replaceBaseTableInfos(List<BaseTableInfo> newBaseTableInfos) {
        adoptRedefinedBaseTableInfos(newBaseTableInfos);
        fixRelationship();
    }

    /**
     * {@link #replaceBaseTableInfos} without relinking the new base tables, which resolves them through their
     * connectors. For a caller that relinks them itself, see #activateOnReplay and #replaceBaseTableInfosOnReplay.
     */
    private void adoptRedefinedBaseTableInfos(List<BaseTableInfo> newBaseTableInfos) {
        // by name: an activation resolves the base tables again, and a connector hands out new ids for the same ones
        Set<String> kept = newBaseTableInfos.stream()
                .map(MvUtils::getBaseTableQualifiedName).collect(Collectors.toSet());
        MvId mvId = getMvId();
        for (BaseTableInfo oldBaseTableInfo : ListUtils.emptyIfNull(baseTableInfos)) {
            if (!kept.contains(MvUtils.getBaseTableQualifiedName(oldBaseTableInfo))) {
                unlinkFromBaseTable(oldBaseTableInfo, mvId);
            }
        }
        // a refresh run racing this one finds the epoch moved and publishes no versions, see MVVersionManager
        resetVisibleVersionMap();
        refreshScheme.setLastRefreshTime(0);
        LOG.info("replace base table infos of materialized view {} from {} to {}", name,
                MvUtils.formatBaseTableInfos(baseTableInfos), MvUtils.formatBaseTableInfos(newBaseTableInfos));
        setBaseTableInfos(Lists.newArrayList(newBaseTableInfos));
        resetMetadataCache();
        CachingMvPlanContextBuilder.getInstance().evictMaterializedViewCache(this);
    }

    /**
     * Replay AlterMaterializedViewBaseTableInfosLog and update associated variables.
     */
    public void replayAlterMaterializedViewBaseTableInfos(AlterMaterializedViewBaseTableInfosLog log) {
        if (log.isBaseTablesRedefined()) {
            LOG.info("Replay redefined base table infos log for mv {}", this.getName());
            replaceBaseTableInfosOnReplay(log.getBaseTableInfos());
            return;
        }
        int mvAlterType = log.getAlterType();
        LOG.info("Replay alter materialized view base table infos log for mv {}, alter type is {}",
                this.getName(), mvAlterType);
        AlterMaterializedViewBaseTableInfosLog.AlterType alterType =
                AlterMaterializedViewBaseTableInfosLog.AlterType.valueOf(mvAlterType);
        switch (alterType) {
            case ADD_COLUMN: {
                // add column
                this.viewDefineSql = log.getViewDefineSql();
                this.simpleDefineSql = log.getSimpleDefineSql();
                this.originalViewDefineSql = log.getOriginalViewDefineSql();
                if (log.getQueryOutputIndices() != null) {
                    this.queryOutputIndices = log.getQueryOutputIndices();
                }
                // reset cached query parse node
                resetDefinedQueryParseNode();
                // init unique id
                initUniqueId();

                // update version map if needed
                Map<Long, Map<String, MaterializedView.BasePartitionInfo>> baseTableVisibleVersionMap =
                        this.refreshScheme.asyncRefreshContext.baseTableVisibleVersionMap;
                // overwrite existing version info
                for (Map.Entry<Long, Map<String, MaterializedView.BasePartitionInfo>> e :
                        log.getBaseTableVisibleVersionMap().entrySet()) {
                    baseTableVisibleVersionMap.computeIfAbsent(e.getKey(), k -> new HashMap<>())
                            .putAll(e.getValue());
                }
                Map<BaseTableInfo, Map<String, MaterializedView.BasePartitionInfo>> baseTableInfoVisibleVersionMap =
                        this.refreshScheme.asyncRefreshContext.baseTableInfoVisibleVersionMap;
                for (Map.Entry<BaseTableInfo, Map<String, MaterializedView.BasePartitionInfo>> e :
                        log.getBaseTableInfoVisibleVersionMap().entrySet()) {
                    baseTableInfoVisibleVersionMap.computeIfAbsent(e.getKey(), k -> new HashMap<>())
                            .putAll(e.getValue());
                }
                break;
            }
            case DROP_COLUMN:
                // drop column
                this.viewDefineSql = log.getViewDefineSql();
                this.simpleDefineSql = log.getSimpleDefineSql();
                this.originalViewDefineSql = log.getOriginalViewDefineSql();
                if (log.getQueryOutputIndices() != null) {
                    this.queryOutputIndices = log.getQueryOutputIndices();
                }
                // reset cached query parse node
                resetDefinedQueryParseNode();
                // init unique id
                initUniqueId();
                break;
            default: {
                this.setBaseTableInfos(log.getBaseTableInfos());
                Map<Long, Map<String, MaterializedView.BasePartitionInfo>> baseTableVisibleVersionMap =
                        this.refreshScheme.asyncRefreshContext.baseTableVisibleVersionMap;
                for (Map.Entry<Long, Map<String, MaterializedView.BasePartitionInfo>> e :
                        log.getBaseTableVisibleVersionMap().entrySet()) {
                    baseTableVisibleVersionMap.computeIfAbsent(e.getKey(), k -> new HashMap<>())
                            .putAll(e.getValue());
                }
                for (BaseTableInfo baseTableInfo : baseTableInfos) {
                    Optional<Table> baseTableOpt = MvUtils.getTableWithIdentifier(baseTableInfo);
                    if (baseTableOpt.isEmpty()) {
                        continue;
                    }
                    Table baseTable = baseTableOpt.get();
                    baseTable.getRelatedMaterializedViews().remove(log.getMvId());
                    baseTable.getRelatedMaterializedViews().add(getMvId());
                }
                setActive();

                // recheck again
                fixRelationship();
            }
        }
    }

    public synchronized void resetDefinedQueryParseNode() {
        this.defineQueryParseNode = null;
    }

    // CREATE rejects the TABLET and REPLICA clauses now. A materialized view created before that reads the whole table:
    // only its original definition has the clause, the rendered one (viewDefineSql) does not and is used instead.
    private boolean originalDefinitionHasTabletClause() {
        if (originalViewDefineSql == null) {
            return false;
        }
        StarRocksLexer lexer = new StarRocksLexer(new CaseInsensitiveStream(CharStreams.fromString(originalViewDefineSql)));
        lexer.removeErrorListeners();
        int previous = Token.EOF;
        for (Token token : lexer.getAllTokens()) {
            if (token.getChannel() != Token.DEFAULT_CHANNEL) {
                continue;
            }
            // tabletList and replicaList in the grammar: the keyword, then the ids with or without parentheses.
            boolean isKeyword = previous == StarRocksLexer.TABLET || previous == StarRocksLexer.TABLETS ||
                    previous == StarRocksLexer.REPLICA;
            if (isKeyword && (token.getType() == StarRocksLexer.INTEGER_VALUE || "(".equals(token.getText()))) {
                return true;
            }
            previous = token.getType();
        }
        return false;
    }

    public synchronized ParseNode initDefineQueryParseNode() {
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbId);
        if (db == null) {
            return null;
        }
        ParseNode defineQueryParseNode = null;
        ConnectContext connectContext = ConnectContext.buildInner();
        connectContext.setOnlyReadIcebergCache(true);
        if (!Strings.isNullOrEmpty(originalViewDefineSql) && !originalDefinitionHasTabletClause()) {
            try {
                String currentDBName = Strings.isNullOrEmpty(originalDBName) ? db.getOriginName() : originalDBName;
                connectContext.setDatabase(currentDBName);
                defineQueryParseNode = MvUtils.getQueryAst(originalViewDefineSql, connectContext);
                clearHeavyObjectFromParseNode(defineQueryParseNode);
            } catch (Exception e) {
                // ignore
                LOG.warn("parse original view define sql failed:", e);
            }
        }
        if (defineQueryParseNode == null) {
            if (!Strings.isNullOrEmpty(viewDefineSql)) {
                try {
                    connectContext.setDatabase(db.getOriginName());
                    defineQueryParseNode = MvUtils.getQueryAst(viewDefineSql, connectContext);
                    clearHeavyObjectFromParseNode(defineQueryParseNode);
                } catch (Exception e) {
                    // ignore
                    LOG.warn("parse view define sql failed:", e);
                }
            }
        }
        return defineQueryParseNode;
    }

    /**
     * `defineQueryParseNode` is safe for multi threads since it is only initialized when mv becomes to active.
     */
    public synchronized ParseNode getDefineQueryParseNode() {
        if (this.defineQueryParseNode == null) {
            this.defineQueryParseNode = initDefineQueryParseNode();
        }
        return this.defineQueryParseNode;
    }

    //To avoid mv hold the heavy object.
    private void clearHeavyObjectFromParseNode(ParseNode parseNode) {
        if (parseNode == null) {
            return;
        }
        new AstTraverser<Void, Void>() {
            @Override
            public Void visitTable(TableRelation node, Void context) {
                Table table = node.getTable();
                if (table instanceof IcebergTable) {
                    Table light = new LightWeightIcebergTable((IcebergTable) table);
                    node.setTable(light);
                } else if (table instanceof DeltaLakeTable) {
                    Table light = new LightWeightDeltaLakeTable((DeltaLakeTable) table);
                    node.setTable(light);
                }
                return super.visitTable(node, context);
            }
        }.visit(parseNode, null);
    }

    /**
     * Get mv's ordered columns if the mv has defined its output columns order.
     *
     * @return: mv's defined output columns in the defined order
     */
    public List<Column> getOrderedOutputColumns() {
        return getOrderedOutputColumns(false);
    }

    /**
     * Get mv's ordered columns if the mv has defined its output columns order.
     * @param isWithInvisible whether include invisible columns
     */
    public List<Column> getOrderedOutputColumns(boolean isWithInvisible) {
        final List<Column> baseSchema = getBaseSchemaWithoutGeneratedColumn();
        if (CollectionUtils.isEmpty(this.queryOutputIndices)) {
            return baseSchema.stream()
                    .filter(col -> isWithInvisible || !col.isHidden())
                    .collect(Collectors.toList());
        } else {
            return queryOutputIndices.stream()
                    .map(baseSchema::get)
                    .filter(col -> isWithInvisible || !col.isHidden())
                    .collect(Collectors.toList());
        }
    }

    /**
     * To support fast schema evolution, we need to init unique id for each column in base schema.
     */
    public void initUniqueId() {
        List<Column> baseSchema = getBaseSchema();
        if (baseSchema != null && !baseSchema.isEmpty()
                && baseSchema.get(0).getUniqueId() == Column.COLUMN_UNIQUE_ID_INIT_VALUE) {
            for (Column column : baseSchema) {
                column.setUniqueId(incAndGetMaxColUniqueId());
            }
        }
    }

    /**
     * TODO(fixme): Since MV FSE will not trigger to refresh MV, so it may cause data
     * inconsistent with mv's defined query. Only support MV FSE when:
     * - `query_rewrite_consistency` is set to `force_mv` which can accept some data inconsistent.
     * - disabled for refresh which is not used for mv rewrite.
     */
    public boolean isSupportFastSchemaEvolutionInDanger() {
        if (tableProperty == null || !isActive()) {
            return false;
        }
        TableProperty.QueryRewriteConsistencyMode queryRewriteConsistencyMode =
                tableProperty.getQueryRewriteConsistencyMode();
        if (queryRewriteConsistencyMode == TableProperty.QueryRewriteConsistencyMode.FORCE_MV ||
                queryRewriteConsistencyMode == TableProperty.QueryRewriteConsistencyMode.DISABLE) {
            return true;
        }
        return !tableProperty.getMvQueryRewriteSwitch().isEnable();
    }

    protected void fillFromMaterializedViewCoreProto(MaterializedViewCorePB pb) {
        dbId = pb.getDbId();
        if (pb.hasRefreshScheme()) {
            refreshScheme = MvRefreshScheme.fromProto(pb.getRefreshScheme());
        }
        if (pb.hasBaseTableIds()) {
            baseTableIds = Sets.newLinkedHashSet(pb.getBaseTableIds().getValuesList());
        }
        if (pb.hasBaseTableInfos()) {
            baseTableInfos = Lists.newArrayList();
            for (BaseTableInfoPB baseTableInfo : pb.getBaseTableInfos().getValuesList()) {
                baseTableInfos.add(BaseTableInfo.fromProto(baseTableInfo));
            }
        }
        if (pb.hasActive()) {
            active = pb.getActive();
        }
        if (pb.hasInactiveReason()) {
            inactiveReason = pb.getInactiveReason();
        }
        if (pb.hasViewDefineSql()) {
            viewDefineSql = pb.getViewDefineSql();
        }
        if (pb.hasSimpleDefineSql()) {
            simpleDefineSql = pb.getSimpleDefineSql();
        }
        if (pb.hasOriginalViewDefineSql()) {
            originalViewDefineSql = pb.getOriginalViewDefineSql();
        }
        if (pb.hasIvmDefineSql()) {
            ivmDefineSql = pb.getIvmDefineSql();
        }
        // The serialized forms are kept as GSON keeps them; rebuildTransientState re-parses them.
        serializedPartitionRefTableExprs = new ArrayList<>();
        for (String expressionSql : pb.getPartitionRefTableExprsList()) {
            serializedPartitionRefTableExprs.add(new ExpressionSerializedObject(expressionSql));
        }
        if (pb.hasMaxMvRewriteStaleness()) {
            maxMVRewriteStaleness = pb.getMaxMvRewriteStaleness();
        }
        serializedPartitionExprMaps = Maps.newLinkedHashMap();
        for (PartitionExprMappingPB mapping : pb.getPartitionExprMapsList()) {
            if (mapping.getExprSql().isEmpty() || mapping.getSlotSql().isEmpty()) {
                LOG.warn("Skipping incomplete partition expression mapping for materialized view {}", getId());
                continue;
            }
            serializedPartitionExprMaps.put(new ExpressionSerializedObject(mapping.getExprSql()),
                    new ExpressionSerializedObject(mapping.getSlotSql()));
        }
        queryOutputIndices = Lists.newArrayList(pb.getQueryOutputIndicesList());
        if (pb.hasWarehouseId()) {
            warehouseId = pb.getWarehouseId();
        }
        if (pb.hasCurrentRefreshMode()) {
            currentRefreshMode = ProtoEnums.fromProto(pb.getCurrentRefreshMode(), pb.getCurrentRefreshModeValue(),
                    RefreshMode.class, currentRefreshMode);
        }
        if (pb.hasEncodeRowIdVersion()) {
            encodeRowIdVersion = pb.getEncodeRowIdVersion();
        }
    }

    /** The fields declared by this class, shared with LakeMaterializedView. */
    protected MaterializedViewCorePB toMaterializedViewCoreProto() {
        MaterializedViewCorePB.Builder builder = MaterializedViewCorePB.newBuilder()
                .setDbId(dbId)
                .setActive(active)
                .setMaxMvRewriteStaleness(maxMVRewriteStaleness)
                .setWarehouseId(warehouseId)
                .setEncodeRowIdVersion(encodeRowIdVersion);
        if (refreshScheme != null) {
            builder.setRefreshScheme(refreshScheme.toProto());
        }
        if (baseTableIds != null) {
            builder.setBaseTableIds(ProtoLists.int64List(baseTableIds));
        }
        if (baseTableInfos != null) {
            BaseTableInfoListPB.Builder infos = BaseTableInfoListPB.newBuilder();
            for (BaseTableInfo baseTableInfo : baseTableInfos) {
                if (baseTableInfo != null) {
                    infos.addValues(baseTableInfo.toProto());
                }
            }
            builder.setBaseTableInfos(infos);
        }
        if (inactiveReason != null) {
            builder.setInactiveReason(inactiveReason);
        }
        if (viewDefineSql != null) {
            builder.setViewDefineSql(viewDefineSql);
        }
        if (simpleDefineSql != null) {
            builder.setSimpleDefineSql(simpleDefineSql);
        }
        if (originalViewDefineSql != null) {
            builder.setOriginalViewDefineSql(originalViewDefineSql);
        }
        if (ivmDefineSql != null) {
            builder.setIvmDefineSql(ivmDefineSql);
        }
        // Same conversion as gsonPreProcess.
        if (partitionRefTableExprs != null) {
            for (Expr partitionExpr : partitionRefTableExprs) {
                if (partitionExpr != null) {
                    builder.addPartitionRefTableExprs(ExprToSql.toSql(partitionExpr));
                }
            }
        }
        if (partitionExprMaps != null) {
            for (Map.Entry<Expr, SlotRef> entry : partitionExprMaps.entrySet()) {
                if (entry.getKey() != null && entry.getValue() != null) {
                    builder.addPartitionExprMaps(PartitionExprMappingPB.newBuilder()
                            .setExprSql(ExprToSql.toSql(entry.getKey()))
                            .setSlotSql(ExprToSql.toSql(entry.getValue())));
                }
            }
        }
        if (queryOutputIndices != null) {
            builder.addAllQueryOutputIndices(ProtoLists.nonNullValues(queryOutputIndices));
        }
        if (currentRefreshMode != null) {
            builder.setCurrentRefreshMode(ProtoEnums.toProto(currentRefreshMode, MaterializedViewCorePB.RefreshMode.class));
        }
        return builder.build();
    }

    void fillFromVariantProto(MaterializedViewPB pb) throws IOException {
        fillFromOlapCoreProto(pb.getOlap());
        fillFromMaterializedViewCoreProto(pb.getMaterializedView());
    }

    @Override
    protected void fillProtoVariant(TablePB.Builder builder) throws IOException {
        builder.setMaterializedView(MaterializedViewPB.newBuilder()
                .setOlap(toOlapCoreProto())
                .setMaterializedView(toMaterializedViewCoreProto()));
    }

    @Override
    protected void rebuildTransientState() {
        super.rebuildTransientState();
        try {
            restoreRewriteStalenessFromProperties();
        } catch (NumberFormatException e) {
            LOG.warn("Invalid rewrite staleness in image properties of materialized view {}, keeping {}",
                    id, maxMVRewriteStaleness);
        }
        rebuildPartitionExprs();
    }

    /**
     * Re-parses the partition expressions from their persisted SQL form. Shared by the GSON hook and the image v3
     * load.
     */
    private void rebuildPartitionExprs() {
        List<Column> partitionCols = getPartitionColumns();
        if (CollectionUtils.isEmpty(partitionCols)) {
            return;
        }

        // for single ref base table, recover from serializedPartitionRefTableExprs
        partitionExprMaps = Maps.newLinkedHashMap();
        // for multi ref base tables, recover from serializedPartitionExprMaps
        if (serializedPartitionExprMaps != null) {
            for (Map.Entry<ExpressionSerializedObject, ExpressionSerializedObject> entry :
                    serializedPartitionExprMaps.entrySet()) {
                if (entry.getKey() != null && entry.getValue() != null) {
                    Expr partitionExpr = parsePartitionExpr(entry.getKey().getExpressionSql());
                    if (partitionExpr == null) {
                        LOG.warn("parse partition expr failed, sql: {}", entry.getKey().getExpressionSql());
                        continue;
                    }
                    SlotRef partitionSlotRef = getMvPartitionSlotRef(partitionExpr);
                    partitionExprMaps.put(partitionExpr, partitionSlotRef);
                }
            }
        }

        if (serializedPartitionRefTableExprs != null) {
            partitionRefTableExprs = new ArrayList<>();
            for (ExpressionSerializedObject expressionSql : serializedPartitionRefTableExprs) {
                Expr partitionExpr = parsePartitionExpr(expressionSql.getExpressionSql());
                if (partitionExpr == null) {
                    LOG.warn("parse partition expr failed, sql: {}", expressionSql.getExpressionSql());
                    continue;
                }
                partitionRefTableExprs.add(partitionExpr);
                // Older payloads can carry only the reference expressions, as in the V2 compatibility path.
                if (partitionExprMaps.isEmpty()) {
                    partitionExprMaps.put(partitionExpr, getMvPartitionSlotRef(partitionExpr));
                }
            }
        }
    }


}
