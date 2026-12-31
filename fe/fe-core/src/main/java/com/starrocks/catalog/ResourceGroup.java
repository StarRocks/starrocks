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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.gson.annotations.SerializedName;
import com.starrocks.persist.image.ProtoEnums;
import com.starrocks.persist.image.ProtoLists;
import com.starrocks.persist.proto.ResourceGroupClassifiersPB;
import com.starrocks.persist.proto.ResourceGroupPB;
import com.starrocks.qe.ShowResultSetMetaData;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.system.BackendResourceStat;
import com.starrocks.thrift.TWorkGroup;
import com.starrocks.thrift.TWorkGroupType;
import com.starrocks.type.TypeFactory;
import com.starrocks.warehouse.Warehouse;

import java.text.DecimalFormat;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.function.BiFunction;
import java.util.stream.Collectors;

public class ResourceGroup {
    public static final String GROUP_TYPE = "type";
    public static final String USER = "user";
    public static final String ROLE = "role";
    public static final String QUERY_TYPE = "query_type";
    public static final String SOURCE_IP = "source_ip";
    public static final String DATABASES = "db";
    public static final String PLAN_CPU_COST_RANGE = "plan_cpu_cost_range";
    public static final String PLAN_MEM_COST_RANGE = "plan_mem_cost_range";
    public static final String CPU_CORE_LIMIT = "cpu_core_limit";
    public static final String CPU_WEIGHT = "cpu_weight";
    public static final String CPU_WEIGHT_PERCENT = "cpu_weight_percent";
    public static final String EXCLUSIVE_CPU_CORES = "exclusive_cpu_cores";
    public static final String EXCLUSIVE_CPU_PERCENT = "exclusive_cpu_percent";
    public static final String MAX_CPU_CORES = "max_cpu_cores";
    public static final String MEM_LIMIT = "mem_limit";
    public static final String MEM_POOL = "mem_pool";
    public static final String BIG_QUERY_MEM_LIMIT = "big_query_mem_limit";
    public static final String BIG_QUERY_SCAN_ROWS_LIMIT = "big_query_scan_rows_limit";
    public static final String BIG_QUERY_CPU_SECOND_LIMIT = "big_query_cpu_second_limit";
    public static final String CONCURRENCY_LIMIT = "concurrency_limit";
    public static final String WAREHOUSES = "warehouses";
    public static final String DEFAULT_RESOURCE_GROUP_NAME = "default_wg";
    public static final String DISABLE_RESOURCE_GROUP_NAME = "disable_resource_group";
    public static final String DEFAULT_MEM_POOL = "default_mem_pool";
    public static final String DEFAULT_MV_RESOURCE_GROUP_NAME = "default_mv_wg";
    public static final String SPILL_MEM_LIMIT_THRESHOLD = "spill_mem_limit_threshold";
    public static final String MEM_USED_PCT_LIMIT = "mem_used_pct_limit";

    /**
     * In the old version, DEFAULT_WG and DEFAULT_MV_WG are not saved and persisted in the FE, but are only created in each
     * BE. Its ID is 0 and 1. To distinguish it from the old version, a new ID 2 and 3 is used here.
     */
    public static final long DEFAULT_WG_ID = 2;
    public static final long DEFAULT_MV_WG_ID = 3;

    public static final Set<String> BUILTIN_WG_NAMES =
            ImmutableSet.of(DEFAULT_RESOURCE_GROUP_NAME, DEFAULT_MV_RESOURCE_GROUP_NAME);

    // BE actually stores nanoseconds, so the maximum value needs to be limited to prevent overflow.
    public static final long MAX_BIG_QUERY_CPU_SECOND_LIMIT = Long.MAX_VALUE / 1_000_000_000L;

    private static class ColumnMeta {
        public ColumnMeta(Column column, BiFunction<ResourceGroup, ResourceGroupClassifier, String> valueSupplier) {
            this(column, valueSupplier, true);
        }

        public ColumnMeta(Column column, BiFunction<ResourceGroup, ResourceGroupClassifier, String> valueSupplier,
                          boolean visible) {
            this.column = column;
            this.valueSupplier = valueSupplier;
            this.visible = visible;
        }

        private final Column column;
        private final BiFunction<ResourceGroup, ResourceGroupClassifier, String> valueSupplier;
        private final boolean visible;
    }

    private static final List<ColumnMeta> COLUMN_METAS = ImmutableList.of(
            new ColumnMeta(
                    new Column("name", TypeFactory.createVarcharType(100)),
                    (rg, classifier) -> rg.getName()),
            new ColumnMeta(
                    new Column("id", TypeFactory.createVarcharType(200)),
                    (rg, classifier) -> "" + rg.getId()),
            new ColumnMeta(
                    new Column(CPU_WEIGHT, TypeFactory.createVarcharType(200)),
                    (rg, classifier) -> "" + rg.getNormalizedCpuWeight(), false),
            new ColumnMeta(
                    new Column(CPU_WEIGHT_PERCENT, TypeFactory.createVarcharType(200)),
                    (rg, classifier) -> "" + rg.getCpuWeightPercent()),
            new ColumnMeta(
                    new Column(EXCLUSIVE_CPU_CORES, TypeFactory.createVarcharType(200)),
                    (rg, classifier) -> "" + rg.getNormalizedExclusiveCpuCores(), false),
            new ColumnMeta(
                    new Column(EXCLUSIVE_CPU_PERCENT, TypeFactory.createVarcharType(200)),
                    (rg, classifier) -> "" + rg.getExclusiveCpuPercent()),
            new ColumnMeta(
                    new Column(MEM_LIMIT, TypeFactory.createVarcharType(200)),
                    (rg, classifier) -> (rg.getMemLimit() * 100) + "%"),
            new ColumnMeta(
                    new Column(MAX_CPU_CORES, TypeFactory.createVarcharType(200)),
                    (rg, classifier) -> "" + rg.getMaxCpuCores(), false),
            new ColumnMeta(
                    new Column(BIG_QUERY_CPU_SECOND_LIMIT, TypeFactory.createVarcharType(200)),
                    (rg, classifier) -> "" + Objects.requireNonNullElse(rg.getBigQueryCpuSecondLimit(), 0)),
            new ColumnMeta(
                    new Column(BIG_QUERY_SCAN_ROWS_LIMIT, TypeFactory.createVarcharType(200)),
                    (rg, classifier) -> "" + Objects.requireNonNullElse(rg.getBigQueryScanRowsLimit(), 0)),
            new ColumnMeta(
                    new Column(BIG_QUERY_MEM_LIMIT, TypeFactory.createVarcharType(200)),
                    (rg, classifier) -> "" + Objects.requireNonNullElse(rg.getBigQueryMemLimit(), 0)),
            new ColumnMeta(
                    new Column(CONCURRENCY_LIMIT, TypeFactory.createVarcharType(200)),
                    (rg, classifier) -> "" + rg.getConcurrencyLimit()),
            new ColumnMeta(
                    new Column(SPILL_MEM_LIMIT_THRESHOLD, TypeFactory.createVarcharType(200)),
                    (rg, classifier) -> new DecimalFormat("#.##").format(
                            Objects.requireNonNullElse(rg.getSpillMemLimitThreshold(), 1.0) * 100) + "%"),
            new ColumnMeta(
                    new Column(MEM_USED_PCT_LIMIT, TypeFactory.createVarcharType(200)),
                    (rg, classifier) -> !rg.isMemUsedPctLimitEffective() ? "null" :
                            new DecimalFormat("#.##").format(rg.getMemUsedPctLimit() * 100) + "%"),
            new ColumnMeta(
                    new Column(GROUP_TYPE, TypeFactory.createVarcharType(200)),
                    (rg, classifier) -> rg.getResourceGroupType().name().substring("WG_".length()), false),
            new ColumnMeta(
                    new Column("classifiers", TypeFactory.createVarcharType(1024)),
                    (rg, classifier) -> classifier.toString()),
            new ColumnMeta(
                    new Column(MEM_POOL, TypeFactory.createVarcharType(200)),
                    (rg, classifier) -> Objects.requireNonNullElse(rg.getMemPool(), DEFAULT_MEM_POOL), false),
            new ColumnMeta(
                    new Column(WAREHOUSES, TypeFactory.createVarcharType(1024)),
                    (rg, classifier) -> rg.getWarehouses() == null ? "" : String.join(",", rg.getWarehouses()))
    );

    public static final ShowResultSetMetaData META_DATA;
    public static final ShowResultSetMetaData VERBOSE_META_DATA;

    static {
        ShowResultSetMetaData.Builder builder = ShowResultSetMetaData.builder();
        COLUMN_METAS.stream()
                .filter(meta -> meta.visible)
                .forEach(item -> builder.addColumn(item.column));
        META_DATA = builder.build();

        ShowResultSetMetaData.Builder verboseBuilder = ShowResultSetMetaData.builder();
        COLUMN_METAS.forEach(item -> verboseBuilder.addColumn(item.column));
        VERBOSE_META_DATA = verboseBuilder.build();
    }

    @SerializedName(value = "classifiers")
    List<ResourceGroupClassifier> classifiers;
    @SerializedName(value = "name")
    private String name;
    @SerializedName(value = "id")
    private long id;

    @SerializedName(value = "cpuCoreLimit")
    private Integer cpuWeight;
    @SerializedName(value = "cpuWeightPercent")
    private Integer cpuWeightPercent;
    @SerializedName(value = "exclusiveCpuCores")
    private Integer exclusiveCpuCores;
    @SerializedName(value = "exclusiveCpuPercent")
    private Integer exclusiveCpuPercent;

    @SerializedName(value = "maxCpuCores")
    private Integer maxCpuCores;

    @SerializedName(value = "memLimit")
    private Double memLimit;

    @SerializedName(value = "memPool")
    private String memPool;
    @SerializedName(value = "bigQueryMemLimit")
    private Long bigQueryMemLimit;
    @SerializedName(value = "bigQueryScanRowsLimit")
    private Long bigQueryScanRowsLimit;
    @SerializedName(value = "bigQueryCpuSecondLimit")
    private Long bigQueryCpuSecondLimit;
    @SerializedName(value = "concurrencyLimit")
    private Integer concurrencyLimit;
    @SerializedName(value = "spillMemLimitThreshold")
    private Double spillMemLimitThreshold;
    @SerializedName(value = "memUsedPctLimit")
    private Double memUsedPctLimit;
    @SerializedName(value = "workGroupType")
    private TWorkGroupType resourceGroupType;
    @SerializedName(value = "version")
    private long version;
    @SerializedName(value = "warehouses")
    private List<String> warehouses;

    public ResourceGroup() {
    }

    private List<String> showClassifier(ResourceGroupClassifier classifier, boolean verbose) {
        return COLUMN_METAS.stream()
                .filter(meta -> verbose || meta.visible)
                .map(meta -> meta.valueSupplier.apply(this, classifier))
                .collect(Collectors.toList());
    }

    public List<List<String>> showVisible(String user, List<String> activeRoles, String ip, boolean verbose) {
        return classifiers.stream()
                .filter(c -> c.isVisible(user, activeRoles, ip))
                .map(c -> showClassifier(c, verbose))
                .collect(Collectors.toList());
    }

    public long getVersion() {
        return version;
    }

    public void setVersion(long version) {
        this.version = version;
    }

    public List<List<String>> show(boolean verbose) {
        if (classifiers.isEmpty()) {
            return Collections.singletonList(showClassifier(new ResourceGroupClassifier(), verbose));
        }
        return classifiers.stream()
                .map(c -> showClassifier(c, verbose))
                .collect(Collectors.toList());
    }

    public String getName() {
        return name;
    }

    public void setName(String name) {
        this.name = name;
    }

    public long getId() {
        return id;
    }

    public void setId(long id) {
        this.id = id;
    }

    public TWorkGroup toThrift() {
        TWorkGroup twg = new TWorkGroup();
        twg.setName(name);
        twg.setId(id);
        if (cpuWeightPercent != null) {
            twg.setCpu_weight_percent(cpuWeightPercent);
        }
        if (cpuWeight != null) {
            twg.setCpu_core_limit(cpuWeight);
        }
        if (memLimit != null) {
            twg.setMem_limit(memLimit);
        }

        if (maxCpuCores != null) {
            twg.setMax_cpu_cores(maxCpuCores);
        }

        if (bigQueryMemLimit != null) {
            twg.setBig_query_mem_limit(bigQueryMemLimit);
        }

        if (bigQueryScanRowsLimit != null) {
            twg.setBig_query_scan_rows_limit(bigQueryScanRowsLimit);
        }

        if (bigQueryCpuSecondLimit != null) {
            twg.setBig_query_cpu_second_limit(bigQueryCpuSecondLimit);
        }

        if (concurrencyLimit != null) {
            twg.setConcurrency_limit(concurrencyLimit);
        }

        if (spillMemLimitThreshold != null) {
            twg.setSpill_mem_limit_threshold(spillMemLimitThreshold);
        }
        if (resourceGroupType != null) {
            twg.setWorkgroup_type(resourceGroupType);
        }
        if (memPool != null) {
            twg.setMem_pool(memPool);
        }
        if (exclusiveCpuPercent != null) {
            twg.setExclusive_cpu_percent(exclusiveCpuPercent);
        }
        twg.setExclusive_cpu_cores(getNormalizedExclusiveCpuCores());
        if (warehouses != null) {
            twg.setWarehouses(warehouses);
        }

        twg.setVersion(version);
        return twg;
    }

    public Integer getRawCpuWeight() {
        return cpuWeight;
    }

    public void setCpuWeight(int cpuWeight) {
        this.cpuWeight = cpuWeight;
    }

    public Integer getCpuWeightPercent() {
        return cpuWeightPercent;
    }

    public void setCpuWeightPercent(Integer cpuWeightPercent) {
        this.cpuWeightPercent = cpuWeightPercent;
    }

    public int getNormalizedCpuWeight() {
        if (exclusiveCpuPercent != null && exclusiveCpuPercent > 0) {
            return 0;
        }
        if (exclusiveCpuCores != null && exclusiveCpuCores > 0) {
            return 0;
        }
        if (cpuWeightPercent != null && cpuWeightPercent > 0) {
            return 0;
        }
        if (cpuWeight == null) {
            return 0;
        }
        return cpuWeight;
    }

    /**
     * The old version considers cpu_weight as a positive integer, but now it can be non-positive.
     * To be compatible with the old version, if cpu_weight is non-positive, it is stored as 1.
     * And use getNormalizedCpuWeight() to get the normalized value when using cpu_weight.
     */
    public void normalizeCpuWeight() {
        if (cpuWeight == null || cpuWeight <= 0) {
            cpuWeight = 1;
        }
    }

    public Integer getExclusiveCpuCores() {
        return exclusiveCpuCores;
    }

    public int getNormalizedExclusiveCpuCores() {
        if (exclusiveCpuCores != null && exclusiveCpuCores > 0) {
            return exclusiveCpuCores;
        }
        // For compatibility, resource group of deprecated type `short_query` uses `cpu_weight` (the original `cpu_core_limit`)
        // as the reserved cores.
        if (resourceGroupType == TWorkGroupType.WG_SHORT_QUERY && cpuWeight != null && cpuWeight > 0) {
            return cpuWeight;
        }
        return 0;
    }

    public void setExclusiveCpuCores(Integer exclusiveCpuCores) {
        this.exclusiveCpuCores = exclusiveCpuCores;
    }

    public Integer getExclusiveCpuPercent() {
        return exclusiveCpuPercent;
    }

    public void setExclusiveCpuPercent(Integer exclusiveCpuPercent) {
        this.exclusiveCpuPercent = exclusiveCpuPercent;
    }

    public boolean isMaxCpuCoresEffective() {
        return maxCpuCores != null && maxCpuCores > 0;
    }

    public void setMaxCpuCores(int maxCpuCores) {
        this.maxCpuCores = maxCpuCores;
    }

    public Integer getMaxCpuCores() {
        return maxCpuCores;
    }

    public Double getMemLimit() {
        return memLimit;
    }

    public void setMemLimit(double memLimit) {
        this.memLimit = memLimit;
    }

    public Long getBigQueryMemLimit() {
        return bigQueryMemLimit;
    }

    public void setBigQueryMemLimit(long limit) {
        bigQueryMemLimit = limit;
    }

    public Long getBigQueryScanRowsLimit() {
        return bigQueryScanRowsLimit;
    }

    public void setBigQueryScanRowsLimit(long limit) {
        bigQueryScanRowsLimit = limit;
    }

    public Long getBigQueryCpuSecondLimit() {
        return bigQueryCpuSecondLimit;
    }

    public void setBigQueryCpuSecondLimit(long limit) {
        bigQueryCpuSecondLimit = limit;
    }

    public boolean isConcurrencyLimitEffective() {
        return concurrencyLimit != null && concurrencyLimit > 0;
    }

    public Integer getConcurrencyLimit() {
        return concurrencyLimit;
    }

    public void setConcurrencyLimit(int concurrencyLimit) {
        this.concurrencyLimit = concurrencyLimit;
    }

    public Double getSpillMemLimitThreshold() {
        return spillMemLimitThreshold;
    }

    public void setSpillMemLimitThreshold(double spillMemLimitThreshold) {
        this.spillMemLimitThreshold = spillMemLimitThreshold;
    }

    public boolean isMemUsedPctLimitEffective() {
        return memUsedPctLimit != null && memUsedPctLimit > 0;
    }

    public Double getMemUsedPctLimit() {
        return memUsedPctLimit;
    }

    public void setMemUsedPctLimit(double memUsedPctLimit) {
        this.memUsedPctLimit = memUsedPctLimit;
    }

    public TWorkGroupType getResourceGroupType() {
        return resourceGroupType;
    }

    public void setResourceGroupType(TWorkGroupType workGroupType) {
        this.resourceGroupType = workGroupType;
    }

    public List<ResourceGroupClassifier> getClassifiers() {
        return classifiers;
    }

    public void setClassifiers(List<ResourceGroupClassifier> classifiers) {
        this.classifiers = classifiers;
    }

    public String getMemPool() {
        return memPool;
    }

    public boolean hasDefaultMemPool() {
        return memPool == null || memPool.equals(DEFAULT_MEM_POOL);
    }

    public void setMemPool(String memPool) {
        this.memPool = memPool;
    }

    public List<String> getWarehouses() {
        return warehouses;
    }

    public void setWarehouses(List<String> warehouses) {
        this.warehouses = warehouses;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        ResourceGroup resourceGroup = (ResourceGroup) o;
        return id == resourceGroup.id && version == resourceGroup.version;
    }

    @Override
    public int hashCode() {
        return Objects.hash(id, version);
    }

    public static void validateCpuParameters(Integer cpuWeight, Integer cpuWeightPercent,
                                             Integer exclusiveCpuCores, Integer exclusiveCpuPercent,
                                             Integer maxCpuCores,
                                             TWorkGroupType type, List<String> warehouses) {
        final int minCoreNum = getMinNumHardwareCoresOfBe(warehouses);

        final boolean hasCpuWeight = cpuWeight != null && cpuWeight > 0;
        final boolean hasCpuWeightPercent = cpuWeightPercent != null && cpuWeightPercent > 0;
        final boolean hasExclusiveCpuCores = exclusiveCpuCores != null && exclusiveCpuCores > 0;
        final boolean hasExclusiveCpuPercent = exclusiveCpuPercent != null && exclusiveCpuPercent > 0;

        int trueCount = 0;
        trueCount += hasCpuWeight ? 1 : 0;
        trueCount += hasCpuWeightPercent ? 1 : 0;
        trueCount += hasExclusiveCpuCores ? 1 : 0;
        trueCount += hasExclusiveCpuPercent ? 1 : 0;

        if (trueCount > 1) {
            throw new SemanticException(
                    String.format("Exactly only one of '%s', '%s', '%s' or '%s' can be present and positive at the same time",
                            ResourceGroup.CPU_WEIGHT, ResourceGroup.CPU_WEIGHT_PERCENT,
                            ResourceGroup.EXCLUSIVE_CPU_CORES, ResourceGroup.EXCLUSIVE_CPU_PERCENT));
        }
        if (trueCount <= 0) {
            throw new SemanticException(String.format("Exactly one of '%s', '%s', '%s' or '%s' must be a positive value",
                    ResourceGroup.CPU_WEIGHT, ResourceGroup.CPU_WEIGHT_PERCENT,
                    ResourceGroup.EXCLUSIVE_CPU_CORES, ResourceGroup.EXCLUSIVE_CPU_PERCENT));
        }

        if (hasCpuWeightPercent && type == TWorkGroupType.WG_SHORT_QUERY) {
            throw new SemanticException(
                    String.format("short query resource group should not set '%s'", ResourceGroup.CPU_WEIGHT_PERCENT));
        }

        if (hasExclusiveCpuPercent && type == TWorkGroupType.WG_SHORT_QUERY) {
            throw new SemanticException(
                    String.format("short query resource group should not set '%s'", ResourceGroup.EXCLUSIVE_CPU_PERCENT));
        }

        if (hasCpuWeight && warehouses != null && !warehouses.isEmpty()) {
            if (cpuWeight > minCoreNum) {
                throw new SemanticException("'cpu_weight' cannot be set when 'warehouses' is specified, " +
                        "please use 'cpu_weight_percent' instead");
            }
        }

        if (hasExclusiveCpuCores && warehouses != null && !warehouses.isEmpty()) {
            throw new SemanticException("'exclusive_cpu_cores' cannot be set when 'warehouses' is specified, " +
                    "please use 'exclusive_cpu_percent' instead");
        }

        if (maxCpuCores != null && maxCpuCores > 0 && warehouses != null && !warehouses.isEmpty()) {
            throw new SemanticException("'max_cpu_cores' cannot be set when 'warehouses' is specified");
        }

        if (hasExclusiveCpuPercent) {
            if (minCoreNum * exclusiveCpuPercent / 100 < 1) {
                throw new SemanticException(String.format(
                        "%s is too small, it must be at least %d%% to reserve one core on the smallest BE (with %d cores)",
                        ResourceGroup.EXCLUSIVE_CPU_CORES, (100 + minCoreNum) / minCoreNum, minCoreNum));
            }
        }
    }

    private static int getMinNumHardwareCoresOfBe(List<String> warehouses) {
        if (warehouses == null || warehouses.isEmpty()) {
            return BackendResourceStat.getInstance().getMinNumCoresOfBe();
        }

        int minCoreNum = Integer.MAX_VALUE;
        for (String warehouseName : warehouses) {
            Warehouse warehouse = GlobalStateMgr.getCurrentState().getWarehouseMgr().getWarehouseAllowNull(warehouseName);
            if (warehouse == null) {
                continue;
            }
            minCoreNum = Math.min(minCoreNum,
                    BackendResourceStat.getInstance().getMinNumCoresOfBe(warehouse.getId()));
        }

        if (minCoreNum == Integer.MAX_VALUE) { // All warehouses are invalid.
            return BackendResourceStat.getInstance().getMinNumCoresOfBe();
        }
        return minCoreNum;
    }

    public ResourceGroupPB toProto() {
        ResourceGroupPB.Builder builder = ResourceGroupPB.newBuilder();
        if (name != null) {
            builder.setName(name);
        }
        builder.setId(id);
        if (cpuWeight != null) {
            builder.setCpuWeight(cpuWeight);
        }
        if (cpuWeightPercent != null) {
            builder.setCpuWeightPercent(cpuWeightPercent);
        }
        if (exclusiveCpuCores != null) {
            builder.setExclusiveCpuCores(exclusiveCpuCores);
        }
        if (exclusiveCpuPercent != null) {
            builder.setExclusiveCpuPercent(exclusiveCpuPercent);
        }
        if (maxCpuCores != null) {
            builder.setMaxCpuCores(maxCpuCores);
        }
        if (memLimit != null) {
            builder.setMemLimit(memLimit);
        }
        if (memPool != null) {
            builder.setMemPool(memPool);
        }
        if (bigQueryMemLimit != null) {
            builder.setBigQueryMemLimit(bigQueryMemLimit);
        }
        if (bigQueryScanRowsLimit != null) {
            builder.setBigQueryScanRowsLimit(bigQueryScanRowsLimit);
        }
        if (bigQueryCpuSecondLimit != null) {
            builder.setBigQueryCpuSecondLimit(bigQueryCpuSecondLimit);
        }
        if (concurrencyLimit != null) {
            builder.setConcurrencyLimit(concurrencyLimit);
        }
        if (spillMemLimitThreshold != null) {
            builder.setSpillMemLimitThreshold(spillMemLimitThreshold);
        }
        if (memUsedPctLimit != null) {
            builder.setMemUsedPctLimit(memUsedPctLimit);
        }
        if (resourceGroupType != null) {
            builder.setResourceGroupType(ProtoEnums.toProto(resourceGroupType, ResourceGroupPB.Type.class, ""));
        }
        builder.setVersion(version);
        if (warehouses != null) {
            builder.setWarehouses(ProtoLists.stringList(warehouses));
        }
        if (classifiers != null) {
            builder.setClassifiers(ResourceGroupClassifiersPB.newBuilder().addAllValues(classifiers.stream()
                    .filter(Objects::nonNull).map(ResourceGroupClassifier::toProto).collect(Collectors.toList())));
        }
        return builder.build();
    }

    private ResourceGroup(ResourceGroupPB pb) {
        if (pb.hasName()) {
            name = pb.getName();
        }
        if (pb.hasId()) {
            id = pb.getId();
        }
        if (pb.hasCpuWeight()) {
            cpuWeight = pb.getCpuWeight();
        }
        if (pb.hasCpuWeightPercent()) {
            cpuWeightPercent = pb.getCpuWeightPercent();
        }
        if (pb.hasExclusiveCpuCores()) {
            exclusiveCpuCores = pb.getExclusiveCpuCores();
        }
        if (pb.hasExclusiveCpuPercent()) {
            exclusiveCpuPercent = pb.getExclusiveCpuPercent();
        }
        if (pb.hasMaxCpuCores()) {
            maxCpuCores = pb.getMaxCpuCores();
        }
        if (pb.hasMemLimit()) {
            memLimit = pb.getMemLimit();
        }
        if (pb.hasMemPool()) {
            memPool = pb.getMemPool();
        }
        if (pb.hasBigQueryMemLimit()) {
            bigQueryMemLimit = pb.getBigQueryMemLimit();
        }
        if (pb.hasBigQueryScanRowsLimit()) {
            bigQueryScanRowsLimit = pb.getBigQueryScanRowsLimit();
        }
        if (pb.hasBigQueryCpuSecondLimit()) {
            bigQueryCpuSecondLimit = pb.getBigQueryCpuSecondLimit();
        }
        if (pb.hasConcurrencyLimit()) {
            concurrencyLimit = pb.getConcurrencyLimit();
        }
        if (pb.hasSpillMemLimitThreshold()) {
            spillMemLimitThreshold = pb.getSpillMemLimitThreshold();
        }
        if (pb.hasMemUsedPctLimit()) {
            memUsedPctLimit = pb.getMemUsedPctLimit();
        }
        if (pb.hasResourceGroupType()) {
            resourceGroupType = ProtoEnums.fromProto(pb.getResourceGroupType(), pb.getResourceGroupTypeValue(),
                    TWorkGroupType.class, resourceGroupType);
        }
        if (pb.hasVersion()) {
            version = pb.getVersion();
        }
        if (pb.hasWarehouses()) {
            warehouses = ProtoLists.toStrings(pb.getWarehouses());
        }
        if (pb.hasClassifiers()) {
            classifiers = pb.getClassifiers().getValuesList().stream()
                    .map(ResourceGroupClassifier::fromProto).filter(Objects::nonNull).collect(Collectors.toList());
        }
    }

    public static ResourceGroup fromProto(ResourceGroupPB pb) {
        return new ResourceGroup(pb);
    }
}
