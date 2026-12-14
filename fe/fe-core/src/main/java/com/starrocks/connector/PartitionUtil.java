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

import com.google.common.base.Joiner;
import com.google.common.base.Preconditions;
import com.google.common.base.Splitter;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Range;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.FunctionSet;
import com.starrocks.catalog.HivePartitionKey;
import com.starrocks.catalog.IcebergTable;
import com.starrocks.catalog.MaterializedView;
import com.starrocks.catalog.PartitionKey;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.TableName;
import com.starrocks.common.AnalysisException;
import com.starrocks.common.FeConstants;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.tvr.TvrVersionRange;
import com.starrocks.common.util.DateUtils;
import com.starrocks.common.util.TimeUtils;
import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.connector.iceberg.IcebergPartitionUtils;
import com.starrocks.planner.PartitionColumnFilter;
import com.starrocks.qe.ConnectContext;
import com.starrocks.sql.analyzer.AnalyzeState;
import com.starrocks.sql.analyzer.ExpressionAnalyzer;
import com.starrocks.sql.analyzer.Field;
import com.starrocks.sql.analyzer.RelationFields;
import com.starrocks.sql.analyzer.RelationId;
import com.starrocks.sql.analyzer.Scope;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.ast.expression.BoolLiteral;
import com.starrocks.sql.ast.expression.DateLiteral;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.FunctionCallExpr;
import com.starrocks.sql.ast.expression.IntLiteral;
import com.starrocks.sql.ast.expression.LiteralExpr;
import com.starrocks.sql.ast.expression.MaxLiteral;
import com.starrocks.sql.ast.expression.NullLiteral;
import com.starrocks.sql.ast.expression.SlotRef;
import com.starrocks.sql.ast.expression.StringLiteral;
import com.starrocks.sql.common.DmlException;
import com.starrocks.sql.common.PCellSortedSet;
import com.starrocks.sql.common.PCellWithName;
import com.starrocks.sql.common.PListCell;
import com.starrocks.sql.common.PRangeCell;
import com.starrocks.sql.common.PartitionDiff;
import com.starrocks.sql.common.PartitionNameSetMap;
import com.starrocks.sql.common.RangePartitionDiffer;
import com.starrocks.sql.common.SyncPartitionUtils;
import com.starrocks.sql.common.UnsupportedException;
import com.starrocks.sql.optimizer.OptimizerFactory;
import com.starrocks.sql.optimizer.base.ColumnRefFactory;
import com.starrocks.sql.optimizer.operator.Operator;
import com.starrocks.sql.optimizer.operator.ScanOperatorPredicates;
import com.starrocks.sql.optimizer.operator.logical.LogicalHiveScanOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.rewrite.OptExternalPartitionPruner;
import com.starrocks.sql.optimizer.transformer.ExpressionMapping;
import com.starrocks.sql.optimizer.transformer.SqlToScalarOperatorTranslator;
import com.starrocks.type.DateType;
import com.starrocks.type.PrimitiveType;
import com.starrocks.type.Type;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hive.common.FileUtils;
import org.apache.iceberg.PartitionData;
import org.apache.iceberg.PartitionField;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Partitioning;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.StructProjection;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.FutureTask;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.zip.CRC32;

import static org.apache.hadoop.hive.common.FileUtils.escapePathName;
import static org.apache.hadoop.hive.common.FileUtils.unescapePathName;

public class PartitionUtil {
    // used for compute date/datetime literal
    public enum DateTimeInterval {
        NONE,
        YEAR,
        MONTH,
        DAY,
        HOUR
    }

    private static final Logger LOG = LogManager.getLogger(PartitionUtil.class);

    // Digits first, then digits and the separators of a date or time: 2024-01-01, 2024/01/01 10:00:00.5.
    private static final Pattern DATE_LIKE_STRING = Pattern.compile("\\d[\\d\\-:/. T]*");
    public static final String ICEBERG_DEFAULT_PARTITION = "ICEBERG_DEFAULT_PARTITION";

    public static final String MYSQL_PARTITION_MAXVALUE = "MAXVALUE";

    @Deprecated
    public static PartitionKey createPartitionKey(List<String> values, List<Column> columns) throws AnalysisException {
        return createPartitionKey(values, columns, Table.TableType.HIVE);
    }

    /**
     * Use createPartitionKey instead, because `createPartitionKeyWithType` not takes care timezone.
     */
    @Deprecated
    public static PartitionKey createPartitionKeyWithType(List<String> values, List<Type> types,
                                                          Table.TableType tableType) throws AnalysisException {
        return ConnectorPartitionTraits.build(tableType).createPartitionKeyWithType(values, types);
    }

    public static PartitionKey createPartitionKey(List<String> values, List<Column> columns,
                                                  Table.TableType tableType) throws AnalysisException {
        Preconditions.checkState(values.size() == columns.size(),
                "columns size is %s, but values size is %s", columns.size(), values.size());

        return createPartitionKeyWithType(values, columns.stream().map(Column::getType).collect(Collectors.toList()), tableType);
    }

    public static PartitionKey createPartitionKey(List<String> partitionValues, List<Column> partitionColumns,
                                                  Table table) throws AnalysisException {
        Preconditions.checkState(partitionValues.size() == partitionColumns.size(),
                "partition columns size is %s, but partition values size is %s",
                partitionColumns.size(), partitionValues.size());

        return ConnectorPartitionTraits.build(table).createPartitionKey(partitionValues, partitionColumns);
    }


    // If partitionName is `par_col=0/par_date=2020-01-01`, return ["0", "2020-01-01"]
    public static List<String> toPartitionValues(String partitionName) {
        // mimics Warehouse.makeValsFromName
        ImmutableList.Builder<String> resultBuilder = ImmutableList.builder();
        Iterable<String> pieces = Splitter.on("/").split(partitionName);
        for (String piece : pieces) {
            int idx = piece.indexOf("=");
            if (idx == -1) {
                break;
            }
            resultBuilder.add(unescapePathName(piece.substring(idx + 1)));
        }
        return resultBuilder.build();
    }

    public static String toHivePartitionName(List<String> partitionColumnNames,
                                             PartitionKey partitionKey) {
        List<String> partitionValues = fromPartitionKey(partitionKey);
        return toHivePartitionName(partitionColumnNames, partitionValues);
    }

    public static String toHivePartitionName(List<String> partitionColumnNames,
                                             List<String> partitionValues) {
        return FileUtils.makePartName(partitionColumnNames, partitionValues);
    }

    public static String toHivePartitionName(List<String> partitionColNames, Map<String, String> partitionColNameToValue) {
        int i = 0;
        StringBuilder name = new StringBuilder();
        for (String partitionColName : partitionColNames) {
            if (i++ > 0) {
                name.append(Path.SEPARATOR);
            }
            String partitionValue = partitionColNameToValue.get(partitionColName);
            if (partitionValue == null) {
                throw new StarRocksConnectorException("Can't find column {} in {}", partitionColName, partitionColNameToValue);
            }
            name.append(escapePathName(partitionColName.toLowerCase(Locale.ROOT)));
            name.append('=');
            name.append(escapePathName(partitionValue.toLowerCase(Locale.ROOT)));

        }
        return name.toString();
    }

    public static List<String> fromPartitionKey(PartitionKey key) {
        // get string value from partitionKey
        List<LiteralExpr> literalValues = key.getKeys();
        List<String> values = new ArrayList<>(literalValues.size());
        for (LiteralExpr value : literalValues) {
            if (value instanceof NullLiteral) {
                values.add(key.getNullPartitionValue());
            } else if (value instanceof BoolLiteral) {
                BoolLiteral boolValue = ((BoolLiteral) value);
                values.add(String.valueOf(boolValue.getValue()));
            } else if (key instanceof HivePartitionKey && value instanceof DateLiteral) {
                // Special handle Hive timestamp partition key
                values.add(getHiveFormatStringValue((DateLiteral) value));
            } else {
                values.add(value.getStringValue());
            }
        }
        return values;
    }

    private static String getHiveFormatStringValue(DateLiteral dateLiteral) {
        if (dateLiteral.getType().getPrimitiveType() == PrimitiveType.DATE) {
            return String.format("%04d-%02d-%02d", dateLiteral.getYear(), dateLiteral.getMonth(), dateLiteral.getDay());
        } else {
            if (dateLiteral.getMicrosecond() == 0) {
                String datetime = String.format("%04d-%02d-%02d %02d:%02d:%02d", dateLiteral.getYear(),
                        dateLiteral.getMonth(),
                        dateLiteral.getDay(), dateLiteral.getHour(), dateLiteral.getMinute(),
                        dateLiteral.getSecond());
                if (dateLiteral.getPrecision() > 0) {
                    // 2007-01-01 10:35:00 => 2007-01-01 10:35:00.000000(precision=6)
                    datetime = datetime + "." +
                            String.join("", Collections.nCopies(dateLiteral.getPrecision(), "0"));
                }
                return datetime;
            } else {
                // 2007-01-01 10:35:00.123000 => 2007-01-01 10:35:00.123
                // 2007-01-01 10:35:00.012000 => 2007-01-01 10:35:00.012
                return String.format("%04d-%02d-%02d %02d:%02d:%02d.%06d", dateLiteral.getYear(), dateLiteral.getMonth(),
                        dateLiteral.getDay(), dateLiteral.getHour(), dateLiteral.getMinute(), dateLiteral.getSecond(),
                        dateLiteral.getMicrosecond()).replaceFirst("0{1,6}$", "");
            }
        }
    }

    public static List<String> getPartitionNames(Table table) {
        return ConnectorPartitionTraits.build(table).getPartitionNames();
    }

    /**
     * Get partition names at a specific pinned snapshot. For Iceberg tables, partition enumeration
     * uses the pinned snapshot ID instead of currentSnapshot(). For non-Iceberg tables, falls back
     * to the live variant.
     */
    public static List<String> getPartitionNames(Table table, TvrVersionRange pinnedVersionRange) {
        return ConnectorPartitionTraits.build(table, pinnedVersionRange).getPartitionNames();
    }

    // use partitionValues to filter partitionNames
    // eg. partitionNames: [p1=1/p2=2, p1=1/p2=3, p1=2/p2=2, p1=2/p2=3]
    //     partitionValues: [empty, 2]
    // return [p1=1/p2=2, p1=2/p2=2]
    public static List<String> getFilteredPartitionKeys(List<String> partitionNames, List<Optional<String>> partitionValues) {
        List<String> filteredPartitionName = Lists.newArrayList();
        for (String partitionName : partitionNames) {
            List<String> values = toPartitionValues(partitionName);
            int index = 0;
            for (; index < values.size(); ++index) {
                if (partitionValues.get(index).isPresent()) {
                    if (!values.get(index).equals(partitionValues.get(index).get())) {
                        break;
                    }
                }
            }
            if (index == values.size()) {
                filteredPartitionName.add(partitionName);
            }
        }
        return filteredPartitionName;
    }


    public static List<PartitionKey> getPartitionKeys(Table table) {
        List<PartitionKey> partitionKeys = Lists.newArrayList();
        if (table.isUnPartitioned()) {
            partitionKeys.add(new PartitionKey());
        } else {
            List<String> partitionNames = getPartitionNames(table);
            List<Column> partitionColumns = getPartitionColumns(table);
            try {
                for (String partitionName : partitionNames) {
                    partitionKeys.add(
                            createPartitionKey(toPartitionValues(partitionName), partitionColumns, table));
                }
            } catch (Exception e) {
                LOG.error("Failed to get partition keys", e);
                throw new StarRocksConnectorException("Failed to get partition keys", e);
            }
        }
        return partitionKeys;
    }

    public static List<Column> getPartitionColumns(Table table) {
        return ConnectorPartitionTraits.build(table).getPartitionColumns();
    }

    // partition name such like p1=1/p2=__HIVE_DEFAULT_PARTITION__, this function will convert it to
    // p1=1/p2=NULL. A connector may use more than one placeholder for NULL (e.g. Paimon uses both
    // "__DEFAULT_PARTITION__" and "null"), so the caller passes all of them and any match is treated as NULL.
    public static String normalizePartitionName(String partitionName, List<String> partitionColumnNames,
                                                Collection<String> nullValues) {
        List<String> partitionValues = Lists.newArrayList(toPartitionValues(partitionName));
        for (int i = 0; i < partitionValues.size(); ++i) {
            if (nullValues.contains(partitionValues.get(i))) {
                partitionValues.set(i, "NULL");
            }
        }
        return toHivePartitionName(partitionColumnNames, partitionValues);
    }

    /**
     * Return table's partition name to partition key range's mapping:
     * - for native base table, just return its range partition map;
     * - for external base table, convert external partition to normalized partition.
     *
     * @param table           : the ref base table of materialized view
     * @param partitionColumn : the ref base table's partition column which mv's partition derives
     * @param pinnedVersionRange if non-null, uses this snapshot for Iceberg; if null, uses live snapshot.
     */
    public static PCellSortedSet getPartitionKeyRange(Table table, Column partitionColumn, Expr partitionExpr,
                                                      TvrVersionRange pinnedVersionRange)
            throws StarRocksException {
        return ConnectorPartitionTraits.build(table, pinnedVersionRange)
                .getPartitionKeyRange(partitionColumn, partitionExpr);
    }

    public static PCellSortedSet getPartitionKeyRange(Table table, Column partitionColumn, Expr partitionExpr)
            throws StarRocksException {
        return getPartitionKeyRange(table, partitionColumn, partitionExpr, null);
    }

    /**
     * Get partition cells, optionally at a pinned snapshot.
     * @param pinnedVersionRange if non-null, uses this snapshot for Iceberg; if null, uses live snapshot.
     */
    public static PCellSortedSet getPartitionCells(Table table, List<Column> partitionColumns,
                                                   TvrVersionRange pinnedVersionRange)
            throws StarRocksException {
        return ConnectorPartitionTraits.build(table, pinnedVersionRange).getPartitionCells(partitionColumns);
    }

    /**
     * NOTE: Ensure result list cell's order is the same with partitionColumns.
     */
    public static PCellSortedSet getPartitionCells(Table table, List<Column> partitionColumns)
            throws StarRocksException {
        return getPartitionCells(table, partitionColumns, null);
    }

    // check the partitionColumn exist in the partitionColumns
    public static int checkAndGetPartitionColumnIndex(List<Column> partitionColumns, Column partitionColumn)
            throws AnalysisException {
        int partitionColumnIndex = -1;
        for (int index = 0; index < partitionColumns.size(); ++index) {
            if (partitionColumns.get(index).equals(partitionColumn)) {
                partitionColumnIndex = index;
                break;
            }
        }
        if (partitionColumnIndex == -1) {
            throw new AnalysisException("Materialized view partition column in partition exp " +
                    "must be base table partition column");
        }
        return partitionColumnIndex;
    }

    /**
     * NOTE:
     * this method may generate the same partition name:
     * partitionName1 : par_col=0/par_date=2020-01-01 => p0_20200101
     * partitionName2 : par_col=1/par_date=2020-01-01 => p1_20200101
     */
    public static String generateMVPartitionName(PartitionKey partitionKey) {
        StringBuilder sb = new StringBuilder("p");
        List<String> partitionNames = partitionKey.getKeys()
                .stream()
                .map(literalExpr -> generateLiteralPartitionName(literalExpr))
                .collect(Collectors.toList());
        sb.append(Joiner.on("_").join(partitionNames));
        return sb.toString();
    }

    private static String generateLiteralPartitionName(LiteralExpr literalExpr) {
        String value = literalExpr.getStringValue();
        String name = value.replaceAll("[^a-zA-Z0-9_]*", "");
        if (name.equals(value) || isDateLike(literalExpr, value)) {
            return name;
        }
        // Stripping lost something that told this value apart: -1 and 1 both become "1", 'a-b' and 'ab'
        // both "ab". Two base partitions would then share one view partition name, one would replace the
        // other, and its rows would never reach the view. A digest of the full value keeps them apart.
        CRC32 crc = new CRC32();
        crc.update(value.getBytes(StandardCharsets.UTF_8));
        return name + "_" + String.format("%08x", crc.getValue());
    }

    /**
     * A date, or a string holding one, keeps its stripped name. Its separators sit in fixed places, so
     * dropping them loses nothing, and this is the name every existing view over such a column already
     * uses -- a Hive table partitioned on a string '2024-01-01' among them.
     */
    private static boolean isDateLike(LiteralExpr literalExpr, String value) {
        return literalExpr instanceof DateLiteral
                || (literalExpr instanceof StringLiteral && DATE_LIKE_STRING.matcher(value).matches());
    }

    /**
     * Refuse two different partition values under one view partition name. The later one would replace the
     * earlier, whose rows would then never reach the view: a refresh that fails is the lesser harm.
     */
    private static void checkNameUnclaimed(String mvPartitionName, PartitionKey previous, PartitionKey current)
            throws AnalysisException {
        if (previous != null && !previous.equals(current)) {
            throw new AnalysisException(String.format(
                    "Partition values %s and %s map to the same materialized view partition name %s",
                    previous, current, mvPartitionName));
        }
    }

    public static Map<String, PartitionInfo> getPartitionNameWithPartitionInfo(Table table) {
        return ConnectorPartitionTraits.build(table).getPartitionNameWithPartitionInfo();
    }

    public static Map<String, PartitionInfo> getPartitionNameWithPartitionInfo(Table table, List<String> partitionNames) {
        return ConnectorPartitionTraits.build(table).getPartitionNameWithPartitionInfo(partitionNames);
    }

    // Get partition name generated for mv from hive/hudi/iceberg partition name,
    // external table partition name like this :
    // col_date=2023-01-01,
    // it needs to generate a legal partition name for mv like 'p20230101' when mv
    // based on partitioned external table.
    public static Set<String> getMVPartitionName(Table table, Column partitionColumn,
                                                 List<String> partitionNames,
                                                 boolean isListPartition,
                                                 Expr partitionExpr) throws AnalysisException {

        if (isListPartition) {
            PCellSortedSet partitionNameWithList = getMVPartitionToCells(table, ImmutableList.of(partitionColumn),
                    partitionNames);
            return partitionNameWithList.getPartitionNames();
        } else {
            PCellSortedSet partitionNameWithRange = getMVPartitionNameWithRange(table, partitionColumn,
                    partitionNames, partitionExpr);
            return partitionNameWithRange.getPartitionNames();
        }
    }

    public static PCellSortedSet getMVPartitionNameWithRange(Table table, Column partitionColumn,
                                                             Collection<String> partitionNames,
                                                             Expr partitionExpr) throws AnalysisException {
        if (table.isHiveTable() || table.isHudiTable() || table.isIcebergTable() || table.isPaimonTable()) {
            PCellSortedSet rangeMap =
                    getRangePartitionMapOfExternalTable(
                            table, partitionColumn, partitionNames, partitionExpr);
            return rangeMap;
        } else if (table.isJDBCTable()) {
            PCellSortedSet rangeMap =
                    PartitionUtil.getRangePartitionMapOfJDBCTable(
                            table, partitionColumn, partitionNames, partitionExpr);
            return rangeMap;
        } else {
            throw new DmlException("Can not get partition range from table with type : %s", table.getType());
        }
    }

    /**
     *  NOTE:
     *  External tables may contain multi partition columns, so the same mv partition name may contain multi external
     *  table partitions. eg:
     *   partitionName1 : par_col=0/par_date=2020-01-01 => p20200101
     *   partitionName2 : par_col=1/par_date=2020-01-01 => p20200101
     */
    public static PartitionNameSetMap getMVPartitionNameMapOfExternalTable(Table table,
                                                                           List<Column> refPartitionColumns,
                                                                           List<String> partitionNames)
            throws AnalysisException {
        List<Column> partitionColumns = getPartitionColumns(table);
        // Get the index of partitionColumn when table has multi partition columns.
        List<Integer> partitionColumnIdxes = Lists.newArrayList();
        for (Column refPartitionColumn : refPartitionColumns) {
            partitionColumnIdxes.add(checkAndGetPartitionColumnIndex(partitionColumns, refPartitionColumn));
        }

        PartitionNameSetMap mvPartitionKeySetMap = PartitionNameSetMap.of();
        if (table.isJDBCTable()) {
            for (String partitionName : partitionNames) {
                PartitionKey partitionKey = createPartitionKey(
                        partitionColumnIdxes.stream()
                                .map(p -> getPartitionNameForJDBCTable(partitionColumns.get(p), partitionName))
                                .collect(Collectors.toList()),
                        partitionColumnIdxes.stream().map(partitionColumns::get).collect(Collectors.toList()),
                        table);
                String mvPartitionName = generateMVPartitionName(partitionKey);
                mvPartitionKeySetMap.put(mvPartitionName, partitionName);
            }
        } else {
            for (String partitionName : partitionNames) {
                List<String> partitionNameValues = toPartitionValues(partitionName);
                PartitionKey partitionKey = createPartitionKey(
                        partitionColumnIdxes.stream().map(partitionNameValues::get).collect(Collectors.toList()),
                        partitionColumnIdxes.stream().map(partitionColumns::get).collect(Collectors.toList()),
                        table);
                String mvPartitionName = generateMVPartitionName(partitionKey);
                mvPartitionKeySetMap.put(mvPartitionName, partitionName);
            }
        }
        return mvPartitionKeySetMap;
    }

    // Iceberg Table has partition transforms like this:
    // partition column is (ts timestamp), table could partition by year(ts), month(ts), day(ts), hour(ts)
    // this function could get the dateInterval from partition transform
    public static DateTimeInterval getDateTimeInterval(Table table, Column partitionColumn) {
        if (partitionColumn.getType() != DateType.DATE && partitionColumn.getType() != DateType.DATETIME) {
            return DateTimeInterval.NONE;
        }
        if (table.isIcebergTable()) {
            return IcebergPartitionUtils.getDateTimeIntervalFromIceberg((IcebergTable) table, partitionColumn);
        } else {
            // add 1 day as default interval
            return DateTimeInterval.DAY;
        }
    }

    private static String getPartitionNameForJDBCTable(Column partitionColumn, String partitionName) {
        if (partitionName.equalsIgnoreCase(MYSQL_PARTITION_MAXVALUE)) {
            // For the special handling of maxvalue, take the maximum value for int type and 9999-12-31 for date,
            // For varchar and char, due to the need to convert them to time partitions using str2date, they are also taken as 9999-12-31
            if (partitionColumn.getPrimitiveType().isIntegerType()) {
                partitionName = IntLiteral.createMaxValue(partitionColumn.getType()).getStringValue();
            } else {
                partitionName = DateLiteral.createMaxValue(DateType.DATE).getStringValue();
            }
        }
        return partitionName;
    }

    /**
     * Map partition values to partition ranges, eg:
     * [NULL,1992-01-01,1992-01-02,1992-01-03]
     * ||
     * \/
     * [0000-01-01,1992-01-01),[1992-01-01, 1992-01-02),[1992-01-02, 1992-01-03),[1993-01-03, 1993-01-04)
     * <p>
     * NOTE:
     * External tables may contain multi partition columns, so the same mv partition name may contain multi external
     * table partitions. eg:
     * partitionName1 : par_col=0/par_date=2020-01-01 => p20200101
     * partitionName2 : par_col=1/par_date=2020-01-01 => p20200101
     */
    public static PCellSortedSet getRangePartitionMapOfExternalTable(Table table,
                                                                     Column partitionColumn,
                                                                     Collection<String> partitionNames,
                                                                     Expr partitionExpr)
            throws AnalysisException {
        List<Column> partitionColumns = getPartitionColumns(table);

        // Get the index of partitionColumn when table has multi partition columns.
        int partitionColumnIndex = checkAndGetPartitionColumnIndex(partitionColumns, partitionColumn);
        List<PartitionKey> partitionKeys = new ArrayList<>();
        Map<String, PartitionKey> mvPartitionKeyMap = Maps.newHashMap();

        for (String partitionName : partitionNames) {
            List<String> partitionNameValues = toPartitionValues(partitionName);
            putMvPartitionKeyIntoMap(table, partitionColumns.get(partitionColumnIndex), partitionKeys,
                    mvPartitionKeyMap, partitionNameValues.get(partitionColumnIndex));
        }

        LinkedHashMap<String, PartitionKey> sortedPartitionLinkMap = mvPartitionKeyMap.entrySet().stream()
                .sorted(Map.Entry.comparingByValue(PartitionKey::compareTo))
                .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue, (e1, e2) -> e1, LinkedHashMap::new));

        boolean isConvertToDate = isConvertToDate(partitionExpr, partitionColumn);
        PCellSortedSet mvPartitionRangeMap = PCellSortedSet.of();

        PrimitiveType partitionColPrimType = isConvertToDate ? PrimitiveType.DATE : partitionColumn.getPrimitiveType();
        DateTimeInterval partitionDateTimeInterval = getDateTimeInterval(table, partitionColumn);

        // NOTE: For external table, convert partition values to partition ranges just like list partition.
        // Each partition's lower bound is the partition value itself, and the upper bound is the next partition value.
        // This is more robust, and it's better to handle the case where the partition value is not continuous.
        for (Map.Entry<String, PartitionKey> entry : sortedPartitionLinkMap.entrySet()) {
            String partitionKeyName = entry.getKey();
            PartitionKey lowerBound = isConvertToDate ? convertToDate(entry.getValue()) : entry.getValue();
            if (lowerBound.getKeys().get(0).isNullable()) {
                // If partition key is NULL literal, rewrite it to min value.
                lowerBound = PartitionKey.createInfinityPartitionKeyWithType(
                        ImmutableList.of(partitionColPrimType), false);
            }
            Preconditions.checkState(!mvPartitionRangeMap.containsName(partitionKeyName));
            PartitionKey upperBound = nextPartitionKey(lowerBound, partitionDateTimeInterval, partitionColPrimType);
            mvPartitionRangeMap.add(partitionKeyName, PRangeCell.of(Range.closedOpen(lowerBound, upperBound)));
        }
        return mvPartitionRangeMap;
    }

    public static PartitionKey nextPartitionKey(PartitionKey lastPartitionKey,
                                                DateTimeInterval dateTimeInterval,
                                                PrimitiveType partitionColPrimType) throws AnalysisException {
        LiteralExpr lowerBound = lastPartitionKey.getKeys().get(0);
        LiteralExpr literalExpr;
        if (dateTimeInterval == DateTimeInterval.NONE
                && partitionColPrimType == PrimitiveType.DATETIME && lowerBound instanceof DateLiteral) {
            // An identity partition on a DATETIME column (Iceberg's, which has no granularity) holds one
            // instant, so its range ends just past it. Stretched to a day, as for a DATE, two values on the
            // same day overlapped and every refresh of a view partitioned on the column failed. One second,
            // not one microsecond: a view partition bound keeps whole seconds, and a microsecond later
            // would read back equal to the lower bound.
            literalExpr = new DateLiteral(((DateLiteral) lowerBound).toLocalDateTime().plusSeconds(1),
                    lowerBound.getType());
        } else {
            literalExpr = addOffsetForLiteral(lowerBound, 1, dateTimeInterval);
        }
        PartitionKey partitionKey = new PartitionKey();
        partitionKey.pushColumn(literalExpr, partitionColPrimType);
        return partitionKey;
    }

    /**
     * Map partition values to partition ranges, eg:
     * [1992-01-01,1992-01-02,1992-01-03]
     * ||
     * \/
     * (0000-01-01, 1992-01-01],(1992-01-01, 1992-01-02], (1992-01-02, 1992-01-03]
     * <p>
     * NOTE:
     * External tables may contain multi partition columns, so the same mv partition name may contain multi external
     * table partitions. eg:
     * partitionName1 : par_col=0/par_date=2020-01-01 => p20200101
     * partitionName2 : par_col=1/par_date=2020-01-01 => p20200101
     */
    public static PCellSortedSet getRangePartitionMapOfJDBCTable(Table table,
                                                                 Column partitionColumn,
                                                                 Collection<String> partitionNames,
                                                                 Expr partitionExpr)
            throws AnalysisException {

        // Determine if it is the str2date function
        boolean isConvertToDate = isConvertToDate(partitionExpr, partitionColumn);
        List<PartitionKey> partitionKeys = new ArrayList<>();
        Map<String, PartitionKey> mvPartitionKeyMap = Maps.newHashMap();
        for (String partitionName : partitionNames) {
            partitionName = getPartitionNameForJDBCTable(partitionColumn, partitionName);
            putMvPartitionKeyIntoMap(table, partitionColumn, partitionKeys, mvPartitionKeyMap, partitionName);
        }

        LinkedHashMap<String, PartitionKey> sortedPartitionLinkMap = mvPartitionKeyMap.entrySet().stream()
                .sorted(Map.Entry.comparingByValue(PartitionKey::compareTo))
                .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue, (e1, e2) -> e1, LinkedHashMap::new));
        PartitionKey lastPartitionKey = null;
        String partitionName = null;

        PCellSortedSet mvPartitionRangeMap = PCellSortedSet.of();
        PrimitiveType partitionColPrimType = isConvertToDate ? PrimitiveType.DATE : partitionColumn.getPrimitiveType();
        for (Map.Entry<String, PartitionKey> entry : sortedPartitionLinkMap.entrySet()) {
            // Adapt to the range partitioning method of JDBC Table, the partitionName adopts the name of upperBound
            partitionName = entry.getKey();
            if (lastPartitionKey == null) {
                lastPartitionKey = entry.getValue();
                if (!lastPartitionKey.getKeys().get(0).isMinValue()) {
                    // If partition key is not min value, rewrite it to min value.
                    lastPartitionKey = PartitionKey.createInfinityPartitionKeyWithType(
                            ImmutableList.of(partitionColPrimType), false);
                } else {
                    if (lastPartitionKey.getKeys().get(0).isNullable()) {
                        // If partition key is NULL literal, rewrite it to min value.
                        lastPartitionKey = PartitionKey.createInfinityPartitionKeyWithType(
                                ImmutableList.of(partitionColPrimType), false);
                    } else {
                        lastPartitionKey = isConvertToDate ? convertToDate(entry.getValue()) : entry.getValue();
                    }
                    continue;
                }
            }
            PartitionKey upperBound = isConvertToDate ? convertToDate(entry.getValue()) : entry.getValue();
            putRangeToMvPartitionRangeMapForJDBCTable(mvPartitionRangeMap, partitionName, lastPartitionKey, upperBound);
            lastPartitionKey = upperBound;
        }

        return mvPartitionRangeMap;
    }

    private static void putRangeToMvPartitionRangeMapForJDBCTable(PCellSortedSet mvPartitionRangeMap,
                                                                  String partitionName,
                                                                  PartitionKey lastPartitionKey,
                                                                  PartitionKey upperBound) {
        Preconditions.checkState(!mvPartitionRangeMap.containsName(partitionName));
        mvPartitionRangeMap.add(partitionName, PRangeCell.of(Range.openClosed(lastPartitionKey, upperBound)));
    }
    /**
     * If base table column type is string but partition type is date, we need to convert the string to date
     * @param partitionExpr   PARTITION BY expr
     * @param partitionColumn PARTITION BY referenced column
     * @return
     */
    public static boolean isConvertToDate(Expr partitionExpr, Column partitionColumn) {
        if (!(partitionExpr instanceof FunctionCallExpr)) {
            return false;
        }
        return isConvertToDate(partitionExpr.getType(), partitionColumn.getType());
    }

    /**
     * Check whether convert filter to date type.
     * @param partitionType     : Partition defined type.
     * @param filterType        : Filter type from query.
     * @return: true if convert is needed, false if not.
     */
    public static boolean isConvertToDate(Type partitionType, Type filterType) {
        if (partitionType == null || filterType == null) {
            return false;
        }

        PrimitiveType filterPrimitiveType = filterType.getPrimitiveType();
        PrimitiveType partitionPrimitiveType = partitionType.getPrimitiveType();
        return partitionPrimitiveType.isDateType() && !filterPrimitiveType.isDateType();
    }

    /**
     * Check whether convert partition column filter to date type.
     * @param partitionColumn           : Partition column which is defined in adding partitions.
     * @param partitionColumnFilter     : Partition column filter from query.
     * @return : true if partition column is defined as date type but filter is not date type.
     */
    public static boolean isConvertToDate(Column partitionColumn, PartitionColumnFilter partitionColumnFilter) {
        if (partitionColumnFilter == null || partitionColumn == null) {
            return false;
        }
        Type filterType = partitionColumnFilter.getFilterType();
        if (filterType == null) {
            return false;
        }
        return isConvertToDate(partitionColumn.getType(), filterType);
    }

    /**
     * Convert a string literal expr to a date literal.
     * @param stringLiteral: input string literal to convert.
     * @return             : date literal if string literal can be converted, otherwise throw SemanticException.
     */
    public static LiteralExpr convertToDateLiteral(LiteralExpr stringLiteral) throws SemanticException {
        if (stringLiteral == null) {
            return null;
        }
        if (stringLiteral.isConstantNull()) {
            return NullLiteral.create(DateType.DATE);
        }
        try {
            String dateLiteral = stringLiteral.getStringValue();
            LocalDateTime dateValue = DateUtils.parseStrictDateTime(dateLiteral);
            return new DateLiteral(dateValue, DateType.DATE);
        } catch (Exception e) {
            throw new SemanticException("create string to date literal failed:" +  stringLiteral.getStringValue(), e);
        }
    }

    /**
     * Convert a string type partition key to date type partition key.
     * @param partitionKey : input string partition key to convert.
     * @return             : partition key with date type if input can be converted.
     */
    private static PartitionKey convertToDate(PartitionKey partitionKey) throws SemanticException {
        PartitionKey newPartitionKey = new PartitionKey();
        try {
            LiteralExpr dateLiteral = convertToDateLiteral(partitionKey.getKeys().get(0));
            newPartitionKey.pushColumn(dateLiteral, PrimitiveType.DATE);
            return newPartitionKey;
        } catch (SemanticException e) {
            SemanticException semanticException =
                    new SemanticException("convert string %s to date partition key failed:",
                            partitionKey.getKeys().get(0).getStringValue(), e);
            semanticException.addSuppressed(e);
            throw semanticException;
        }
    }

    private static void putMvPartitionKeyIntoMap(Table table, Column partitionColumn, List<PartitionKey> partitionKeys,
                                                 Map<String, PartitionKey> mvPartitionKeyMap, String partitionValue)
            throws AnalysisException {
        PartitionKey partitionKey = createPartitionKey(
                ImmutableList.of(partitionValue),
                ImmutableList.of(partitionColumn),
                table);
        partitionKeys.add(partitionKey);
        String mvPartitionName = generateMVPartitionName(partitionKey);
        checkNameUnclaimed(mvPartitionName, mvPartitionKeyMap.put(mvPartitionName, partitionKey), partitionKey);
    }

    /**
     * NOTE: Ensure output plist cell's order is the same with partitionColumns.
     */
    public static PCellSortedSet getMVPartitionToCells(Table table,
                                                       List<Column> refPartitionColumns,
                                                       Collection<String> partitionNames)
            throws AnalysisException {
        PCellSortedSet partitionListMap = PCellSortedSet.of();
        List<Column> partitionColumns = getPartitionColumns(table);

        // Get the index of partitionColumn when table has multi partition columns.
        List<Integer> partitionColumnIdxes = Lists.newArrayList();
        for (Column refPartitionColumn : refPartitionColumns) {
            partitionColumnIdxes.add(checkAndGetPartitionColumnIndex(partitionColumns, refPartitionColumn));
        }

        List<PartitionKey> partitionKeys = new ArrayList<>();
        Map<String, PartitionKey> mvPartitionKeyMap = Maps.newHashMap();
        for (String partitionName : partitionNames) {
            List<String> partitionNameValues = toPartitionValues(partitionName);
            PartitionKey partitionKey = createPartitionKey(
                    partitionColumnIdxes.stream().map(partitionNameValues::get).collect(Collectors.toList()),
                    partitionColumnIdxes.stream().map(partitionColumns::get).collect(Collectors.toList()),
                    table);
            partitionKeys.add(partitionKey);
            String mvPartitionName = generateMVPartitionName(partitionKey);
            checkNameUnclaimed(mvPartitionName, mvPartitionKeyMap.put(mvPartitionName, partitionKey), partitionKey);
            List<List<String>> partitionKeyList = generateMVPartitionList(partitionKey);
            partitionListMap.add(PCellWithName.of(mvPartitionName, new PListCell(partitionKeyList)));
        }
        return partitionListMap;
    }

    /**
     * Get MV's partition column indexes in ref base table's partition columns.
     * NOTE:MV's partition columns may not be the same with ref base table's partition columns which may be less than ref base
     * table's partition columns or not in the same order.
     */
    public static List<Integer> getRefBaseTablePartitionColumIndexes(MaterializedView mv,
                                                                     Table refBaseTable) {
        Map<Table, List<Column>> mvRefBaseTablePartitionColumns = mv.getRefBaseTablePartitionColumns();
        if (!mvRefBaseTablePartitionColumns.containsKey(refBaseTable)) {
            return null;
        }
        List<Column> mvRefBaseTablePartitionCols = mvRefBaseTablePartitionColumns.get(refBaseTable);
        if (mvRefBaseTablePartitionCols.size() > refBaseTable.getPartitionColumns().size()) {
            return null;
        }
        List<Column> refBaseTablePartitionColumns = refBaseTable.getPartitionColumns();
        return mvRefBaseTablePartitionCols.stream()
                .map(col -> refBaseTablePartitionColumns.indexOf(col))
                .collect(Collectors.toList());
    }

    /**
     * Return the partition key of the selected partition columns. colIndexes is the index of selected partition columns.
     */
    public static PartitionKey getSelectedPartitionKey(PartitionKey partitionKey,
                                                       List<Integer> colIndexes) {
        if (partitionKey.getKeys().size() <= 1 || colIndexes == null) {
            return partitionKey;
        }
        List<LiteralExpr> newPartitionKeys =
                colIndexes.stream().map(partitionKey.getKeys()::get).collect(Collectors.toList());
        List<PrimitiveType> newPartitionTypes =
                colIndexes.stream().map(partitionKey.getTypes()::get).collect(Collectors.toList());
        return new PartitionKey(newPartitionKeys, newPartitionTypes);
    }

    private static List<List<String>> generateMVPartitionList(PartitionKey partitionKey) {
        List<List<String>> partitionKeyList = Lists.newArrayList();
        List<String> partitionItem = Lists.newArrayList();
        for (LiteralExpr key : partitionKey.getKeys()) {
            partitionItem.add(key.getStringValue());
        }
        partitionKeyList.add(partitionItem);
        return partitionKeyList;
    }

    // return partition name in forms of `col1=value1/col2=value2`
    // if the partition field is explicitly named, use this name without change
    // if the partition field is not identity transform, column name is appended by its transform name (e.g. col1_hour)
    // if all partition fields are no longer active (dropped by partition evolution), return "ICEBERG_DEFAULT_PARTITION"
    public static String convertIcebergPartitionToPartitionName(org.apache.iceberg.Table table, PartitionSpec spec,
                                                                StructProjection partition) {
        StringBuilder sb = new StringBuilder();
        // partition have all active partition types, so we need to get full partition type from table
        Types.StructType partitionType = Partitioning.partitionType(table);

        for (int i = 0; i < partitionType.fields().size(); i++) {
            Types.NestedField field = partitionType.fields().get(i);
            for (PartitionField partitionField : spec.fields()) {
                if (partitionField.fieldId() == field.fieldId()) {
                    // skip inactive partition field
                    if (partitionField.transform().isVoid()) {
                        continue;
                    }
                    org.apache.iceberg.types.Type type = spec.partitionType().fieldType(partitionField.name());
                    sb.append(partitionField.name());
                    sb.append("=");
                    String value = partitionField.transform().toHumanString(type,
                            getPartitionValue(partition, i, type.typeId().javaClass()));
                    sb.append(value);
                    sb.append("/");
                }
            }
        }
        if (!sb.isEmpty()) {
            return sb.substring(0, sb.length() - 1);
        }
        return ICEBERG_DEFAULT_PARTITION;
    }

    public static List<String> getIcebergPartitionValues(PartitionSpec spec,
                                                         StructLike partition,
                                                         boolean existPartitionTransformedEvolution) {
        PartitionData partitionData = (PartitionData) partition;
        List<String> partitionValues = new ArrayList<>();
        for (int i = 0; i < spec.fields().size(); i++) {
            PartitionField partitionField = spec.fields().get(i);
            if ((!partitionField.transform().isIdentity() && existPartitionTransformedEvolution) ||
                    (partitionField.transform().isVoid() && partitionData.get(i) == null)) {
                continue;
            }

            Class<?> clazz = spec.javaClasses()[i];
            String value = null;
            if (getPartitionValue(partitionData, i, clazz) != null) {
                value = partitionField.transform().toHumanString(getPartitionValue(partitionData, i, clazz));
            }

            // currently starrocks date literal only support local datetime
            org.apache.iceberg.types.Type icebergType = spec.schema().findType(partitionField.sourceId());
            if (value != null && partitionField.transform().isIdentity() &&
                    icebergType.equals(Types.TimestampType.withZone())) {
                value = ChronoUnit.MICROS.addTo(Instant.ofEpochSecond(0).atZone(TimeUtils.getTimeZone().toZoneId()),
                        getPartitionValue(partitionData, i, clazz)).toLocalDateTime().toString();
            }

            partitionValues.add(value);
        }

        return partitionValues;
    }

    public static <T> T getPartitionValue(StructLike partition, int position, Class<?> javaClass) {
        return partition.get(position, (Class<T>) javaClass);
    }

    public static LiteralExpr addOffsetForLiteral(LiteralExpr expr, int offset, DateTimeInterval dateTimeInterval)
            throws AnalysisException {
        if (expr instanceof DateLiteral) {
            // If expr is date literal, add offset should consider the date interval
            DateLiteral lowerDate = (DateLiteral) expr;
            if (dateTimeInterval == DateTimeInterval.YEAR) {
                return new DateLiteral(lowerDate.toLocalDateTime().plusYears(offset), expr.getType());
            } else if (dateTimeInterval == DateTimeInterval.MONTH) {
                return new DateLiteral(lowerDate.toLocalDateTime().plusMonths(offset), expr.getType());
            } else if (dateTimeInterval == DateTimeInterval.HOUR) {
                return new DateLiteral(lowerDate.toLocalDateTime().plusHours(offset), expr.getType());
            } else {
                return new DateLiteral(lowerDate.toLocalDateTime().plusDays(offset), expr.getType());
            }
        } else if (expr instanceof IntLiteral) {
            IntLiteral intLiteral = (IntLiteral) expr;
            return new IntLiteral(intLiteral.getLongValue() + offset);
        } else if (expr instanceof MaxLiteral) {
            return MaxLiteral.MAX_VALUE;
        } else {
            return null;
        }
    }

    public static String getSuffixName(String dirPath, String filePath) {
        if (!FeConstants.runningUnitTest) {
            Preconditions.checkArgument(filePath.startsWith(dirPath),
                    "dirPath " + dirPath + " should be prefix of filePath " + filePath);
        }

        //we had checked the startsWith, so just get substring
        String name = filePath.substring(dirPath.length());
        if (name.startsWith("/")) {
            name = name.substring(1);
        }
        return name;
    }

    public static <T> void executeInNewThread(String threadName, Callable<T> callable) {
        FutureTask<T> task = new FutureTask<>(callable);
        Thread thread = new Thread(task);
        thread.setName(threadName);
        thread.setDaemon(true);
        thread.start();
    }

    public static <T> void executeInNewThread(String threadName, Runnable runnable) {
        Thread thread = new Thread(runnable);
        thread.setName(threadName);
        thread.setDaemon(true);
        thread.start();
    }

    public static PartitionDiff getPartitionDiff(Expr partitionExpr,
                                                 PCellSortedSet basePartitionMap,
                                                 PCellSortedSet mvPartitionMap,
                                                 RangePartitionDiffer differ) {
        if (partitionExpr instanceof SlotRef) {
            return SyncPartitionUtils.getRangePartitionDiffOfSlotRef(basePartitionMap, mvPartitionMap, differ);
        } else if (partitionExpr instanceof FunctionCallExpr) {
            FunctionCallExpr functionCallExpr = (FunctionCallExpr) partitionExpr;
            if (functionCallExpr.getFunctionName().equalsIgnoreCase(FunctionSet.DATE_TRUNC) ||
                    functionCallExpr.getFunctionName().equalsIgnoreCase(FunctionSet.STR2DATE)) {
                return SyncPartitionUtils.getRangePartitionDiffOfExpr(basePartitionMap,
                        mvPartitionMap, functionCallExpr, differ);
            } else {
                throw new SemanticException("Materialized view partition function " +
                        functionCallExpr.getFunctionName() +
                        " is not supported yet.", functionCallExpr.getPos());
            }
        } else {
            throw UnsupportedException.unsupportedException("unsupported partition expr:" + partitionExpr);
        }
    }

    public static String getPartitionName(String basePath, String partitionPath) {
        String basePathWithSlash = getPathWithSlash(basePath);
        String partitionPathWithSlash = getPathWithSlash(partitionPath);

        if (basePathWithSlash.equals(partitionPathWithSlash)) {
            return "";
        }

        Preconditions.checkState(partitionPath.startsWith(basePathWithSlash),
                "Can't infer partition name. base path: %s, partition path: %s", basePath, partitionPath);

        partitionPath = partitionPath.endsWith("/") ? partitionPath.substring(0, partitionPath.length() - 1) : partitionPath;
        return partitionPath.substring(basePathWithSlash.length());
    }

    public static String getPathWithSlash(String path) {
        return path.endsWith("/") ? path : path + "/";
    }

    /**
     * Get filtered partition keys based on partition predicate using Hive partition pruning
     * Reuses key logic from OptExternalPartitionPruner
     *
     * @param context         The ConnectContext
     * @param sourceHiveTable The source Hive table
     * @return List of filtered partition keys, or null if no filtering is needed
     */
    public static List<PartitionKey> getFilteredPartitionKeys(ConnectContext context,
                                                              com.starrocks.catalog.Table sourceHiveTable,
                                                              Expr partitionFilter) {
        try {
            List<Column> partitionColumns = sourceHiveTable.getPartitionColumns();

            if (partitionColumns.isEmpty()) {
                LOG.info("Source table is not partitioned, partition filter will be ignored");
                return null;
            }

            // Create column reference mappings for reusing OptExternalPartitionPruner logic
            ColumnRefFactory columnRefFactory = new ColumnRefFactory();
            Map<Column, ColumnRefOperator> columnToColRefMap = new HashMap<>();
            Map<ColumnRefOperator, Column> colRefToColumnMap = new HashMap<>();

            // Create a simple mock operator that provides the necessary interface
            LogicalHiveScanOperator hiveScanOperator = makeSourceTableHiveScanOperator(sourceHiveTable, columnToColRefMap,
                    colRefToColumnMap, columnRefFactory, partitionFilter, context);

            OptExternalPartitionPruner.prunePartitions(OptimizerFactory.initContext(context, columnRefFactory),
                    hiveScanOperator);

            ScanOperatorPredicates scanOperatorPredicates = hiveScanOperator.getScanOperatorPredicates();
            if (!scanOperatorPredicates.getNonPartitionConjuncts().isEmpty() ||
                    !scanOperatorPredicates.getNoEvalPartitionConjuncts().isEmpty()) {
                LOG.warn("Partition filter contains non-partition predicates or can not eval predicates, " +
                                "non-partition predicates: {}, no-eval partition predicates: {}. ",
                        Joiner.on(", ").join(scanOperatorPredicates.getNonPartitionConjuncts()),
                        Joiner.on(", ").join(scanOperatorPredicates.getNoEvalPartitionConjuncts()));
                throw new StarRocksConnectorException("Partition filter contains non-partition predicates or can not eval " +
                        "predicates, only simple partition predicates are supported for partition pruning. " +
                        "Non-partition predicates: %s, no-eval partition predicates: %s",
                        Joiner.on(", ").join(scanOperatorPredicates.getNonPartitionConjuncts()),
                        Joiner.on(", ").join(scanOperatorPredicates.getNoEvalPartitionConjuncts()));
            }

            List<PartitionKey> partitionKeys = Lists.newArrayList();
            scanOperatorPredicates.getSelectedPartitionIds().stream()
                    .map(id -> scanOperatorPredicates.getIdToPartitionKey().get(id))
                    .filter(Objects::nonNull)
                    .forEach(partitionKeys::add);
            LOG.info("Partition pruning selected {} partitions, select partitions : {}", partitionKeys.size(),
                    Joiner.on(", ").join(partitionKeys));

            return partitionKeys;
        } catch (Exception e) {
            LOG.warn("Failed to perform partition pruning, Error: {}", e.getMessage());
            throw new StarRocksConnectorException("Failed to perform partition pruning: %s", e.getMessage(), e);
        }
    }

    private static LogicalHiveScanOperator makeSourceTableHiveScanOperator(com.starrocks.catalog.Table sourceTable,
                                                                           Map<Column, ColumnRefOperator> columnToColRefMap,
                                                                           Map<ColumnRefOperator, Column> colRefToColumnMap,
                                                                           ColumnRefFactory columnRefFactory,
                                                                           Expr whereExpr, ConnectContext context) {
        List<ColumnRefOperator> columnRefOperators = new ArrayList<>();
        for (Column column : sourceTable.getBaseSchema()) {
            ColumnRefOperator columnRef = columnRefFactory.create(column.getName(),
                    column.getType(), column.isAllowNull());
            colRefToColumnMap.put(columnRef, column);
            columnToColRefMap.put(column, columnRef);
            columnRefOperators.add(columnRef);
        }

        ScalarOperator scalarOperator = null;
        if (whereExpr != null) {
            // Create scope with table columns for expression analysis
            TableName sourceTableName = new TableName(sourceTable.getCatalogName(),
                    sourceTable.getCatalogDBName(), sourceTable.getCatalogTableName());
            Scope scope = new Scope(RelationId.anonymous(), new RelationFields(columnRefOperators.stream()
                    .map(col -> new Field(col.getName(), col.getType(), sourceTableName, null))
                    .collect(Collectors.toList())));
            // Analyze the WHERE expression
            ExpressionAnalyzer.analyzeExpression(whereExpr, new AnalyzeState(), scope, context);

            // Create expression mapping for conversion
            ExpressionMapping expressionMapping = new ExpressionMapping(scope, columnRefOperators);

            // Convert Expr to ScalarOperator
            scalarOperator = SqlToScalarOperatorTranslator.translate(whereExpr, expressionMapping, columnRefFactory);
        }
        return new LogicalHiveScanOperator(sourceTable, colRefToColumnMap, columnToColRefMap,
                Operator.DEFAULT_LIMIT, scalarOperator);
    }
}
