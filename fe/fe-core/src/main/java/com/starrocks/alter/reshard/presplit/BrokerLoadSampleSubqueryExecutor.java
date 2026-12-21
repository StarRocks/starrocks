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

package com.starrocks.alter.reshard.presplit;

import com.google.common.annotations.VisibleForTesting;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.TableFunctionTable;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.util.SqlUtils;
import com.starrocks.load.BrokerFileGroup;
import com.starrocks.sql.ast.BrokerDesc;
import com.starrocks.thrift.TBrokerFileStatus;
import com.starrocks.type.ScalarType;
import com.starrocks.type.StringType;
import com.starrocks.type.Type;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

/**
 * Production data-tier {@link SampleSubqueryExecutor} for the Broker Load path.
 * Translates the load's resolved {@link BrokerLoadScanContext} into a FILES
 * property map and delegates the SQL synthesis, BE invocation, and JSON
 * decode to {@link FilesSampleSubqueryExecutor}.
 *
 * <p>The sub-query reads the file-status snapshot the load's pending task
 * resolved — or, past {@code tablet_pre_split_data_tier_scan_byte_limit}, the
 * subset of it {@link DataTierFileSubset} chooses — never a fresh listing:
 * re-globbing here would race with the load's own enumeration and risk planning
 * quantile cuts from a different file set than the one actually loaded.
 *
 * <p>A {@code COLUMNS FROM PATH} declaration is forwarded to FILES as its own
 * {@code columns_from_path} property, so a path-derived column — typically the
 * partition column of a table partitioned by load directory — is a real column
 * of the sub-query's schema and the sampler can project it to attribute samples
 * to partitions.
 *
 * <p>CSV is admitted alongside Parquet and ORC, but it needs one extra step.
 * Parquet and ORC name their own columns, so the sampler's {@code SELECT <key>}
 * and the load's own read both resolve by name and land on the same physical
 * column; the sampler declares exactly the fields it reads, at their target types
 * ({@link #buildPhysicalSchema}). A CSV field has no name: Broker Load maps
 * field <i>i</i> onto the <i>i</i>-th entry of the file group's {@code COLUMNS}
 * list, or — when there is no {@code COLUMNS} list — onto the <i>i</i>-th
 * loadable column of the target's base schema. The sampler pins that same
 * layout by declaring FILES's {@code schema} property, which CSV matches
 * <b>by position</b> with the declared names acting as aliases, and forwards
 * the file group's CSV dialect ({@code csv.column_separator} and friends) so
 * both sides split rows into fields identically. The meta tier stays
 * Parquet/ORC-only ({@link MetaTierFormat}) — a footer is the whole point
 * there — so a CSV load falls through to this tier.
 *
 * <p>The load's column mapping -- its {@code SET} entries, the columns its {@code COLUMNS} lists leave
 * to their defaults, {@code COLUMNS FROM PATH} and its {@code WHERE} clauses -- is resolved once by the
 * hook ({@link BrokerLoadColumnMapping}) and carried in the {@link BrokerLoadScanContext}; this executor
 * never reads it from the file groups. It projects a default-filled key as its constant and a key read
 * from the path as a cast of its path column, and filters the sample with the translated {@code WHERE}.
 *
 * <p>Sources the FILES table function or this sampler cannot honor are
 * rejected with {@link PreSplitSourceUnsupportedException}, which is recorded as
 * {@link SkipReason#UNSUPPORTED_LOAD_SOURCE}; the load proceeds without pre-split. A broken
 * invariant (wrong context type, no {@link BrokerDesc}, no file groups, no files to sample)
 * stays a plain {@link StarRocksException}, recorded as {@link SkipReason#SAMPLE_FAILED}.
 * Rejected shapes include broker-backed loads, missing/disagreeing file-group
 * formats, formats outside Parquet/ORC/CSV, file groups disagreeing on
 * {@code columns_from_path}, file paths or {@code COLUMNS FROM PATH} names FILES
 * would not read as written, broker properties FILES would read as scan options, and three shapes the
 * scan context marks: files one FILES call cannot read as the load does (their formats, or the spelling,
 * name or type of a column), a request none of whose key columns is read from the files, and a key read
 * from the path when only a subset of the files is sampled. CSV adds its own: file groups disagreeing
 * on the positional field layout or on the CSV dialect, a non-ASCII {@code enclose} / {@code escape}
 * byte, and a missing {@code COLUMNS} list with no base schema to fall back on.
 *
 * <p>A generated sort-key or partition column is projected as the expression the scan context carries for
 * it -- its definition over the file columns it reads, each cast to its target type, which is how
 * {@code Load} computes it.
 */
final class BrokerLoadSampleSubqueryExecutor extends FilesSampleSubqueryExecutor {

    private static final String ERROR_PREFIX = "Broker Load data tier ";

    private static final String FORMAT_PARQUET = "parquet";
    private static final String FORMAT_ORC = "orc";
    private static final String FORMAT_CSV = "csv";

    BrokerLoadSampleSubqueryExecutor() {
        super(ERROR_PREFIX);
    }

    @VisibleForTesting
    BrokerLoadSampleSubqueryExecutor(SampleQueryRunner sampleQueryRunner) {
        super(ERROR_PREFIX, sampleQueryRunner);
    }

    /** A decline of a source shape the data tier cannot sample the way the load reads it. */
    private static PreSplitSourceUnsupportedException unsupportedSource(String message) {
        return new PreSplitSourceUnsupportedException(SkipReason.UNSUPPORTED_LOAD_SOURCE, message);
    }

    @Override
    protected Source resolveSource(SampleRequest request) throws StarRocksException {
        BrokerLoadScanContext context = requireBrokerLoadContext(request);
        if (context.dataTierDeclineOrNull() != null) {
            throw unsupportedSource(ERROR_PREFIX + context.dataTierDeclineOrNull());
        }
        BrokerDesc brokerDesc = requireBrokerDesc(context);
        rejectIfBrokerBacked(brokerDesc);
        rejectBrokerPropertiesFilesWouldReadAsScanOptions(brokerDesc);
        rejectRequestReadingNoKeyFromTheFiles(context, request);
        // Resolve the format first; the CSV branch below needs it.
        String format = resolveSharedFormat(context.fileGroups());

        List<String> columnsFromPath = resolveSharedColumnsFromPath(context.fileGroups());
        // The load projects each partition source by its target column name, so a partition source is read
        // from the path exactly when that name is one of the COLUMNS FROM PATH columns, and from a literal when
        // the load fills it with its default.
        List<Column> partitionSources = request.getPartitionSourceColumns();
        PathPartitionValues pathPartitions = PathPartitionValues.of(columnsFromPath, partitionSources);
        Map<String, String> constants = context.targetToConstantSql();
        Map<String, String> expressions = context.targetToExpressionSql();
        DataTierFileSubset files = DataTierFileSubset.choose(collectResolvedFiles(context.fileStatusesPerGroup()),
                pathPartitions,
                DataTierFileSubset.partitionFromFileData(partitionSources, pathPartitions, constants.keySet()),
                /*requireExactFilesPaths=*/ false);
        for (String path : files.paths()) {
            if (!DataTierFileSubset.isExactFilesPath(path)) {
                throw unsupportedSource(ERROR_PREFIX
                        + "a file path is one FILES would not read as written (a ',', a glob character, "
                        + "surrounding whitespace or a ':' in the path part)");
            }
        }

        Map<String, String> filesProperties = buildFilesProperties(
                brokerDesc, String.join(",", files.paths()), format, columnsFromPath);
        if (FORMAT_CSV.equals(format)) {
            appendCsvProperties(filesProperties, context, request);
        } else {
            filesProperties.put(TableFunctionTable.PROPERTY_SCHEMA, buildPhysicalSchema(context, request, columnsFromPath));
        }
        if (files.mode() == DataTierFileSubset.Mode.SUBSET && !context.pathKeyColumns().isEmpty()) {
            throw unsupportedSource(ERROR_PREFIX
                    + "a sampled key is read from the file path " + context.pathKeyColumns()
                    + ", and a subset of the files can miss a path value");
        }
        files.report(ERROR_PREFIX);
        return new Source(filesProperties, files.totalBytes(), context.computeResource(),
                context.wherePredicateSqlOrNull(), fileColumnsByName(request, constants, expressions), constants,
                expressions, files.scannedBytes(), files.partitionSourceBytes(), context.sessionSemantics());
    }

    /**
     * Declines a request none of whose key columns is read from the files: each comes from the path or from a
     * default. Its WHERE does not count, since the optimizer can fold it away ({@code TRUE OR v > 0}), and the
     * scan could then keep no column of the files. Checked per request, because the single-partition pipeline
     * samples each index with a request of its own; a request that fails the check declines the whole load, base
     * index included.
     */
    private static void rejectRequestReadingNoKeyFromTheFiles(BrokerLoadScanContext context, SampleRequest request)
            throws StarRocksException {
        List<String> notReadFromFiles = context.sampledColumnsNotReadFromFiles();
        List<Column> keyColumns = new ArrayList<>(sampledKeyColumns(request));
        keyColumns.addAll(request.getPartitionSourceColumns());
        for (Column column : keyColumns) {
            if (!notReadFromFiles.contains(column.getName().toLowerCase())) {
                return;
            }
        }
        throw unsupportedSource(ERROR_PREFIX + "no key column this sample reads comes from the files");
    }

    /**
     * Projects each rollup's sort key the way the base sort key is projected: by the column's own name,
     * except a generated column, which is projected as the expression the scan context carries for it.
     */
    @Override
    protected List<String> secondaryProjectionIdents(SampleRequest request) throws StarRocksException {
        BrokerLoadScanContext context = requireBrokerLoadContext(request);
        Map<String, String> constants = context.targetToConstantSql();
        Map<String, String> expressions = context.targetToExpressionSql();
        if (constants.isEmpty() && expressions.isEmpty()) {
            return super.secondaryProjectionIdents(request);
        }
        Map<String, String> fileColumns = fileColumnsByName(request, constants, expressions);
        List<String> idents = new ArrayList<>();
        for (SecondaryIndexSpec spec : request.getSecondaryIndexSortKeys()) {
            idents.addAll(filesProjections(spec.sortKey(), fileColumns, constants, expressions));
        }
        return idents;
    }

    /**
     * The FILES column behind each directly projected column: the column's own name, since a Broker Load
     * reads a column by the target's name. Empty -- name identity -- unless a generated column is computed:
     * only then does {@link #filesProjections} need every other projected column mapped explicitly.
     */
    private static Map<String, String> fileColumnsByName(
            SampleRequest request, Map<String, String> constants, Map<String, String> expressions) {
        if (constants.isEmpty() && expressions.isEmpty()) {
            return Map.of();
        }
        List<Column> projected = new ArrayList<>(sampledKeyColumns(request));
        projected.addAll(request.getPartitionSourceColumns());
        Map<String, String> byName = new HashMap<>();
        for (Column column : projected) {
            String targetName = column.getName().toLowerCase();
            if (!constants.containsKey(targetName) && !expressions.containsKey(targetName)) {
                byName.put(targetName, column.getName());
            }
        }
        return byName;
    }

    /**
     * FILES parses its properties without regard to case, and a property it reads as a scan control can
     * replace the file list, the format or the schema this executor writes, or turn the call into a file
     * listing. A broker key that is one of those, or one that differs from another only in letter case
     * (FILES would merge the two, the load keeps both), cannot be sampled faithfully. Only keys are named:
     * a value can be a credential.
     */
    private static void rejectBrokerPropertiesFilesWouldReadAsScanOptions(BrokerDesc brokerDesc)
            throws StarRocksException {
        TreeSet<String> seen = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
        for (String key : brokerDesc.getProperties().keySet()) {
            if (TableFunctionTable.SCAN_CONTROL_PROPERTIES.contains(key)) {
                throw unsupportedSource(ERROR_PREFIX
                        + "broker property '" + key + "' is one FILES reads as a scan option");
            }
            if (!seen.add(key)) {
                throw unsupportedSource(ERROR_PREFIX
                        + "broker properties '" + seen.floor(key) + "' and '" + key
                        + "' differ only in letter case, which FILES would merge into one");
            }
        }
    }

    private static BrokerLoadScanContext requireBrokerLoadContext(SampleRequest request) throws StarRocksException {
        ScanContext scanContext = request.getScanContext();
        if (!(scanContext instanceof BrokerLoadScanContext brokerLoadContext)) {
            throw new StarRocksException(ERROR_PREFIX + "received a "
                    + scanContext.getClass().getSimpleName() + " — wire only the Broker Load load kind here");
        }
        return brokerLoadContext;
    }

    private static BrokerDesc requireBrokerDesc(BrokerLoadScanContext context) throws StarRocksException {
        BrokerDesc brokerDesc = context.brokerDesc();
        if (brokerDesc == null) {
            // BrokerLoadJob's construction requires a BrokerDesc; surface as a
            // clean data tier failure rather than NPE if a future caller violates
            // that invariant.
            throw new StarRocksException(ERROR_PREFIX + "scan context is missing BrokerDesc");
        }
        return brokerDesc;
    }

    private static void rejectIfBrokerBacked(BrokerDesc brokerDesc) throws StarRocksException {
        if (brokerDesc.hasBroker()) {
            throw unsupportedSource(ERROR_PREFIX
                    + "broker-backed sources are not supported — FILES uses FE-local Hadoop "
                    + "access which does not honor the broker's filesystem/auth");
        }
    }

    /**
     * The union of every key column this request will sample: the base sort key plus each visible
     * rollup's own sort key.
     */
    static List<Column> sampledKeyColumns(SampleRequest request) {
        List<Column> sampledKeyColumns = new ArrayList<>(request.getSortKey());
        for (SecondaryIndexSpec secondaryIndex : request.getSecondaryIndexSortKeys()) {
            sampledKeyColumns.addAll(secondaryIndex.sortKey());
        }
        return sampledKeyColumns;
    }

    /**
     * One FILES call takes one {@code columns_from_path} list, so every file group must declare the
     * same one. FILES appends these as real string columns of its inferred schema
     * ({@code TableFunctionTable.getSchemaFromPath}), exactly as Broker Load appends them to the
     * loaded tuple — which is what lets the sampler project a path-derived partition column and
     * attribute samples to partitions.
     */
    private static List<String> resolveSharedColumnsFromPath(List<BrokerFileGroup> fileGroups)
            throws StarRocksException {
        List<String> shared = null;
        for (BrokerFileGroup fileGroup : fileGroups) {
            List<String> columnsFromPath = fileGroup.getColumnsFromPath();
            List<String> declared = columnsFromPath == null ? List.of() : columnsFromPath;
            if (shared == null) {
                shared = declared;
            } else if (!shared.equals(declared)) {
                throw unsupportedSource(ERROR_PREFIX + "file groups disagree on columns_from_path: "
                        + shared + " vs " + declared);
            }
        }
        if (shared == null) {
            return List.of();
        }
        // FILES splits columns_from_path on commas and trims each name, while the load matches each
        // declared name exactly.
        List<String> readBack = new ArrayList<>();
        for (String name : String.join(",", shared).split(",")) {
            readBack.add(name.trim());
        }
        if (!shared.isEmpty() && !readBack.equals(shared)) {
            throw unsupportedSource(ERROR_PREFIX
                    + "a COLUMNS FROM PATH name is one FILES would not read back as declared "
                    + "(a ',' or surrounding whitespace)");
        }
        return shared;
    }

    /**
     * A single FILES call takes one {@code format} property, so every file
     * group must declare the same non-null format. Parquet, ORC and CSV are
     * supported. JSON is rejected because FILES cannot read it at all; Avro,
     * which FILES does read, is simply not wired here yet.
     *
     * <p>A file group with no declared format is rejected rather than inferred
     * from the file extension: Broker Load's own inference ({@code Load.getFormatType})
     * is per file, so one file group can legitimately mix Parquet and CSV files
     * while one FILES call cannot.
     */
    private static String resolveSharedFormat(List<BrokerFileGroup> fileGroups) throws StarRocksException {
        if (fileGroups.isEmpty()) {
            throw new StarRocksException(ERROR_PREFIX + "no file groups in scan context");
        }
        String sharedFormat = null;
        for (BrokerFileGroup fileGroup : fileGroups) {
            String declaredFormat = fileGroup.getFileFormat();
            if (declaredFormat == null) {
                throw unsupportedSource(ERROR_PREFIX
                        + "file group has no declared format (extension inference is not supported by data tier)");
            }
            String normalizedFormat = declaredFormat.toLowerCase(Locale.ROOT);
            if (sharedFormat == null) {
                sharedFormat = normalizedFormat;
            } else if (!sharedFormat.equals(normalizedFormat)) {
                throw unsupportedSource(ERROR_PREFIX + "file groups disagree on format: \""
                        + sharedFormat + "\" vs \"" + normalizedFormat + "\"");
            }
        }
        if (!FORMAT_PARQUET.equals(sharedFormat) && !FORMAT_ORC.equals(sharedFormat)
                && !FORMAT_CSV.equals(sharedFormat)) {
            throw unsupportedSource(ERROR_PREFIX
                    + "format \"" + sharedFormat + "\" is not yet supported (Parquet, ORC and CSV only)");
        }
        return sharedFormat;
    }

    /**
     * Pins the CSV field → column mapping the load will apply, and the dialect it will apply it
     * with, onto the FILES sub-query.
     *
     * <p>{@code schema} carries the positional layout. FILES matches a declared {@code schema}
     * against a CSV file <b>by position</b> — the declared names are pure aliases for the ordinal
     * fields — which is exactly how Broker Load reads CSV ({@code CSVScanner} fills source slot
     * <i>j</i> from field <i>j</i>). Declaring the load's own field list therefore makes the
     * sampler's by-name {@code SELECT <key>} land on the same ordinal the load reads that key
     * from. Declaring it also skips FILES's BE-side schema inference, which would otherwise name
     * the fields {@code $1, $2, ...} and leave the sub-query nothing to select.
     *
     * <p>The dialect properties matter for the same reason: a different separator, enclose,
     * escape, trimming, or header skip splits a row into different fields, so the positions the
     * {@code schema} names would no longer be the positions the load reads.
     */
    private static void appendCsvProperties(
            Map<String, String> filesProperties, BrokerLoadScanContext context, SampleRequest request)
            throws StarRocksException {
        List<String> fileFieldNames = resolveSharedCsvFileFields(context);
        filesProperties.put(TableFunctionTable.PROPERTY_SCHEMA, buildCsvSchema(fileFieldNames,
                projectedColumnsByName(request, context.generatedColumnInputs(), context.whereInputColumns())));
        appendCsvDialect(filesProperties, resolveSharedCsvDialect(context.fileGroups()));
    }

    /**
     * The one positional field layout every file group must share, since one FILES call takes one
     * {@code schema}. A group's layout is its {@code COLUMNS} list when it has one, and the
     * target's default layout otherwise; comparison is case-insensitive because Broker Load's own
     * column names are.
     *
     * <p>Note this is the {@code COLUMNS} list only, never the {@code COLUMNS FROM PATH} names:
     * Broker Load appends path columns after the file's fields, and so does FILES
     * ({@code getSchemaFromPath} runs after the declared schema), so they stay out of the
     * positional list on both sides and are carried by {@code columns_from_path} instead.
     */
    private static List<String> resolveSharedCsvFileFields(BrokerLoadScanContext context)
            throws StarRocksException {
        List<String> shared = null;
        for (BrokerFileGroup fileGroup : context.fileGroups()) {
            List<String> declared = fileGroup.getFileFieldNames();
            // Absent reads as null from a DataDescription-built group and as an empty list from a
            // TableFunctionTable-built one; both mean "no COLUMNS list", so both take the default.
            List<String> layout = declared != null && !declared.isEmpty()
                    ? declared
                    : defaultCsvFileFields(context.targetBaseSchema());
            if (shared == null) {
                shared = layout;
            } else if (!namesEqualIgnoringCase(shared, layout)) {
                throw unsupportedSource(ERROR_PREFIX + "CSV file groups disagree on their column layout: "
                        + shared + " vs " + layout + "; one FILES call declares one positional schema");
            }
        }
        return shared;
    }

    /**
     * The layout Broker Load derives for a file group that declares no {@code COLUMNS} list:
     * {@code Load.initColumns} walks the target's base schema and makes one source field per
     * column, skipping generated and auto-increment columns because neither is read from the
     * file. The CSV scanner then fills those source slots in order, so this list is the file's
     * field order.
     */
    private static List<String> defaultCsvFileFields(List<Column> targetBaseSchema) throws StarRocksException {
        List<String> fileFieldNames = new ArrayList<>();
        for (Column column : targetBaseSchema) {
            if (!column.isGeneratedColumn() && !column.isAutoIncrement()) {
                fileFieldNames.add(column.getName());
            }
        }
        if (fileFieldNames.isEmpty()) {
            throw new StarRocksException(ERROR_PREFIX + "CSV file group declares no COLUMNS list and the scan "
                    + "context carries no target base schema, so its positional field layout is unknown");
        }
        return fileFieldNames;
    }

    /**
     * Renders the FILES {@code schema} string for a positional field layout.
     *
     * <p>A field the sub-query projects is declared with the target column's own name and type,
     * so the projection's identifier matches the declared alias exactly and the BE performs the
     * same text → value conversion the load performs on that slot. Every other field only has to
     * hold its position, so it is declared {@code VARCHAR(65533)}: a string always parses, which
     * keeps a column the sampler never looks at from failing the sub-query.
     */
    private static String buildCsvSchema(List<String> fileFieldNames, Map<String, Column> projectedColumnsByName) {
        StringBuilder schema = new StringBuilder();
        for (String fileFieldName : fileFieldNames) {
            if (schema.length() > 0) {
                schema.append(", ");
            }
            Column projected = projectedColumnsByName.get(fileFieldName);
            String declaredName = projected == null ? fileFieldName : projected.getName();
            String declaredType = projected == null
                    ? StringType.DEFAULT_STRING.toSql()
                    : declaredTypeSql(projected.getType());
            schema.append(SqlUtils.getIdentSql(declaredName)).append(' ').append(declaredType);
        }
        return schema.toString();
    }

    /**
     * A column type as the FILES {@code schema} grammar should read it back. {@code toSql()} emits
     * a bare {@code varchar} / {@code char} for a type whose length was never set, and the schema
     * parser then defaults that to length 1 — which would truncate every sampled value to one
     * character. Widen those to the default string length instead; the sample is decoded against
     * the target column's real type either way.
     */
    private static String declaredTypeSql(Type type) {
        if (type.isScalarType()) {
            ScalarType scalarType = (ScalarType) type;
            if (scalarType.getPrimitiveType().isStringType() && scalarType.getLength() <= 0) {
                return StringType.DEFAULT_STRING.toSql();
            }
        }
        return type.toSql();
    }

    /**
     * Every column the sampling SELECT reads from the file -- the sampled keys, the partition sources, the
     * columns a sampled generated column is computed from, and the file columns the WHERE reads.
     */
    private static Map<String, Column> projectedColumnsByName(SampleRequest request, List<Column> generatedColumnInputs,
                                                              List<Column> whereInputColumns) {
        Map<String, Column> byName = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        for (Column column : sampledKeyColumns(request)) {
            byName.putIfAbsent(column.getName(), column);
        }
        for (Column column : request.getPartitionSourceColumns()) {
            byName.putIfAbsent(column.getName(), column);
        }
        for (Column column : generatedColumnInputs) {
            byName.putIfAbsent(column.getName(), column);
        }
        for (Column column : whereInputColumns) {
            byName.putIfAbsent(column.getName(), column);
        }
        return byName;
    }

    /**
     * The FILES {@code schema} of a Parquet or ORC sample: exactly the file fields it reads, each at its
     * target column's type, so the scanner converts a native value the way it does for the load. A column the
     * load fills with its default or computes is no file field, and neither is a {@code COLUMNS FROM PATH}
     * name, even when the file also holds a field of that name: FILES appends the path columns itself, and
     * would reject a name it sees twice. Parquet and ORC look a field up by its exact name, so each one is
     * declared as the load spells it: as the first file group's {@code COLUMNS} entry names it (file groups
     * that spell it differently already stopped the data tier), else by the column's own name.
     */
    private static String buildPhysicalSchema(BrokerLoadScanContext context, SampleRequest request,
                                              List<String> columnsFromPath) {
        Set<String> notFileFields = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
        notFileFields.addAll(context.targetToConstantSql().keySet());
        notFileFields.addAll(context.targetToExpressionSql().keySet());
        notFileFields.addAll(columnsFromPath);
        BrokerLoadColumnMapping.GroupColumns firstGroup = BrokerLoadColumnMapping.GroupColumns.of(context.fileGroups().get(0));
        StringBuilder schema = new StringBuilder();
        for (Column column : projectedColumnsByName(
                request, context.generatedColumnInputs(), context.whereInputColumns()).values()) {
            if (notFileFields.contains(column.getName())) {
                continue;
            }
            if (schema.length() > 0) {
                schema.append(", ");
            }
            schema.append(SqlUtils.getIdentSql(firstGroup.fileSpellingOf(column))).append(' ')
                    .append(declaredTypeSql(column.getType()));
        }
        return schema.toString();
    }

    /** The CSV parsing options of one file group, compared as a unit across groups. */
    private record CsvDialect(String columnSeparator, String rowDelimiter, byte enclose, byte escape,
                              long skipHeader, boolean trimSpace) {
        static CsvDialect of(BrokerFileGroup fileGroup) {
            return new CsvDialect(fileGroup.getColumnSeparator(), fileGroup.getRowDelimiter(),
                    fileGroup.getEnclose(), fileGroup.getEscape(),
                    fileGroup.getSkipHeader(), fileGroup.isTrimspace());
        }
    }

    /** One FILES call parses every file the same way, so every file group must agree. */
    private static CsvDialect resolveSharedCsvDialect(List<BrokerFileGroup> fileGroups) throws StarRocksException {
        CsvDialect shared = null;
        for (BrokerFileGroup fileGroup : fileGroups) {
            CsvDialect dialect = CsvDialect.of(fileGroup);
            if (shared == null) {
                shared = dialect;
            } else if (!shared.equals(dialect)) {
                throw unsupportedSource(ERROR_PREFIX + "CSV file groups disagree on parsing options: "
                        + shared + " vs " + dialect);
            }
        }
        return shared;
    }

    /**
     * Writes the dialect onto the FILES property map. An option left at Broker Load's default is
     * omitted: FILES defaults {@code csv.column_separator} to {@code \t} and
     * {@code csv.row_delimiter} to {@code \n} too, and the remaining options default to "off" on
     * both sides. Delimiters pass through as strings — {@code TableFunctionTable} re-runs
     * {@code Delimiter.convertDelimiter} on them, which is a no-op for an already-decoded
     * delimiter (the same round trip {@code BrokerFileGroup(TableFunctionTable, ...)} makes in the
     * other direction).
     */
    private static void appendCsvDialect(Map<String, String> filesProperties, CsvDialect dialect)
            throws StarRocksException {
        if (dialect.columnSeparator() != null) {
            filesProperties.put(TableFunctionTable.PROPERTY_CSV_COLUMN_SEPARATOR, dialect.columnSeparator());
        }
        if (dialect.rowDelimiter() != null) {
            filesProperties.put(TableFunctionTable.PROPERTY_CSV_ROW_DELIMITER, dialect.rowDelimiter());
        }
        if (dialect.enclose() != 0) {
            filesProperties.put(TableFunctionTable.PROPERTY_CSV_ENCLOSE,
                    asFilesOptionByte(dialect.enclose(), "enclose"));
        }
        if (dialect.escape() != 0) {
            filesProperties.put(TableFunctionTable.PROPERTY_CSV_ESCAPE,
                    asFilesOptionByte(dialect.escape(), "escape"));
        }
        if (dialect.skipHeader() != 0) {
            filesProperties.put(TableFunctionTable.PROPERTY_CSV_SKIP_HEADER, Long.toString(dialect.skipHeader()));
        }
        if (dialect.trimSpace()) {
            filesProperties.put(TableFunctionTable.PROPERTY_CSV_TRIM_SPACE, "true");
        }
    }

    /**
     * Broker Load holds {@code enclose} / {@code escape} as a raw byte while FILES takes them as a
     * string and reads back its first byte. The two agree for ASCII and only for ASCII: a high
     * byte would be re-encoded as a two-byte UTF-8 sequence and FILES would read the lead byte
     * instead, silently splitting fields differently from the load.
     */
    private static String asFilesOptionByte(byte optionByte, String optionName) throws StarRocksException {
        if (optionByte < 0) {
            throw unsupportedSource(String.format(
                    "%sCSV %s byte 0x%02x is outside ASCII and cannot be forwarded to FILES unchanged",
                    ERROR_PREFIX, optionName, optionByte & 0xFF));
        }
        return String.valueOf((char) optionByte);
    }

    private static boolean namesEqualIgnoringCase(List<String> left, List<String> right) {
        if (left.size() != right.size()) {
            return false;
        }
        for (int index = 0; index < left.size(); index++) {
            if (!left.get(index).equalsIgnoreCase(right.get(index))) {
                return false;
            }
        }
        return true;
    }

    /**
     * Walks the load's resolved file-status snapshot, dropping directory entries and returning the
     * files.
     */
    private static List<TBrokerFileStatus> collectResolvedFiles(
            List<List<TBrokerFileStatus>> fileStatusesPerGroup) throws StarRocksException {
        List<TBrokerFileStatus> files = new ArrayList<>();
        for (List<TBrokerFileStatus> filesInGroup : fileStatusesPerGroup) {
            for (TBrokerFileStatus fileStatus : filesInGroup) {
                if (fileStatus.isDir) {
                    continue;
                }
                files.add(fileStatus);
            }
        }
        if (files.isEmpty()) {
            throw new StarRocksException(ERROR_PREFIX + "no files to sample (all entries were directories or empty)");
        }
        return files;
    }

    /**
     * Broker properties (e.g. {@code fs.s3a.access.key}) pass through verbatim
     * — FILES and Broker Load share the same Hadoop {@code FileSystem}
     * configuration surface. None of them can be read as a FILES scan control
     * ({@link #rejectBrokerPropertiesFilesWouldReadAsScanOptions}, checked in
     * {@link #resolveSource}), so the keys put here are the only ones FILES reads.
     */
    private static Map<String, String> buildFilesProperties(
            BrokerDesc brokerDesc, String commaSeparatedPaths, String format, List<String> columnsFromPath) {
        Map<String, String> filesProperties = new LinkedHashMap<>(brokerDesc.getProperties());
        filesProperties.put(TableFunctionTable.PROPERTY_PATH, commaSeparatedPaths);
        filesProperties.put(TableFunctionTable.PROPERTY_FORMAT, format);
        if (!columnsFromPath.isEmpty()) {
            // Mirrors the load's own COLUMNS FROM PATH so the sub-query can select a path-derived
            // column (typically the partition column) by name.
            filesProperties.put(TableFunctionTable.PROPERTY_COLUMNS_FROM_PATH,
                    String.join(",", columnsFromPath));
        }
        return filesProperties;
    }
}
