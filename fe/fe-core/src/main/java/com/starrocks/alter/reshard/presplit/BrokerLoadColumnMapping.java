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

import com.google.common.base.Predicate;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.ColumnId;
import com.starrocks.common.util.SqlUtils;
import com.starrocks.load.BrokerFileGroup;
import com.starrocks.load.Load;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.SqlModeHelper;
import com.starrocks.sql.ast.AggregateType;
import com.starrocks.sql.ast.ImportColumnDesc;
import com.starrocks.sql.ast.expression.BetweenPredicate;
import com.starrocks.sql.ast.expression.BinaryPredicate;
import com.starrocks.sql.ast.expression.BoolLiteral;
import com.starrocks.sql.ast.expression.CastExpr;
import com.starrocks.sql.ast.expression.CompoundPredicate;
import com.starrocks.sql.ast.expression.DecimalLiteral;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.ExprSubstitutionMap;
import com.starrocks.sql.ast.expression.ExprSubstitutionVisitor;
import com.starrocks.sql.ast.expression.FloatLiteral;
import com.starrocks.sql.ast.expression.FunctionCallExpr;
import com.starrocks.sql.ast.expression.InPredicate;
import com.starrocks.sql.ast.expression.IntLiteral;
import com.starrocks.sql.ast.expression.IsNullPredicate;
import com.starrocks.sql.ast.expression.LargeInPredicate;
import com.starrocks.sql.ast.expression.LargeIntLiteral;
import com.starrocks.sql.ast.expression.LiteralExpr;
import com.starrocks.sql.ast.expression.NullLiteral;
import com.starrocks.sql.ast.expression.SlotRef;
import com.starrocks.sql.ast.expression.StringLiteral;
import com.starrocks.sql.ast.expression.TypeDef;
import com.starrocks.sql.parser.SqlParser;
import com.starrocks.thrift.TBrokerFileStatus;
import com.starrocks.thrift.TFileFormatType;
import com.starrocks.type.ArrayType;
import com.starrocks.type.MapType;
import com.starrocks.type.StringType;
import com.starrocks.type.Type;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.BooleanSupplier;
import java.util.function.IntSupplier;
import java.util.function.Supplier;

/**
 * Decides, from the COLUMNS lists, SET entries, COLUMNS FROM PATH and WHERE clauses of the file groups one Broker Load
 * writes into a range-distributed table, whether the sampler can reproduce the key values the load writes, and how.
 *
 * <p>Each group feeds a column in one of four ways ({@link Feed}), as {@code Load.initColumns} reads it. A sampled
 * column the sampler cannot feed the way the load does, or a WHERE whose rows the sample cannot select the way the load
 * does, declines the whole pre-split ({@link Declined}). Otherwise {@link Resolved} carries the constant of each
 * default-filled sampled column, the path column each path-derived key column is projected from, the WHERE translated
 * onto the columns FILES exposes, and the shapes only the data tier's single FILES call cannot read as the load does.
 */
final class BrokerLoadColumnMapping {

    private static final Logger LOG = LogManager.getLogger(BrokerLoadColumnMapping.class);

    /**
     * The literals the sampler parses back from their rendered SQL as themselves, matched by exact class. A binary
     * literal renders as a plain string, which the sampler reads back as a string. A DATE or DATETIME literal renders
     * with its keyword and reads back as itself, but is not admitted yet.
     */
    private static final Set<Class<?>> LITERALS_READ_BACK_AS_THEMSELVES = Set.of(IntLiteral.class,
            LargeIntLiteral.class, StringLiteral.class, BoolLiteral.class, NullLiteral.class, DecimalLiteral.class,
            FloatLiteral.class);

    private BrokerLoadColumnMapping() {
    }

    sealed interface Result permits Resolved, Declined {
    }

    /**
     * Keys are lower-cased target column names; the expression SQL is a FILES column identifier.
     * {@code whereInputColumns}: the target columns the WHERE reads from a file field, which the
     * executor declares at their own type. {@code pathKeyColumns}: lower-cased path column names
     * that force a scan of every file: a raw path value is no destination partition, and a file subset
     * can leave a small directory out. {@code dataTierDeclineOrNull}: why the data tier cannot read the
     * files as the load does (format, spelling, name or type), or null; the meta tier, which reads every
     * file with its own reader, ignores it. {@code sampledColumnsNotReadFromFiles}: lower-cased names of
     * the sampled columns no group reads from the files, which the executor checks per sample request.
     */
    record Resolved(String wherePredicateSqlOrNull, Map<String, String> targetToConstantSql,
                    Map<String, String> targetToExpressionSql, List<Column> whereInputColumns,
                    List<String> pathKeyColumns, String dataTierDeclineOrNull,
                    List<String> sampledColumnsNotReadFromFiles) implements Result {
    }

    /** {@code column} is null for a WHERE or a whole-source decline. */
    record Declined(SkipReason reason, Column column, String detail) implements Result {

        /** Records the skip in the eligibility metric, the FE log and the load's PreSplit profile. */
        void record(String tableName) {
            if (column != null) {
                new InsertSelectSourceColumns.Unsampleable(column, reason, detail).record(tableName);
                return;
            }
            PreSplitMetrics.recordEligibilitySkip(reason);
            LOG.info("Sample-Based Tablet Pre-Split: Broker Load into table {} {}; skipping pre-split",
                    tableName, detail);
            PreSplitProfile.recordOutcome("SKIPPED: " + reason);
        }
    }

    /** How one file group feeds a target column. */
    private enum Feed {
        /** A SET entry computes it. The load applies SET entries last, so this wins over a bare entry. */
        SET,
        /** A COLUMNS FROM PATH name: the value is taken from the directory name. */
        PATH,
        /** A file field: a bare entry names it, or the group has no bare entry and reads it by its own name. */
        FILE,
        /** Not loaded: the load writes the column's default. */
        DEFAULT
    }

    /** The reader the load picks for a file. */
    private enum FormatClass {
        CSV, PARQUET, ORC, UNSUPPORTED
    }

    /**
     * One file group's column list: the SET targets, the columns its SET expressions read, its COLUMNS FROM PATH names
     * and its bare entries, each name as written. Every name matches a column as the load matches it, by
     * {@link String#CASE_INSENSITIVE_ORDER}.
     */
    record GroupColumns(Set<String> setTargets, Set<String> setReads, Map<String, String> pathNames,
                        Map<String, String> bareNames) {

        static GroupColumns of(BrokerFileGroup fileGroup) {
            Set<String> setTargets = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
            Set<String> setReads = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
            Map<String, String> bareNames = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
            List<ImportColumnDesc> entries = fileGroup.getColumnExprList();
            for (ImportColumnDesc entry : entries == null ? List.<ImportColumnDesc>of() : entries) {
                if (entry.isColumn()) {
                    // COLUMNS FROM PATH names are bare entries too, after the file fields.
                    bareNames.putIfAbsent(entry.getColumnName(), entry.getColumnName());
                    continue;
                }
                setTargets.add(entry.getColumnName());
                List<SlotRef> slots = new ArrayList<>();
                entry.getExpr().collect(SlotRef.class, slots);
                for (SlotRef slot : slots) {
                    setReads.add(slot.getColumnName());
                }
            }
            Map<String, String> pathNames = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
            List<String> columnsFromPath = fileGroup.getColumnsFromPath();
            for (String name : columnsFromPath == null ? List.<String>of() : columnsFromPath) {
                pathNames.putIfAbsent(name, name);
            }
            return new GroupColumns(setTargets, setReads, pathNames, bareNames);
        }

        Feed feedOf(Column column) {
            String name = column.getName();
            if (setTargets.contains(name)) {
                return Feed.SET;
            }
            if (pathNames.containsKey(name)) {
                return Feed.PATH;
            }
            // A list with no bare entry names no file field, so the load reads every column by its own name, except a
            // generated or an auto-increment one.
            if (bareNames.containsKey(name)
                    || (bareNames.isEmpty() && !column.isGeneratedColumn() && !column.isAutoIncrement())) {
                return Feed.FILE;
            }
            return Feed.DEFAULT;
        }

        /** The name this group reads a file-fed column by: its bare entry as written, or the column's own name. */
        String fileSpellingOf(Column column) {
            return bareNames.getOrDefault(column.getName(), column.getName());
        }
    }

    /** The data tier's view of the files: why one FILES call cannot read them as the load does, or whether CSV. */
    private record EffectiveFormat(String declineOrNull, boolean csv) {
    }

    /** The WHERE clauses translated onto the FILES columns and rendered, or why the sampler cannot apply them. */
    private record TranslatedWhere(String sqlOrNull, List<Column> inputColumns, String declineOrNull) {

        static TranslatedWhere declined(String why) {
            return new TranslatedWhere(null, List.of(), why);
        }
    }

    /**
     * Resolves the column mapping of one hook call's file groups.
     *
     * @param fileStatuses                     the resolved files of each group, parallel to {@code fileGroups}
     * @param generatedColumnInputs            the columns the sampled generated columns read
     * @param generatedColumnReads             the columns any generated column of the table reads, as
     *                                         {@link #readsOfGeneratedColumns} gives them; asked only when a data
     *                                         description has a WHERE
     * @param identityPartitioned              whether each partition holds a single value of every partition column;
     *                                         asked only when a partition column is read from the path
     * @param partialUpdate                    whether the load keeps the stored value of a column it does not load
     * @param context                          the session the WHERE is analyzed in
     * @param sampleSqlMode                    the sql_mode the sample session parses the rendered WHERE in
     * @param samplerLargeInPredicateThreshold the IN-list length from which the sample session parses a large IN
     *                                         predicate; asked only when the WHERE holds an IN list
     */
    static Result resolve(List<BrokerFileGroup> fileGroups, List<List<TBrokerFileStatus>> fileStatuses,
                          List<Column> targetBaseSchema, List<Column> sortKeyColumns,
                          List<SecondaryIndexSpec> secondaryIndexSpecs, List<Column> partitionColumns,
                          List<Column> generatedColumnInputs, Supplier<Set<String>> generatedColumnReads,
                          BooleanSupplier identityPartitioned,
                          boolean partialUpdate, ConnectContext context, long sampleSqlMode,
                          IntSupplier samplerLargeInPredicateThreshold) {
        // The sample keys what it projects by lower-cased name, which must tell apart every column the load does.
        Map<String, Column> byLowerName = new HashMap<>();
        for (Column column : targetBaseSchema) {
            Column other = byLowerName.putIfAbsent(lowerName(column), column);
            if (other != null) {
                return new Declined(SkipReason.UNSUPPORTED_SAMPLED_PROJECTION, column,
                        "lower-cases to the same name as column \"" + other.getName() + "\", which the sample "
                                + "cannot tell apart");
            }
        }
        List<GroupColumns> groups = fileGroups.stream().map(GroupColumns::of).toList();
        Map<String, Column> schemaByName = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        targetBaseSchema.forEach(column -> schemaByName.putIfAbsent(column.getName(), column));
        List<Column> sampledColumns = distinctByName(
                InsertSelectSourceColumns.sampledColumns(sortKeyColumns, partitionColumns, secondaryIndexSpecs));
        List<Column> nonGeneratedSampled = sampledColumns.stream().filter(column -> !column.isGeneratedColumn()).toList();
        Set<String> keyNames = lowerNames(InsertSelectSourceColumns.sampledColumns(sortKeyColumns, List.of(),
                secondaryIndexSpecs));
        Set<String> partitionNames = lowerNames(partitionColumns);

        // Shapes that only stop one FILES call from reading the files as the load does. The steps below still run:
        // a decline that holds for every tier wins over these.
        EffectiveFormat format = effectiveFormat(fileGroups, fileStatuses);
        String dataTierDecline = format.declineOrNull();
        if (dataTierDecline == null) {
            dataTierDecline = fileFedNameTheSampleCannotSpell(targetBaseSchema, groups);
        }

        // The load reads a column a SET expression reads as text, and the sampler would read it at its own type.
        Set<String> setReads = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
        groups.forEach(group -> setReads.addAll(group.setReads()));
        for (Column column : concat(nonGeneratedSampled, generatedColumnInputs)) {
            if (setReads.contains(column.getName())) {
                return new Declined(SkipReason.UNSUPPORTED_SAMPLED_PROJECTION, column,
                        "is read by a SET expression, which the load reads as text and the sampler at its own type");
            }
        }

        Map<String, String> constants = new LinkedHashMap<>();
        Map<String, String> expressions = new LinkedHashMap<>();
        Set<String> pathKeyColumns = new LinkedHashSet<>();
        for (Column column : nonGeneratedSampled) {
            String name = lowerName(column);
            Set<Feed> feeds = feedsOf(column, groups);
            if (feeds.contains(Feed.SET)) {
                return new Declined(SkipReason.UNSUPPORTED_SAMPLED_PROJECTION, column, "is computed by a SET expression");
            }
            if (feeds.contains(Feed.DEFAULT) && feeds.size() > 1) {
                return new Declined(SkipReason.UNSUPPORTED_SAMPLED_PROJECTION, column,
                        "is loaded by one data description and default-filled by another, which one sample cannot "
                        + "project");
            }
            if (feeds.contains(Feed.PATH)) {
                // A partition-only path column is read from the path as the partition value.
                if (keyNames.contains(name)) {
                    expressions.put(name, SqlUtils.getIdentSql(pathNameOf(column, groups)));
                    pathKeyColumns.add(name);
                }
            } else if (feeds.contains(Feed.DEFAULT)) {
                Declined declined = projectDefault(column, partitionNames.contains(name), partialUpdate, constants);
                if (declined != null) {
                    return declined;
                }
            }
        }
        for (Column input : generatedColumnInputs) {
            if (pathNameOf(input, groups) != null) {
                pathKeyColumns.add(lowerName(input));
            }
        }
        if (pathKeyColumns.stream().anyMatch(partitionNames::contains) && identityPartitioned.getAsBoolean()) {
            pathKeyColumns.removeAll(partitionNames);
        }

        // A WHERE on a column some generated column reads is declined; a sampled key such a column feeds is still read
        // at the key's own type.
        Set<String> generatedReads = fileGroups.stream().anyMatch(fileGroup -> fileGroup.getWhereExpr() != null)
                ? generatedColumnReads.get() : Set.of();
        TranslatedWhere where = translateWhere(fileGroups, groups, schemaByName, setReads, generatedReads, context,
                sampleSqlMode, samplerLargeInPredicateThreshold);
        if (where.declineOrNull() != null) {
            return new Declined(SkipReason.UNSUPPORTED_LOAD_FILTER, null, where.declineOrNull());
        }

        // The columns a FILES schema may declare.
        List<Column> declarable = distinctByName(concat(concat(nonGeneratedSampled, generatedColumnInputs),
                where.inputColumns()));
        if (dataTierDecline == null) {
            dataTierDecline = columnSpelledDifferently(declarable, groups, format.csv());
        }
        if (dataTierDecline == null) {
            dataTierDecline = columnTypeThatReadsBackDifferently(declarable);
        }
        return new Resolved(where.sqlOrNull(), Map.copyOf(constants), Map.copyOf(expressions), where.inputColumns(),
                List.copyOf(pathKeyColumns), dataTierDecline,
                sampledColumnsNotReadFromFiles(sampledColumns, targetBaseSchema, schemaByName, groups));
    }

    /**
     * Classifies the reader the load picks for each resolved file ({@code Load.getFormatType}: a declared Parquet or
     * ORC wins, a declared CSV falls back to the file extension, as does a group with no declared format). A group
     * that resolves no file counts as its declared format. Files of more than one class, a class the sampler does not
     * read, or a file whose class is not its group's declared one decline the data tier; no file at all declines
     * nothing.
     */
    private static EffectiveFormat effectiveFormat(List<BrokerFileGroup> fileGroups,
                                                   List<List<TBrokerFileStatus>> fileStatuses) {
        Set<FormatClass> classes = EnumSet.noneOf(FormatClass.class);
        for (int index = 0; index < fileGroups.size(); index++) {
            String declared = fileGroups.get(index).getFileFormat();
            FormatClass declaredClass = declared == null ? null : declaredClassOf(declared);
            boolean resolvedAFile = false;
            List<TBrokerFileStatus> files = fileStatuses.get(index);
            for (TBrokerFileStatus file : files == null ? List.<TBrokerFileStatus>of() : files) {
                if (file.isDir) {
                    continue;
                }
                resolvedAFile = true;
                FormatClass fileClass = classOf(Load.getFormatType(declared, file.path));
                if (declaredClass != null && fileClass != declaredClass) {
                    return new EffectiveFormat("the load reads a file of a data description declared as \"" + declared
                            + "\" as " + fileClass, false);
                }
                classes.add(fileClass);
            }
            if (!resolvedAFile && declaredClass != null) {
                classes.add(declaredClass);
            }
        }
        if (classes.contains(FormatClass.UNSUPPORTED)) {
            return new EffectiveFormat("the load reads a file in a format the sampler does not read "
                    + "(Parquet, ORC and CSV only)", false);
        }
        if (classes.size() > 1) {
            return new EffectiveFormat("the load reads its files in more than one format " + classes
                    + ", and one FILES call reads one", false);
        }
        return new EffectiveFormat(null, classes.contains(FormatClass.CSV));
    }

    private static FormatClass declaredClassOf(String declaredFormat) {
        return switch (declaredFormat.toLowerCase(Locale.ROOT)) {
            case "parquet" -> FormatClass.PARQUET;
            case "orc" -> FormatClass.ORC;
            case "csv" -> FormatClass.CSV;
            default -> FormatClass.UNSUPPORTED;
        };
    }

    private static FormatClass classOf(TFileFormatType formatType) {
        if (formatType == TFileFormatType.FORMAT_PARQUET) {
            return FormatClass.PARQUET;
        }
        if (formatType == TFileFormatType.FORMAT_ORC) {
            return FormatClass.ORC;
        }
        return formatType.name().startsWith("FORMAT_CSV_") ? FormatClass.CSV : FormatClass.UNSUPPORTED;
    }

    /**
     * A column read from the files under a name the sample SQL cannot spell. Bare entries, path names and WHERE names
     * are parsed and cannot hold a backtick, so only a group with no bare entry, which reads such a column by its own
     * name, gets here.
     */
    private static String fileFedNameTheSampleCannotSpell(List<Column> targetBaseSchema, List<GroupColumns> groups) {
        for (Column column : targetBaseSchema) {
            if (SamplingPredicateGate.readsBackAsAnotherName(column.getName()) && fileFed(column, groups)) {
                return "column \"" + column.getName() + "\" is read from the files under a name the sample SQL "
                        + "cannot spell";
            }
        }
        return null;
    }

    /**
     * Projects a sampled column no group loads as the default the load writes, a constant; {@code null} once
     * projected, or the decline when the sampler cannot reproduce it.
     */
    private static Declined projectDefault(Column column, boolean partitionColumn, boolean partialUpdate,
                                           Map<String, String> constants) {
        if (partialUpdate) {
            return new Declined(SkipReason.UNSUPPORTED_SAMPLED_PROJECTION, column,
                    "is not loaded, and a partial update keeps each row's stored value");
        }
        if (column.isAutoIncrement()) {
            return new Declined(SkipReason.UNSUPPORTED_SAMPLED_PROJECTION, column,
                    "is an auto-increment column the load assigns");
        }
        Column.DefaultValueType defaultType = column.getDefaultValueType();
        if (defaultType == Column.DefaultValueType.CONST && column.getDefaultExpr() == null) {
            // The load writes this value as a string literal cast to the column type.
            constants.put(lowerName(column), SamplingPredicateGate.toSql(new StringLiteral(column.getDefaultValue())));
            return null;
        }
        if (defaultType != Column.DefaultValueType.NULL) {
            return new Declined(SkipReason.UNSUPPORTED_SAMPLED_PROJECTION, column,
                    "is not loaded and has a default expression the sampler cannot reproduce");
        }
        if (!column.isAllowNull()) {
            return new Declined(SkipReason.SOURCE_MISSING_SAMPLED_COLUMN, column, "is not loaded and has no default");
        }
        if (partitionColumn) {
            // Every sampled row would carry a NULL partition value, which the grouper drops.
            return new Declined(SkipReason.UNSUPPORTED_SAMPLED_PROJECTION, column,
                    "is a partition column the load fills with NULL");
        }
        constants.put(lowerName(column), "NULL");
        return null;
    }

    /**
     * Translates every group's WHERE onto the columns FILES exposes, as {@code LoadScanNode} binds it to the target
     * columns: a path column becomes a cast of the FILES path column, which is a string, and a file column its bare
     * name, declared at the column's own type. The groups' WHERE clauses are ANDed, since one scan applies them all,
     * and the conjunction must pass {@link #gateDecline}. The groups' own WHERE expressions are left untouched: the
     * load analyzes them later.
     */
    private static TranslatedWhere translateWhere(List<BrokerFileGroup> fileGroups, List<GroupColumns> groups,
                                                  Map<String, Column> schemaByName, Set<String> setReads,
                                                  Set<String> generatedReads, ConnectContext context, long sampleSqlMode,
                                                  IntSupplier samplerLargeInPredicateThreshold) {
        boolean negative = fileGroups.stream().anyMatch(BrokerFileGroup::isNegative);
        List<Expr> groupWheres = new ArrayList<>();
        Map<String, Column> inputColumns = new LinkedHashMap<>();
        Map<String, Column> filesColumns = new LinkedHashMap<>();
        for (BrokerFileGroup fileGroup : fileGroups) {
            if (fileGroup.getWhereExpr() == null) {
                continue;
            }
            Expr where = fileGroup.getWhereExpr().clone();
            List<SlotRef> slots = new ArrayList<>();
            where.collect(SlotRef.class, slots);
            ExprSubstitutionMap substitutions = new ExprSubstitutionMap();
            for (SlotRef slot : slots) {
                Column column = schemaByName.get(slot.getColumnName());
                String unreadable = whereColumnDecline(slot.getColumnName(), column, groups, setReads, generatedReads,
                        negative);
                if (unreadable != null) {
                    return TranslatedWhere.declined(unreadable);
                }
                String pathName = pathNameOf(column, groups);
                if (pathName != null) {
                    substitutions.put(slot, new CastExpr(new TypeDef(column.getType()), new SlotRef(null, pathName)));
                    filesColumns.putIfAbsent(pathName.toLowerCase(), new Column(pathName, StringType.DEFAULT_STRING));
                } else {
                    substitutions.put(slot, new SlotRef(null, column.getName()));
                    inputColumns.putIfAbsent(lowerName(column), column);
                    filesColumns.putIfAbsent(lowerName(column), column);
                }
            }
            groupWheres.add(ExprSubstitutionVisitor.rewrite(where, substitutions));
        }
        if (groupWheres.isEmpty()) {
            return new TranslatedWhere(null, List.of(), null);
        }
        Expr where = groupWheres.get(0);
        for (Expr groupWhere : groupWheres.subList(1, groupWheres.size())) {
            where = new CompoundPredicate(CompoundPredicate.Operator.AND, where, groupWhere);
        }
        String decline = gateDecline(where, groupWheres, List.copyOf(filesColumns.values()), context, sampleSqlMode,
                samplerLargeInPredicateThreshold);
        return decline != null ? TranslatedWhere.declined(decline)
                : new TranslatedWhere(SamplingPredicateGate.toSql(where), List.copyOf(inputColumns.values()), null);
    }

    /** Why the sampler cannot read the column a WHERE names as the load filters on it, or {@code null}. */
    private static String whereColumnDecline(String slotName, Column column, List<GroupColumns> groups,
                                             Set<String> setReads, Set<String> generatedReads, boolean negative) {
        if (column == null) {
            return "has a WHERE clause that reads \"" + slotName + "\", which names no column of the table";
        }
        String reads = "has a WHERE clause that reads column \"" + column.getName() + "\", ";
        if (column.isGeneratedColumn() || column.isHidden()) {
            return reads + "a generated or hidden column";
        }
        Set<Feed> feeds = feedsOf(column, groups);
        if (feeds.contains(Feed.SET) || feeds.contains(Feed.DEFAULT)) {
            return reads + "which a data description computes with SET or does not load";
        }
        if (setReads.contains(column.getName())) {
            return reads + "which a SET expression reads, so the load reads it as text";
        }
        if (generatedReads.contains(column.getName())) {
            return reads + "which a generated column reads, so the load reads it as text";
        }
        if (negative && column.getAggregationType() == AggregateType.SUM) {
            return reads + "a SUM column a negative load negates before filtering";
        }
        return null;
    }

    /**
     * Why the sampler would keep other rows than the load under {@code where}, the translated conjunction, or
     * {@code null}. The load analyzes and runs its WHERE later, in the submitter's live session, so a WHERE that
     * reads the clock or a session variable is declined rather than folded or captured.
     */
    private static String gateDecline(Expr where, List<Expr> groupWheres, List<Column> filesColumns,
                                      ConnectContext context, long sampleSqlMode,
                                      IntSupplier samplerLargeInPredicateThreshold) {
        // Unfolded: the hook and the load would fold a clock-reading call at different moments.
        if (!SamplingPredicateGate.isDeterministicAndSafe(where, null, null)) {
            return "has a WHERE clause with a call, variable or subquery the sampler cannot evaluate as the load does";
        }
        if (where.contains((Predicate<Expr>) BrokerLoadColumnMapping::callsLowerOrUpper)) {
            return "has a WHERE clause that calls lower or upper, whose result reads lower_upper_support_utf8";
        }
        String readBack = readBackDecline(where, sampleSqlMode, samplerLargeInPredicateThreshold);
        if (readBack != null) {
            return readBack;
        }
        // The load rejects a group's WHERE that is not BOOLEAN on its own, although the conjunction would cast it.
        for (Expr groupWhere : groupWheres) {
            Expr analyzed = SamplingPredicateGate.analyzedAgainst(groupWhere, filesColumns, null, null, context);
            if (analyzed == null || !analyzed.getType().isBoolean()) {
                return "has a WHERE clause the load rejects: it is not a BOOLEAN";
            }
        }
        Expr analyzed = SamplingPredicateGate.analyzedAgainst(where, filesColumns, null, null, context);
        if (analyzed == null) {
            return "has a WHERE clause that does not analyze over the sampled columns";
        }
        // The sample session analyzes the rendered WHERE again, and whether it casts such an operand reads its own
        // enable_strict_type.
        if (analyzed.contains((Predicate<Expr>) BrokerLoadColumnMapping::castsAnOperandToBoolean)) {
            return "has a WHERE clause whose AND, OR or NOT takes a non-BOOLEAN operand, which reads enable_strict_type";
        }
        if (SamplingPredicateGate.firstCallNotBoundToABuiltin(analyzed) != null) {
            return "has a WHERE clause that calls a function bound to no built-in";
        }
        return sessionDependence(analyzed, null);
    }

    private static boolean castsAnOperandToBoolean(Expr node) {
        return node instanceof CompoundPredicate && node.getChildren().stream()
                .anyMatch(child -> child instanceof CastExpr cast && cast.isImplicit() && cast.getType().isBoolean());
    }

    private static boolean callsLowerOrUpper(Expr node) {
        if (!(node instanceof FunctionCallExpr call)) {
            return false;
        }
        String name = call.getFunctionName().toLowerCase(Locale.ROOT);
        return name.equals("lower") || name.equals("upper");
    }

    /**
     * Why the sampler, parsing the SQL rendered from {@code where} in {@code sampleSqlMode}, would not read back what
     * the load analyzes, or {@code null}: a literal or CAST type that reads back as another, an IN list the load
     * parsed as a large IN predicate, or one long enough for the sample session to parse as one.
     */
    private static String readBackDecline(Expr where, long sampleSqlMode, IntSupplier samplerLargeInPredicateThreshold) {
        if (SamplingPredicateGate.literalReadBackDifferently(where, sampleSqlMode)) {
            return "has a WHERE clause with a decimal or floating-point literal the sample session reads as another type";
        }
        List<Expr> nodes = new ArrayList<>();
        where.collectAll((Predicate<Expr>) node -> true, nodes);
        int longestInList = -1;
        for (Expr node : nodes) {
            if (node instanceof LiteralExpr && !LITERALS_READ_BACK_AS_THEMSELVES.contains(node.getClass())) {
                return "has a WHERE clause with a literal the sampler would not read back as itself";
            }
            if (node instanceof CastExpr cast && cast.getTargetTypeDef() != null
                    && !readsBackAs(cast.getTargetTypeDef().getType(), cast.getTargetTypeDef().toString())) {
                return "has a WHERE clause with a CAST to a type the sampler would read back as another type";
            }
            if (node instanceof LargeInPredicate) {
                return "has a WHERE clause with an IN list parsed as a large IN predicate";
            }
            if (node.getClass() == InPredicate.class) {
                longestInList = Math.max(longestInList, node.getChildren().size() - 1);
            }
        }
        if (longestInList >= 0 && longestInList >= samplerLargeInPredicateThreshold.getAsInt()) {
            return "has a WHERE clause with an IN list long enough for the sample session to parse as a large "
                    + "IN predicate";
        }
        return null;
    }

    /** Whether {@code sql} parses, as the sampler parses a CAST type, back to {@code type}; a parse that throws does not. */
    private static boolean readsBackAs(Type type, String sql) {
        try {
            Expr parsed = SqlParser.parseSqlToExpr("CAST(NULL AS " + sql + ")", SqlModeHelper.MODE_DEFAULT);
            return parsed instanceof CastExpr cast && cast.getTargetTypeDef() != null
                    && cast.getTargetTypeDef().getType().equals(type);
        } catch (RuntimeException e) {
            return false;
        }
    }

    /**
     * Why a node of {@code node}, an analyzed WHERE (sub)expression whose parent is {@code parent}, reads a session
     * variable the sample captured, or {@code null}: {@code time_zone} through a TIME or VARIANT value, the
     * {@code STRUCT_CAST_BY_NAME} sql_mode through a STRUCT, the decimal variables through decimal arithmetic or a
     * decimal argument, and {@code cbo_eq_base_type} or {@code cbo_decimal_cast_string_strict} through a comparison of
     * a string with a number.
     */
    private static String sessionDependence(Expr node, Expr parent) {
        Type type = node.getType();
        if (type.isTime() || type.isVariantType()) {
            return "has a WHERE clause that converts a TIME or VARIANT value, which reads the session time zone";
        }
        if (containsStruct(type)) {
            return "has a WHERE clause that reads a STRUCT value, whose fields sql_mode pairs by position or by name";
        }
        if (type.isDecimalOfAnyVersion() && !(parent instanceof BinaryPredicate || parent instanceof InPredicate
                || parent instanceof BetweenPredicate || parent instanceof IsNullPredicate)) {
            return "has a WHERE clause that computes with a decimal value, whose type the decimal session variables "
                    + "decide";
        }
        String comparison = comparisonDecline(node);
        if (comparison != null) {
            return comparison;
        }
        for (Expr child : node.getChildren()) {
            String decline = sessionDependence(child, node);
            if (decline != null) {
                return decline;
            }
        }
        return null;
    }

    private static String comparisonDecline(Expr node) {
        if (!(node instanceof BinaryPredicate || node instanceof InPredicate || node instanceof BetweenPredicate)) {
            return null;
        }
        boolean string = false;
        boolean number = false;
        boolean inexact = false;
        for (Expr operand : node.getChildren()) {
            Type type = operand.getType();
            string |= type.isStringType();
            number |= type.isNumericType();
            inexact |= type.isDecimalOfAnyVersion() || type.isFloatingPointType();
        }
        if (string && inexact) {
            return "has a WHERE clause that compares a string with a decimal or floating-point value";
        }
        boolean equality = node instanceof InPredicate
                || (node instanceof BinaryPredicate binary && binary.getOp().isNotRangeComparison());
        if (string && number && equality) {
            return "has a WHERE clause that compares a string with a number for equality, at the type "
                    + "cbo_eq_base_type names";
        }
        return null;
    }

    private static boolean containsStruct(Type type) {
        if (type instanceof ArrayType array) {
            return containsStruct(array.getItemType());
        }
        if (type instanceof MapType map) {
            return containsStruct(map.getKeyType()) || containsStruct(map.getValueType());
        }
        return type.isStructType();
    }

    /**
     * The sampled columns no group reads from the files: a non-generated one fed from the path or by its default, and
     * a generated one none of whose own inputs a group reads from the files. A WHERE column plays no part: the
     * optimizer can fold it away, while a projected key column stays in the scan.
     */
    private static List<String> sampledColumnsNotReadFromFiles(List<Column> sampledColumns,
                                                               List<Column> targetBaseSchema,
                                                               Map<String, Column> schemaByName,
                                                               List<GroupColumns> groups) {
        List<String> notRead = new ArrayList<>();
        for (Column column : sampledColumns) {
            List<Column> readThrough = column.isGeneratedColumn()
                    ? inputsOf(column, targetBaseSchema, schemaByName) : List.of(column);
            if (readThrough.stream().noneMatch(read -> fileFed(read, groups))) {
                notRead.add(lowerName(column));
            }
        }
        return List.copyOf(notRead);
    }

    /**
     * The columns some generated column of the table reads, matched without regard to case. The load reads them as
     * text, since it appends every generated column's expression to the column list. Resolving a generated definition
     * rewrites the column names stored in it, so the caller holds the table lock.
     */
    static Set<String> readsOfGeneratedColumns(List<Column> baseSchema, Map<ColumnId, Column> idToColumn) {
        Set<String> reads = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
        for (Column column : baseSchema) {
            if (column.isGeneratedColumn()) {
                column.getGeneratedColumnRef(idToColumn).forEach(slot -> reads.add(slot.getColumnName()));
            }
        }
        return reads;
    }

    private static List<Column> inputsOf(Column generated, List<Column> targetBaseSchema,
                                         Map<String, Column> schemaByName) {
        List<SlotRef> slots = new ArrayList<>();
        generated.getGeneratedColumnExpr(targetBaseSchema).collect(SlotRef.class, slots);
        List<Column> inputs = new ArrayList<>();
        for (SlotRef slot : slots) {
            Column input = schemaByName.get(slot.getColumnName());
            if (input != null) {
                inputs.add(input);
            }
        }
        return inputs;
    }

    /**
     * A column two groups read from the files by different spellings. Parquet and ORC look a field up by its exact
     * name and one FILES schema carries one spelling; CSV binds by position, so only the letters count.
     */
    private static String columnSpelledDifferently(List<Column> declarable, List<GroupColumns> groups, boolean csv) {
        for (Column column : declarable) {
            String first = null;
            for (GroupColumns group : groups) {
                if (group.feedOf(column) != Feed.FILE) {
                    continue;
                }
                String spelling = group.fileSpellingOf(column);
                if (first == null) {
                    first = spelling;
                } else if (csv ? !first.equalsIgnoreCase(spelling) : !first.equals(spelling)) {
                    return "data descriptions read column \"" + column.getName() + "\" from the files by different "
                            + "spellings, and one FILES schema declares one";
                }
            }
        }
        return null;
    }

    /** A column whose type the sample SQL writes as text that reads back as another type. */
    private static String columnTypeThatReadsBackDifferently(List<Column> declarable) {
        for (Column column : declarable) {
            Type type = column.getType();
            if (!readsBackAs(type, type.toSql())) {
                return "column \"" + column.getName() + "\" has a type the sample SQL would write as "
                        + type.toSql() + ", which reads back as another type";
            }
        }
        return null;
    }

    private static Set<Feed> feedsOf(Column column, List<GroupColumns> groups) {
        Set<Feed> feeds = EnumSet.noneOf(Feed.class);
        for (GroupColumns group : groups) {
            feeds.add(group.feedOf(column));
        }
        return feeds;
    }

    private static boolean fileFed(Column column, List<GroupColumns> groups) {
        return feedsOf(column, groups).contains(Feed.FILE);
    }

    /** The COLUMNS FROM PATH name, as declared, a group reads {@code column} from, or {@code null}. */
    private static String pathNameOf(Column column, List<GroupColumns> groups) {
        for (GroupColumns group : groups) {
            String pathName = group.pathNames().get(column.getName());
            if (pathName != null) {
                return pathName;
            }
        }
        return null;
    }

    private static String lowerName(Column column) {
        return column.getName().toLowerCase();
    }

    private static Set<String> lowerNames(List<Column> columns) {
        Set<String> names = new HashSet<>();
        columns.forEach(column -> names.add(lowerName(column)));
        return names;
    }

    private static List<Column> distinctByName(List<Column> columns) {
        Map<String, Column> byName = new LinkedHashMap<>();
        columns.forEach(column -> byName.putIfAbsent(lowerName(column), column));
        return List.copyOf(byName.values());
    }

    private static List<Column> concat(List<Column> first, List<Column> second) {
        List<Column> all = new ArrayList<>(first);
        all.addAll(second);
        return all;
    }
}
