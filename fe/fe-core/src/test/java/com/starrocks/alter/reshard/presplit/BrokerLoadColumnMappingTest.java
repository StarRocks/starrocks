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

import com.starrocks.catalog.Column;
import com.starrocks.catalog.DefaultExpr;
import com.starrocks.common.Config;
import com.starrocks.common.jmockit.Deencapsulation;
import com.starrocks.load.BrokerFileGroup;
import com.starrocks.metric.MetricRepo;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.SessionVariable;
import com.starrocks.qe.SqlModeHelper;
import com.starrocks.sql.analyzer.AstToSQLBuilder;
import com.starrocks.sql.ast.AggregateType;
import com.starrocks.sql.ast.ImportColumnDesc;
import com.starrocks.sql.ast.expression.CastExpr;
import com.starrocks.sql.ast.expression.DateLiteral;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.LargeInPredicate;
import com.starrocks.sql.ast.expression.TypeDef;
import com.starrocks.sql.common.MetaUtils;
import com.starrocks.sql.common.TypeManager;
import com.starrocks.sql.optimizer.operator.scalar.BetweenPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.rewrite.ScalarOperatorRewriter;
import com.starrocks.sql.parser.ParsingException;
import com.starrocks.sql.parser.SqlParser;
import com.starrocks.thrift.TBrokerFileStatus;
import com.starrocks.type.ArrayType;
import com.starrocks.type.DateType;
import com.starrocks.type.FloatType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.InvalidType;
import com.starrocks.type.PrimitiveType;
import com.starrocks.type.StructField;
import com.starrocks.type.StructType;
import com.starrocks.type.Type;
import com.starrocks.type.TypeFactory;
import com.starrocks.type.VariantType;
import com.starrocks.utframe.UtFrameUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.IntSupplier;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

/**
 * Tests for {@link BrokerLoadColumnMapping}: how a Broker Load's COLUMNS lists, SET entries, COLUMNS FROM PATH and
 * WHERE clauses decide whether, and how, the sampler reproduces the key values the load writes.
 */
public class BrokerLoadColumnMappingTest {

    private static final String PARQUET_FILE = "s3://b/dt=1/f.parquet";
    private static final String CSV_FILE = "s3://b/dt=1/f.csv";

    private final Map<BrokerFileGroup, List<TBrokerFileStatus>> filesByGroup = new IdentityHashMap<>();

    private Column k;
    private Column g;
    private Column dt;
    private Column d;
    private Column v;
    private List<Column> schema;
    private List<Column> sortKey;
    private List<SecondaryIndexSpec> rollups;
    private List<Column> partitionColumns;
    private List<Column> generatedColumnInputs;
    private boolean identityPartitioned;
    private boolean identityAsked;
    private boolean partialUpdate;
    private ConnectContext context;
    private Long sampleSqlMode;
    private IntSupplier largeInThreshold;

    @BeforeEach
    public void setUp() {
        k = new Column("k", IntegerType.BIGINT);
        g = new Column("g", IntegerType.BIGINT);
        dt = new Column("dt", TypeFactory.createVarcharType(8));
        d = new Column("d", TypeFactory.createVarcharType(1024), true);
        v = new Column("v", IntegerType.BIGINT, true);
        schema = new ArrayList<>(List.of(k, g, dt, d, v));
        sortKey = List.of(k, g);
        rollups = List.of();
        partitionColumns = List.of(dt);
        generatedColumnInputs = List.of();
        identityPartitioned = false;
        identityAsked = false;
        partialUpdate = false;
        context = PresplitTestSupport.mockConnectContextWithSessionPreSplit(true);
        sampleSqlMode = null;
        largeInThreshold = () -> 100000;
    }

    @AfterEach
    public void tearDown() {
        ConnectContext.remove();
    }

    // --- COLUMNS lists and SET entries ---

    @Test
    public void noColumnsListReadsEverySampledColumnFromTheFile() {
        assertPlain(resolve(group(List.of(), List.of(), null)));
    }

    @Test
    public void setOnAColumnNoIndexSortsByIsAdmitted() {
        assertPlain(resolve(group(with(columns("k", "g", "d", "v"), set("d", "upper(d)")), List.of("dt"), null)));
    }

    @Test
    public void setOnASortKeyColumnIsDeclined() {
        assertDeclined(resolve(group(with(columns("k", "g", "d", "v"), set("g", "v + 1")), List.of("dt"), null)),
                SkipReason.UNSUPPORTED_SAMPLED_PROJECTION, "g");
    }

    @Test
    public void setWinsOverABareNameOfTheSameColumn() {
        assertDeclined(resolve(group(with(columns("k", "g", "d", "v"), set("G", "v")), List.of("dt"), null)),
                SkipReason.UNSUPPORTED_SAMPLED_PROJECTION, "g");
    }

    @Test
    public void setOnAPartitionColumnIsDeclined() {
        assertDeclined(resolve(group(with(columns("k", "g", "d", "v"), set("dt", "'20261019'")), List.of("dt"), null)),
                SkipReason.UNSUPPORTED_SAMPLED_PROJECTION, "dt");
    }

    @Test
    public void negativeLoadIsAdmitted() {
        BrokerFileGroup negative = defaultGroup(null);
        when(negative.isNegative()).thenReturn(true);
        assertPlain(resolve(negative));
    }

    @Test
    public void setOnlyColumnsListReadsEveryColumnByName() {
        assertPlain(resolve(group(List.of(set("d", "upper(d)")), List.of(), null)));
    }

    @Test
    public void namesMatchTheTableColumnsAsTheLoadMatchesThem() {
        // The load binds the entry id to the column ID by String.CASE_INSENSITIVE_ORDER. Lower-casing in the Turkish
        // locale would turn ID into a dotless "ıd" and leave the key default-filled.
        Column id = new Column("ID", IntegerType.BIGINT);
        schema.add(id);
        sortKey = List.of(id);
        BrokerFileGroup lowerCased = group(columns("id", "k", "g", "d", "v"), List.of("dt"), "id > 0");
        Locale saved = Locale.getDefault();
        Locale.setDefault(Locale.forLanguageTag("tr-TR"));
        BrokerLoadColumnMapping.Resolved resolved;
        try {
            resolved = resolved(resolve(lowerCased));
        } finally {
            Locale.setDefault(saved);
        }
        Assertions.assertEquals(Map.of(), resolved.targetToConstantSql());
        Assertions.assertEquals(List.of("ID"), names(resolved.whereInputColumns()));
    }

    @Test
    public void columnsSharingALowerCasedNameAreDeclined() {
        // The load tells U+0130 apart from i followed by U+0307; outside the Turkish locale both lower-case to the
        // same string, the name the sample keys its projections by.
        String dottedCapital = (char) 0x130 + "x";
        String combiningDot = "i" + (char) 0x307 + "x";
        schema.add(new Column(dottedCapital, IntegerType.BIGINT, true));
        schema.add(new Column(combiningDot, IntegerType.BIGINT, true));
        BrokerFileGroup group = defaultGroup(null);
        Locale saved = Locale.getDefault();
        Locale.setDefault(Locale.ENGLISH);
        BrokerLoadColumnMapping.Result result;
        try {
            result = resolve(group);
        } finally {
            Locale.setDefault(saved);
        }
        assertDeclined(result, SkipReason.UNSUPPORTED_SAMPLED_PROJECTION, combiningDot);
    }

    @Test
    public void sampledColumnReadByOneGroupAndDefaultedByAnotherIsDeclined() {
        g.setDefaultValue("7");
        assertDeclined(resolve(group(columns("k", "g", "dt", "d", "v"), List.of(), null),
                        group(columns("k", "dt", "d", "v"), List.of(), null)),
                SkipReason.UNSUPPORTED_SAMPLED_PROJECTION, "g");
    }

    @Test
    public void aSampledColumnASetReadsIsDeclined() {
        assertDeclined(resolve(group(with(columns("k", "g", "d", "v"), set("d", "concat(k, '')")), List.of("dt"), null)),
                SkipReason.UNSUPPORTED_SAMPLED_PROJECTION, "k");

        generatedColumnInputs = List.of(v);
        assertDeclined(resolve(group(with(columns("k", "g", "d", "v"), set("d", "concat(v, '')")), List.of("dt"), null)),
                SkipReason.UNSUPPORTED_SAMPLED_PROJECTION, "v");

        generatedColumnInputs = List.of();
        assertDeclined(resolve(csvGroup(with(columns("k", "g", "d", "v"), set("d", "concat(k, '')")), List.of("dt"), null)),
                SkipReason.UNSUPPORTED_SAMPLED_PROJECTION, "k");
    }

    // --- path-derived sampled columns ---

    @Test
    public void pathSortKeyIsProjectedFromThePathColumn() {
        Column p = new Column("p", TypeFactory.createVarcharType(16));
        schema.add(p);
        sortKey = List.of(k, g, p);

        BrokerLoadColumnMapping.Resolved resolved =
                resolved(resolve(group(columns("k", "g", "d", "v"), List.of("dt", "p"), null)));

        Assertions.assertEquals(Map.of("p", "`p`"), resolved.targetToExpressionSql());
        Assertions.assertEquals(Map.of(), resolved.targetToConstantSql());
        Assertions.assertEquals(List.of("p"), resolved.pathKeyColumns());
    }

    @Test
    public void rollupSortKeyFromThePathIsProjectedToo() {
        Column p = new Column("p", TypeFactory.createVarcharType(16));
        schema.add(p);
        rollups = List.of(new SecondaryIndexSpec(210L, List.of(k, p)));

        BrokerLoadColumnMapping.Resolved resolved =
                resolved(resolve(group(columns("k", "g", "d", "v"), List.of("dt", "p"), null)));

        Assertions.assertEquals(Map.of("p", "`p`"), resolved.targetToExpressionSql());
        Assertions.assertEquals(List.of("p"), resolved.pathKeyColumns());
    }

    @Test
    public void pathKeyThatIsAListPartitionColumnNeedsNoFullScan() {
        sortKey = List.of(dt, k);
        identityPartitioned = true;

        BrokerLoadColumnMapping.Resolved resolved = resolved(resolve(defaultGroup(null)));

        Assertions.assertEquals(Map.of("dt", "`dt`"), resolved.targetToExpressionSql());
        Assertions.assertEquals(List.of(), resolved.pathKeyColumns());
    }

    @Test
    public void listPartitionValuesAreReadOnlyForAPartitionKeyFromThePath() {
        // dt comes from the path but sorts nothing, so no path key could skip the full scan.
        resolved(resolve(defaultGroup(null)));
        Assertions.assertFalse(identityAsked);

        sortKey = List.of(dt, k);
        resolved(resolve(defaultGroup(null)));
        Assertions.assertTrue(identityAsked);
    }

    @Test
    public void pathKeyUnderAnExpressionPartitionNeedsEveryFile() {
        // As for PARTITION BY date_trunc('month', dt): a raw path value is not a destination partition.
        sortKey = List.of(dt, k);

        Assertions.assertEquals(List.of("dt"), resolved(resolve(defaultGroup(null))).pathKeyColumns());
    }

    @Test
    public void generatedKeyReadingAPathColumnNeedsEveryFile() {
        Column p = new Column("p", TypeFactory.createVarcharType(16));
        schema.add(p);
        // A generated sort key upper(p) reads p.
        generatedColumnInputs = List.of(p);

        Assertions.assertEquals(List.of("p"),
                resolved(resolve(group(columns("k", "g", "d", "v"), List.of("dt", "p"), null))).pathKeyColumns());
    }

    // --- default-filled sampled columns ---

    @Test
    public void unnamedSortKeyWithAConstantDefaultIsProjectedAsTheDefault() {
        g.setDefaultValue("7");

        Assertions.assertEquals(Map.of("g", "'7'"),
                resolved(resolve(group(columns("k", "d", "v"), List.of("dt"), null))).targetToConstantSql());
    }

    @Test
    public void defaultContainingAQuoteIsEscaped() {
        Column s = new Column("s", TypeFactory.createVarcharType(8));
        s.setDefaultValue("it's");
        schema.add(s);
        sortKey = List.of(k, s);

        Assertions.assertEquals(Map.of("s", "'it\\'s'"), resolved(resolve(defaultGroup(null))).targetToConstantSql());
    }

    @Test
    public void unnamedNullableSortKeyWithoutDefaultIsProjectedAsNull() {
        Column n = new Column("n", IntegerType.BIGINT, true);
        schema.add(n);
        sortKey = List.of(k, n);

        Assertions.assertEquals(Map.of("n", "NULL"), resolved(resolve(defaultGroup(null))).targetToConstantSql());
    }

    @Test
    public void unnamedNullablePartitionColumnWithoutDefaultIsDeclined() {
        dt = new Column("dt", TypeFactory.createVarcharType(8), true);
        schema = new ArrayList<>(List.of(k, g, dt, d, v));
        partitionColumns = List.of(dt);

        assertDeclined(resolve(group(columns("k", "g", "d", "v"), List.of(), null)),
                SkipReason.UNSUPPORTED_SAMPLED_PROJECTION, "dt");
    }

    @Test
    public void unnamedNotNullSortKeyWithoutDefaultIsSourceMissing() {
        assertDeclined(resolve(group(columns("k", "d", "v"), List.of("dt"), null)),
                SkipReason.SOURCE_MISSING_SAMPLED_COLUMN, "g");
    }

    @Test
    public void unnamedSortKeyWithATimeOrExpressionDefaultIsDeclined() {
        Deencapsulation.setField(g, "defaultExpr", new DefaultExpr("now()", false));
        assertDeclined(resolve(group(columns("k", "d", "v"), List.of("dt"), null)),
                SkipReason.UNSUPPORTED_SAMPLED_PROJECTION, "g");

        Deencapsulation.setField(g, "defaultExpr", new DefaultExpr("uuid()", false));
        assertDeclined(resolve(group(columns("k", "d", "v"), List.of("dt"), null)),
                SkipReason.UNSUPPORTED_SAMPLED_PROJECTION, "g");
    }

    @Test
    public void unnamedAutoIncrementSortKeyIsDeclined() {
        g.setIsAutoIncrement(true);
        assertDeclined(resolve(group(columns("k", "d", "v"), List.of("dt"), null)),
                SkipReason.UNSUPPORTED_SAMPLED_PROJECTION, "g");
        // With no COLUMNS list the load reads every column by name except an auto-increment one.
        assertDeclined(resolve(group(List.of(), List.of(), null)), SkipReason.UNSUPPORTED_SAMPLED_PROJECTION, "g");
    }

    @Test
    public void unnamedSortKeyUnderPartialUpdateIsDeclined() {
        g.setDefaultValue("7");
        partialUpdate = true;
        assertDeclined(resolve(group(columns("k", "d", "v"), List.of("dt"), null)),
                SkipReason.UNSUPPORTED_SAMPLED_PROJECTION, "g");
    }

    // --- generated sampled columns ---

    @Test
    public void aGeneratedKeyOverAFileColumnCountsAsReadFromTheFiles() {
        Column month = PresplitTestSupport.activityMonth();
        schema.add(PresplitTestSupport.ACTIVITY_DATE);
        schema.add(month);
        sortKey = List.of(month);
        generatedColumnInputs = List.of(PresplitTestSupport.ACTIVITY_DATE);

        BrokerLoadColumnMapping.Resolved fromTheFile =
                resolved(resolve(group(columns("k", "g", "d", "v", "activity_date"), List.of("dt"), null)));
        Assertions.assertNull(fromTheFile.dataTierDeclineOrNull());
        Assertions.assertFalse(fromTheFile.targetToConstantSql().containsKey("activity_date_month"));
        Assertions.assertFalse(fromTheFile.targetToExpressionSql().containsKey("activity_date_month"));
        Assertions.assertEquals(Set.of("dt"), Set.copyOf(fromTheFile.sampledColumnsNotReadFromFiles()));

        BrokerLoadColumnMapping.Resolved fromThePath =
                resolved(resolve(group(columns("k", "g", "d", "v"), List.of("dt", "activity_date"), null)));
        Assertions.assertEquals(Set.of("dt", "activity_date_month"),
                Set.copyOf(fromThePath.sampledColumnsNotReadFromFiles()));
    }

    @Test
    public void generatedSampledColumnIsLeftToItsOwnResolution() {
        Column month = PresplitTestSupport.activityMonth();
        schema.add(PresplitTestSupport.ACTIVITY_DATE);
        schema.add(month);
        sortKey = List.of(k, month);
        generatedColumnInputs = List.of(PresplitTestSupport.ACTIVITY_DATE);

        BrokerLoadColumnMapping.Resolved resolved =
                resolved(resolve(group(columns("k", "activity_date"), List.of("dt"), null)));

        Assertions.assertFalse(resolved.targetToConstantSql().containsKey("activity_date_month"));
        Assertions.assertFalse(resolved.targetToExpressionSql().containsKey("activity_date_month"));
    }

    // --- spelling, format and type of what the data tier reads ---

    @Test
    public void groupsSpellingAColumnDifferentlyDeclineOnlyTheDataTier() {
        assertDataTierDeclined(resolve(group(columns("K", "g", "d", "v"), List.of("dt"), null),
                group(columns("k", "g", "d", "v"), List.of("dt"), null)), "k");

        // A group with no COLUMNS list binds every column by its own name.
        assertDataTierDeclined(resolve(group(List.of(), List.of(), null),
                group(columns("K", "g", "dt", "d", "v"), List.of(), null)), "k");
    }

    @Test
    public void groupsSpellingAColumnTheSampleNeverReadsDifferentlyAreAdmitted() {
        // FILES never sees d: it is no key, no generated column reads it, and no WHERE names it.
        Assertions.assertNull(resolved(resolve(group(columns("k", "g", "D", "v"), List.of("dt"), null),
                group(columns("k", "g", "d", "v"), List.of("dt"), null))).dataTierDeclineOrNull());

        // The WHERE makes d a field of the schema the data tier declares.
        assertDataTierDeclined(resolve(group(columns("k", "g", "D", "v"), List.of("dt"), "d = 'x'"),
                group(columns("k", "g", "d", "v"), List.of("dt"), null)), "d");
    }

    @Test
    public void groupsSpellingAColumnAlikeAreAdmitted() {
        Assertions.assertNull(resolved(resolve(group(columns("K", "g", "d", "v"), List.of("dt"), null),
                group(columns("K", "g", "d", "v"), List.of("dt"), null))).dataTierDeclineOrNull());
        // CSV binds by position, so only the letters count.
        Assertions.assertNull(resolved(resolve(csvGroup(columns("K", "g", "d", "v"), List.of("dt"), null),
                csvGroup(columns("k", "g", "d", "v"), List.of("dt"), null))).dataTierDeclineOrNull());
    }

    @Test
    public void effectiveFormatFollowsTheFileExtensionLikeTheLoad() {
        // A declared csv falls back to the extension: the load reads x.parquet as Parquet.
        Assertions.assertNotNull(resolved(resolve(group("csv", List.of("s3://b/x.parquet"), columns("k", "g", "d", "v"),
                List.of("dt"), null))).dataTierDeclineOrNull());
        Assertions.assertNotNull(resolved(resolve(defaultGroup(null), group("orc", List.of("s3://b/dt=1/f.orc"),
                columns("k", "g", "d", "v"), List.of("dt"), null))).dataTierDeclineOrNull());
        Assertions.assertNull(resolved(resolve(group("csv", List.of("s3://b/x.csv.gz", "s3://b/y.csv"),
                columns("k", "g", "d", "v"), List.of("dt"), null))).dataTierDeclineOrNull());
    }

    @Test
    public void aGroupWithoutFormatAsIsJudgedByItsFiles() {
        assertPlain(resolve(group(null, List.of(PARQUET_FILE), columns("k", "g", "d", "v"), List.of("dt"), null)));
        Assertions.assertNotNull(resolved(resolve(group(null, List.of(PARQUET_FILE, "s3://b/dt=1/g.orc"),
                columns("k", "g", "d", "v"), List.of("dt"), null))).dataTierDeclineOrNull());
    }

    @Test
    public void aGroupWithoutFilesIsJudgedByItsDeclaredFormat() {
        assertPlain(resolve(group("parquet", List.of(), columns("k", "g", "d", "v"), List.of("dt"), null)));
        assertPlain(resolve(group(null, List.of(), columns("k", "g", "d", "v"), List.of("dt"), null)));
        BrokerFileGroup unlisted = group(null, List.of(), columns("k", "g", "d", "v"), List.of("dt"), null);
        filesByGroup.put(unlisted, null);
        assertPlain(resolve(unlisted));
        // A directory entry is not a file: read as one, its extension would disagree with the declared csv.
        BrokerFileGroup directoryOnly = group("csv", List.of(), columns("k", "g", "d", "v"), List.of("dt"), null);
        filesByGroup.put(directoryOnly, List.of(new TBrokerFileStatus("s3://b/dt=1.parquet", true, 0L, false)));
        assertPlain(resolve(directoryOnly));

        // Without a CSV file or declaration, two spellings of a key column are compared exactly.
        assertDataTierDeclined(resolve(group("parquet", List.of(), columns("K", "g", "d", "v"), List.of("dt"), null),
                group("parquet", List.of(), columns("k", "g", "d", "v"), List.of("dt"), null)), "k");
        assertDataTierDeclined(resolve(group(null, List.of(), columns("K", "g", "d", "v"), List.of("dt"), null),
                group(null, List.of(), columns("k", "g", "d", "v"), List.of("dt"), null)), "k");
        Assertions.assertNull(resolved(resolve(
                group("csv", List.of(), columns("K", "g", "d", "v"), List.of("dt"), null),
                group("csv", List.of(), columns("k", "g", "d", "v"), List.of("dt"), null))).dataTierDeclineOrNull());
    }

    @Test
    public void aFormatDeclineDoesNotHideAFormatIndependentOne() {
        assertDeclined(resolve(group(with(columns("k", "g", "d", "v"), set("g", "v + 1")), List.of("dt"), null),
                        group("orc", List.of("s3://b/dt=1/f.orc"), columns("k", "g", "d", "v"), List.of("dt"), null)),
                SkipReason.UNSUPPORTED_SAMPLED_PROJECTION, "g");
    }

    @Test
    public void aColumnTheSampleWritesAtATypeThatReadsBackDifferentlyDeclinesOnlyTheDataTier() {
        Assertions.assertEquals(TypeFactory.createDecimalV3Type(PrimitiveType.DECIMAL64, 10, 2),
                castType(TypeFactory.createDecimalV2Type(10, 2).toSql()));
        Column x2 = new Column("x2", TypeFactory.createDecimalV2Type(10, 2));
        schema.add(x2);

        sortKey = List.of(k, x2);
        assertDataTierDeclined(resolve(group(columns("k", "g", "d", "v", "x2"), List.of("dt"), null)), "x2");
        sortKey = List.of(k, g);
        assertDataTierDeclined(resolve(group(columns("k", "g", "d", "v", "x2"), List.of("dt"), "x2 > 0")), "x2");
        sortKey = List.of(k, x2);
        assertDataTierDeclined(resolve(group(columns("k", "g", "d", "v"), List.of("dt", "x2"), null)), "x2");

        Column unified = new Column("x2", TypeFactory.createUnifiedDecimalType(10, 2));
        schema.set(schema.indexOf(x2), unified);
        sortKey = List.of(k, unified);
        Assertions.assertNull(resolved(resolve(group(columns("k", "g", "d", "v", "x2"), List.of("dt"), null)))
                .dataTierDeclineOrNull());
    }

    @Test
    public void aNameTheSampleCannotSpellDeclinesOnlyTheDataTier() {
        Column lookalike = new Column("a`b", IntegerType.BIGINT, true);
        schema.add(new Column("ab", IntegerType.BIGINT, true));
        schema.add(lookalike);
        sortKey = List.of(k, lookalike);

        BrokerLoadColumnMapping.Resolved byOwnName = resolved(resolve(group(List.of(), List.of(), null)));
        assertDataTierDeclined(byOwnName, "a`b");
        Assertions.assertFalse(byOwnName.targetToConstantSql().containsKey("a`b"));
        Assertions.assertFalse(byOwnName.targetToExpressionSql().containsKey("a`b"));

        // Default-filled and never named, the lookalike is never read.
        sortKey = List.of(k, g);
        Assertions.assertNull(resolved(resolve(group(columns("k", "g", "d", "v", "ab"), List.of("dt"), null)))
                .dataTierDeclineOrNull());
    }

    @Test
    public void keysNotReadFromTheFilesAreListedWhateverTheWhereReads() {
        Column p = new Column("p", TypeFactory.createVarcharType(16));
        schema.add(p);
        sortKey = List.of(p);

        assertNotReadFromFiles(resolve(group(columns("k", "v"), List.of("dt", "p"), null)), "p", "dt");
        assertNotReadFromFiles(resolve(csvGroup(columns("k", "v"), List.of("dt", "p"), null)), "p", "dt");
        assertNotReadFromFiles(resolve(group(columns("k", "v"), List.of("dt", "p"), "v > 0")), "p", "dt");
        // The rewrite folds this WHERE to TRUE, and the scan then drops k.
        assertNotReadFromFiles(resolve(group(columns("k", "v"), List.of("dt", "p"), "TRUE OR k > 0")), "p", "dt");

        sortKey = List.of(g);
        g.setDefaultValue("7");
        dt.setDefaultValue("20261019");
        assertNotReadFromFiles(resolve(group(columns("k", "d", "v"), List.of(), null)), "g", "dt");

        sortKey = List.of(k, g);
        assertNotReadFromFiles(resolve(defaultGroup(null)), "dt");
    }

    // --- WHERE translation ---

    @Test
    public void whereOnAFileColumnIsReadAtItsDeclaredType() {
        BrokerLoadColumnMapping.Resolved parquet = resolved(resolve(defaultGroup("k > 0")));
        Assertions.assertEquals("`k` > 0", parquet.wherePredicateSqlOrNull());
        Assertions.assertEquals(List.of("k"), names(parquet.whereInputColumns()));

        BrokerLoadColumnMapping.Resolved csv = resolved(resolve(csvGroup(columns("k", "g", "d", "v"), List.of("dt"),
                "v > 0")));
        Assertions.assertEquals("`v` > 0", csv.wherePredicateSqlOrNull());
        Assertions.assertEquals(List.of("v"), names(csv.whereInputColumns()));
    }

    @Test
    public void whereOnAPathColumnIsCastFromThePathColumn() {
        Assertions.assertEquals("(CAST(`dt` AS VARCHAR(8))) = '20261019'",
                resolved(resolve(defaultGroup("dt = '20261019'"))).wherePredicateSqlOrNull());
    }

    @Test
    public void whereClausesOfEveryGroupAreAnded() {
        String where = resolved(resolve(defaultGroup("k > 0"), defaultGroup("v < 10"))).wherePredicateSqlOrNull();
        Assertions.assertTrue(where.contains("`k` > 0"), where);
        Assertions.assertTrue(where.contains(" AND "), where);
        Assertions.assertTrue(where.contains("`v` < 10"), where);
    }

    @Test
    public void whereOnAColumnAnyGroupMapsWithSetIsDeclined() {
        assertWhereDeclined(resolve(defaultGroup("v > 0"),
                group(with(columns("k", "g", "d", "tmp"), set("v", "tmp * 2")), List.of("dt"), null)));
    }

    @Test
    public void whereOnADefaultFilledColumnIsDeclined() {
        assertWhereDeclined(resolve(group(columns("k", "g", "d"), List.of("dt"), "v > 0")));
    }

    @Test
    public void whereOnAnUnknownGeneratedOrHiddenColumnIsDeclined() {
        assertWhereDeclined(resolve(group(List.of(), List.of(), "nope > 0")));

        schema.add(PresplitTestSupport.ACTIVITY_DATE);
        schema.add(PresplitTestSupport.activityMonth());
        assertWhereDeclined(resolve(group(List.of(), List.of(), "activity_date_month IS NULL")));

        Column hidden = new Column("h", IntegerType.BIGINT, true);
        hidden.setIsHidden(true);
        schema.add(hidden);
        assertWhereDeclined(resolve(group(List.of(), List.of(), "h > 0")));
    }

    @Test
    public void whereOnASumColumnOfANegativeLoadIsDeclined() {
        v.setAggregationType(AggregateType.SUM, false);

        BrokerFileGroup onSum = defaultGroup("v > 0");
        when(onSum.isNegative()).thenReturn(true);
        assertWhereDeclined(resolve(onSum));

        BrokerFileGroup onKey = defaultGroup("k > 0");
        when(onKey.isNegative()).thenReturn(true);
        resolved(resolve(onKey));
    }

    @Test
    public void whereThatTheGateRejectsIsDeclined() {
        assertWhereDeclined(resolve(defaultGroup("k > @x")));
    }

    @Test
    public void aColumnASetReadsIsDeclinedWhenTheWhereReadsIt() {
        // A Parquet DOUBLE 1.005 becomes 1.01 through the load's text path and 1.00 when read directly.
        schema.add(new Column("x", TypeFactory.createUnifiedDecimalType(9, 2), true));
        assertWhereDeclined(resolve(group(with(columns("k", "g", "d", "v", "x"), set("d", "concat(x, '')")),
                List.of("dt"), "x > 1.00")));

        // The load keeps the field YQ== as those bytes; the typed CSV read decodes it to a.
        schema.add(new Column("b", TypeFactory.createVarbinary(16), true));
        assertWhereDeclined(resolve(csvGroup(with(columns("k", "g", "d", "v", "b"), set("d", "concat(b, '')")),
                List.of("dt"), "b = 'YQ=='")));
    }

    @Test
    public void aColumnAGeneratedColumnReadsIsDeclinedWhenTheWhereReadsIt() {
        // The load reads activity_date as text to compute activity_date_month, so its WHERE compares that text.
        schema.add(PresplitTestSupport.ACTIVITY_DATE);
        schema.add(PresplitTestSupport.activityMonth());
        List<ImportColumnDesc> withDate = columns("k", "g", "d", "v", "activity_date");

        BrokerLoadColumnMapping.Declined declined = assertWhereDeclined(resolve(group(withDate, List.of("dt"),
                "activity_date >= '2026-01-01'")));
        Assertions.assertTrue(declined.detail().contains("a generated column reads"), declined.detail());

        Assertions.assertEquals("`k` > 0", resolved(resolve(group(withDate, List.of("dt"), "k > 0")))
                .wherePredicateSqlOrNull());
    }

    @Test
    public void translationLeavesTheFileGroupsWhereUntouched() {
        BrokerFileGroup group = defaultGroup("k > 0");
        Expr where = group.getWhereExpr();
        Expr slot = where.getChild(0);
        Expr zero = where.getChild(1);
        String before = AstToSQLBuilder.toSQL(where);

        resolved(resolve(group));

        Assertions.assertSame(slot, where.getChild(0));
        Assertions.assertSame(zero, where.getChild(1));
        Assertions.assertEquals(before, AstToSQLBuilder.toSQL(where));
        Assertions.assertEquals(InvalidType.INVALID, where.getType());
        Assertions.assertEquals(InvalidType.INVALID, slot.getType());
    }

    // --- WHERE gate ---

    @Test
    public void whereReadingTheClockIsDeclined() {
        schema.add(new Column("ts", DateType.DATETIME, true));
        List<ImportColumnDesc> withTs = columns("k", "g", "d", "v", "ts");
        assertWhereDeclined(resolve(group(withTs, List.of("dt"), "dt >= current_date()")));
        assertWhereDeclined(resolve(group(withTs, List.of("dt"), "dt >= date_format(now(), '%Y%m%d')")));
        // No call: the BE dates the TIME with the query's start time.
        String timeCast = "ts >= CAST(CAST('00:00:00' AS TIME) AS DATETIME)";
        String timeArgument = "k > year(CAST('10:00:00' AS TIME))";
        for (String where : List.of(timeCast, timeArgument)) {
            Assertions.assertTrue(SamplingPredicateGate.isDeterministicAndSafe(parse(where), null, null), where);
            assertWhereDeclined(resolve(group(withTs, List.of("dt"), where)));
        }

        String admitted = resolved(resolve(group(withTs, List.of("dt"), "k > abs(-5)"))).wherePredicateSqlOrNull();
        Assertions.assertTrue(admitted.contains("abs(-5)"), admitted);
    }

    @Test
    public void whereReadingTheSessionIsDeclined() {
        assertWhereDeclined(resolve(defaultGroup("upper(d) = 'É'")));
        assertWhereDeclined(resolve(defaultGroup("lower(d) = 'é'")));
        schema.add(new Column("vr", VariantType.VARIANT, true));
        assertWhereDeclined(resolve(group(columns("k", "g", "d", "v", "vr"), List.of("dt"), "CAST(vr AS VARCHAR) = 'x'")));

        resolved(resolve(defaultGroup("trim(d) = 'x'")));
    }

    @Test
    public void whereComparingAStringWithANumberIsDeclined() {
        useRealContext();
        schema.add(new Column("code", TypeFactory.createVarcharType(8), true));
        List<ImportColumnDesc> withCode = columns("k", "g", "d", "v", "code");
        List<String> equalities = List.of("code = 1", "code IN (1, 2)", "code <=> 1");

        context.getSessionVariable().setCboEqBaseType("varchar");
        Assertions.assertEquals("varchar", SampleSessionSemantics.capture(context.getSessionVariable()).variables()
                .get(SessionVariable.CBO_EQ_BASE_TYPE));
        Assertions.assertTrue(TypeManager.getCompatibleTypeForBinary(false, TypeFactory.createVarcharType(8),
                IntegerType.INT).isStringType());
        for (String where : equalities) {
            assertWhereDeclined(resolve(group(withCode, List.of("dt"), where)));
        }

        // As a SET before the load analyzes its WHERE: the load would compare at another type than the sample.
        context.getSessionVariable().setCboEqBaseType("double");
        Assertions.assertEquals(FloatType.DOUBLE, TypeManager.getCompatibleTypeForBinary(false,
                TypeFactory.createVarcharType(8), IntegerType.INT));
        for (String where : equalities) {
            assertWhereDeclined(resolve(group(withCode, List.of("dt"), where)));
        }

        for (String where : List.of("code = '01'", "code > 1", "k > abs(-5)")) {
            resolved(resolve(group(withCode, List.of("dt"), where)));
        }
    }

    @Test
    public void whereComparingANumericFileColumnWithAStringLiteralIsDeclined() {
        BrokerLoadColumnMapping.Declined declined = assertWhereDeclined(resolve(defaultGroup("k = '123'")));
        Assertions.assertTrue(declined.detail().contains("compares a string with a number for equality"),
                declined.detail());
    }

    @Test
    public void whereComputingADecimalIsDeclined() {
        schema.add(new Column("x", TypeFactory.createUnifiedDecimalType(38, 10), true));
        List<ImportColumnDesc> withX = columns("k", "g", "d", "v", "x");
        assertWhereDeclined(resolve(group(withX, List.of("dt"), "x * x > 1")));
        assertWhereDeclined(resolve(group(withX, List.of("dt"), "concat(d, 1.50) = 'a1.50'")));

        for (String where : List.of("x > 1.50", "x IN (1.50, 2.50)", "x IS NULL")) {
            resolved(resolve(group(withX, List.of("dt"), where)));
        }
    }

    @Test
    public void whereComparingAStringWithADecimalIsDeclined() {
        useRealContext();
        schema.add(new Column("code", TypeFactory.createVarcharType(8), true));
        schema.add(new Column("x", TypeFactory.createUnifiedDecimalType(9, 2), true));
        List<ImportColumnDesc> withCodeAndX = columns("k", "g", "d", "v", "code", "x");
        List<String> mixed = List.of("code BETWEEN 0.0000001 AND 0.0000002", "code > 1.5", "x > '1.5'");

        for (boolean strict : List.of(true, false)) {
            Deencapsulation.setField(context.getSessionVariable(), "cboDecimalCastStringStrict", strict);
            // The load's rewrite folds the bounds into the strings code is compared with.
            Type t = TypeFactory.createDecimalV3Type(PrimitiveType.DECIMAL32, 7, 7);
            String rewritten = new ScalarOperatorRewriter().rewrite(new BetweenPredicateOperator(false,
                            new ColumnRefOperator(1, TypeFactory.createVarcharType(8), "code", true),
                            ConstantOperator.createDecimal(new BigDecimal("0.0000001"), t),
                            ConstantOperator.createDecimal(new BigDecimal("0.0000002"), t)),
                    ScalarOperatorRewriter.DEFAULT_REWRITE_RULES).toString();
            Assertions.assertTrue(rewritten.contains(strict ? "0.0000001" : "1E-7"), rewritten);
            for (String where : mixed) {
                assertWhereDeclined(resolve(group(withCodeAndX, List.of("dt"), where)));
            }
        }

        resolved(resolve(group(withCodeAndX, List.of("dt"), "x BETWEEN 1.00 AND 2.00")));
    }

    @Test
    public void whereReadingAStructIsDeclined() {
        useRealContext();
        StructType lhsType = new StructType(List.of(new StructField("a", IntegerType.INT),
                new StructField("b", FloatType.DOUBLE)), true);
        StructType rhsType = new StructType(List.of(new StructField("b", FloatType.DOUBLE),
                new StructField("a", IntegerType.INT)), true);
        schema.add(new Column("lhs", lhsType, true));
        schema.add(new Column("rhs", rhsType, true));
        schema.add(new Column("la", new ArrayType(lhsType), true));
        schema.add(new Column("ra", new ArrayType(rhsType), true));
        List<ImportColumnDesc> withStructs = columns("k", "g", "d", "v", "lhs", "rhs", "la", "ra");
        long withoutByName = context.getSessionVariable().getSqlMode() & ~SqlModeHelper.MODE_STRUCT_CAST_BY_NAME;

        for (boolean byName : List.of(false, true)) {
            context.getSessionVariable().setSqlMode(
                    byName ? withoutByName | SqlModeHelper.MODE_STRUCT_CAST_BY_NAME : withoutByName);
            StructType pinned = (StructType) TypeManager.getCompatibleTypeForBinary(false, lhsType, rhsType);
            Assertions.assertEquals(byName ? IntegerType.INT : FloatType.DOUBLE, pinned.getField("a").getType());
            assertWhereDeclined(resolve(group(withStructs, List.of("dt"), "lhs = rhs")));
            assertWhereDeclined(resolve(group(withStructs, List.of("dt"), "la = ra")));
        }
    }

    @Test
    public void whereWithADateOrBinaryLiteralIsDeclined() {
        // A date literal keeps its DATE keyword, so it reads back as a date literal and not as a VARCHAR.
        String date = SamplingPredicateGate.toSql(parse("DATE '2026-01-01'"));
        Assertions.assertEquals("DATE '2026-01-01'", date);
        Assertions.assertEquals(DateLiteral.class, parse(date).getClass());
        Assertions.assertEquals("'6161'", SamplingPredicateGate.toSql(parse("X'6161'")));

        assertWhereDeclined(resolve(defaultGroup("d >= DATE '2026-01-01'")));
        schema.add(new Column("b", TypeFactory.createVarbinary(16), true));
        assertWhereDeclined(resolve(group(columns("k", "g", "d", "v", "b"), List.of("dt"), "b = X'6161'")));

        Assertions.assertEquals("`d` >= '2026-01-01'",
                resolved(resolve(defaultGroup("d >= '2026-01-01'"))).wherePredicateSqlOrNull());
        Assertions.assertEquals("`k` > -128", resolved(resolve(defaultGroup("k > -128"))).wherePredicateSqlOrNull());
    }

    @Test
    public void aGroupWhereThatIsNotBooleanDeclinesTheWholeSample() {
        // The load rejects WHERE k on its own, although the conjunction of both groups would cast k to BOOLEAN.
        Assertions.assertNotNull(SamplingPredicateGate.analyzedAgainst(parse("k AND v < 10"), List.of(k, v), null, null,
                context));
        assertWhereDeclined(resolve(defaultGroup("k"), defaultGroup("v < 10")));
    }

    @Test
    public void whereJoiningANonBooleanOperandIsDeclined() {
        // A session without enable_strict_type casts k to BOOLEAN; the sample session may set it and reject k.
        for (String where : List.of("v < 10 OR k", "NOT k AND v < 10")) {
            BrokerLoadColumnMapping.Declined declined = assertWhereDeclined(resolve(defaultGroup(where)));
            Assertions.assertTrue(declined.detail().contains("enable_strict_type"), declined.detail());
        }

        resolved(resolve(defaultGroup("v < 10 OR CAST(k AS BOOLEAN)")));
    }

    @Test
    public void whereCastingToATypeThatReadsBackDifferentlyIsDeclined() {
        Assertions.assertTrue(Config.enable_decimal_v3);
        Assertions.assertEquals(TypeFactory.createDecimalV3Type(PrimitiveType.DECIMAL64, 10, 2),
                castType(new TypeDef(TypeFactory.createDecimalV2Type(10, 2)).toString()));

        assertWhereDeclined(resolve(defaultGroup("CAST(k AS DECIMALV2(10,2)) > 0")));
        // The translated slot is CAST(`pv` AS DECIMAL(10,2)).
        schema.add(new Column("pv", TypeFactory.createDecimalV2Type(10, 2)));
        assertWhereDeclined(resolve(group(columns("k", "g", "d", "v"), List.of("dt", "pv"), "pv > 0")));

        resolved(resolve(defaultGroup("CAST(k AS DECIMAL(10,2)) > 0")));
        resolved(resolve(defaultGroup("k > 0")));
    }

    @Test
    public void aTypeWhoseParseThrowsAnyExceptionReadsBackAsAnotherType() {
        BrokerFileGroup cast = defaultGroup("CAST(k AS DECIMAL(10,2)) > 0");
        resolved(resolve(cast));
        BrokerLoadColumnMapping.Declined unparseable =
                assertWhereDeclined(resolveWhileParsingADecimalTypeThrows(new ParsingException("unparseable"), cast));
        BrokerLoadColumnMapping.Declined failing =
                assertWhereDeclined(resolveWhileParsingADecimalTypeThrows(new IllegalStateException("not a CAST"), cast));
        Assertions.assertEquals(unparseable.detail(), failing.detail());

        Column x = new Column("x", TypeFactory.createUnifiedDecimalType(10, 2));
        schema.add(x);
        sortKey = List.of(k, x);
        BrokerFileGroup decimalKey = group(columns("k", "g", "d", "v", "x"), List.of("dt"), null);
        Assertions.assertNull(resolved(resolve(decimalKey)).dataTierDeclineOrNull());
        BrokerLoadColumnMapping.Result unparseableKey =
                resolveWhileParsingADecimalTypeThrows(new ParsingException("unparseable"), decimalKey);
        assertDataTierDeclined(unparseableKey, "x");
        BrokerLoadColumnMapping.Result failingKey =
                resolveWhileParsingADecimalTypeThrows(new IllegalStateException("not a CAST"), decimalKey);
        Assertions.assertEquals(resolved(unparseableKey).dataTierDeclineOrNull(),
                resolved(failingKey).dataTierDeclineOrNull());
    }

    @Test
    public void whereLiteralsAreCheckedInTheSampleSqlMode() {
        schema.add(new Column("x", TypeFactory.createUnifiedDecimalType(9, 2), true));
        BrokerFileGroup group = group(columns("k", "g", "d", "v", "x"), List.of("dt"), "x > 1.50");
        long liveMode = context.getSessionVariable().getSqlMode();
        Assertions.assertFalse(SqlModeHelper.check(liveMode, SqlModeHelper.MODE_DOUBLE_LITERAL));

        sampleSqlMode = liveMode | SqlModeHelper.MODE_DOUBLE_LITERAL;
        assertWhereDeclined(resolve(group));

        sampleSqlMode = liveMode;
        resolved(resolve(group));
    }

    @Test
    public void aLargeInListIsDeclined() {
        useRealContext();
        context.getSessionVariable().setLargeInPredicateThreshold(3);
        Expr pinned = parse("k IN (1, 2, 3)");
        Assertions.assertInstanceOf(LargeInPredicate.class, pinned);
        Assertions.assertEquals(2, pinned.getChildren().size());
        assertWhereDeclined(resolve(defaultGroup("k IN (1, 2, 3)")));

        context.getSessionVariable().setLargeInPredicateThreshold(100000);
        largeInThreshold = () -> 3;
        assertWhereDeclined(resolve(defaultGroup("k IN (1, 2, 3)")));
        assertWhereDeclined(resolve(defaultGroup("d IN ('a', 'b', 'c')")));
        resolved(resolve(defaultGroup("k IN (1, 2)")));

        // Large-IN parsing off in the sample's session.
        largeInThreshold = () -> Integer.MAX_VALUE;
        resolved(resolve(defaultGroup("k IN (1, 2, 3)")));

        // Asked only when the WHERE holds an ordinary IN.
        largeInThreshold = () -> {
            throw new IllegalStateException("the threshold is not needed");
        };
        resolved(resolve(defaultGroup("k > 0")));
    }

    // --- recording a decline ---

    @Test
    public void declinesAreRecordedOnceWithTheirReason() {
        boolean savedHasInit = MetricRepo.hasInit;
        MetricRepo.hasInit = true;
        try {
            String filterLabel = SkipReason.UNSUPPORTED_LOAD_FILTER.name().toLowerCase();
            long filterBefore = MetricRepo.COUNTER_TABLET_PRE_SPLIT_ELIGIBILITY_SKIPPED.getMetric(filterLabel).getValue();
            PreSplitProfile whereProfile = new PreSplitProfile();
            BrokerLoadColumnMapping.Declined where = assertWhereDeclined(resolve(defaultGroup("nope > 0")));
            try (PreSplitProfile.Scope ignored = PreSplitProfile.startAttempt(whereProfile, LoadKind.BROKER_LOAD)) {
                where.record("t");
            }
            Assertions.assertEquals(filterBefore + 1L,
                    MetricRepo.COUNTER_TABLET_PRE_SPLIT_ELIGIBILITY_SKIPPED.getMetric(filterLabel).getValue().longValue());
            Assertions.assertEquals("SKIPPED: UNSUPPORTED_LOAD_FILTER",
                    whereProfile.toRuntimeProfile().getInfoString("Outcomes"));

            String missingLabel = SkipReason.SOURCE_MISSING_SAMPLED_COLUMN.name().toLowerCase();
            long missingBefore =
                    MetricRepo.COUNTER_TABLET_PRE_SPLIT_ELIGIBILITY_SKIPPED.getMetric(missingLabel).getValue();
            PreSplitProfile columnProfile = new PreSplitProfile();
            BrokerLoadColumnMapping.Declined column = assertDeclined(
                    resolve(group(columns("k", "d", "v"), List.of("dt"), null)), SkipReason.SOURCE_MISSING_SAMPLED_COLUMN, "g");
            try (PreSplitProfile.Scope ignored = PreSplitProfile.startAttempt(columnProfile, LoadKind.BROKER_LOAD)) {
                column.record("t");
            }
            Assertions.assertEquals(missingBefore + 1L,
                    MetricRepo.COUNTER_TABLET_PRE_SPLIT_ELIGIBILITY_SKIPPED.getMetric(missingLabel).getValue().longValue());
            Assertions.assertEquals("SKIPPED: SOURCE_MISSING_SAMPLED_COLUMN (g)",
                    columnProfile.toRuntimeProfile().getInfoString("Outcomes"));
        } finally {
            MetricRepo.hasInit = savedHasInit;
        }
    }

    // --- fixture ---

    private void useRealContext() {
        context = UtFrameUtils.createDefaultCtx();
        context.setThreadLocalInfo();
    }

    /** Resolves {@code groups} while parsing a CAST to a DECIMAL type throws {@code failure}. */
    private BrokerLoadColumnMapping.Result resolveWhileParsingADecimalTypeThrows(RuntimeException failure,
                                                                                 BrokerFileGroup... groups) {
        try (MockedStatic<SqlParser> ignored = mockStatic(SqlParser.class, invocation -> {
            if (invocation.getMethod().getName().equals("parseSqlToExpr")
                    && invocation.<String>getArgument(0).toUpperCase().startsWith("CAST(NULL AS DECIMAL")) {
                throw failure;
            }
            return invocation.callRealMethod();
        })) {
            return resolve(groups);
        }
    }

    private BrokerLoadColumnMapping.Result resolve(BrokerFileGroup... groups) {
        List<List<TBrokerFileStatus>> fileStatuses = Arrays.stream(groups).map(filesByGroup::get).toList();
        return BrokerLoadColumnMapping.resolve(List.of(groups), fileStatuses, schema, sortKey, rollups,
                partitionColumns, generatedColumnInputs,
                () -> BrokerLoadColumnMapping.readsOfGeneratedColumns(schema, MetaUtils.buildIdToColumn(schema)), () -> {
                    identityAsked = true;
                    return identityPartitioned;
                }, partialUpdate, context,
                sampleSqlMode != null ? sampleSqlMode : context.getSessionVariable().getSqlMode(), largeInThreshold);
    }

    /** {@code COLUMNS (k, g, d, v) COLUMNS FROM PATH AS (dt)} over one Parquet file. */
    private BrokerFileGroup defaultGroup(String whereSql) {
        return group(columns("k", "g", "d", "v"), List.of("dt"), whereSql);
    }

    private BrokerFileGroup group(List<ImportColumnDesc> columns, List<String> fromPath, String whereSql) {
        return group("parquet", List.of(PARQUET_FILE), columns, fromPath, whereSql);
    }

    private BrokerFileGroup csvGroup(List<ImportColumnDesc> columns, List<String> fromPath, String whereSql) {
        return group("csv", List.of(CSV_FILE), columns, fromPath, whereSql);
    }

    /**
     * A file group as {@code DataDescription} builds it: the bare entries of the COLUMNS list, then each
     * COLUMNS FROM PATH name as a bare entry, then the SET entries.
     */
    private BrokerFileGroup group(String format, List<String> files, List<ImportColumnDesc> columns,
                                  List<String> fromPath, String whereSql) {
        List<ImportColumnDesc> entries = new ArrayList<>();
        columns.stream().filter(ImportColumnDesc::isColumn).forEach(entries::add);
        fromPath.forEach(name -> entries.add(new ImportColumnDesc(name)));
        columns.stream().filter(entry -> !entry.isColumn()).forEach(entries::add);
        BrokerFileGroup group = mock(BrokerFileGroup.class);
        when(group.getColumnExprList()).thenReturn(entries);
        when(group.getColumnsFromPath()).thenReturn(fromPath);
        when(group.getWhereExpr()).thenReturn(whereSql == null ? null : parse(whereSql));
        when(group.getFileFormat()).thenReturn(format);
        filesByGroup.put(group, files.stream().map(path -> PresplitTestSupport.brokerFileStatus(path, 100L)).toList());
        return group;
    }

    private static List<ImportColumnDesc> columns(String... names) {
        return Arrays.stream(names).map(ImportColumnDesc::new).toList();
    }

    private static List<ImportColumnDesc> with(List<ImportColumnDesc> columns, ImportColumnDesc... more) {
        List<ImportColumnDesc> all = new ArrayList<>(columns);
        all.addAll(List.of(more));
        return all;
    }

    private static ImportColumnDesc set(String name, String exprSql) {
        return new ImportColumnDesc(name, parse(exprSql));
    }

    private static Expr parse(String sql) {
        return SqlParser.parseSqlToExpr(sql, SqlModeHelper.MODE_DEFAULT);
    }

    /** The type a CAST to {@code typeSql} parses back as. */
    private static Type castType(String typeSql) {
        return ((CastExpr) parse("CAST(NULL AS " + typeSql + ")")).getTargetTypeDef().getType();
    }

    private static List<String> names(List<Column> columns) {
        return columns.stream().map(Column::getName).toList();
    }

    private static BrokerLoadColumnMapping.Resolved resolved(BrokerLoadColumnMapping.Result result) {
        return Assertions.assertInstanceOf(BrokerLoadColumnMapping.Resolved.class, result);
    }

    /** {@code Resolved(null, {}, {}, [], [])} with no data-tier decline. */
    private static void assertPlain(BrokerLoadColumnMapping.Result result) {
        BrokerLoadColumnMapping.Resolved resolved = resolved(result);
        Assertions.assertNull(resolved.wherePredicateSqlOrNull());
        Assertions.assertEquals(Map.of(), resolved.targetToConstantSql());
        Assertions.assertEquals(Map.of(), resolved.targetToExpressionSql());
        Assertions.assertEquals(List.of(), resolved.whereInputColumns());
        Assertions.assertEquals(List.of(), resolved.pathKeyColumns());
        Assertions.assertNull(resolved.dataTierDeclineOrNull());
    }

    private static void assertDataTierDeclined(BrokerLoadColumnMapping.Result result, String columnName) {
        String decline = resolved(result).dataTierDeclineOrNull();
        Assertions.assertNotNull(decline);
        Assertions.assertTrue(decline.contains("\"" + columnName + "\""), decline);
    }

    private static void assertNotReadFromFiles(BrokerLoadColumnMapping.Result result, String... columnNames) {
        Assertions.assertEquals(Set.of(columnNames), Set.copyOf(resolved(result).sampledColumnsNotReadFromFiles()));
    }

    private static BrokerLoadColumnMapping.Declined assertDeclined(BrokerLoadColumnMapping.Result result,
                                                                   SkipReason reason, String columnName) {
        BrokerLoadColumnMapping.Declined declined =
                Assertions.assertInstanceOf(BrokerLoadColumnMapping.Declined.class, result);
        Assertions.assertEquals(reason, declined.reason());
        if (columnName == null) {
            Assertions.assertNull(declined.column());
        } else {
            Assertions.assertEquals(columnName, declined.column().getName());
        }
        return declined;
    }

    private static BrokerLoadColumnMapping.Declined assertWhereDeclined(BrokerLoadColumnMapping.Result result) {
        return assertDeclined(result, SkipReason.UNSUPPORTED_LOAD_FILTER, null);
    }
}
