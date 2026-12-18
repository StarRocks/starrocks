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

package com.starrocks.connector.iceberg;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.starrocks.connector.RemoteFileInfo;
import com.starrocks.connector.RemoteFileInfoSource;
import com.starrocks.sql.ast.expression.BinaryType;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.InPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.rule.tree.VariantPathRewriteRule;
import com.starrocks.type.FloatType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.Type;
import com.starrocks.type.VarcharType;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Metrics;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.variants.ShreddedObject;
import org.apache.iceberg.variants.Variant;
import org.apache.iceberg.variants.VariantMetadata;
import org.apache.iceberg.variants.VariantValue;
import org.apache.iceberg.variants.Variants;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.nio.ByteBuffer;
import java.util.Iterator;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class VariantBoundsPrunerTest {
    private static final Schema SCHEMA = new Schema(
            Types.NestedField.required(1, "id", Types.IntegerType.get()),
            Types.NestedField.optional(2, "v", Types.VariantType.get()));
    private static final int VARIANT_ID = 2;
    private static int refId = 1;

    // The bounds of a variant column as Apache Iceberg writes them: an object keyed by the normalized path of every
    // fully shredded leaf field, with a typed primitive as the bound.
    private static ByteBuffer bound(Map<String, VariantValue> fields) {
        VariantMetadata metadata = Variants.metadata(fields.keySet());
        ShreddedObject object = Variants.object(metadata);
        fields.forEach(object::put);
        return Conversions.toByteBuffer(Types.VariantType.get(), Variant.of(metadata, object));
    }

    private static DataFile file(Map<String, VariantValue> lower, Map<String, VariantValue> upper) {
        Metrics metrics = new Metrics(100L, null, null, null, null,
                ImmutableMap.of(VARIANT_ID, bound(lower)), ImmutableMap.of(VARIANT_ID, bound(upper)));
        return DataFiles.builder(PartitionSpec.unpartitioned()).withPath("/f.parquet").withFileSizeInBytes(10)
                .withMetrics(metrics).build();
    }

    private static ColumnRefOperator pathRef(String name, Type type) {
        ColumnRefOperator ref = new ColumnRefOperator(refId++, type, name, true);
        ref.setHints(List.of(VariantPathRewriteRule.COLUMN_REF_HINT));
        return ref;
    }

    private static boolean mayMatch(DataFile file, ScalarOperator... conjuncts) {
        List<VariantBoundsPruner.PathPredicate> predicates =
                VariantBoundsPruner.extract(ImmutableList.copyOf(conjuncts), SCHEMA);
        return VariantBoundsPruner.mayMatch(file, predicates);
    }

    private static boolean mayMatch(Schema schema, DataFile file, ScalarOperator... conjuncts) {
        List<VariantBoundsPruner.PathPredicate> predicates =
                VariantBoundsPruner.extract(ImmutableList.copyOf(conjuncts), schema);
        return VariantBoundsPruner.mayMatch(file, predicates);
    }

    private static BinaryPredicateOperator compare(BinaryType type, ScalarOperator left, ScalarOperator right) {
        return new BinaryPredicateOperator(type, left, right);
    }

    @Test
    public void testIntegerPath() {
        DataFile file = file(ImmutableMap.of("$['userId']", Variants.of(10)), ImmutableMap.of("$['userId']", Variants.of(20)));
        ColumnRefOperator ref = pathRef("v.userId", IntegerType.BIGINT);
        // inside, on the bounds, and outside of them
        assertTrue(mayMatch(file, compare(BinaryType.EQ, ref, ConstantOperator.createBigint(15))));
        assertTrue(mayMatch(file, compare(BinaryType.EQ, ref, ConstantOperator.createBigint(10))));
        assertTrue(mayMatch(file, compare(BinaryType.EQ, ref, ConstantOperator.createBigint(20))));
        assertFalse(mayMatch(file, compare(BinaryType.EQ, ref, ConstantOperator.createBigint(9))));
        assertFalse(mayMatch(file, compare(BinaryType.EQ, ref, ConstantOperator.createBigint(21))));
        assertFalse(mayMatch(file, compare(BinaryType.GT, ref, ConstantOperator.createBigint(20))));
        assertTrue(mayMatch(file, compare(BinaryType.GE, ref, ConstantOperator.createBigint(20))));
        assertFalse(mayMatch(file, compare(BinaryType.LT, ref, ConstantOperator.createBigint(10))));
        assertTrue(mayMatch(file, compare(BinaryType.LE, ref, ConstantOperator.createBigint(10))));
        // the constant on the left: 5 < userId is userId > 5, and 25 < userId is userId > 25
        assertTrue(mayMatch(file, compare(BinaryType.LT, ConstantOperator.createBigint(5), ref)));
        assertFalse(mayMatch(file, compare(BinaryType.LT, ConstantOperator.createBigint(25), ref)));
        // != never skips
        assertTrue(mayMatch(file, compare(BinaryType.NE, ref, ConstantOperator.createBigint(15))));
    }

    @Test
    public void testInList() {
        DataFile file = file(ImmutableMap.of("$['userId']", Variants.of(10)), ImmutableMap.of("$['userId']", Variants.of(20)));
        ColumnRefOperator ref = pathRef("v.userId", IntegerType.BIGINT);
        assertFalse(mayMatch(file, new InPredicateOperator(false, ref, ConstantOperator.createBigint(1),
                ConstantOperator.createBigint(99))));
        assertTrue(mayMatch(file, new InPredicateOperator(false, ref, ConstantOperator.createBigint(1),
                ConstantOperator.createBigint(15))));
        // NOT IN never skips
        assertTrue(mayMatch(file, new InPredicateOperator(true, ref, ConstantOperator.createBigint(15))));
    }

    @Test
    public void testNestedPathDoubleAndString() {
        DataFile file = file(
                ImmutableMap.of("$['address']['zip']", Variants.of(90000), "$['price']", Variants.of(1.5),
                        "$['name']", Variants.of("almond")),
                ImmutableMap.of("$['address']['zip']", Variants.of(90999), "$['price']", Variants.of(9.5),
                        "$['name']", Variants.of("pear")));
        assertFalse(mayMatch(file, compare(BinaryType.GT, pathRef("v.address.zip", IntegerType.BIGINT),
                ConstantOperator.createBigint(91000))));
        assertTrue(mayMatch(file, compare(BinaryType.EQ, pathRef("v.address.zip", IntegerType.BIGINT),
                ConstantOperator.createBigint(90500))));
        assertFalse(mayMatch(file, compare(BinaryType.LT, pathRef("v.price", FloatType.DOUBLE),
                ConstantOperator.createDouble(1.0))));
        assertTrue(mayMatch(file, compare(BinaryType.LE, pathRef("v.price", FloatType.DOUBLE),
                ConstantOperator.createDouble(1.5))));
        assertFalse(mayMatch(file, compare(BinaryType.EQ, pathRef("v.name", VarcharType.VARCHAR),
                ConstantOperator.createVarchar("zebra"))));
        assertTrue(mayMatch(file, compare(BinaryType.EQ, pathRef("v.name", VarcharType.VARCHAR),
                ConstantOperator.createVarchar("banana"))));
    }

    @Test
    public void testFileIsKeptWhenThereIsDoubt() {
        DataFile file = file(ImmutableMap.of("$['userId']", Variants.of(10)), ImmutableMap.of("$['userId']", Variants.of(20)));
        // a path with no bound
        assertTrue(mayMatch(file, compare(BinaryType.GT, pathRef("v.other", IntegerType.BIGINT),
                ConstantOperator.createBigint(1000))));
        // a bound of another type than the path: a DOUBLE path over integer bounds is not compared
        assertTrue(mayMatch(file, compare(BinaryType.GT, pathRef("v.userId", FloatType.DOUBLE),
                ConstantOperator.createDouble(1000))));
        // a reference that is not a rewritten variant path, and a column that is not a variant
        ColumnRefOperator plain = new ColumnRefOperator(900, IntegerType.BIGINT, "v.userId", true);
        assertTrue(mayMatch(file, compare(BinaryType.GT, plain, ConstantOperator.createBigint(1000))));
        assertTrue(mayMatch(file, compare(BinaryType.GT, pathRef("id.userId", IntegerType.BIGINT),
                ConstantOperator.createBigint(1000))));
        // a file without bounds
        DataFile noBounds = DataFiles.builder(PartitionSpec.unpartitioned()).withPath("/g.parquet")
                .withFileSizeInBytes(10).withRecordCount(1).build();
        assertTrue(mayMatch(noBounds, compare(BinaryType.GT, pathRef("v.userId", IntegerType.BIGINT),
                ConstantOperator.createBigint(1000))));
    }

    // Iceberg and the backend order strings by their UTF-8 bytes. U+1F600 is the pair of UTF-16 code units D83D DE00,
    // which sorts before U+E000 as a Java string but after it as UTF-8 (F0 9F 98 80 against EE 80 80).
    @Test
    public void testStringBoundsAreComparedAsUtf8Bytes() {
        String emoji = new String(Character.toChars(0x1F600));
        String privateUse = new String(Character.toChars(0xE000));
        DataFile file = file(ImmutableMap.of("$['name']", Variants.of(emoji)),
                ImmutableMap.of("$['name']", Variants.of(emoji)));
        ColumnRefOperator name = pathRef("v.name", VarcharType.VARCHAR);
        // every value is above U+E000, so a comparison with "greater than" keeps the file and "less than" drops it
        assertTrue(mayMatch(file, compare(BinaryType.GT, name, ConstantOperator.createVarchar(privateUse))));
        assertTrue(mayMatch(file, compare(BinaryType.GE, name, ConstantOperator.createVarchar(privateUse))));
        assertFalse(mayMatch(file, compare(BinaryType.LT, name, ConstantOperator.createVarchar(privateUse))));
        assertFalse(mayMatch(file, compare(BinaryType.EQ, name, ConstantOperator.createVarchar(privateUse))));
        assertTrue(mayMatch(file, compare(BinaryType.EQ, name, ConstantOperator.createVarchar(emoji))));
        // a range that straddles the two characters
        DataFile straddling = file(ImmutableMap.of("$['name']", Variants.of(privateUse)),
                ImmutableMap.of("$['name']", Variants.of(emoji)));
        assertTrue(mayMatch(straddling, compare(BinaryType.EQ, name, ConstantOperator.createVarchar(emoji))));
        assertTrue(mayMatch(straddling, compare(BinaryType.EQ, name, ConstantOperator.createVarchar(privateUse))));
    }

    // A time travel binds the path to the historical schema. If a column was renamed since, the same name is another
    // field in the latest schema, whose bounds must not be used.
    @Test
    public void testFieldIdIsResolvedAgainstTheGivenSchema() {
        Schema readSchema = new Schema(
                Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "v", Types.VariantType.get()),
                Types.NestedField.optional(3, "w", Types.VariantType.get()));
        Schema latestSchema = new Schema(
                Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "w", Types.VariantType.get()),
                Types.NestedField.optional(3, "v", Types.VariantType.get()));
        // the bounds of field 2 only: a = 10 .. 20
        DataFile file = file(ImmutableMap.of("$['a']", Variants.of(10)), ImmutableMap.of("$['a']", Variants.of(20)));
        ScalarOperator excluded = compare(BinaryType.GT, pathRef("v.a", IntegerType.BIGINT),
                ConstantOperator.createBigint(500));
        assertFalse(mayMatch(readSchema, file, excluded));
        // against the latest schema `v` is field 3, which has no bounds: the file is kept
        assertTrue(mayMatch(latestSchema, file, excluded));
        assertEquals(List.of("v"), VariantBoundsPruner.variantColumnNames(
                VariantBoundsPruner.extract(ImmutableList.of(excluded), readSchema), readSchema));
    }

    // An incremental scan requests the statistics by name against the current schema of the table, while the paths are
    // bound to the schema that the query reads. The names are resolved by field id, so a renamed column is requested by
    // its new name, a reused old name is not mistaken for the field, and a dropped field is left out.
    @Test
    public void testStatisticsAreRequestedByNameInTheSchemaOfTheScan() {
        Schema readSchema = new Schema(
                Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "old", Types.VariantType.get()));
        Schema renamedAndReused = new Schema(
                Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "renamed", Types.VariantType.get()),
                Types.NestedField.optional(3, "old", Types.VariantType.get()));
        Schema dropped = new Schema(
                Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(3, "other", Types.VariantType.get()));
        ScalarOperator conjunct = compare(BinaryType.GT, pathRef("old.a", IntegerType.BIGINT),
                ConstantOperator.createBigint(5));
        List<VariantBoundsPruner.PathPredicate> predicates =
                VariantBoundsPruner.extract(ImmutableList.of(conjunct), readSchema);
        assertEquals(2, predicates.get(0).getVariantFieldId());
        // the same name binds to another field in the current schema, which is why the ids are kept
        assertEquals(3, VariantBoundsPruner.extract(ImmutableList.of(conjunct), renamedAndReused).get(0)
                .getVariantFieldId());
        assertEquals(List.of("renamed"), VariantBoundsPruner.variantColumnNames(predicates, renamedAndReused));
        assertEquals(List.of("old"), VariantBoundsPruner.variantColumnNames(predicates, readSchema));
        assertEquals(List.of(), VariantBoundsPruner.variantColumnNames(predicates, dropped));
    }

    @Test
    public void testAllConjunctsMustMatch() {
        DataFile file = file(ImmutableMap.of("$['a']", Variants.of(10), "$['b']", Variants.of(100)),
                ImmutableMap.of("$['a']", Variants.of(20), "$['b']", Variants.of(200)));
        ScalarOperator matches = compare(BinaryType.EQ, pathRef("v.a", IntegerType.BIGINT), ConstantOperator.createBigint(15));
        ScalarOperator excludes = compare(BinaryType.GT, pathRef("v.b", IntegerType.BIGINT), ConstantOperator.createBigint(500));
        assertTrue(mayMatch(file, matches));
        assertFalse(mayMatch(file, matches, excludes));
        assertEquals(List.of("v"), VariantBoundsPruner.variantColumnNames(
                VariantBoundsPruner.extract(ImmutableList.of(matches, excludes), SCHEMA), SCHEMA));
    }

    private static RemoteFileInfo icebergFile(DataFile file) {
        FileScanTask task = Mockito.mock(FileScanTask.class);
        Mockito.when(task.file()).thenReturn(file);
        return new IcebergRemoteFileInfo(task);
    }

    // A source over a list of files, which records that it was closed.
    private static final class ListSource implements RemoteFileInfoSource {
        private final Iterator<RemoteFileInfo> files;
        private boolean closed;

        ListSource(List<RemoteFileInfo> files) {
            this.files = files.iterator();
        }

        @Override
        public RemoteFileInfo getOutput() {
            return files.next();
        }

        @Override
        public boolean hasMoreOutput() {
            return files.hasNext();
        }

        @Override
        public void close() {
            closed = true;
        }
    }

    // The streaming source of the planning drops the files whose bounds exclude a comparison of a variant path, keeps
    // the others in their order, passes through what is not an Iceberg file, and closes the source that it wraps.
    @Test
    public void testStreamingSourceDropsTheFilesOutsideTheBounds() throws Exception {
        RemoteFileInfo low = icebergFile(file(ImmutableMap.of("$['a']", Variants.of(10)),
                ImmutableMap.of("$['a']", Variants.of(20))));
        RemoteFileInfo high = icebergFile(file(ImmutableMap.of("$['a']", Variants.of(30)),
                ImmutableMap.of("$['a']", Variants.of(40))));
        RemoteFileInfo other = new RemoteFileInfo();
        ListSource base = new ListSource(List.of(low, other, high, low));
        List<VariantBoundsPruner.PathPredicate> predicates = VariantBoundsPruner.extract(ImmutableList.of(
                compare(BinaryType.GT, pathRef("v.a", IntegerType.BIGINT), ConstantOperator.createBigint(25))), SCHEMA);

        RemoteFileInfoSource source = IcebergMetadata.filterByVariantBounds(base, predicates);
        // asking whether there is more output does not consume a file
        assertTrue(source.hasMoreOutput());
        assertTrue(source.hasMoreOutput());
        assertSame(other, source.getOutput());
        assertSame(high, source.getOutput());
        // the last file is below the bound: nothing is left
        assertFalse(source.hasMoreOutput());
        assertNull(source.getOutput());
        source.close();
        assertTrue(base.closed);
    }
}
