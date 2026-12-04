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

import com.starrocks.thrift.TAccessPathType;
import com.starrocks.thrift.TColumnAccessPath;
import com.starrocks.thrift.TPrimitiveType;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;

/**
 * The value type of an access path is written by the optimizer from an <em>expression</em> type --
 * {@code PruneSubfieldRule} copies the target type of a cast such as {@code CAST(j->'$.s' AS char)}
 * onto the path -- but BE consumes it as a <em>storage</em> column type. CHAR has no storage
 * counterpart for a flat-JSON subfield (the sub-column on disk is VARCHAR) and a
 * length-less CHAR/VARCHAR carries the wildcard sentinel -1, which BE reads back as an unsigned
 * width of 4294967295. Both must be normalized away as the value type is recorded.
 */
public class ColumnAccessPathValueTypeTest {
    private static final int MAX_LEN = ScalarType.getOlapMaxVarcharLength();

    private static void assertStorageVarchar(Type actual) {
        Assertions.assertTrue(actual instanceof ScalarType, "expected a scalar type, got " + actual);
        ScalarType scalarType = (ScalarType) actual;
        Assertions.assertEquals(PrimitiveType.VARCHAR, scalarType.getPrimitiveType());
        Assertions.assertEquals(MAX_LEN, scalarType.getLength());
        Assertions.assertFalse(scalarType.isWildcardChar());
        Assertions.assertFalse(scalarType.isWildcardVarchar());
    }

    @Test
    public void constructorNormalizesCharAndUnsizedVarchar() {
        List<Type> unrepresentable = List.of(
                Type.CHAR,                        // CAST(x AS char)      -> wildcard CHAR(-1)
                ScalarType.createCharType(3),        // CAST(x AS char(3))
                ScalarType.createCharType(MAX_LEN),  // a sized CHAR is still not a storage type here
                Type.VARCHAR,                  // CAST(x AS varchar)   -> wildcard VARCHAR(-1)
                ScalarType.createVarcharType(0));

        for (Type sent : unrepresentable) {
            ColumnAccessPath path = new ColumnAccessPath(TAccessPathType.FIELD, "s", sent);
            assertStorageVarchar(path.getValueType());
        }
    }

    @Test
    public void setValueTypeNormalizesToo() {
        // SubfieldAccessPathNormalizer reaches the leaf through the setter, not the constructor
        ColumnAccessPath path = new ColumnAccessPath(TAccessPathType.FIELD, "s", Type.INVALID);
        path.setValueType(Type.CHAR);
        assertStorageVarchar(path.getValueType());

        path.setValueType(ScalarType.createCharType(3));
        assertStorageVarchar(path.getValueType());

        path.setValueType(Type.VARCHAR);
        assertStorageVarchar(path.getValueType());
    }

    @Test
    public void linearPathFactoriesNormalizeEveryNode() {
        ColumnAccessPath root = ColumnAccessPath.createLinearPath(List.of("j", "a", "s"), Type.CHAR);
        assertStorageVarchar(root.getValueType());
        assertStorageVarchar(root.getChildPath("a").getValueType());
        assertStorageVarchar(root.getChildPath("a").getChildPath("s").getValueType());

        ColumnAccessPath fromLinear = ColumnAccessPath.createFromLinearPath("j.s", Type.CHAR);
        assertStorageVarchar(fromLinear.getChildPath("s").getValueType());
    }

    /**
     * The storage width is widened rather than clamped: the reader must fetch the complete logical
     * subfield before an expression cast runs. An explicit {@code CAST(j->'$.s' AS char(3))} still
     * truncates according to the community CHAR expression rules; that width must not restrict the
     * storage buffer. Wildcard CHAR and VARCHAR reads retain their existing value semantics.
     * This is deliberately unlike {@code AnalyzerUtils#transformTableColumnType}, which keeps
     * {@code min(len, max)} because there the width really does bound a materialized column.
     */
    @Test
    public void aDeclaredWidthIsWidenedNotClamped() {
        ColumnAccessPath sized = new ColumnAccessPath(TAccessPathType.FIELD, "s", ScalarType.createVarcharType(37));
        assertStorageVarchar(sized.getValueType());
    }

    @Test
    public void nonStringTypesAreUntouched() {
        Assertions.assertSame(Type.JSON,
                new ColumnAccessPath(TAccessPathType.FIELD, "s", Type.JSON).getValueType());
        // 4.0 has no VARIANT type; retain the non-scalar identity guard with a supported complex type.
        Type arrayType = new ArrayType(Type.BIGINT);
        Assertions.assertSame(arrayType,
                new ColumnAccessPath(TAccessPathType.FIELD, "s", arrayType).getValueType());
        Assertions.assertSame(Type.BIGINT,
                new ColumnAccessPath(TAccessPathType.FIELD, "s", Type.BIGINT).getValueType());
        Assertions.assertSame(Type.INVALID,
                new ColumnAccessPath(TAccessPathType.FIELD, "s", Type.INVALID).getValueType());
        Assertions.assertNull(new ColumnAccessPath(TAccessPathType.FIELD, "s", null).getValueType());
    }

    /**
     * {@code Type.CHAR} and {@code Type.VARCHAR} are process-wide singletons and
     * {@code ScalarType#setLength} is a public, unvalidated, in-place setter -- normalizing by
     * mutating the type that came in would rewrite the wildcard types for the whole FE.
     */
    @Test
    public void normalizationDoesNotMutateTheWildcardSingletons() {
        Assertions.assertEquals(-1, Type.CHAR.getLength());
        Assertions.assertEquals(-1, Type.VARCHAR.getLength());

        ColumnAccessPath fromCtor = new ColumnAccessPath(TAccessPathType.FIELD, "s", Type.CHAR);
        ColumnAccessPath fromSetter = new ColumnAccessPath(TAccessPathType.FIELD, "s", Type.INVALID);
        fromSetter.setValueType(Type.VARCHAR);

        Assertions.assertEquals(-1, Type.CHAR.getLength());
        Assertions.assertTrue(Type.CHAR.isWildcardChar());
        Assertions.assertEquals(-1, Type.VARCHAR.getLength());
        Assertions.assertTrue(Type.VARCHAR.isWildcardVarchar());
        Assertions.assertNotSame(Type.CHAR, fromCtor.getValueType());
        Assertions.assertNotSame(Type.VARCHAR, fromSetter.getValueType());
    }

    /**
     * The only user-visible effect: a CHAR subfield path renders in {@code EXPLAIN VERBOSE} as the
     * VARCHAR storage type used to fetch its complete logical value. An explicit CHAR cast still
     * applies its own expression truncation after the read; normalization does not change that cast.
     */
    @Test
    public void explainRendersTheNormalizedType() {
        ColumnAccessPath root = new ColumnAccessPath(TAccessPathType.ROOT, "j", Type.INVALID);
        root.addChildPath(new ColumnAccessPath(TAccessPathType.FIELD, "s", Type.CHAR));

        Assertions.assertEquals("/j/s(varchar(" + MAX_LEN + "))", root.explain());
    }

    @Test
    public void thriftCarriesTheNormalizedType() {
        ColumnAccessPath path = new ColumnAccessPath(TAccessPathType.FIELD, "s", Type.CHAR);

        TColumnAccessPath thrift = path.toThrift();

        Assertions.assertTrue(thrift.isSetType_desc());
        Assertions.assertEquals(TPrimitiveType.VARCHAR, thrift.type_desc.types.get(0).scalar_type.type);
        Assertions.assertEquals(MAX_LEN, thrift.type_desc.types.get(0).scalar_type.len);
    }
}
