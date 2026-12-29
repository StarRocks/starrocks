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

import com.google.common.base.Preconditions;
import com.google.protobuf.ByteString;
import com.starrocks.common.Int128;
import com.starrocks.common.Range;
import com.starrocks.persist.image.ProtoKinds;
import com.starrocks.persist.proto.TabletRangePB;
import com.starrocks.persist.proto.TuplePB;
import com.starrocks.persist.proto.VariantPB;
import com.starrocks.type.Type;
import com.starrocks.type.TypeProtoConverter;

import java.math.BigDecimal;
import java.time.DateTimeException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

/**
 * Converts a tablet range (range of tuples of variants) to and from its image v3 messages.
 *
 * <p>TabletRange, Tuple and Variant already own {@code toProto} / {@code fromProto} methods for the BE-facing
 * messages in {@code com.starrocks.proto}, so the image conversions live here instead.
 */
public final class TabletRangeProtoConverter {
    private TabletRangeProtoConverter() {
    }

    public static TabletRangePB toProto(TabletRange tabletRange) {
        Range<Tuple> range = tabletRange.getRange();
        TabletRangePB.Builder builder = TabletRangePB.newBuilder()
                .setLowerBoundIncluded(range.isLowerBoundIncluded())
                .setUpperBoundIncluded(range.isUpperBoundIncluded());
        if (range.getLowerBound() != null) {
            builder.setLowerBound(toProto(range.getLowerBound()));
        }
        if (range.getUpperBound() != null) {
            builder.setUpperBound(toProto(range.getUpperBound()));
        }
        return builder.build();
    }

    public static TabletRange fromProto(TabletRangePB pb) {
        // An absent bound is an unbounded side, as in the GSON adapter.
        Tuple lower = pb.hasLowerBound() ? fromProto(pb.getLowerBound()) : null;
        Tuple upper = pb.hasUpperBound() ? fromProto(pb.getUpperBound()) : null;
        return new TabletRange(Range.of(lower, upper,
                lower != null && pb.hasLowerBoundIncluded() && pb.getLowerBoundIncluded(),
                upper != null && pb.hasUpperBoundIncluded() && pb.getUpperBoundIncluded()));
    }

    public static TuplePB toProto(Tuple tuple) {
        TuplePB.Builder builder = TuplePB.newBuilder();
        for (Variant value : tuple.getValues()) {
            builder.addValues(toProto(value));
        }
        return builder.build();
    }

    public static Tuple fromProto(TuplePB pb) {
        List<Variant> values = new ArrayList<>(pb.getValuesCount());
        for (VariantPB value : pb.getValuesList()) {
            try {
                Variant component = fromProto(value);
                if (component.getType() == null || !component.getType().isValid()) {
                    throw new IllegalArgumentException("missing type of tablet boundary component " + values.size());
                }
                values.add(component);
            } catch (IllegalArgumentException | DateTimeException | ArithmeticException e) {
                throw new IllegalArgumentException("invalid tablet boundary component " + values.size(), e);
            }
        }
        return new Tuple(values);
    }

    public static VariantPB toProto(Variant variant) {
        VariantPB.Builder builder = VariantPB.newBuilder();
        if (variant.type != null) {
            builder.setType(TypeProtoConverter.toProto(variant.type));
        }
        if (variant instanceof BoolVariant) {
            builder.setKind(VariantPB.Kind.BOOL).setBoolValue(((BoolVariant) variant).value);
        } else if (variant instanceof IntVariant) {
            builder.setKind(VariantPB.Kind.INT).setIntValue(((IntVariant) variant).value);
        } else if (variant instanceof LargeIntVariant) {
            builder.setKind(VariantPB.Kind.LARGE_INT);
            Int128 value = ((LargeIntVariant) variant).value;
            if (value != null) {
                builder.setLargeIntValue(value.toProto());
            }
        } else if (variant instanceof StringVariant stringVariant) {
            builder.setKind(VariantPB.Kind.STRING);
            byte[] value = stringVariant.getBytesValue();
            if (value != null) {
                ByteString bytes = ByteString.copyFrom(value);
                if (bytes.isValidUtf8()) {
                    builder.setStringValueBytes(bytes);
                } else {
                    builder.setKind(VariantPB.Kind.STRING_BYTES).setStringBytes(bytes);
                }
            }
        } else if (variant instanceof DateVariant) {
            DateVariant dateVariant = (DateVariant) variant;
            builder.setKind(VariantPB.Kind.DATE).setDate(VariantPB.DatePB.newBuilder()
                    .setSeconds(dateVariant.seconds).setNanos(dateVariant.nanos));
            // Keep older image readers able to recover both components of a date.
            builder.setDateSeconds(dateVariant.seconds).setDateNanos(dateVariant.nanos);
        } else if (variant instanceof DecimalVariant) {
            builder.setKind(VariantPB.Kind.DECIMAL);
            BigDecimal value = ((DecimalVariant) variant).value;
            if (value != null) {
                builder.setDecimalValue(value.toString());
            }
        } else if (variant instanceof NullVariant) {
            builder.setKind(VariantPB.Kind.NULL_VALUE);
        } else if (variant instanceof MinVariant) {
            builder.setKind(VariantPB.Kind.MINIMUM);
        } else if (variant instanceof MaxVariant) {
            builder.setKind(VariantPB.Kind.MAXIMUM);
        } else {
            throw new IllegalArgumentException("variant class " + variant.getClass().getName() + " cannot be persisted");
        }
        return builder.build();
    }

    public static Variant fromProto(VariantPB pb) {
        ProtoKinds.checkKnown(pb.getKind(), pb.getKindValue());
        Type type = pb.hasType() ? TypeProtoConverter.fromProto(pb.getType()) : null;
        switch (pb.getKind()) {
            case BOOL:
                Preconditions.checkArgument(pb.hasBoolValue(), "missing bool tablet boundary");
                return new BoolVariant(type, pb.getBoolValue());
            case INT:
                if (type == null || !type.isValid()) {
                    throw new IllegalArgumentException("missing type for integer tablet boundary");
                }
                Preconditions.checkArgument(pb.hasIntValue(), "missing integer tablet boundary");
                return new IntVariant(type, pb.getIntValue());
            case LARGE_INT:
                Preconditions.checkArgument(pb.hasLargeIntValue(), "missing large integer tablet boundary");
                return new LargeIntVariant(type, Int128.fromProto(pb.getLargeIntValue()));
            case STRING:
                Preconditions.checkArgument(pb.hasStringValue(), "missing string tablet boundary");
                return new StringVariant(type, pb.getStringValueBytes().toByteArray());
            case STRING_BYTES:
                if (!pb.hasStringBytes()) {
                    throw new IllegalArgumentException("missing raw bytes for string variant");
                }
                return new StringVariant(type, pb.getStringBytes().toByteArray());
            case DATE:
                Preconditions.checkArgument(pb.hasDate() || pb.hasDateSeconds(), "missing date tablet boundary");
                return new DateVariant(type, pb.hasDate()
                        ? Instant.ofEpochSecond(pb.getDate().getSeconds(), pb.getDate().getNanos())
                        : Instant.ofEpochSecond(pb.getDateSeconds(),
                                pb.hasDateNanos() ? pb.getDateNanos() : 0));
            case DECIMAL:
                if (!pb.hasDecimalValue() || type == null || !type.isDecimalOfAnyVersion()) {
                    throw new IllegalArgumentException("incomplete decimal tablet range boundary");
                }
                return new DecimalVariant(type, new BigDecimal(pb.getDecimalValue()));
            case NULL_VALUE:
                return new NullVariant(type);
            case MINIMUM:
                return new MinVariant(type);
            case MAXIMUM:
                return new MaxVariant(type);
            default:
                throw ProtoKinds.unknown(pb.getKind(), pb.getKindValue());
        }
    }
}
