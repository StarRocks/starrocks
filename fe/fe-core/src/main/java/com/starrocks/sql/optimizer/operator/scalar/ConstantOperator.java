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

package com.starrocks.sql.optimizer.operator.scalar;

import com.starrocks.common.util.DateUtils;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.SqlModeHelper;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.ast.expression.DecimalLiteral;
import com.starrocks.sql.common.ErrorType;
import com.starrocks.sql.common.StarRocksPlannerException;
import com.starrocks.sql.common.UnsupportedException;
import com.starrocks.sql.optimizer.base.ColumnRefSet;
import com.starrocks.sql.optimizer.operator.OperatorType;
import com.starrocks.sql.parser.ParsingException;
import com.starrocks.type.BooleanType;
import com.starrocks.type.CharType;
import com.starrocks.type.DateType;
import com.starrocks.type.DecimalType;
import com.starrocks.type.FloatType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.NullType;
import com.starrocks.type.PrimitiveType;
import com.starrocks.type.ScalarType;
import com.starrocks.type.Type;
import com.starrocks.type.VarcharType;
import org.apache.commons.lang3.StringUtils;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.RoundingMode;
import java.nio.charset.StandardCharsets;
import java.text.DecimalFormat;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.format.DateTimeParseException;
import java.time.format.ResolverStyle;
import java.time.temporal.ChronoField;
import java.time.temporal.ChronoUnit;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Function;
import javax.validation.constraints.NotNull;

import static com.starrocks.type.DateType.DATE;
import static com.starrocks.type.DateType.DATETIME;
import static com.starrocks.type.IntegerType.TINYINT;
import static java.util.Collections.emptyList;

/**
 * TYPE            |  JAVA_TYPE
 * TYPE_INVALID    |    null
 * TYPE_NULL       |    null
 * TYPE_BOOLEAN    |    boolean
 * TYPE_TINYINT    |    byte
 * TYPE_SMALLINT   |    short
 * TYPE_INT        |    int
 * TYPE_BIGINT     |    long
 * TYPE_LARGEINT   |    BigInteger
 * TYPE_FLOAT      |    double
 * TYPE_DOUBLE     |    double
 * TYPE_DATE       |    LocalDateTime
 * TYPE_DATETIME   |    LocalDateTime
 * TYPE_TIME       |    LocalDateTime
 * TYPE_DECIMAL    |    BigDecimal
 * TYPE_DECIMALV2  |    BigDecimal
 * TYPE_VARCHAR    |    String
 * TYPE_CHAR       |    String
 * TYPE_HLL        |    NOT_SUPPORT
 * TYPE_BITMAP     |    NOT_SUPPORT
 * TYPE_PERCENTILE |    NOT_SUPPORT
 */
public final class ConstantOperator extends ScalarOperator implements Comparable<ConstantOperator> {

    public static final LocalDateTime MAX_DATETIME = LocalDateTime.of(9999, 12, 31, 23, 59, 59);
    public static final LocalDateTime MIN_DATETIME = LocalDateTime.of(0, 1, 1, 0, 0, 0);

    public static final ConstantOperator NULL = ConstantOperator.createNull(BooleanType.BOOLEAN);
    public static final ConstantOperator TRUE = ConstantOperator.createBoolean(true);
    public static final ConstantOperator FALSE = ConstantOperator.createBoolean(false);

    private static final BigInteger MAX_LARGE_INT = new BigInteger("2").pow(127).subtract(BigInteger.ONE);
    private static final BigInteger MIN_LARGE_INT = new BigInteger("2").pow(128).multiply(BigInteger.valueOf(-1));

    private static final DateTimeFormatter SQL_DATETIME_WITH_OFFSET_FORMATTER = new DateTimeFormatterBuilder()
            .appendValue(ChronoField.YEAR, 4)
            .appendPattern("-MM-dd HH:mm:ss")
            .optionalStart()
            .appendFraction(ChronoField.NANO_OF_SECOND, 1, 6, true)
            .optionalEnd()
            .appendOffset("+HH:MM", "+00:00")
            .toFormatter(Locale.ROOT)
            .withResolverStyle(ResolverStyle.STRICT);

    private static final DateTimeFormatter SQL_DATE_WITH_UTC_FORMATTER = new DateTimeFormatterBuilder()
            .appendValue(ChronoField.YEAR, 4)
            .appendPattern("-MM-dd 'UTC'")
            .toFormatter(Locale.ROOT)
            .withResolverStyle(ResolverStyle.STRICT);

    private static void requiredValid(LocalDateTime dateTime) throws SemanticException {
        if (null == dateTime || dateTime.isBefore(MIN_DATETIME) || dateTime.isAfter(MAX_DATETIME)) {
            throw new SemanticException("Invalid date value: " + (dateTime == null ? "NULL" : dateTime.toString()));
        }
    }

    private static void requiredValid(double value) throws SemanticException {
        if (Double.isNaN(value) || Double.isInfinite(value)) {
            throw new SemanticException("Invalid float/double value: " + value);
        }
    }

    private final Object value;
    private final boolean isNull;

    private ConstantOperator(Type type) {
        super(OperatorType.CONSTANT, type);
        this.value = null;
        this.isNull = true;
    }

    public ConstantOperator(Object value, Type type) {
        super(OperatorType.CONSTANT, type);
        Objects.requireNonNull(value, "constant value is null");
        this.value = value;
        this.isNull = false;
    }

    public static ConstantOperator createObject(Object value, Type type) {
        return new ConstantOperator(value, type);
    }

    public static ConstantOperator createNullableObject(Object value, Type type) {
        if (value == null) {
            return createNull(type);
        } else {
            return createObject(value, type);
        }
    }

    public static ConstantOperator createNull(Type type) {
        return new ConstantOperator(type);
    }

    public static ConstantOperator createBoolean(boolean value) {
        return new ConstantOperator(value, BooleanType.BOOLEAN);
    }

    public static ConstantOperator createTinyInt(byte value) {
        return new ConstantOperator(value, TINYINT);
    }

    public static ConstantOperator createSmallInt(short value) {
        return new ConstantOperator(value, IntegerType.SMALLINT);
    }

    public static ConstantOperator createInt(int value) {
        return new ConstantOperator(value, IntegerType.INT);
    }

    public static ConstantOperator createBigint(long value) {
        return new ConstantOperator(value, IntegerType.BIGINT);
    }

    public static ConstantOperator createLargeInt(BigInteger value) {
        return new ConstantOperator(value, IntegerType.LARGEINT);
    }

    public static ConstantOperator createFloat(double value) throws SemanticException {
        requiredValid(value);
        return new ConstantOperator(value, FloatType.FLOAT);
    }

    public static ConstantOperator createDouble(double value) throws SemanticException {
        requiredValid(value);
        return new ConstantOperator(value, FloatType.DOUBLE);
    }

    public static ConstantOperator createDate(LocalDateTime value) throws SemanticException {
        requiredValid(value);
        return new ConstantOperator(value, DateType.DATE);
    }

    public static ConstantOperator createDatetime(LocalDateTime value) throws SemanticException {
        requiredValid(value);
        return new ConstantOperator(value, DateType.DATETIME);
    }

    public static ConstantOperator createDateOrNull(@NotNull LocalDateTime value) {
        if (value.isBefore(MIN_DATETIME) || value.isAfter(MAX_DATETIME)) {
            return ConstantOperator.createNull(DATE);
        } else {
            return new ConstantOperator(value, DateType.DATE);
        }
    }

    public static ConstantOperator createDatetimeOrNull(@NotNull LocalDateTime value) {
        if (value.isBefore(MIN_DATETIME) || value.isAfter(MAX_DATETIME)) {
            return ConstantOperator.createNull(DATETIME);
        } else {
            return new ConstantOperator(value, DateType.DATETIME);
        }
    }

    public static ConstantOperator createDatetime(LocalDateTime value, Type dateType) {
        return new ConstantOperator(value, dateType);
    }

    public static ConstantOperator createTime(double value) {
        return new ConstantOperator(value, DateType.TIME);
    }

    public static ConstantOperator createDecimal(BigDecimal value, Type type) {
        return new ConstantOperator(value, type);
    }

    public static ConstantOperator createVarchar(String value) {
        return new ConstantOperator(value, VarcharType.VARCHAR);
    }

    public static ConstantOperator createChar(String value) {
        return new ConstantOperator(value, CharType.CHAR);
    }

    public static ConstantOperator createChar(String value, Type charType) {
        return new ConstantOperator(value, charType);
    }

    public static ConstantOperator createBinary(byte[] value, Type binaryType) {
        return new ConstantOperator(value, binaryType);
    }

    public static ConstantOperator createExampleValueByType(Type type) {
        if (type.isTinyint()) {
            return createTinyInt((byte) 1);
        } else if (type.isSmallint()) {
            return createSmallInt((short) 1);
        } else if (type.isInt()) {
            return createInt(1);
        } else if (type.isBigint()) {
            return createBigint(1L);
        } else if (type.isLargeint()) {
            return createLargeInt(new BigInteger("1"));
        } else if (type.isDate()) {
            return createDate(LocalDateTime.of(2000, 1, 1, 00, 00, 00));
        } else if (type.isDatetime()) {
            return createDatetime(LocalDateTime.of(2000, 1, 1, 00, 00, 00));
        } else {
            throw new IllegalArgumentException("unsupported type: " + type);
        }
    }

    public boolean isNull() {
        return isNull;
    }

    public boolean isZero() {
        boolean isZero;
        if (isNull || value == null) {
            return false;
        }
        if (type.isInt()) {
            Integer val = (Integer) value;
            isZero = (val.compareTo(0) == 0);
        } else if (type.isBigint()) {
            Long val = (Long) value;
            isZero = (val.compareTo(0L) == 0);
        } else if (type.isLargeint()) {
            BigInteger val = (BigInteger) value;
            isZero = (val.compareTo(BigInteger.ZERO) == 0);
        } else if (type.isFloat()) {
            Float val = (Float) value;
            isZero = (val.compareTo(0.0f) == 0);
        } else if (type.isDouble()) {
            Double val = (Double) value;
            isZero = (val.compareTo(0.0) == 0);
        } else if (type.isDecimalV3()) {
            BigDecimal val = (BigDecimal) value;
            isZero = (val.compareTo(BigDecimal.ZERO) == 0);
        } else {
            isZero = false;
        }
        return isZero;
    }

    @Override
    public boolean isConstant() {
        return true;
    }

    @Override
    public boolean isVariable() {
        return false;
    }

    public Object getValue() {
        return value;
    }

    @Override
    public List<ScalarOperator> getChildren() {
        // constant scalar operator should be the leaf node
        return emptyList();
    }

    @Override
    public ScalarOperator getChild(int index) {
        return null;
    }

    @Override
    public void setChild(int index, ScalarOperator child) {
    }

    public ColumnRefSet getUsedColumns() {
        return new ColumnRefSet();
    }

    public boolean getBoolean() {
        return (boolean) Optional.ofNullable(value).orElse(false);
    }

    public byte getTinyInt() {
        return (byte) Optional.ofNullable(value).orElse((byte) 0);
    }

    public short getSmallint() {
        return (short) Optional.ofNullable(value).orElse((short) 0);
    }

    public int getInt() {
        return (int) Optional.ofNullable(value).orElse(0);
    }

    public long getBigint() {
        return (long) Optional.ofNullable(value).orElse((long) 0);
    }

    public BigInteger getLargeInt() {
        return (BigInteger) Optional.ofNullable(value).orElse(new BigInteger("0"));
    }

    public double getDouble() {
        return (double) Optional.ofNullable(value).orElse((double) 0);
    }

    public double getFloat() {
        return (double) Optional.ofNullable(value).orElse((double) 0);
    }

    public LocalDateTime getDate() {
        return (LocalDateTime) Optional.ofNullable(value).orElse(LocalDateTime.MIN);
    }

    public LocalDateTime getDatetime() {
        return (LocalDateTime) Optional.ofNullable(value).orElse(LocalDateTime.MIN);
    }

    public double getTime() {
        return (double) Optional.ofNullable(value).orElse(0);
    }

    public BigDecimal getDecimal() {
        return (BigDecimal) Optional.ofNullable(value).orElse(new BigDecimal(0));
    }

    public String getVarchar() {
        return (String) Optional.ofNullable(value).orElse("");
    }

    public String getChar() {
        return (String) Optional.ofNullable(value).orElse("");
    }

    public byte[] getBinary() {
        return (byte[]) (value);
    }

    @Override
    public String toString() {
        if (isNull()) {
            return "null";
        } else if (type.isDatetime()) {
            LocalDateTime time = (LocalDateTime) Optional.ofNullable(value).orElse(LocalDateTime.MIN);
            if (time.getNano() != 0) {
                return time.format(DateUtils.DATE_TIME_MS_FORMATTER_UNIX);
            }
            return time.format(DateUtils.DATE_TIME_FORMATTER_UNIX);
        } else if (type.isDate()) {
            LocalDateTime time = (LocalDateTime) Optional.ofNullable(value).orElse(LocalDateTime.MIN);
            return time.format(DateUtils.DATE_FORMATTER_UNIX);
        } else if (type.isTime()) {
            // Time is a double value but we only need int when casting to datetime
            if (value instanceof Double) {
                return String.valueOf(((Double) value).intValue());
            }
        } else if (type.isFloatingPointType()) {
            double val = (double) Optional.ofNullable(value).orElse((double) 0);
            BigDecimal decimal = BigDecimal.valueOf(val);
            return decimal.stripTrailingZeros().toPlainString();
        }

        if (ConnectContext.get() != null &&
                !ConnectContext.get().getSessionVariable().isCboDecimalCastStringStrict()) {
            return String.valueOf(value);
        }

        if (type.isDecimalV2()) {
            // remove trailing zero and use plain string, keep same with BE
            return ((BigDecimal) value).stripTrailingZeros().toPlainString();
        } else if (type.isDecimalOfAnyVersion()) {
            // align zero, keep same with BE
            int scale = ((ScalarType) type).getScalarScale();
            BigDecimal val = (BigDecimal) value;
            DecimalFormat df = new DecimalFormat((scale == 0 ? "0" : "0.") + StringUtils.repeat("0", scale));
            return df.format(val);
        }

        return String.valueOf(value);
    }

    @Override
    public int hashCodeSelf() {
        // equalsSelf matches CHAR and VARCHAR through matchesType(), so both hash as VARCHAR
        PrimitiveType hashType = type.isStringType() ? PrimitiveType.VARCHAR : type.getPrimitiveType();
        // deepHashCode hashes an array value (a binary value is a byte[]) by its contents
        return Arrays.deepHashCode(new Object[] {value, hashType, isNull});
    }

    @Override
    public boolean equalsSelf(Object obj) {
        if (this == obj) {
            return true;
        }
        if (obj == null || getClass() != obj.getClass()) {
            return false;
        }
        ConstantOperator that = (ConstantOperator) obj;
        // deepEquals compares an array value (a binary value is a byte[]) by its contents
        return isNull == that.isNull &&
                Objects.deepEquals(value, that.value) &&
                type.matchesType(that.getType());
    }

    @Override
    public boolean equals(Object obj) {
        return equalsSelf(obj);
    }

    @Override
    public <R, C> R accept(ScalarOperatorVisitor<R, C> visitor, C context) {
        return  visitor.visitConstant(this, context);
    }

    @Override
    public int compareTo(ConstantOperator o) {
        // must keep type same
        if (isNull() && o.isNull()) {
            return 0;
        } else if (isNull() || o.isNull()) {
            return isNull() ? -1 : 1;
        }

        PrimitiveType t = type.getPrimitiveType();
        // char is same with varchar, but equivalence expression deriver can't keep same in some expression
        if (t != o.getType().getPrimitiveType()
                && (!t.isCharFamily() && !o.getType().getPrimitiveType().isCharFamily())
                && (!t.isDecimalOfAnyVersion() && !o.getType().getPrimitiveType().isDecimalOfAnyVersion())) {
            throw new StarRocksPlannerException("Constant " + this + " can't compare with Constant " + o,
                    ErrorType.INTERNAL_ERROR);
        }

        if (t == PrimitiveType.BOOLEAN) {
            return Boolean.compare(getBoolean(), o.getBoolean());
        } else if (t == PrimitiveType.TINYINT) {
            return Byte.compare(getTinyInt(), o.getTinyInt());
        } else if (t == PrimitiveType.SMALLINT) {
            return Short.compare(getSmallint(), o.getSmallint());
        } else if (t == PrimitiveType.INT) {
            return Integer.compare(getInt(), o.getInt());
        } else if (t == PrimitiveType.BIGINT) {
            return Long.compare(getBigint(), o.getBigint());
        } else if (t == PrimitiveType.LARGEINT) {
            return getLargeInt().compareTo(o.getLargeInt());
        } else if (t == PrimitiveType.FLOAT || t == PrimitiveType.TIME) {
            return compareDouble(getDouble(), o.getDouble());
        } else if (t == PrimitiveType.DOUBLE) {
            return compareDouble(getDouble(), o.getDouble());
        } else if (t == PrimitiveType.DATE || t == PrimitiveType.DATETIME) {
            return getDatetime().compareTo(o.getDatetime());
        } else if (t.isDecimalOfAnyVersion()) {
            return getDecimal().compareTo(o.getDecimal());
        } else if (t == PrimitiveType.CHAR || t == PrimitiveType.VARCHAR) {
            return compareCodePoints(getVarchar(), o.getVarchar());
        } else if (t == PrimitiveType.BINARY || t == PrimitiveType.VARBINARY) {
            // unsigned bytewise, a prefix first, as the BE compares the Slices
            return Arrays.compareUnsigned(getBinary(), o.getBinary());
        }

        return -1;
    }

    // Compare two strings by Unicode code point, which is the unsigned UTF-8 byte order the BE compares strings in.
    // String.compareTo compares UTF-16 code units, which puts U+E000..U+FFFF after every supplementary character
    // (stored as surrogates 0xD800..0xDFFF): it would order '，' (U+FF0C) after '😀' (U+1F600).
    private static int compareCodePoints(String a, String b) {
        int n = Math.min(a.length(), b.length());
        for (int i = 0; i < n; i++) {
            char x = a.charAt(i);
            char y = b.charAt(i);
            if (x != y) {
                boolean surrogate = Character.isSurrogate(x);
                if (surrogate != Character.isSurrogate(y)) {
                    // a surrogate starts a code point above U+FFFF, so it sorts after any other character
                    return surrogate ? 1 : -1;
                }
                return x - y;
            }
        }
        return a.length() - b.length();
    }

    // Compare two IEEE-754 values the way the BE does at runtime. Double.compare orders -0.0
    // strictly below +0.0 and reports the two unequal, which makes the FE fold "-0.0 = 0.0" to
    // false and "-0.0 < 0" to true -- the opposite of how the same value read from a column is
    // evaluated (issue #80066). Treat any IEEE-equal pair (including -0.0 vs +0.0) as equal, and
    // defer to Double.compare for everything else so NaN keeps a consistent total order. Like
    // BigDecimal, this ordering is intentionally inconsistent with equals() for the -0.0/+0.0 pair.
    private static int compareDouble(double left, double right) {
        if (left == right) {
            // true for -0.0 == +0.0 (and every other IEEE-equal pair); false when either is NaN.
            return 0;
        }
        return Double.compare(left, right);
    }

    @Override
    public boolean isNullable() {
        return type.equals(NullType.NULL) || isNull;
    }

    public Optional<ConstantOperator> castToStrictly(Type type) {
        if (!type.isDecimalV3()) {
            return castTo(type);
        }

        try {
            BigDecimal decimal = new BigDecimal(value.toString());
            ScalarType scalarType = (ScalarType) type;
            if (!DecimalLiteral.checkLiteralOverflowInDecimalStyle(decimal, scalarType)) {
                return Optional.of(ConstantOperator.createNull(type));
            }
            int realScale = DecimalLiteral.getRealScale(decimal);
            int scale = scalarType.getScalarScale();
            if (scale <= realScale) {
                decimal = decimal.setScale(scale, RoundingMode.HALF_UP);
            }

            if (scalarType.getScalarScale() == 0 && scalarType.getScalarPrecision() == 0) {
                return Optional.empty();
            }
            return Optional.of(ConstantOperator.createDecimal(decimal, type));
        } catch (Exception ignore) {
            return Optional.empty();
        }
    }

    public Optional<ConstantOperator> castTo(Type desc) {
        if ((type.isTime() || desc.isTime()) && !(type.isTime() && desc.isDatetime())) {
            // Don't support constant time cast to types other than datetime in FE
            return Optional.empty();
        }

        if (type.getPrimitiveType().isBinaryType()) {
            return castBinaryTo(desc);
        }

        String childString = toString();
        if (getType().isBoolean()) {
            childString = getBoolean() ? "1" : "0";
        }

        ConstantOperator res = null;
        if (desc.isFixedPointType() && type.isFloatingPointType()) {
            childString = childString.split("\\.")[0];
        }
        try {
            if (desc.isBoolean()) {
                if ("FALSE".equalsIgnoreCase(childString) || "0".equalsIgnoreCase(childString)) {
                    res = ConstantOperator.createBoolean(false);
                } else if ("TRUE".equalsIgnoreCase(childString) || "1".equalsIgnoreCase(childString)) {
                    res = ConstantOperator.createBoolean(true);
                }
            } else if (desc.isTinyint()) {
                res = ConstantOperator.createTinyInt(Byte.parseByte(childString.trim()));
            } else if (desc.isSmallint()) {
                res = ConstantOperator.createSmallInt(Short.parseShort(childString.trim()));
            } else if (desc.isInt()) {
                if (DateType.DATE.equals(type)) {
                    childString = DateUtils.convertDateFormaterToDateKeyFormater(childString);
                }
                res = ConstantOperator.createInt(Integer.parseInt(childString.trim()));
            } else if (desc.isBigint()) {
                if (DateType.DATE.equals(type)) {
                    childString = DateUtils.convertDateFormaterToDateKeyFormater(childString);
                } else if (DateType.DATETIME.equals(type)) {
                    childString = DateUtils.convertDateTimeFormaterToSecondFormater(childString);
                }
                res = ConstantOperator.createBigint(Long.parseLong(childString.trim()));
            } else if (desc.isLargeint()) {
                if (DateType.DATE.equals(type)) {
                    childString = DateUtils.convertDateFormaterToDateKeyFormater(childString);
                } else if (DateType.DATETIME.equals(type)) {
                    childString = DateUtils.convertDateTimeFormaterToSecondFormater(childString);
                }
                res = ConstantOperator.createLargeInt(new BigInteger(childString.trim()));
            } else if (desc.isFloat()) {
                if (DateType.DATE.equals(type)) {
                    childString = DateUtils.convertDateFormaterToDateKeyFormater(childString);
                } else if (DateType.DATETIME.equals(type)) {
                    childString = DateUtils.convertDateTimeFormaterToSecondFormater(childString);
                }
                res = ConstantOperator.createFloat(Double.parseDouble(childString));
            } else if (desc.isDouble()) {
                if (DateType.DATE.equals(type)) {
                    childString = DateUtils.convertDateFormaterToDateKeyFormater(childString);
                } else if (DateType.DATETIME.equals(type)) {
                    childString = DateUtils.convertDateTimeFormaterToSecondFormater(childString);
                }
                res = ConstantOperator.createDouble(Double.parseDouble(childString));
            } else if (desc.isDate() || desc.isDatetime()) {
                if (type.isTime()) {
                    // Cast time to datetime
                    String timeStr = StringUtils.strip(childString, "\r\n\t ");
                    int time = Integer.parseInt(timeStr);
                    int hours = time / 3600;
                    int minutes = (time % 3600) / 60;
                    int seconds = time % 60;
                    LocalDate date = LocalDate.now();
                    LocalTime localTime = LocalTime.of(hours, minutes, seconds);
                    LocalDateTime dateTime = LocalDateTime.of(date, localTime);
                    res = ConstantOperator.createDatetime(dateTime, desc);
                } else {
                    String dateStr = StringUtils.strip(childString, "\r\n\t ");
                    if (type.isNumericType() && !isNumericDateLiteral(dateStr)) {
                        // The BE casts numbers with its numeric date rules, not the string parser
                        // (e.g. 11111 -> 2001-11-11); fold only YYYYMMDD and YYYYMMDDHHMMSS, where both agree.
                        return Optional.empty();
                    }
                    if (type.isStringType() && DateUtils.isDateWithBadTimeSeparatorLikeBE(childString)) {
                        // The BE casts it to NULL; the zone-aware parsers below would accept e.g. a lowercase 't'.
                        return Optional.empty();
                    }
                    LocalDateTime dateTime = parseDateTimeForCast(dateStr);
                    if (DateType.DATE.equals(desc)) {
                        dateTime = dateTime.truncatedTo(ChronoUnit.DAYS);
                    }
                    res = ConstantOperator.createDatetime(dateTime, desc);
                }
            } else if (desc.isDecimalV2()) {
                res = ConstantOperator.createDecimal(BigDecimal.valueOf(Double.parseDouble(childString)),
                        DecimalType.DECIMALV2);
            } else if (desc.isDecimalV3()) {
                BigDecimal decimal = new BigDecimal(childString);
                ScalarType scalarType = (ScalarType) desc;
                try {
                    DecimalLiteral.checkLiteralOverflowInBinaryStyle(decimal, scalarType);
                    int realScale = DecimalLiteral.getRealScale(decimal);
                    int scale = scalarType.getScalarScale();
                    if (scale <= realScale) {
                        decimal = decimal.setScale(scale, RoundingMode.HALF_UP);
                    }
                    res = ConstantOperator.createDecimal(decimal, desc);
                } catch (ParsingException ignored) {
                    res = ConstantOperator.createNull(desc);
                }

            } else if (desc.isChar() || desc.isVarchar()) {
                res = ConstantOperator.createChar(childString, desc);
            } else if (desc.isScalarType(PrimitiveType.BINARY) || desc.isScalarType(PrimitiveType.VARBINARY)) {
                res = ConstantOperator.createBinary(childString.getBytes(), desc);
            }
        } catch (Exception e) {
            return Optional.empty();
        }

        return Optional.ofNullable(res);
    }

    private static boolean isNumericDateLiteral(String str) {
        return (str.length() == 8 || str.length() == 14) && str.chars().allMatch(c -> c >= '0' && c <= '9');
    }

    private static LocalDateTime parseDateTimeForCast(String dateStr) {
        try {
            return DateUtils.parseStrictDateTime(dateStr);
        } catch (DateTimeParseException e) {
            return parseDateTimeWithOffsetForCast(dateStr);
        }
    }

    private static LocalDateTime parseDateTimeWithOffsetForCast(String dateStr) {
        // The BE string cast preserves wall-clock fields and ignores the numeric offset. Only add
        // SQL space-separated numeric-offset and UTC forms here; retain the existing ISO/T behavior.
        // Limit fractions to microseconds so folding cannot introduce precision the BE does not keep.
        // Date-only UTC is midnight in wall-clock fields, not an instant converted in the JVM zone.
        // Keep its strict format separate: making the datetime fields optional would accept new forms.
        LocalDateTime dateTime;
        if (dateStr.length() == 14 && dateStr.endsWith(" UTC")) {
            dateTime = LocalDate.parse(dateStr, SQL_DATE_WITH_UTC_FORMATTER).atStartOfDay();
        } else {
            // UTC is a fixed zero offset. Validate the entire datetime prefix; do not accept other zones.
            String value = dateStr.endsWith(" UTC")
                    ? dateStr.substring(0, dateStr.length() - " UTC".length()) + "+00:00" : dateStr;
            dateTime = OffsetDateTime.parse(value, SQL_DATETIME_WITH_OFFSET_FORMATTER).toLocalDateTime();
        }
        // Java treats year zero as a leap year, while the BE parser does not. Leave it to the BE.
        if (dateTime.getYear() < 1 || dateTime.getYear() > 9999) {
            throw new DateTimeParseException("Year outside supported cast range", dateStr, 0);
        }
        return dateTime;
    }

    /**
     * Fold a cast whose source is a BINARY/VARBINARY constant.
     * <p>
     * The value of such a constant is a {@code byte[]}, so {@link #toString()} yields the JVM default
     * {@code [B@<identityHashCode>}: it must never be used as the source value of a cast, otherwise the
     * identity hash gets baked into the plan as a real value and the result is both wrong and different
     * on every run.
     * <p>
     * The BE implements binary -> string as a raw passthrough of the underlying column
     * (VectorizedCastToStringExpr in be/src/exprs/cast_expr_tpl.hpp: VARBINARY and VARCHAR share the same
     * physical BinaryColumn, so type adaptation is the identity, with neither hex encoding nor length truncation).
     * FE folding has to produce exactly the same bytes; explicit CHAR(N) truncation is applied afterwards.
     */
    private Optional<ConstantOperator> castBinaryTo(Type desc) {
        byte[] bytes = isNull() ? null : getBinary();
        if (bytes == null) {
            return Optional.empty();
        }

        if (desc.isChar() || desc.isVarchar()) {
            // The FE carries string constants as java Strings and ships them to the BE as UTF-8, so folding
            // is only byte-exact when the bytes are valid UTF-8. Otherwise decoding substitutes U+FFFD and
            // the folded value would no longer match what the BE computes, so leave the cast to the BE.
            String decoded = new String(bytes, StandardCharsets.UTF_8);
            if (!Arrays.equals(decoded.getBytes(StandardCharsets.UTF_8), bytes)) {
                return Optional.empty();
            }
            return Optional.of(ConstantOperator.createChar(decoded, desc));
        }

        if (desc.getPrimitiveType().isBinaryType()) {
            // binary -> binary is the identity, the target length is not applied (the BE does not truncate).
            return Optional.of(ConstantOperator.createBinary(bytes, desc));
        }

        // The BE only supports casting a binary value to a string, so don't fold anything else either.
        return Optional.empty();
    }

    // Explicit SQL casts may truncate; generic type adaptation must preserve values for sink validation.
    public Optional<ConstantOperator> castToExplicitly(Type desc) {
        if (isNull()) {
            return Optional.of(ConstantOperator.createNull(desc));
        }
        // The BE casts these strings to NULL. Fold only explicit casts: an implicit cast may be the
        // sink adaptation of an INSERT, where the BE must see the failed cast to apply strict mode.
        // Keep the cast when the SQL mode turns a failed date cast into an error.
        if ((desc.isDate() || desc.isDatetime()) && type.isStringType() && !failedDateCastMustError()
                && DateUtils.isDateWithBadTimeSeparatorLikeBE(getVarchar())) {
            return Optional.of(ConstantOperator.createNull(desc));
        }
        Optional<ConstantOperator> result = castTo(desc);
        // A DECIMAL holds as many digits as its precision: castTo checks only the range of the type's storage
        // (checkLiteralOverflowInBinaryStyle), where the BE casts a value with more to NULL. As in the BE, a cast
        // between fully compatible types is not checked, since the planner takes it for one that gives no NULL.
        if (desc.isDecimalV3() && CastOperator.checksDecimalPrecision(getType(), desc, false)
                && result.isPresent() && !result.get().isNull()
                && !DecimalLiteral.checkLiteralOverflowInDecimalStyle(result.get().getDecimal(), (ScalarType) desc)) {
            // castTo rounds a FLOAT or DOUBLE by its decimal string, where the BE rounds its binary value, so it can
            // round up past the precision where the BE doesn't (9.995 is 9.99499...), and with ERROR_IF_OVERFLOW the
            // BE raises an error instead of giving NULL: leave such casts to the BE
            return getType().isFloatingPointType() || isErrorIfOverflow() ? Optional.empty()
                    : Optional.of(ConstantOperator.createNull(desc));
        }
        if (!desc.isChar() || ((ScalarType) desc).getLength() < 0) {
            return result;
        }
        int maxChars = ((ScalarType) desc).getLength();
        return result.map(value -> value.isNull() ? value :
                ConstantOperator.createChar(truncateToCodePoints(value.getVarchar(), maxChars), desc));
    }

    private static boolean failedDateCastMustError() {
        ConnectContext ctx = ConnectContext.get();
        return ctx != null && (ctx.getSessionVariable().getSqlMode()
                & (SqlModeHelper.MODE_ALLOW_THROW_EXCEPTION | SqlModeHelper.MODE_FORBID_INVALID_DATE)) != 0;
    }

    private static boolean isErrorIfOverflow() {
        ConnectContext ctx = ConnectContext.get();
        return ctx != null && SqlModeHelper.check(ctx.getSessionVariable().getSqlMode(),
                SqlModeHelper.MODE_ERROR_IF_OVERFLOW);
    }

    // Truncate to the first maxChars Unicode code points (MySQL CHAR(N) semantics). ASCII fast paths first.
    private static String truncateToCodePoints(String value, int maxChars) {
        if (maxChars <= 0) {
            return "";
        }
        if (value.length() <= maxChars) {
            // UTF-16 length is an upper bound on the code-point count, so the value already fits.
            return value;
        }
        int codePointCount = value.codePointCount(0, value.length());
        if (codePointCount <= maxChars) {
            return value;
        }
        int endIndex = value.offsetByCodePoints(0, maxChars);
        return value.substring(0, endIndex);
    }

    public Optional<ConstantOperator> successor() {
        return computeValue(1);
    }

    public Optional<ConstantOperator> predecessor() {
        return computeValue(-1);
    }

    private Optional<ConstantOperator> computeValue(int delta) {
        return computeWithLimits(delta,
                v -> (byte) (v + delta),
                v -> (short) (v + delta),
                v -> v + delta,
                v -> (long) v + delta,
                v -> v.add(BigInteger.valueOf(delta)),
                date -> date.plus(delta, ChronoUnit.DAYS),
                date -> date.plus(delta, ChronoUnit.SECONDS)
        );
    }

    private Optional<ConstantOperator> computeWithLimits(int delta,
                                                         Function<Byte, Byte> byteFunc,
                                                         Function<Short, Short> smallFunc,
                                                         Function<Integer, Integer> intFunc,
                                                         Function<Long, Long> longFunc,
                                                         Function<BigInteger, BigInteger> bigintFunc,
                                                         Function<LocalDateTime, LocalDateTime> dateFunc,
                                                         Function<LocalDateTime, LocalDateTime> datetimeFunc) {
        if (type.isTinyint()) {
            return compute(delta, getTinyInt(), Byte.MAX_VALUE, Byte.MIN_VALUE, byteFunc, ConstantOperator::createTinyInt);
        } else if (type.isSmallint()) {
            return compute(delta, getSmallint(), Short.MAX_VALUE, Short.MIN_VALUE, smallFunc, ConstantOperator::createSmallInt);
        } else if (type.isInt()) {
            return compute(delta, getInt(), Integer.MAX_VALUE, Integer.MIN_VALUE, intFunc, ConstantOperator::createInt);
        } else if (type.isBigint()) {
            return compute(delta, getBigint(), Long.MAX_VALUE, Long.MIN_VALUE, longFunc, ConstantOperator::createBigint);
        } else if (type.isLargeint()) {
            return compute(delta, getLargeInt(), MAX_LARGE_INT, MIN_LARGE_INT, bigintFunc, ConstantOperator::createLargeInt);
        } else if (type.isDatetime()) {
            return compute(delta, (LocalDateTime) value, LocalDateTime.MAX, LocalDateTime.MIN,
                    datetimeFunc, ConstantOperator::createDatetime);
        } else if (type.isDateType()) {
            return compute(delta, (LocalDateTime) value, LocalDate.MAX.atStartOfDay(), LocalDate.MIN.atStartOfDay(),
                    dateFunc, ConstantOperator::createDate);
        } else {
            return Optional.empty();
        }
    }

    private <T> Optional<ConstantOperator> compute(int delta,
            T value, T maxValue, T minValue, Function<T, T> func, Function<T, ConstantOperator> creator) {
        if ((delta > 0 && value.equals(maxValue)) || (delta < 0 && value.equals(minValue))) {
            return Optional.empty();
        } else {
            return Optional.of(creator.apply(func.apply(value)));
        }
    }

    public long distance(ConstantOperator other) {
        if (type.isTinyint()) {
            return other.getTinyInt() - getTinyInt();
        } else if (type.isSmallint()) {
            return other.getSmallint() - getSmallint();
        } else if (type.isInt()) {
            return other.getInt() - getInt();
        } else if (type.isBigint()) {
            return other.getBigint() - getBigint();
        } else if (type.isLargeint()) {
            return other.getLargeInt().subtract(getLargeInt()).longValue();
        } else if (type.isDatetime()) {
            return ChronoUnit.SECONDS.between(getDatetime(), other.getDatetime());
        } else if (type.isDateType()) {
            return ChronoUnit.DAYS.between(getDatetime(), other.getDatetime());
        } else {
            throw UnsupportedException.unsupportedException("unsupported distince for type:" + type);
        }
    }
}
