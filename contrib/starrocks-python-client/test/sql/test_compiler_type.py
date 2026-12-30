# Copyright 2021-present StarRocks, Inc. All rights reserved.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import datetime

import sqlalchemy as sa
from sqlalchemy import TIMESTAMP, Column, Enum, LargeBinary, MetaData, Table, Text, UnicodeText, testing
from sqlalchemy.dialects import mysql
from sqlalchemy.schema import CreateColumn
from sqlalchemy.testing import eq_, fixtures
from sqlalchemy.testing.assertions import AssertsCompiledSQL

from starrocks.datatype import (
    ARRAY,
    BIGINT,
    BINARY,
    BITMAP,
    BOOLEAN,
    CHAR,
    DATE,
    DATETIME,
    DECIMAL,
    DOUBLE,
    FLOAT,
    HLL,
    INTEGER,
    JSON,
    LARGEINT,
    MAP,
    PERCENTILE,
    SMALLINT,
    STRING,
    STRUCT,
    TINYINT,
    VARBINARY,
    VARCHAR,
    LeftOutCastResult,
)
from starrocks.dialect import StarRocksDialect


class _Float(sa.TypeDecorator):
    impl = sa.Float()
    cache_ok = True


class DataTypeCompileTest(fixtures.TestBase, AssertsCompiledSQL):
    """The DDL each StarRocks type renders, alone and as a column with constraints."""

    __dialect__ = StarRocksDialect()

    @testing.combinations(
        (TINYINT(), "TINYINT"),
        (TINYINT(1), "TINYINT(1)"),
        (SMALLINT(), "SMALLINT"),
        (INTEGER(), "INTEGER"),
        (BIGINT(), "BIGINT"),
        (BIGINT(20), "BIGINT(20)"),
        (LARGEINT(), "LARGEINT"),
        (BOOLEAN(), "BOOLEAN"),
        (DECIMAL(), "DECIMAL"),
        (DECIMAL(10), "DECIMAL(10)"),
        (DECIMAL(10, 2), "DECIMAL(10, 2)"),
        (DECIMAL(38, 18), "DECIMAL(38, 18)"),
        (FLOAT(), "FLOAT"),
        (FLOAT(10), "FLOAT"),
        (DOUBLE(), "DOUBLE"),
        (sa.REAL(), "FLOAT"),
        (mysql.REAL(10, 2), "FLOAT"),
        (CHAR(10), "CHAR(10)"),
        (VARCHAR(255), "VARCHAR(255)"),
        (VARCHAR(65533), "STRING"),
        (STRING(), "STRING"),
        (Text(), "STRING"),
        (Text(100), "STRING"),
        (UnicodeText(), "STRING"),
        (Enum("a", "bb"), "VARCHAR(2)"),
        (Enum("réveillé", "b"), "VARCHAR(10)"),
        (Enum("a", native_enum=True), "VARCHAR(1)"),
        (Enum("a", "bb", length=50, native_enum=False), "VARCHAR(50)"),
        (sa.NCHAR(5), "CHAR(5)"),
        (mysql.NCHAR(5), "CHAR(5)"),
        (mysql.CHAR(5, national=True), "CHAR(5)"),
        (mysql.CHAR(5, collation="utf8_bin"), "CHAR(5)"),
        (mysql.CHAR(5, binary=True), "CHAR(5)"),
        (sa.CHAR(), "CHAR"),
        (sa.NVARCHAR(5), "VARCHAR(5)"),
        (BINARY(), "BINARY"),
        (BINARY(10), "BINARY(10)"),
        (VARBINARY(), "VARBINARY"),
        (VARBINARY(255), "VARBINARY(255)"),
        (LargeBinary(), "BINARY"),
        (LargeBinary(100), "BINARY(100)"),
        (DATE(), "DATE"),
        (DATETIME(), "DATETIME"),
        (DATETIME(fsp=6), "DATETIME"),
        (sa.DateTime(), "DATETIME"),
        (TIMESTAMP(), "DATETIME"),
        (mysql.TIMESTAMP(fsp=3), "DATETIME"),
        (HLL(), "HLL"),
        (BITMAP(), "BITMAP"),
        (PERCENTILE(), "PERCENTILE"),
        (JSON(), "JSON"),
        argnames="type_, expected",
        id_="ra",
    )
    def test_scalar_type(self, type_, expected):
        """Binary types keep their declared length, Enum is a VARCHAR sized in UTF-8 bytes; VARCHAR at StarRocks' maximum length renders as STRING."""
        self.assert_compile(type_, expected)

    @testing.combinations(
        (ARRAY(INTEGER), "ARRAY<INTEGER>"),
        (ARRAY(VARCHAR(50)), "ARRAY<VARCHAR(50)>"),
        (ARRAY(ARRAY(INTEGER)), "ARRAY<ARRAY<INTEGER>>"),
        (sa.ARRAY(sa.Integer, dimensions=2), "ARRAY<ARRAY<INTEGER>>"),
        (sa.ARRAY(sa.String(20), dimensions=3), "ARRAY<ARRAY<ARRAY<VARCHAR(20)>>>"),
        (MAP(STRING, INTEGER), "MAP<STRING, INTEGER>"),
        (MAP(VARCHAR(50), DOUBLE), "MAP<VARCHAR(50), DOUBLE>"),
        (MAP(STRING, MAP(INTEGER, STRING)), "MAP<STRING, MAP<INTEGER, STRING>>"),
        (STRUCT(name=STRING, age=INTEGER), "STRUCT<name STRING, age INTEGER>"),
        (STRUCT(("a b", INTEGER), ("Caps", VARCHAR(5))), "STRUCT<`a b` INTEGER, `Caps` VARCHAR(5)>"),
        (STRUCT(("1st", STRING)), "STRUCT<`1st` STRING>"),
        (STRUCT(("p%ct", INTEGER)), "STRUCT<`p%%ct` INTEGER>"),
        (
            STRUCT(id=INTEGER, name=VARCHAR(100), active=BOOLEAN),
            "STRUCT<id INTEGER, name VARCHAR(100), active BOOLEAN>",
        ),
        (
            STRUCT(user=STRUCT(id=INTEGER, name=STRING), metadata=MAP(STRING, STRING)),
            "STRUCT<user STRUCT<id INTEGER, name STRING>, metadata MAP<STRING, STRING>>",
        ),
        (
            ARRAY(
                MAP(STRING, STRUCT(level1=ARRAY(MAP(INTEGER, STRUCT(level2=STRING, level2_array=ARRAY(INTEGER))))))
            ),
            "ARRAY<MAP<STRING, STRUCT<level1 ARRAY<MAP<INTEGER, "
            "STRUCT<level2 STRING, level2_array ARRAY<INTEGER>>>>>>>",
        ),
        argnames="type_, expected",
        id_="ra",
    )
    def test_complex_type(self, type_, expected):
        """Compiling must not warn that the type cannot produce a cache key."""
        self.assert_compile(type_, expected)

    @testing.combinations(
        ("column", lambda type_: CreateColumn(Column("s", type_))),
        ("cast", lambda type_: sa.cast(sa.column("x", STRUCT(a=INTEGER())), type_)),
        ("nested", lambda type_: CreateColumn(Column("s", ARRAY(type_)))),
        argnames="construct",
        id_="ia",
    )
    def test_a_backquote_in_a_struct_field_name_is_refused(self, construct):
        """StarRocks drops the backquote from a field name such as ``a`b``, so the field would be named ``ab``."""
        with testing.expect_raises_message(sa.exc.CompileError, "drops the backquote"):
            construct(STRUCT(("a`b", INTEGER))).compile(dialect=self.__dialect__)

    @testing.combinations(
        (ARRAY(INTEGER), ARRAY(INTEGER), True),
        (ARRAY(INTEGER), ARRAY(STRING), False),
        (MAP(STRING, INTEGER), MAP(STRING, INTEGER), True),
        (MAP(STRING, INTEGER), MAP(INTEGER, STRING), False),
        (STRUCT(a=INTEGER), STRUCT(a=INTEGER), True),
        (STRUCT(a=INTEGER), STRUCT(b=INTEGER), False),
        (STRUCT(a=INTEGER), STRUCT(a=STRING), False),
        (STRUCT(a=INTEGER, b=STRING), STRUCT(a=INTEGER), False),
        (ARRAY(STRUCT(a=INTEGER)), ARRAY(STRUCT(a=STRING)), False),
        argnames="left, right, same_key",
        id_="aaa",
    )
    def test_complex_types_have_distinguishing_cache_keys(self, left, right, same_key):
        """Statements are cached by type, so types that render differently must not share a cache key."""
        left_key = left._static_cache_key
        right_key = right._static_cache_key
        assert (left_key == right_key) is same_key

    @testing.combinations(
        ("generic_float", sa.Float(), "CAST(t.x AS DOUBLE)"),
        ("generic_float_53", sa.Float(53), "CAST(t.x AS DOUBLE)"),
        ("generic_float_25", sa.Float(25), "CAST(t.x AS DOUBLE)"),
        ("generic_float_24", sa.Float(24), "CAST(t.x AS FLOAT)"),
        ("generic_float_as_decimal", sa.Float(asdecimal=True), "CAST(t.x AS DOUBLE)"),
        ("decorated_generic_float", _Float(), "CAST(t.x AS DOUBLE)"),
        ("float", FLOAT(), "CAST(t.x AS FLOAT)"),
        ("float_24", FLOAT(24), "CAST(t.x AS FLOAT)"),
        ("float_53", FLOAT(53), "CAST(t.x AS DOUBLE)"),
        ("sqla_float", sa.FLOAT(), "CAST(t.x AS FLOAT)"),
        ("sqla_float_24", sa.FLOAT(24), "CAST(t.x AS FLOAT)"),
        ("sqla_float_53", sa.FLOAT(53), "CAST(t.x AS DOUBLE)"),
        ("mysql_float", mysql.FLOAT(), "CAST(t.x AS FLOAT)"),
        ("mysql_float_53", mysql.FLOAT(53), "CAST(t.x AS DOUBLE)"),
        ("mysql_float_10_2", mysql.FLOAT(10, 2), "CAST(t.x AS FLOAT)"),
        ("mysql_float_30_2", mysql.FLOAT(30, 2), "CAST(t.x AS FLOAT)"),
        ("double", DOUBLE(), "CAST(t.x AS DOUBLE)"),
        ("real", sa.REAL(), "CAST(t.x AS FLOAT)"),
        ("mysql_real", mysql.REAL(), "CAST(t.x AS FLOAT)"),
        ("generic_float_with_a_float_variant", sa.Float().with_variant(FLOAT(), "starrocks"), "CAST(t.x AS FLOAT)"),
        ("float_with_a_float_53_variant", FLOAT().with_variant(sa.Float(53), "starrocks"), "CAST(t.x AS DOUBLE)"),
        ("float_with_another_dialects_variant", FLOAT().with_variant(sa.Float(53), "mysql"), "CAST(t.x AS FLOAT)"),
        argnames="target_type, expected",
        id_="iaa",
    )
    def test_cast_to_floating_point_is_not_dropped(self, target_type, expected):
        """MySQL's version gate on CAST to FLOAT fails for StarRocks' 4.x version, silently dropping the CAST.

        A float type with a precision above 24, and the generic ``Float`` with none, is DOUBLE, as MySQL reads
        ``FLOAT(p)``. MySQL stores ``FLOAT(M, D)`` in 4 bytes whatever its M.
        """
        x = sa.column("x", sa.Integer, _selectable=sa.table("t"))
        self.assert_compile(sa.cast(x, target_type), expected)

    @testing.combinations(
        ("array_of_generic_floats", ARRAY(sa.Float()), "CAST(t.x AS ARRAY<DOUBLE>)"),
        ("array_of_floats", ARRAY(FLOAT()), "CAST(t.x AS ARRAY<FLOAT>)"),
        ("array_of_arrays_of_floats_53", ARRAY(ARRAY(sa.Float(53))), "CAST(t.x AS ARRAY<ARRAY<DOUBLE>>)"),
        ("map_of_generic_floats", MAP(VARCHAR(5), sa.Float()), "CAST(t.x AS MAP<VARCHAR(5), DOUBLE>)"),
        ("struct_of_both", STRUCT(a=sa.Float(), b=FLOAT()), "CAST(t.x AS STRUCT<a DOUBLE, b FLOAT>)"),
        ("array_of_decorated_floats", ARRAY(_Float()), "CAST(t.x AS ARRAY<DOUBLE>)"),
        argnames="target_type, expected",
        id_="iaa",
    )
    def test_a_float_element_of_a_cast_is_cast_as_a_float_is(self, target_type, expected):
        """A column of the type is still created with FLOAT elements."""
        x = sa.column("x", ARRAY(INTEGER()), _selectable=sa.table("t"))
        self.assert_compile(sa.cast(x, target_type), expected)
        column = Table("t", MetaData(), Column("c", target_type)).c.c
        assert "DOUBLE" not in str(CreateColumn(column).compile(dialect=self.__dialect__))

    @testing.combinations(
        (sa.Integer(), "CAST(t.x AS BIGINT)"),
        (sa.INTEGER(), "CAST(t.x AS INT)"),
        (sa.BigInteger(), "CAST(t.x AS BIGINT)"),
        (sa.SmallInteger(), "CAST(t.x AS SMALLINT)"),
        (LARGEINT(), "CAST(t.x AS LARGEINT)"),
        (TINYINT(4), "CAST(t.x AS TINYINT)"),
        (INTEGER(11), "CAST(t.x AS INT)"),
        (BIGINT(20), "CAST(t.x AS BIGINT)"),
        argnames="target_type, expected",
        id_="ra",
    )
    def test_cast_to_an_integer_names_its_width(self, target_type, expected):
        """MySQL's ``SIGNED INTEGER`` is INT on StarRocks 3.3 and 3.5 and BIGINT on 4.1, so a cast names the type itself."""
        x = sa.column("x", sa.String, _selectable=sa.table("t"))
        self.assert_compile(sa.cast(x, target_type), expected)

    @testing.combinations(
        ("tinyint_unsigned", mysql.TINYINT(unsigned=True), "CAST(t.x AS SMALLINT)"),
        ("smallint_unsigned", mysql.SMALLINT(unsigned=True), "CAST(t.x AS INT)"),
        ("integer_unsigned", mysql.INTEGER(unsigned=True), "CAST(t.x AS BIGINT)"),
        ("bigint_unsigned", mysql.BIGINT(unsigned=True), "CAST(t.x AS LARGEINT)"),
        ("integer_zerofill", mysql.INTEGER(display_width=5, zerofill=True), "CAST(t.x AS INT)"),
        ("mediumint", mysql.MEDIUMINT(), "CAST(t.x AS INT)"),
        ("mediumint_unsigned", mysql.MEDIUMINT(unsigned=True), "CAST(t.x AS INT)"),
        argnames="target_type, expected",
        id_="iaa",
    )
    def test_cast_to_a_mysql_integer_names_a_starrocks_type(self, target_type, expected):
        """StarRocks refuses UNSIGNED, ZEROFILL and MEDIUMINT in a CAST; an unsigned type widens to hold its range."""
        x = sa.column("x", sa.String, _selectable=sa.table("t"))
        self.assert_compile(sa.cast(x, target_type), expected)

    @testing.combinations(
        ("not_null", INTEGER(), {"nullable": False}, "col INTEGER NOT NULL"),
        ("comment", VARCHAR(100), {"comment": "A test column"}, "col VARCHAR(100) COMMENT 'A test column'"),
        ("default", INTEGER(), {"server_default": "0"}, "col INTEGER DEFAULT '0'"),
        (
            "all",
            VARCHAR(50),
            {"nullable": False, "comment": "Full test column", "server_default": "test"},
            "col VARCHAR(50) NOT NULL DEFAULT 'test' COMMENT 'Full test column'",
        ),
        ("empty_varchar_default", VARCHAR(50), {"server_default": ""}, "col VARCHAR(50) DEFAULT ''"),
        ("empty_string_default", STRING(), {"server_default": ""}, "col STRING DEFAULT ''"),
        argnames="type_, column_kwargs, expected",
        id_="iaaa",
    )
    def test_column_constraints(self, type_, column_kwargs, expected):
        column = Column("col", type_, **column_kwargs)
        Table("t", MetaData(), column)
        self.assert_compile(CreateColumn(column), expected)


_PLUS_FIVE = datetime.timezone(datetime.timedelta(hours=5))


class DateTimeLiteralTest(fixtures.TestBase, AssertsCompiledSQL):
    """DATETIME values render as literals on SQLAlchemy 1.4 as well as 2.0, an aware one as its wall time."""

    __dialect__ = StarRocksDialect()

    @testing.combinations(
        ("naive", datetime.datetime(2012, 10, 15, 12, 57, 18), "'2012-10-15 12:57:18'"),
        ("microseconds", datetime.datetime(1, 1, 1, 0, 0, 0, 5), "'0001-01-01 00:00:00.000005'"),
        ("aware", datetime.datetime(2012, 10, 15, 12, 57, 18, tzinfo=_PLUS_FIVE), "'2012-10-15 12:57:18'"),
        ("date", datetime.date(2012, 10, 15), "'2012-10-15'"),
        argnames="value, expected",
        id_="iaa",
    )
    def test_literal(self, value, expected):
        self.assert_compile(
            sa.literal(value, DATETIME()), expected, literal_binds=True
        )

    def test_a_date_in_a_datetime_column_renders_in_an_insert(self):
        table = sa.table("t", sa.column("d", sa.DateTime()))
        self.assert_compile(
            table.insert().values(d=datetime.date(2024, 1, 2)),
            "INSERT INTO t (d) VALUES ('2024-01-02')",
            literal_binds=True,
        )


class SysdateCompileTest(fixtures.TestBase, AssertsCompiledSQL):
    """``func.sysdate()`` compiles to a function StarRocks has."""

    __dialect__ = StarRocksDialect()

    def test_sysdate_compiles_to_now(self):
        self.assert_compile(sa.func.sysdate(), "now()")

    def test_sysdate_keeps_its_precision(self):
        self.assert_compile(sa.func.sysdate(6), "now(6)", literal_binds=True)


class _Text(sa.TypeDecorator):
    impl = sa.String(50)
    cache_ok = True


class _Dates(sa.TypeDecorator):
    impl = ARRAY(DATE())
    cache_ok = True


def _dialect_of_version(version):
    dialect = StarRocksDialect()
    dialect.server_version_info = version
    return dialect


_FIELD_NAMED_A_DOT_B = STRUCT(("a.b", INTEGER()))


class StructuredCastCompileTest(fixtures.TestBase, AssertsCompiledSQL):
    """A CAST to ARRAY, MAP or STRUCT is left out where StarRocks can't cast the operand, and kept otherwise.

    StarRocks can't cast text to MAP or STRUCT, casts text to ARRAY as no JSON parser would, and casts JSON to MAP
    from 3.4.3 and to STRUCT from 3.5.0, but never to DATE or DECIMAL elements. An operand of no type may be text.
    """

    __dialect__ = StarRocksDialect()

    @testing.combinations(
        ("string_to_map", sa.String(), MAP(VARCHAR(5), INTEGER()), "SELECT t.x AS x FROM t"),
        ("text_to_struct", sa.Text(), STRUCT(a=INTEGER()), "SELECT t.x AS x FROM t"),
        ("decorated_text_to_map", _Text(), MAP(VARCHAR(5), INTEGER()), "SELECT t.x AS x FROM t"),
        ("string_to_array", sa.String(), ARRAY(INTEGER()), "SELECT t.x AS x FROM t"),
        ("string_to_generic_array", sa.String(), sa.ARRAY(sa.Integer()), "SELECT t.x AS x FROM t"),
        ("string_to_decorated_array", sa.String(), _Dates(), "SELECT t.x AS x FROM t"),
        ("untyped_to_map", None, MAP(VARCHAR(5), INTEGER()), "SELECT t.x AS x FROM t"),
        ("untyped_to_struct", None, STRUCT(a=INTEGER()), "SELECT t.x AS x FROM t"),
        ("untyped_to_array", None, ARRAY(INTEGER()), "SELECT t.x AS x FROM t"),
        ("map_to_map", MAP(INTEGER(), INTEGER()), MAP(BIGINT(), VARCHAR(10)), "SELECT CAST(t.x AS MAP<BIGINT, VARCHAR(10)>) AS x FROM t"),
        ("struct_to_struct", STRUCT(a=INTEGER()), STRUCT(a=BIGINT()), "SELECT CAST(t.x AS STRUCT<a BIGINT>) AS x FROM t"),
        ("array_to_array", ARRAY(INTEGER()), ARRAY(BIGINT()), "SELECT CAST(t.x AS ARRAY<BIGINT>) AS x FROM t"),
        argnames="operand_type, target_type, expected",
        id_="iaaa",
    )
    def test_cast(self, operand_type, target_type, expected):
        x = sa.column("x", operand_type, _selectable=sa.table("t"))
        self.assert_compile(sa.select(sa.cast(x, target_type)), expected)

    @testing.combinations(
        ("array", ARRAY(INTEGER()), "CAST(NULL AS ARRAY<INTEGER>)"),
        ("map", MAP(VARCHAR(5), INTEGER()), "CAST(NULL AS MAP<VARCHAR(5), INTEGER>)"),
        ("struct", STRUCT(a=INTEGER()), "CAST(NULL AS STRUCT<a INTEGER>)"),
        argnames="target_type, expected",
        id_="iaa",
    )
    def test_cast_of_null_is_kept(self, target_type, expected):
        self.assert_compile(sa.cast(sa.null(), target_type), expected)

    @testing.combinations(
        ("map_offline", None, MAP(VARCHAR(5), INTEGER()), False),
        ("map_on_3_3", (3, 3, 22), MAP(VARCHAR(5), INTEGER()), False),
        ("map_on_3_4_2", (3, 4, 2), MAP(VARCHAR(5), INTEGER()), False),
        ("map_on_3_4_3", (3, 4, 3), MAP(VARCHAR(5), INTEGER()), True),
        ("map_on_4_1", (4, 1, 6), MAP(VARCHAR(5), INTEGER()), True),
        ("struct_offline", None, STRUCT(a=INTEGER()), False),
        ("struct_on_3_4", (3, 4, 10), STRUCT(a=INTEGER()), False),
        ("struct_on_3_5", (3, 5, 0), STRUCT(a=INTEGER()), True),
        ("map_of_structs_on_3_4", (3, 4, 10), MAP(VARCHAR(5), STRUCT(a=INTEGER())), False),
        ("map_of_structs_on_3_5", (3, 5, 0), MAP(VARCHAR(5), STRUCT(a=INTEGER())), True),
        ("array_offline", None, ARRAY(INTEGER()), True),
        ("array_on_3_3", (3, 3, 22), ARRAY(VARCHAR(5)), True),
        ("array_of_structs_on_3_4", (3, 4, 10), ARRAY(STRUCT(a=INTEGER())), False),
        ("array_of_structs_on_3_5", (3, 5, 0), ARRAY(STRUCT(a=INTEGER())), True),
        ("array_of_arrays", (4, 1, 6), ARRAY(ARRAY(INTEGER())), False),
        ("array_of_maps", (4, 1, 6), ARRAY(MAP(VARCHAR(5), INTEGER())), False),
        ("array_of_dates", (4, 1, 6), ARRAY(DATE()), False),
        ("map_of_decimals", (4, 1, 6), MAP(VARCHAR(5), DECIMAL(10, 2)), False),
        ("struct_of_datetimes", (4, 1, 6), STRUCT(a=DATETIME()), False),
        ("struct_of_binary", (4, 1, 6), STRUCT(a=VARBINARY()), False),
        ("struct_field_a_dot_b", (4, 1, 6), _FIELD_NAMED_A_DOT_B, False),
        ("struct_field_bracket", (4, 1, 6), STRUCT(("a[", INTEGER())), False),
        ("struct_field_dollar", (4, 1, 6), STRUCT(("$", INTEGER())), False),
        ("struct_field_with_a_space", (4, 1, 6), STRUCT(("a b", INTEGER())), True),
        ("map_with_an_array_key", (4, 1, 6), MAP(ARRAY(INTEGER()), INTEGER()), True),
        ("nested_struct_field_a_dot_b", (4, 1, 6), STRUCT(s=_FIELD_NAMED_A_DOT_B), False),
        argnames="version, target_type, kept",
        id_="iaaa",
    )
    def test_cast_of_json(self, version, target_type, kept):
        """With no version known, offline, only the casts every supported StarRocks has are kept."""
        x = sa.column("x", JSON(), _selectable=sa.table("t"))
        compiled = str(sa.select(sa.cast(x, target_type)).compile(dialect=_dialect_of_version(version)))
        eq_(compiled.startswith("SELECT CAST(t.x AS "), kept, compiled)


_INTEGERS = ARRAY(INTEGER())
_TEXT_TABLE = sa.table("t", sa.column("s", sa.String(20)), sa.column("id", sa.Integer()))


def _cast_of_text():
    return sa.cast(_TEXT_TABLE.c.s, _INTEGERS)


def _subquery_of_a_cast(*columns):
    return sa.select(_cast_of_text().label("a"), _TEXT_TABLE.c.id, *columns).subquery("sub")


def _labelled_cast_of_text():
    return _cast_of_text().label("a")


class LeftOutCastWarningCompileTest(fixtures.TestBase):
    """A CAST to ARRAY, MAP or STRUCT that is left out warns, unless it is a column of the statement's result
    that the query doesn't deduplicate.

    The value is read from the operand's text only where the dialect reads the result. Anywhere else StarRocks
    computes on the operand's own type, here text, and a subquery's column warns where the enclosing query
    computes on it. DISTINCT and UNION deduplicate the text, and their result's columns still hold it.
    """

    @testing.combinations(
        ("result_column", lambda: sa.select(_cast_of_text())),
        ("labelled_result_column", lambda: sa.select(_labelled_cast_of_text())),
        ("subquery_column_read_as_it_is", lambda: sa.select(_subquery_of_a_cast().c.a)),
        ("subquery_column_labelled", lambda: sa.select(_subquery_of_a_cast().c.a.label("b"))),
        ("whole_subquery", lambda: sa.select(_subquery_of_a_cast())),
        ("subquery_of_a_subquery", lambda: sa.select(sa.select(_subquery_of_a_cast().c.a).subquery().c.a)),
        ("cte_column", lambda: sa.select(sa.select(_labelled_cast_of_text()).cte("c").c.a)),
        ("union_all", lambda: sa.union_all(sa.select(_labelled_cast_of_text()), sa.select(_labelled_cast_of_text()))),
        ("subquery_not_named", lambda: sa.select(sa.func.count()).select_from(_subquery_of_a_cast())),
        (
            "subquery_filtered_on_another_column",
            lambda: (lambda sub: sa.select(sub.c.a).where(sub.c.id > 1))(_subquery_of_a_cast()),
        ),
        argnames="statement",
        id_="ia",
    )
    def test_a_column_of_the_result_does_not_warn(self, statement):
        """The testing plugin turns a warning into an error, so compiling is the test."""
        statement().compile(dialect=_dialect_of_version((3, 3, 22)))

    @testing.combinations(
        ("comparison", lambda: sa.select(_cast_of_text() == _cast_of_text())),
        ("where", lambda: sa.select(_TEXT_TABLE.c.id).where(_cast_of_text() == sa.cast(sa.literal("[1]"), _INTEGERS))),
        ("order_by", lambda: sa.select(_TEXT_TABLE.c.s).order_by(_cast_of_text())),
        ("order_by_label", lambda: (lambda a: sa.select(a).order_by(a))(_labelled_cast_of_text())),
        ("order_by_label_name", lambda: sa.select(_labelled_cast_of_text()).order_by("a")),
        ("group_by", lambda: sa.select(_cast_of_text(), sa.func.count()).group_by(_cast_of_text())),
        ("group_by_label_name", lambda: sa.select(_labelled_cast_of_text(), sa.func.count()).group_by("a")),
        ("distinct", lambda: sa.select(_cast_of_text()).distinct()),
        ("count_distinct", lambda: sa.select(sa.func.count(sa.distinct(_cast_of_text())))),
        ("union", lambda: sa.union(sa.select(_labelled_cast_of_text()), sa.select(_labelled_cast_of_text()))),
        ("function_argument", lambda: sa.select(sa.func.array_sum(_cast_of_text()))),
        ("case", lambda: sa.select(sa.case((_TEXT_TABLE.c.id > 1, _cast_of_text()), else_=_cast_of_text()))),
        ("subquery_column_computed_on", lambda: sa.select(sa.func.array_length(_subquery_of_a_cast().c.a))),
        ("subquery_column_ordered_by", lambda: (lambda sub: sa.select(sub.c.a).order_by(sub.c.a))(_subquery_of_a_cast())),
        ("subquery_column_distinct", lambda: sa.select(_subquery_of_a_cast().c.a).distinct()),
        ("distinct_subquery", lambda: sa.select(sa.select(_labelled_cast_of_text()).distinct().subquery().c.a)),
        ("scalar_subquery", lambda: sa.select(sa.select(_cast_of_text()).scalar_subquery())),
        ("in_subquery", lambda: sa.select(_TEXT_TABLE.c.id).where(_TEXT_TABLE.c.s.in_(sa.select(_cast_of_text())))),
        (
            "insert_from_select",
            lambda: sa.insert(sa.table("u", sa.column("a", _INTEGERS))).from_select(["a"], sa.select(_cast_of_text())),
        ),
        ("insert_values", lambda: sa.insert(sa.table("u", sa.column("a", _INTEGERS))).values(a=_cast_of_text())),
        ("update_set", lambda: sa.update(sa.table("u", sa.column("a", _INTEGERS))).values(a=_cast_of_text())),
        argnames="statement",
        id_="ia",
    )
    def test_a_left_out_cast_elsewhere_warns(self, statement):
        with testing.expect_warnings(
            r"The CAST to ARRAY<INTEGER> is left out, since StarRocks has no CAST of text to it .*\. Where the "
            r"statement computes on the value, as here, StarRocks computes on the operand's own type"
        ):
            statement().compile(dialect=_dialect_of_version((3, 3, 22)))

    @testing.combinations(
        ("result_column", lambda: sa.select(_cast_of_text()), False),
        ("distinct", lambda: sa.select(_cast_of_text()).distinct(), True),
        (
            "union",
            lambda: sa.union(sa.select(_labelled_cast_of_text()), sa.select(_labelled_cast_of_text())),
            True,
        ),
        (
            "union_in_a_union_all",
            lambda: sa.union_all(
                sa.union(sa.select(_labelled_cast_of_text()), sa.select(_labelled_cast_of_text())),
                sa.select(_labelled_cast_of_text()),
            ),
            True,
        ),
        argnames="statement, deduplicated",
        id_="iaa",
    )
    def test_a_result_column_reads_the_operand_text(self, statement, deduplicated):
        """The server sends the operand's text, so the column is read from it, deduplicated or not."""
        with testing.expect_warnings(*(["The CAST to ARRAY<INTEGER> is left out"] if deduplicated else [])):
            compiled = statement().compile(dialect=_dialect_of_version((3, 3, 22)))
        eq_([type(entry[3]) for entry in compiled._result_columns], [LeftOutCastResult])

    @testing.combinations(
        ("untyped", sa.literal_column("x"), (4, 1, 6), "the operand has no type, and may be text"),
        ("json_on_3_3", sa.column("x", JSON()), (3, 3, 22), "StarRocks 3.3.22 can't cast JSON to it"),
        ("json_offline", sa.column("x", JSON()), None, "no server version is known, and not every supported"),
        argnames="operand, version, reason",
        id_="iaaa",
    )
    def test_the_warning_says_why_the_cast_is_left_out(self, operand, version, reason):
        target = MAP(VARCHAR(5), INTEGER())
        with testing.expect_warnings(rf"The CAST to MAP<VARCHAR\(5\), INTEGER> is left out, since {reason}"):
            sa.select(sa.func.map_keys(sa.cast(operand, target))).compile(dialect=_dialect_of_version(version))

    def test_a_kept_cast_does_not_warn(self):
        operand = sa.column("x", ARRAY(INTEGER()))
        statement = sa.select(sa.cast(operand, ARRAY(BIGINT())) == sa.cast(operand, ARRAY(BIGINT())))
        eq_(str(statement.compile(dialect=_dialect_of_version((3, 3, 22)))).count("CAST(x AS ARRAY<BIGINT>)"), 2)
