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

"""Type compilation checked by running it on StarRocks.

Covers wall-clock datetimes, SYSDATE, the casts the dialect adds or leaves out, and SQLAlchemy's generic ARRAY.
"""

import datetime
import decimal

import sqlalchemy as sa
from sqlalchemy import Column, Table, testing
from sqlalchemy.dialects import mysql
from sqlalchemy.testing import eq_, expect_raises_message, fixtures

from starrocks.datatype import (
    ARRAY,
    BIGINT,
    BOOLEAN,
    DATE,
    DATETIME,
    DECIMAL,
    FLOAT,
    INTEGER,
    JSON,
    LARGEINT,
    MAP,
    STRUCT,
    TINYINT,
    VARBINARY,
    VARCHAR,
)
from test.util import JSON_TO_MAP_CAST_NEEDS_3_4_3


_PLUS_FIVE = datetime.timezone(datetime.timedelta(hours=5))


class DateTimeWallTimeExecutionTest(fixtures.TestBase):
    """An aware datetime is stored and compared as its wall time, bound or rendered, as PyMySQL does with MySQL."""

    __backend__ = True
    __only_on__ = "starrocks"

    @testing.combinations(("bound", False), ("literal", True), argnames="literal_binds", id_="ia")
    def test_an_aware_value_is_stored_as_its_wall_time(self, connection, metadata, literal_binds):
        table = Table(
            "datetime_wall_time",
            metadata,
            Column("id", sa.Integer),
            Column("at", sa.DateTime(timezone=True)),
            starrocks_duplicate_key="id",
        )
        table.create(connection)
        statement = table.insert().values(id=1, at=datetime.datetime(2024, 1, 2, 3, 4, 5, tzinfo=_PLUS_FIVE))
        if literal_binds:
            connection.exec_driver_sql(str(statement.compile(connection, compile_kwargs={"literal_binds": True})))
        else:
            connection.execute(statement)

        eq_(connection.scalar(sa.select(table.c.at)), datetime.datetime(2024, 1, 2, 3, 4, 5))
        a_second_later = datetime.datetime(2024, 1, 2, 3, 4, 6, tzinfo=_PLUS_FIVE)
        eq_(connection.scalar(sa.select(table.c.id).where(table.c.at < a_second_later)), 1)


class SysdateExecutionTest(fixtures.TestBase):
    """``func.sysdate()`` runs on the server and returns a datetime."""

    __backend__ = True
    __only_on__ = "starrocks"

    def test_sysdate_returns_a_datetime(self, connection):
        assert isinstance(connection.scalar(sa.select(sa.func.sysdate())), datetime.datetime)

    def test_sysdate_with_a_precision_returns_microseconds(self, connection):
        """``now()`` has no fraction, so reads that all lack microseconds mean the precision was dropped."""
        readings = [connection.scalar(sa.select(sa.func.sysdate(6))) for _ in range(3)]
        assert all(isinstance(reading, datetime.datetime) for reading in readings)
        assert any(reading.microsecond for reading in readings), readings


class IntegerCastExecutionTest(fixtures.TestBase):
    """An integer cast keeps the whole range of its target type on every supported StarRocks version."""

    __backend__ = True
    __only_on__ = "starrocks"

    @testing.combinations(
        (sa.Integer(), 5000000000),
        (sa.BigInteger(), 5000000000),
        (LARGEINT(), 2**100),
        argnames="target_type, value",
    )
    def test_cast_keeps_a_wide_value(self, connection, target_type, value):
        """The generic ``Integer`` names no width, so its cast keeps 64 bits, as ``SIGNED INTEGER`` did on 4.1."""
        read = connection.scalar(sa.select(sa.cast(sa.literal(str(value)), target_type)))
        eq_(read, value)
        eq_(type(read), int)

    @testing.combinations(
        ("tinyint_unsigned", mysql.TINYINT(unsigned=True), 255),
        ("smallint_unsigned", mysql.SMALLINT(unsigned=True), 65535),
        ("integer_unsigned", mysql.INTEGER(unsigned=True), 4294967295),
        ("bigint_unsigned", mysql.BIGINT(unsigned=True), 18446744073709551615),
        ("integer_zerofill", mysql.INTEGER(display_width=5, zerofill=True), 7),
        ("mediumint", mysql.MEDIUMINT(), -8388608),
        ("mediumint_unsigned", mysql.MEDIUMINT(unsigned=True), 16777215),
        argnames="target_type, value",
        id_="iaa",
    )
    def test_cast_to_a_mysql_integer_keeps_its_whole_range(self, connection, target_type, value):
        """An unsigned BIGINT is cast to LARGEINT, which the server sends as text; it still reads as ``int``."""
        read = connection.scalar(sa.select(sa.cast(sa.literal(str(value)), target_type)))
        eq_(read, value)
        eq_(type(read), int)


class FloatingPointCastExecutionTest(fixtures.TestBase):
    """REAL, which StarRocks does not have, is its FLOAT, in a CAST and in a column.

    StarRocks' FLOAT holds about 7 digits, so a CAST to the generic ``Float``, or to a float type with a
    precision above 24, keeps every digit as DOUBLE.
    """

    __backend__ = True
    __only_on__ = "starrocks"

    @testing.combinations(
        ("generic_float", sa.Float(), 123456789.0),
        ("generic_float_53", sa.Float(53), 123456789.0),
        ("generic_float_as_decimal", sa.Float(asdecimal=True), decimal.Decimal("123456789.0000000000")),
        ("sqla_float_53", sa.FLOAT(53), 123456789.0),
        ("mysql_float_53", mysql.FLOAT(53), 123456789.0),
        ("float", FLOAT(), 123456790.0),
        ("mysql_float", mysql.FLOAT(), 123456790.0),
        ("float_with_a_float_53_variant", FLOAT().with_variant(sa.Float(53), "starrocks"), 123456789.0),
        ("generic_float_with_a_float_variant", sa.Float().with_variant(FLOAT(), "starrocks"), 123456790.0),
        argnames="target_type, expected",
        id_="iaa",
    )
    def test_cast_of_a_wide_value(self, connection, target_type, expected):
        """``FLOAT()`` and ``mysql.FLOAT`` name StarRocks' 4-byte FLOAT, which rounds 123456789.

        SQLAlchemy 2.0 leaves a type's variants out of its cache key, so the cache would compile a CAST to
        ``FLOAT().with_variant(...)`` as one to ``FLOAT()`` compiled before it; each CAST is compiled anew.
        """
        statement = sa.select(sa.cast(sa.literal(123456789), target_type))
        eq_(connection.execution_options(compiled_cache=None).scalar(statement), expected)

    @testing.combinations(
        ("generic_float", sa.Float(), [123456789.0]),
        ("float_53", sa.Float(53), [123456789.0]),
        ("float", FLOAT(), [123456790.0]),
        argnames="element_type, expected",
        id_="iaa",
    )
    def test_cast_of_wide_elements(self, connection, element_type, expected):
        operand = sa.literal_column("[123456789]", ARRAY(INTEGER()))
        eq_(connection.scalar(sa.select(sa.cast(operand, ARRAY(element_type)))), expected)

    @testing.combinations((sa.REAL(),), (mysql.REAL(),), argnames="real_type")
    def test_cast_to_real_runs(self, connection, real_type):
        eq_(connection.scalar(sa.select(sa.cast(sa.literal("1.5"), real_type))), 1.5)

    def test_real_column_is_created_as_float(self, connection, metadata):
        table = Table("real_column", metadata, Column("id", sa.Integer), Column("r", sa.REAL()), starrocks_duplicate_key="id")
        table.create(connection)
        connection.execute(table.insert().values(id=1, r=0.25))
        eq_(connection.scalar(sa.select(table.c.r)), 0.25)
        reflected = sa.inspect(connection).get_columns("real_column")
        eq_(str(reflected[1]["type"].compile(dialect=connection.dialect)), "FLOAT")


class _Dates(sa.TypeDecorator):
    impl = ARRAY(DATE())
    cache_ok = True


_FIELD_NAMED_A_DOT_B = STRUCT(("a.b", INTEGER()))


class StructuredCastExecutionTest(fixtures.TestBase):
    """A CAST to ARRAY, MAP or STRUCT reads the value on every version, cast by the server where it can cast the
    operand, and read from the operand's text where it can't.

    ``type_coerce`` reads text as a MAP or STRUCT too, without a CAST.
    """

    __backend__ = True
    __only_on__ = "starrocks"

    @testing.combinations(
        ("map", "map{1:2}", MAP(TINYINT(), TINYINT()), MAP(BIGINT(), VARCHAR(10)), "CAST(map{1:2} AS MAP<BIGINT, VARCHAR(10)>)", {1: "2"}),
        ("struct", "named_struct('a', 1)", STRUCT(a=TINYINT()), STRUCT(a=BIGINT()), "CAST(named_struct('a', 1) AS STRUCT<a BIGINT>)", {"a": 1}),
        ("array", "[1, 2]", ARRAY(TINYINT()), ARRAY(VARCHAR(5)), "CAST([1, 2] AS ARRAY<VARCHAR(5)>)", ["1", "2"]),
        argnames="sql, operand_type, target_type, cast_sql, expected",
        id_="iaaaaa",
    )
    def test_cast_of_a_collection_runs(self, connection, sql, operand_type, target_type, cast_sql, expected):
        statement = sa.select(sa.cast(sa.literal_column(sql, operand_type), target_type))
        assert cast_sql in str(statement.compile(connection))
        eq_(connection.scalar(statement), expected)

    @testing.combinations(
        ("map", '{"a":1,"b":null}', MAP(VARCHAR(5), INTEGER()), {"a": 1, "b": None}),
        ("map_of_integer_keys", '{1:"x"}', MAP(INTEGER(), VARCHAR(5)), {1: "x"}),
        ("struct", '{"a":1,"d":"2024-01-02"}', STRUCT(a=INTEGER(), d=DATE()), {"a": 1, "d": datetime.date(2024, 1, 2)}),
        ("array_of_dates", '["2024-01-02"]', ARRAY(DATE()), [datetime.date(2024, 1, 2)]),
        ("array_of_datetimes", '["2024-01-02 03:04:05"]', ARRAY(DATETIME()), [datetime.datetime(2024, 1, 2, 3, 4, 5)]),
        ("array_of_escaped_quotes", '["a\\"b","c,d"]', ARRAY(VARCHAR(10)), ['a"b', "c,d"]),
        ("array_of_decimals", "[1.5, 2]", ARRAY(DECIMAL(10, 2)), [decimal.Decimal("1.5"), decimal.Decimal("2")]),
        ("generic_array", "[1, 2]", sa.ARRAY(sa.Integer()), [1, 2]),
        ("decorated_array_of_dates", '["2024-01-02"]', _Dates(), [datetime.date(2024, 1, 2)]),
        argnames="text, target_type, expected",
        id_="iaaa",
    )
    def test_cast_of_text_reads_the_parsed_value(self, connection, text, target_type, expected):
        eq_(connection.scalar(sa.select(sa.cast(sa.literal(text), target_type))), expected)

    @testing.combinations(
        ("map", """'{"a":1}'""", MAP(VARCHAR(5), INTEGER()), {"a": 1}),
        ("struct", """'{"a":1}'""", STRUCT(a=INTEGER()), {"a": 1}),
        ("array", """'["2024-01-02"]'""", ARRAY(DATE()), [datetime.date(2024, 1, 2)]),
        argnames="sql, target_type, expected",
        id_="iaaa",
    )
    def test_cast_of_untyped_text_reads_the_parsed_value(self, connection, sql, target_type, expected):
        untyped = sa.select(sa.literal_column(sql).label("s")).subquery()
        eq_(connection.scalar(sa.select(sa.cast(sa.literal_column(sql), target_type))), expected)
        eq_(connection.scalar(sa.select(sa.cast(untyped.c.s, target_type))), expected)

    @testing.combinations(
        ("map", '{"a": 1}', MAP(VARCHAR(5), INTEGER()), {"a": 1}),
        ("map_of_integer_keys", '{"1": 2}', MAP(INTEGER(), INTEGER()), {1: 2}),
        ("map_of_dates", '{"a": "2024-01-02"}', MAP(VARCHAR(5), DATE()), {"a": datetime.date(2024, 1, 2)}),
        ("struct", '{"a": 1}', STRUCT(a=INTEGER()), {"a": 1}),
        ("struct_of_decimals", '{"a": 1.25}', STRUCT(a=DECIMAL(10, 2)), {"a": decimal.Decimal("1.25")}),
        ("struct_field_a_dot_b", '{"a.b": 7}', _FIELD_NAMED_A_DOT_B, {"a.b": 7}),
        ("array", "[1, 2]", ARRAY(INTEGER()), [1, 2]),
        ("array_of_dates", '["2024-01-02"]', ARRAY(DATE()), [datetime.date(2024, 1, 2)]),
        ("array_of_arrays", "[[1], [2]]", ARRAY(ARRAY(INTEGER())), [[1], [2]]),
        ("array_of_structs", '[{"a": 1}]', ARRAY(STRUCT(a=INTEGER())), [{"a": 1}]),
        argnames="document, target_type, expected",
        id_="iaaa",
    )
    def test_cast_of_json_reads_the_value(self, connection, document, target_type, expected):
        json_value = sa.func.parse_json(document, type_=JSON())
        eq_(connection.scalar(sa.select(sa.cast(json_value, target_type))), expected)

    @JSON_TO_MAP_CAST_NEEDS_3_4_3
    def test_starrocks_refuses_a_map_key_that_is_not_a_scalar(self, connection):
        """The CAST of JSON to such a MAP is sent, and StarRocks names what is wrong with it."""
        cast = sa.cast(sa.func.parse_json('{"[1]": 1}', type_=JSON()), MAP(ARRAY(INTEGER()), INTEGER()))
        with expect_raises_message(sa.exc.DBAPIError, "for map's key, which should be base types"):
            connection.scalar(sa.select(cast))

    @JSON_TO_MAP_CAST_NEEDS_3_4_3
    def test_cast_of_json_to_a_map_is_a_map_on_the_server(self, connection):
        json_value = sa.func.parse_json('{"a": 1}', type_=JSON())
        keys = sa.func.map_keys(sa.cast(json_value, MAP(VARCHAR(5), INTEGER())), type_=ARRAY(VARCHAR(5)))
        eq_(connection.scalar(sa.select(keys)), ["a"])

    def test_text_is_read_as_a_map_through_type_coerce(self, connection):
        text = sa.literal_column("""'{"a":1}'""")
        eq_(connection.scalar(sa.select(sa.type_coerce(text, MAP(VARCHAR(5), INTEGER())))), {"a": 1})

    @testing.combinations(
        (
            "text_to_array",
            lambda: sa.literal('["false","0","true","1","FALSE",false,true,0,1]'),
            ARRAY(BOOLEAN()),
            [False, False, True, True, False, False, True, False, True],
        ),
        (
            "json_to_map_values",
            lambda: sa.func.parse_json('{"k":"false","l":"True"}', type_=JSON()),
            MAP(VARCHAR(5), BOOLEAN()),
            {"k": False, "l": True},
        ),
        (
            "json_to_map_keys",
            lambda: sa.func.parse_json('{"true":1,"false":2}', type_=JSON()),
            MAP(BOOLEAN(), INTEGER()),
            {True: 1, False: 2},
        ),
        (
            "json_to_struct",
            lambda: sa.func.parse_json('{"a":"false"}', type_=JSON()),
            STRUCT(a=BOOLEAN()),
            {"a": False},
        ),
        argnames="operand, target_type, expected",
        id_="iaaa",
    )
    def test_a_boolean_element_reads_as_starrocks_casts_it_from_json(self, connection, operand, target_type, expected):
        """StarRocks' JSON cast reads the strings "false" and "0", in any case, as false, where the server can cast
        the JSON; where it can't, the CAST is left out and the reader reads the JSON text alike."""
        eq_(connection.scalar(sa.select(sa.cast(operand(), target_type))), expected)

    def test_a_boolean_element_of_another_spelling_raises(self, connection):
        """StarRocks' JSON cast reads "yes" as NULL; reading it as True, or as NULL, would hide the mistake."""
        with expect_raises_message(ValueError, "could not read 'yes' as a BOOLEAN"):
            connection.scalar(sa.select(sa.cast(sa.literal('["yes"]'), ARRAY(BOOLEAN()))))


_INTEGERS = ARRAY(INTEGER())


def _texts_as_rows(*texts):
    return sa.union_all(*(sa.select(sa.literal(text, sa.String(20)).label("s")) for text in texts)).subquery("u")


class _DoubledIntegers(sa.TypeDecorator):
    impl = ARRAY(INTEGER())
    cache_ok = True

    def process_result_value(self, value, dialect):
        return value if value is None else [item * 2 for item in value]


class LeftOutCastReadingTest(fixtures.TestBase):
    """A column of the result whose CAST is left out reads its operand's text as StarRocks' cast of JSON would.

    The server sends the text or JSON itself, so the CAST's type converts each element strictly, and the same
    statement reads alike whether the server runs the CAST or the dialect leaves it out.
    """

    __backend__ = True
    __only_on__ = "starrocks"

    @testing.combinations(
        ("strings", '[1,"a",true,1.5,[1,2],{"a":1},null]', ARRAY(VARCHAR(40))),
        ("booleans", '["false","0","TRUE","1",false,true,0,1]', ARRAY(BOOLEAN())),
        ("integers", '[1,"2",true,1.5]', ARRAY(INTEGER())),
        ("json", '[{"a":1},[1,2],"s",null]', ARRAY(JSON())),
        argnames="text, target_type",
        id_="iaa",
    )
    def test_left_out_text_reads_as_the_server_casts_the_json(self, connection, text, target_type):
        """StarRocks casts JSON to an ARRAY of these on every version, and text to an ARRAY not as JSON, so the
        CAST of the JSON is sent and the CAST of the text is left out."""
        cast_by_the_server = connection.scalar(sa.select(sa.cast(sa.func.parse_json(text, type_=JSON()), target_type)))
        eq_(connection.scalar(sa.select(sa.cast(sa.literal(text), target_type))), cast_by_the_server)

    @testing.combinations(
        (
            "map_of_strings",
            '{"k":{"a":1,"b":[1,2]},"n":1,"t":true}',
            MAP(VARCHAR(5), VARCHAR(40)),
            {"k": '{"a": 1, "b": [1, 2]}', "n": "1", "t": "true"},
        ),
        ("map_of_json", '{"k":{"a":1},"l":[1,2]}', MAP(VARCHAR(5), JSON()), {"k": {"a": 1}, "l": [1, 2]}),
        ("struct_drops_an_undeclared_key", '{"a":1,"b":2}', STRUCT(a=INTEGER()), {"a": 1}),
        ("struct_field_in_another_case", '{"a":1}', STRUCT(A=INTEGER()), {"A": None}),
        ("struct_missing_field", '{"b":1}', STRUCT(a=INTEGER(), b=INTEGER()), {"a": None, "b": 1}),
        argnames="document, target_type, expected",
        id_="iaaa",
    )
    def test_left_out_json_reads_as_the_server_casts_it(self, connection, document, target_type, expected):
        """The values are what StarRocks 4.1.6 reads, where it casts JSON to MAP and STRUCT; before 3.4.3 and
        3.5.0 the CAST is left out, and the dialect reads the JSON alike."""
        json_value = sa.func.parse_json(document, type_=JSON())
        eq_(connection.scalar(sa.select(sa.cast(json_value, target_type))), expected)

    def test_a_subquery_column_of_a_left_out_cast_reads_as_the_server_casts_it(self, connection):
        cast = sa.cast(sa.func.parse_json('{"a":1,"b":2}', type_=JSON()), STRUCT(a=INTEGER()))
        eq_(connection.scalar(sa.select(sa.select(cast.label("s")).subquery().c.s)), {"a": 1})

    def test_a_datetime_with_an_offset_reads_as_its_wall_time(self, connection):
        """StarRocks drops the offset of DATETIME text written with a space, as the dialect binds an aware value."""
        wall_time = connection.scalar(sa.select(sa.cast(sa.literal("2024-01-02 03:04:05+05:30"), DATETIME())))
        read = connection.scalar(sa.select(sa.cast(sa.literal('["2024-01-02 03:04:05+05:30"]'), ARRAY(DATETIME()))))
        eq_((read, wall_time), ([datetime.datetime(2024, 1, 2, 3, 4, 5)], datetime.datetime(2024, 1, 2, 3, 4, 5)))

    def test_a_binary_element_reads_as_the_bytes_of_its_text(self, connection):
        """The operand holds text, not the binary values StarRocks writes as hex or raw, so it is not hex-decoded,
        and on 3.x the elements are not selected through hex()."""
        eq_(connection.scalar(sa.select(sa.cast(sa.literal('["abc"]'), ARRAY(VARBINARY())))), [b"abc"])

    @testing.combinations(
        ("distinct", lambda cast: sa.select(cast).distinct()),
        ("union", lambda cast: sa.union(sa.select(cast.label("a")), sa.select(cast.label("a")))),
        argnames="deduplicated",
        id_="ia",
    )
    def test_a_deduplicated_binary_element_reads_as_the_bytes_of_its_text(self, connection, deduplicated):
        """DISTINCT and UNION deduplicate the operand's text, which the column still holds, so the element is
        not hex-decoded either."""
        statement = deduplicated(sa.cast(sa.literal('["abc"]'), ARRAY(VARBINARY())))
        with testing.expect_warnings("The CAST to ARRAY<VARBINARY> is left out"):
            rows = connection.execution_options(compiled_cache=None).execute(statement).scalars().all()
        eq_(rows, [[b"abc"]])

    def test_a_type_decorator_reads_its_values(self, connection):
        eq_(connection.scalar(sa.select(sa.cast(sa.literal("[1, 2]"), _DoubledIntegers()))), [2, 4])

    @testing.combinations(
        ("bare_words", "[a,b]", ARRAY(VARCHAR(5)), ["a", "b"]),
        ("null_in_capitals", "[NULL,1]", ARRAY(INTEGER()), [None, 1]),
        argnames="text, target_type, cast_by_the_server",
        id_="iaaa",
    )
    def test_array_text_only_the_server_reads_is_returned_as_it_is(self, connection, text, target_type, cast_by_the_server):
        """StarRocks' cast of the text reads it, as a ``text()`` CAST shows, but it is
        not JSON; the text comes back as 1.3 returned it, rather than failing the fetch."""
        type_sql = target_type.compile(dialect=connection.dialect)
        server_cast = sa.text(f"SELECT CAST('{text}' AS {type_sql}) AS a").columns(sa.column("a", target_type))
        eq_(connection.execute(server_cast).scalar(), cast_by_the_server)
        eq_(connection.scalar(sa.select(sa.cast(sa.literal(text), target_type))), text)

    @testing.combinations(
        ("array_of_other_text", "hello", ARRAY(VARCHAR(5)), "could not read the StarRocks collection value"),
        ("map_of_bare_words", "{a:b}", MAP(VARCHAR(5), VARCHAR(5)), "could not read the StarRocks collection value"),
        ("decimal_of_text", '[1.25, "x"]', ARRAY(DECIMAL(10, 2)), "could not read 'x' as a DECIMAL"),
        ("decimal_of_a_boolean", "[true]", ARRAY(DECIMAL(10, 2)), "could not read True as a DECIMAL"),
        argnames="text, target_type, message",
        id_="iaaa",
    )
    def test_other_unreadable_text_raises(self, connection, text, target_type, message):
        """StarRocks casts text that is not an array to NULL, casts no text to MAP or STRUCT, and no JSON to an
        ARRAY of DECIMAL; reading NULL would hide the mistake."""
        with expect_raises_message(ValueError, message):
            connection.scalar(sa.select(sa.cast(sa.literal(text), target_type)))


class LeftOutCastPositionExecutionTest(fixtures.TestBase):
    """Where a CAST to ARRAY is left out, StarRocks computes on the text, and a result column reads the array.

    The text casts are left out on every StarRocks version, so each case runs alike on each.
    """

    __backend__ = True
    __only_on__ = "starrocks"

    @testing.combinations(
        ("result_column", lambda: sa.select(sa.cast(sa.literal("[1, 2]"), _INTEGERS)), [[1, 2]]),
        (
            "subquery_column",
            lambda: sa.select(sa.select(sa.cast(sa.literal("[1, 2]"), _INTEGERS).label("a")).subquery().c.a),
            [[1, 2]],
        ),
        (
            "union_all",
            lambda: sa.union_all(*(sa.select(sa.cast(sa.literal(text), _INTEGERS).label("a")) for text in ("[1]", "[2]"))),
            [[1], [2]],
        ),
        argnames="statement, expected",
        id_="iaa",
    )
    def test_a_result_column_reads_the_array_with_no_warning(self, connection, statement, expected):
        eq_(sorted(connection.execution_options(compiled_cache=None).execute(statement()).scalars().all()), expected)

    @testing.combinations(
        (
            "comparison",
            lambda: sa.select(sa.cast(sa.literal("[1, 2]"), _INTEGERS) == sa.cast(sa.literal("[1,2]"), _INTEGERS)),
            [False],
        ),
        (
            "where",
            lambda: sa.select(sa.literal(1)).where(
                sa.cast(sa.literal("[1, 2]"), _INTEGERS) == sa.cast(sa.literal("[1,2]"), _INTEGERS)
            ),
            [],
        ),
        (
            "order_by",
            lambda: (lambda u: sa.select(u.c.s).order_by(sa.cast(u.c.s, _INTEGERS)))(_texts_as_rows("[9]", "[10]")),
            ["[10]", "[9]"],
        ),
        (
            "distinct",
            lambda: sa.select(sa.cast(_texts_as_rows("[1,2]", "[1, 2]").c.s, _INTEGERS)).distinct(),
            [[1, 2], [1, 2]],
        ),
        (
            "function_argument",
            lambda: sa.select(sa.func.array_max(sa.cast(sa.func.split("9,10", ","), _INTEGERS))),
            ["9"],
        ),
        (
            "subquery_column_computed_on",
            lambda: sa.select(
                sa.func.length(sa.select(sa.cast(sa.literal("[1, 2]"), _INTEGERS).label("a")).subquery().c.a)
            ),
            [6],
        ),
        argnames="statement, computed_on_the_text",
        id_="iaa",
    )
    def test_a_left_out_cast_elsewhere_warns_and_starrocks_computes_on_the_text(
        self, connection, statement, computed_on_the_text
    ):
        """An ARRAY would compare equal, sort and deduplicate by its numbers, give 10 as its largest element, and
        have no length() at all."""
        with testing.expect_warnings("The CAST to ARRAY<INTEGER> is left out"):
            rows = connection.execution_options(compiled_cache=None).execute(statement()).scalars().all()
        eq_(rows, computed_on_the_text)


class GenericArrayTest(fixtures.TablesTest):
    """SQLAlchemy's generic ``ARRAY`` binds and reads as the dialect's ARRAY does."""

    __backend__ = True
    __only_on__ = "starrocks"

    @classmethod
    def define_tables(cls, metadata):
        sa.Table(
            "generic_array",
            metadata,
            sa.Column("id", INTEGER),
            sa.Column("numbers", sa.ARRAY(sa.Integer)),
            sa.Column("words", sa.ARRAY(sa.String(10))),
            sa.Column("number_grid", sa.ARRAY(sa.Integer, dimensions=2)),
            sa.Column("word_grid", sa.ARRAY(sa.String(10), dimensions=2)),
            sa.Column("number_tuple", sa.ARRAY(sa.Integer, as_tuple=True)),
            sa.Column("number_tuple_grid", sa.ARRAY(sa.Integer, dimensions=2, as_tuple=True)),
            sa.Column("dialect_tuple", ARRAY(INTEGER(), as_tuple=True)),
            sa.Column("tuple_map", MAP(VARCHAR(5), sa.ARRAY(sa.Integer, as_tuple=True))),
            starrocks_duplicate_key="id",
        )

    def test_round_trip(self, connection):
        table = self.tables.generic_array
        connection.execute(table.insert(), {"id": 1, "numbers": [1, 2, 3], "words": ["x", None]})
        eq_(connection.execute(sa.select(table.c.numbers, table.c.words)).one(), ([1, 2, 3], ["x", None]))

    def test_dimensions_round_trip(self, connection):
        """``dimensions`` declares an array of arrays, which the generic ARRAY cannot nest."""
        table = self.tables.generic_array
        grids = {"number_grid": [[1, 2], [3], None], "word_grid": [["a", "b"], [None]]}
        connection.execute(table.insert(), {"id": 2, **grids})
        eq_(connection.execute(sa.select(table.c.number_grid, table.c.word_grid)).one(), tuple(grids.values()))

    def test_as_tuple_reads_tuples(self, connection):
        """``as_tuple`` reads a value as a tuple, nested ones too, which an ORM mapping can hash."""
        table = self.tables.generic_array
        values = {
            "number_tuple": (1, 2),
            "number_tuple_grid": [[1, 2], [3]],
            "dialect_tuple": [4, None],
            "tuple_map": {"k": [5]},
        }
        connection.execute(table.insert(), {"id": 3, **values})
        row = connection.execute(sa.select(*(table.c[name] for name in values))).one()
        eq_(row, ((1, 2), ((1, 2), (3,)), (4, None), {"k": (5,)}))

    @testing.combinations(
        ("json", lambda: sa.func.parse_json("[1, 2]", type_=JSON())),
        ("text", lambda: sa.literal("[1, 2]")),
        argnames="operand",
        id_="ia",
    )
    def test_as_tuple_reads_a_cast_as_a_tuple(self, connection, operand):
        eq_(connection.scalar(sa.select(sa.cast(operand(), sa.ARRAY(sa.Integer, as_tuple=True)))), (1, 2))
