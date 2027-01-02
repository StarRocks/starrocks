#! /usr/bin/python3
# Copyright 2021-present StarRocks, Inc. All rights reserved.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Decoding of the server's complex-value rendering and related reflection.

The raw strings are what StarRocks 4.1.4 returns over the MySQL protocol.
"""

from datetime import date, datetime, timedelta, timezone
import math
from decimal import Decimal

from unittest import mock

from sqlalchemy.testing import expect_raises_message, fixtures

from starrocks import datatype
from starrocks.dialect import StarRocksDialect
from starrocks.asyncmy import StarRocksDialect_asyncmy
from starrocks.drivers.parsers import parse_data_type


_DIALECT = StarRocksDialect()


def _process(type_, raw):
    return type_._cached_result_processor(_DIALECT, None)(raw)


class ComplexValueDecodingTest(fixtures.TestBase):
    def test_map_with_unquoted_integer_keys(self):
        assert _process(datatype.MAP(datatype.INTEGER, datatype.VARCHAR(20)),
                        '{1:"a\\"b",2:null}') == {1: 'a"b', 2: None}

    def test_array_of_maps_with_integer_keys(self):
        assert _process(datatype.ARRAY(datatype.MAP(datatype.INTEGER, datatype.INTEGER)),
                        "[{3:4},null]") == [{3: 4}, None]

    def test_raw_control_characters_in_strings(self):
        assert _process(datatype.ARRAY(datatype.VARCHAR(9)),
                        '["nl\nx","tab\ty"]') == ["nl\nx", "tab\ty"]

    def test_decimal_keys_and_largeint_values(self):
        big = 170141183460469231731687303715884105727
        assert _process(datatype.MAP(datatype.DECIMAL(10, 2), datatype.LARGEINT),
                        "{1.25:%d}" % big) == {Decimal("1.25"): big}

    def test_struct_members_are_converted(self):
        struct = datatype.STRUCT(x=datatype.DATETIME, d=datatype.DATE,
                                 k=datatype.MAP(datatype.BOOLEAN, datatype.DOUBLE))
        got = _process(struct, '{"x":"2026-01-02 03:04:05.000007","d":"2026-02-03","k":{1:1.5}}')
        assert got == {"x": datetime(2026, 1, 2, 3, 4, 5, 7), "d": date(2026, 2, 3),
                       "k": {True: 1.5}}
        assert type(got["k"][True]) is float

    def test_struct_copy_keeps_fields(self):
        struct = datatype.STRUCT(a=datatype.INTEGER, b=datatype.DATE)
        assert [n for n, _ in struct.copy().field_tuples] == ["a", "b"]
        assert [n for n, _ in struct.dialect_impl(_DIALECT).field_tuples] == ["a", "b"]

    def test_nested_binary_is_hex(self):
        assert _process(datatype.ARRAY(datatype.VARBINARY), '["616263"]') == [b"abc"]

    def test_nonfinite_floats_in_arrays_maps_and_structs(self):
        for number_type in (datatype.DOUBLE, datatype.FLOAT):
            array = datatype.ARRAY(number_type)
            for raw in ("[inf,-inf,nan,null]", b"[inf,-inf,nan,null]"):
                got = _process(array, raw)
                assert got[:2] == [float("inf"), float("-inf")]
                assert math.isnan(got[2])
                assert got[3] is None
            got = _process(datatype.MAP(datatype.INTEGER, array), "{1:[inf,-inf,nan]}")
            assert got[1][:2] == [float("inf"), float("-inf")]
            assert math.isnan(got[1][2])
            got = _process(datatype.STRUCT(x=number_type), '{"x":nan}')
            assert math.isnan(got["x"])
        for raw in ("[infinite]", "[nanx]", "[-infjunk]"):
            with expect_raises_message(ValueError, "could not parse complex value"):
                _process(datatype.ARRAY(datatype.DOUBLE), raw)

    def test_malformed_value_raises(self):
        with expect_raises_message(ValueError, "could not parse complex value"):
            _process(datatype.ARRAY(datatype.INTEGER), "[1,2")

    def test_single_quote_escapes(self):
        assert datatype.parse_complex_value(r"['it\'s \\ é']") == ["it's \\ é"]


class DecodingCostTest(fixtures.TestBase):
    """A result set decodes many values of one column, so per-value work must stay small."""

    def test_element_converters_are_built_once_per_column(self):
        type_ = datatype.ARRAY(datatype.STRUCT(a=datatype.INTEGER, b=datatype.VARCHAR(10),
                                               c=datatype.DATETIME))
        with mock.patch.object(datatype, "_element_converter",
                               wraps=datatype._element_converter) as built:
            process = type_._cached_result_processor(_DIALECT, None)
            built_for_column = built.call_count
            for _ in range(50):
                assert process('[{"a":1,"b":"x","c":"2026-01-02 03:04:05"}]') == [
                    {"a": 1, "b": "x", "c": datetime(2026, 1, 2, 3, 4, 5)}]
        assert built.call_count == built_for_column

    def test_valid_json_takes_the_json_fast_path(self):
        type_ = datatype.ARRAY(datatype.STRUCT(a=datatype.INTEGER, b=datatype.DOUBLE,
                                               m=datatype.MAP(datatype.VARCHAR(5), datatype.DECIMAL(10, 2))))
        process = type_._cached_result_processor(_DIALECT, None)
        with mock.patch.object(datatype, "_ComplexValueParser", side_effect=AssertionError("slow path")):
            got = process('[{"a":1,"b":1.5,"m":{"k":"1.25","n":2.50}},null]')
        assert got == [{"a": 1, "b": 1.5, "m": {"k": Decimal("1.25"), "n": Decimal("2.50")}}, None]
        assert type(got[0]["b"]) is float

    def test_json_fast_path_keeps_raw_control_characters(self):
        process = datatype.ARRAY(datatype.VARCHAR(9))._cached_result_processor(_DIALECT, None)
        with mock.patch.object(datatype, "_ComplexValueParser", side_effect=AssertionError("slow path")):
            assert process('["nl\nx"]') == ["nl\nx"]

    def test_invalid_json_falls_back_to_the_parser(self):
        # A string-keyed map is tried as JSON first; single-quoted text is not JSON.
        process = datatype.MAP(datatype.VARCHAR(5), datatype.INTEGER)._cached_result_processor(_DIALECT, None)
        assert process("{'a':1}") == {"a": 1}

    def test_non_json_renderings_skip_the_json_attempt(self):
        for type_ in (datatype.MAP(datatype.INTEGER, datatype.VARCHAR(5)),
                      datatype.ARRAY(datatype.JSON()),
                      datatype.STRUCT(m=datatype.MAP(datatype.BOOLEAN, datatype.INTEGER))):
            assert datatype._complex_value_decoder(type_, _DIALECT) is datatype.parse_complex_value

    def test_driver_supplied_dicts_are_converted(self):
        process = datatype.MAP(datatype.VARCHAR(5), datatype.MAP(datatype.VARCHAR(5), datatype.INTEGER)) \
            ._cached_result_processor(_DIALECT, None)
        assert process({"a": {"b": "1"}}) == {"a": {"b": 1}}


class ScalarProcessorsTest(fixtures.TestBase):
    def test_datetime_fraction_is_scaled_to_microseconds(self):
        proc = datatype.DATETIME().result_processor(_DIALECT, None)
        assert proc("2026-01-02 03:04:05.5") == datetime(2026, 1, 2, 3, 4, 5, 500000)

    def test_datetime_bind_drops_offset_without_shifting_wall_time(self):
        for dialect in (StarRocksDialect(), StarRocksDialect_asyncmy()):
            bind = datatype.DATETIME().dialect_impl(dialect).bind_processor(dialect)
            naive = datetime(2026, 1, 1, 3, 4, 5, 123456)
            for offset in (0, 330, -420):
                aware = naive.replace(tzinfo=timezone(timedelta(minutes=offset)))
                assert bind(aware) == naive
                assert bind(aware).tzinfo is None
            assert bind(naive) == naive
            assert bind(None) is None
            assert bind("2026-01-01 03:04:05") == "2026-01-01 03:04:05"

    def test_declared_and_reflected_double_preserve_float_precision(self):
        for dialect in (StarRocksDialect(), StarRocksDialect_asyncmy()):
            for type_ in (datatype.DOUBLE(), datatype.DOUBLE(22, 15),
                          parse_data_type("double"), parse_data_type("double(22,15)")):
                type_ = datatype.StructuredType._check_subtype(type_)
                assert type_.asdecimal is False
                proc = type_._cached_result_processor(dialect, None)
                value = 1.2345678901234567
                got = proc(value) if proc else value
                assert type(got) is float
                assert got == value
                assert proc is None or proc(None) is None

    def test_double_explicit_decimal_option_is_preserved(self):
        type_ = datatype.DOUBLE(22, 15, asdecimal=True, decimal_return_scale=15)
        proc = type_._cached_result_processor(_DIALECT, None)
        assert isinstance(proc(1.25), Decimal)
        assert type_.precision == 22
        assert type_.scale == 15
        assert type_.decimal_return_scale == 15

    def test_largeint_text_becomes_int(self):
        proc = datatype.LARGEINT()._cached_result_processor(_DIALECT, None)
        assert proc("-170141183460469231731687303715884105728") == -(2 ** 127)


class ReflectionTest(fixtures.TestBase):
    def test_struct_with_backquoted_field_names(self):
        t = parse_data_type("struct<`k` map<boolean,double>, `a b` varchar(50), `c``d` int(11)>")
        assert [n for n, _ in t.field_tuples] == ["k", "a b", "c`d"]
        assert t.get_col_spec().startswith("STRUCT<k MAP<BOOLEAN, DOUBLE>, `a b` VARCHAR(50)")

    def test_nested_largeint_display_width(self):
        t = parse_data_type("map<decimal(10, 2),largeint(40)>")
        assert isinstance(t, datatype.MAP)

    def test_double_returns_float(self):
        t = datatype.StructuredType._check_subtype(parse_data_type("double"))
        assert t._cached_result_processor(_DIALECT, None) is None or \
            t._cached_result_processor(_DIALECT, None)(1.2345678901234567) == 1.2345678901234567
        assert t.asdecimal is False
