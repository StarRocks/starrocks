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

"""The SQL that JSON index and path access, and JSON binds, compile to.

test/integration/test_json_round_trips.py checks what the server returns for them.
"""


from sqlalchemy import (
    JSON as GenericJSON,
    Column,
    Integer,
    MetaData,
    String,
    Table,
    cast,
    insert,
    select,
    testing,
)
from sqlalchemy.testing import eq_, fixtures
from sqlalchemy.testing.assertions import AssertsCompiledSQL

from starrocks.datatype import JSON, JSONIndexType, JSONPathType
from starrocks.dialect import StarRocksDialect


METADATA = MetaData()
DOCUMENTS = Table("documents", METADATA, Column("id", Integer), Column("data", JSON))
DATA = DOCUMENTS.c.data


class JsonAccessCompileTest(fixtures.TestBase, AssertsCompiledSQL):
    __dialect__ = StarRocksDialect()

    @testing.combinations(
        ("index", lambda: DATA["k"], "json_query(documents.data, %s)"),
        ("path", lambda: DATA[("a", "b")], "json_query(documents.data, %s)"),
        ("as_json", lambda: DATA["k"].as_json(), "json_query(documents.data, %s)"),
        ("as_integer", lambda: DATA["k"].as_integer(), "get_json_int(documents.data, %s)"),
        ("as_string", lambda: DATA["k"].as_string(), "get_json_string(documents.data, %s)"),
        ("as_float", lambda: DATA["k"].as_float(), "get_json_double(documents.data, %s)"),
        ("as_boolean", lambda: DATA["k"].as_boolean(), "get_json_bool(documents.data, %s)"),
        (
            "as_numeric_unscaled",
            lambda: DATA["k"].as_numeric(12, 0),
            "COALESCE(CAST(get_json_string(documents.data, %s) AS DECIMAL(12, 0)), "
            "CAST(CAST(json_query(documents.data, %s) AS DOUBLE) AS DECIMAL(12, 0)))",
        ),
        (
            "as_numeric",
            lambda: DATA["k"].as_numeric(10, 2),
            "COALESCE(CAST(get_json_string(documents.data, %s) AS DECIMAL(10, 2)), "
            "CAST(CAST(json_query(documents.data, %s) AS DOUBLE) AS DECIMAL(10, 2)))",
        ),
        ("path_as_integer", lambda: DATA[("a", 1)].as_integer(), "get_json_int(documents.data, %s)"),
        ("chained", lambda: DATA["a"][1], "json_query(documents.data, concat(%s, substring(%s, 2)))"),
        (
            "chained_three",
            lambda: DATA["a"]["b"]["c"].as_string(),
            "get_json_string(documents.data, concat(%s, substring(%s, 2), substring(%s, 2)))",
        ),
        ("path_then_index", lambda: DATA[("a", 2)][1], "json_query(documents.data, concat(%s, substring(%s, 2)))"),
        ("index_then_path", lambda: DATA["a"][(2, 1)], "json_query(documents.data, concat(%s, substring(%s, 2)))"),
        id_="iaa",
        argnames="expression_factory, expected",
    )
    def test_access_renders_starrocks_function(self, expression_factory, expected):
        self.assert_compile(select(expression_factory()), f"SELECT {expected} AS anon_1 FROM documents")

    def test_comparison_in_where(self):
        self.assert_compile(
            select(DOCUMENTS.c.id).where(DATA["k"].as_integer() == 5),
            "SELECT documents.id FROM documents WHERE get_json_int(documents.data, %s) = %s",
        )

    @testing.combinations(
        ("index", JSONIndexType, "C:\\temp", '$."C:\\\\temp"'),
        ("index_of_an_escape", JSONIndexType, "a\\n", '$."a\\\\n"'),
        ("path", JSONPathType, ("a\\n", 1, "b\\"), '$."a\\\\n"[1]."b\\\\"'),
        ("plain", JSONPathType, ("a", 1), '$."a"[1]'),
        id_="iaaa",
        argnames="type_class, value, path",
    )
    def test_a_backslash_in_a_key_is_doubled(self, type_class, value, path):
        """StarRocks reads ``\\n`` in a quoted path key as a newline, and ``\\\\`` as one backslash."""
        eq_(type_class()._cached_bind_processor(StarRocksDialect())(value), path)


class JsonBindCompileTest(fixtures.TestBase, AssertsCompiledSQL):
    __dialect__ = StarRocksDialect()

    def test_insert_wraps_bind_to_keep_scalar_type(self):
        self.assert_compile(
            insert(DOCUMENTS).values(id=1, data={"a": 1}),
            "INSERT INTO documents (id, data) VALUES (%s, json_query(parse_json(concat('[', %s, ']')), '$[0]'))",
        )

    def test_generic_json_type_is_adapted(self):
        generic = Table("g", MetaData(), Column("data", GenericJSON))
        self.assert_compile(
            insert(generic).values(data=1),
            "INSERT INTO g (data) VALUES (json_query(parse_json(concat('[', %s, ']')), '$[0]'))",
        )

    def test_cast_json_to_string_renders_json_text(self):
        self.assert_compile(
            select(cast(DATA["k"], String)),
            "SELECT json_string(json_query(documents.data, %s)) AS anon_1 FROM documents",
        )

    def test_cast_json_column_to_string(self):
        self.assert_compile(select(cast(DATA, String(20))), "SELECT json_string(documents.data) AS data FROM documents")

    def test_cast_of_other_types_is_unchanged(self):
        self.assert_compile(
            select(cast(DOCUMENTS.c.id, String(20))), "SELECT CAST(documents.id AS CHAR(20)) AS id FROM documents"
        )
