#! /usr/bin/python3
# Copyright 2021-present StarRocks, Inc. All rights reserved.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     https:#www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
import logging
import re
from textwrap import dedent
from typing import TYPE_CHECKING, Any, Callable, Dict, Final, List, Optional, Tuple, Type, Union

from alembic.ddl.base import alter_table, format_column_name, format_server_default, format_table_name
from alembic.ddl.mysql import (
    MySQLAlterDefault,
    MySQLChangeColumn,
    MySQLModifyColumn,
)
from alembic.operations.ops import AlterColumnOp
from alembic.util.sqla_compat import compiles
from sqlalchemy import (
    Column,
    Table,
    exc,
    log,
    schema as sa_schema,
    text,
    types as sqltypes,
    util,
)
from sqlalchemy.engine import Connection
from sqlalchemy.dialects.mysql.base import (
    MySQLCompiler,
    MySQLDDLCompiler,
    MySQLIdentifierPreparer,
    MySQLTypeCompiler,
    _DecodingRow,
    colspecs as base_colspecs,
)
from sqlalchemy.dialects.mysql.pymysql import MySQLDialect_pymysql
import sqlalchemy.dialects.mysql.types as mysql_types
from sqlalchemy.engine import reflection
from sqlalchemy.engine.interfaces import ExecutionContext
#from sqlalchemy.engine.interfaces import ReflectedTableComment
from sqlalchemy.engine.row import Row
from sqlalchemy.sql import bindparam, operators, sqltypes
from sqlalchemy.sql.elements import (
    BinaryExpression,
    Cast,
    ClauseElement,
    ColumnClause,
    Grouping,
    Label,
    Null,
    TypeClause,
)
from sqlalchemy.sql.expression import CompoundSelect, Delete, Insert, Select, TableClause, Update

from starrocks.common import utils
from starrocks.common.defaults import ReflectionMVDefaults, ReflectionTableDefaults, ReflectionViewDefaults
from starrocks.common.params import (
    ColumnAggInfoKey,
    ColumnAggInfoKeyWithPrefix,
    DialectName,
    TableInfoKey,
    TableInfoKeyWithPrefix,
    TableKind,
    TableObjectInfoKey,
)
from starrocks.common.types import ColumnAggType, SystemRunMode, TableEngine, TableType
from starrocks.common.utils import TableAttributeNormalizer
from starrocks.schema_change import SchemaChangeJob
from starrocks.sql.schema import View

from . import reflection as _reflection
from .datatype import (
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
    NUMBER_TYPES,
    PERCENTILE,
    SMALLINT,
    STRING,
    STRUCT,
    TIME,
    TINYINT,
    VARBINARY,
    VARCHAR,
    VARIANT,
    BinaryElementsAsHex,
    JSONIndexType,
    JSONPathType,
    LeftOutCastResult,
    check_struct_field_name,
    server_casts_json_to,
    stored_collection_type,
)
from .engine.interfaces import ReflectedMVState, ReflectedState, ReflectedViewState
from .reflection import StarRocksInspector, StarRocksTableDefinitionParser
from .sql.ddl import (
    AlterMaterializedView,
    AlterTableColumns,
    AlterTableDistribution,
    AlterTableEngine,
    AlterTableKey,
    AlterTableOrder,
    AlterTablePartition,
    AlterTableProperties,
    AlterView,
    CreateMaterializedView,
    CreateView,
    DropMaterializedView,
    DropView,
)


if TYPE_CHECKING:
    from sqlalchemy.engine.interfaces import DBAPICursor


# Register the compiler methods
# The @compiles decorator is the public API for registering new SQL constructs.
# However, we are now using the internal `__visit_name__` attribute on the
# DDLElement classes themselves to hook into the visitor pattern, which is
# consistent with how SQLAlchemy's own constructs are implemented.
# compiles(CreateView)(StarRocksDDLCompiler.visit_create_view)
# compiles(DropView)(StarRocksDDLCompiler.visit_drop_view)
# compiles(CreateMaterializedView)(StarRocksDDLCompiler.visit_create_materialized_view)
# compiles(DropMaterializedView)(StarRocksDDLCompiler.visit_drop_materialized_view)


##############################################################################################
# NOTES - INCOMPLETE/UNFINISHED
# There are a number of items in here marked as ToDo
# In terms of table creation, the Partition, Distribution and OrderBy clauses need to be addressed from table options
# Tests `test_has_index` and `test_has_index_schema` are failing, this is because the CREATE INDEX statement appears to
# work async and only when it's finished does it appear in the table definition
# Other tests are failing, need to fix or figure out how to suppress
# Review some skipped test suite requirements
#
#
#
##############################################################################################

logger = logging.getLogger(__name__)

# starrocks supported data types
ischema_names = {
    # === Boolean ===
    "boolean": BOOLEAN,
    # === Integer ===
    "tinyint": TINYINT,
    "smallint": SMALLINT,
    "int": INTEGER,
    "integer": INTEGER,
    "bigint": BIGINT,
    "largeint": LARGEINT,
    # === Floating-point ===
    "float": FLOAT,
    "double": DOUBLE,
    # === Fixed-precision ===
    "decimal": DECIMAL,
    "decimal32": DECIMAL,
    "decimal64": DECIMAL,
    "decimal128": DECIMAL,
    "decimal256": DECIMAL,
    "decimalv2": DECIMAL,
    "numeric": DECIMAL,
    "number": DECIMAL,
    # === String ===
    "varchar": VARCHAR,
    "char": CHAR,
    "string": STRING,
    "text": STRING,
    "json": JSON,
    "variant": VARIANT,
    # === Date and time ===
    "date": DATE,
    "datetime": DATETIME,
    "timestamp": DATETIME,
    "time": TIME,
    # == binary ==
    "binary": BINARY,
    "varbinary": VARBINARY,
    # === Structural ===
    "array": ARRAY,
    "map": MAP,
    "struct": STRUCT,
    "hll": HLL,
    "percentile": PERCENTILE,
    "bitmap": BITMAP,
}

colspecs = {
    generic_type: impl_type for generic_type, impl_type in base_colspecs.items() if generic_type is not sqltypes.Enum
} | {
    mysql_types.BIGINT: BIGINT,
    sqltypes.Date: DATE,
    sqltypes.DateTime: DATETIME,
    sqltypes.DECIMAL: DECIMAL,
    sqltypes.Time: TIME,
    sqltypes.ARRAY: ARRAY,
    sqltypes.JSON: JSON,
    sqltypes.JSON.JSONIndexType: JSONIndexType,
    sqltypes.JSON.JSONPathType: JSONPathType,
}

class StarRocksTypeCompiler(MySQLTypeCompiler):
    """
    Compile a datatype to StarRocks' SQL type string.
    For special types only, use the default implementation in MySQLTypeCompiler for other types.

    NOTE: StarRocks will ignore the length of Integer types, so we need to care about the
    comparison of Integer types.
    NOTE: StarRocks does not support scale of Float types.
    """

    def process(self, type_: sqltypes.TypeEngine, **kw: Any) -> str:
        """Compile a type; a float element of a CAST's target is DOUBLE where a CAST to it is, see
        :data:`CAST_TARGET_COMPILE_KWARG`."""
        if kw.get(CAST_TARGET_COMPILE_KWARG) and StarRocksSQLCompiler.casts_float_as_double(type_, self.dialect):
            return "DOUBLE"
        return super().process(type_, **kw)

    def visit_BOOLEAN(self, type_, **kw):
        return "BOOLEAN"

    def visit_FLOAT(self, type_, **kw):
        return "FLOAT"

    def visit_DOUBLE(self, type_, **kw):
        return "DOUBLE"

    def visit_REAL(self, type_: sqltypes.REAL, **kw: Any) -> str:
        """StarRocks has no REAL; it reads the REAL of MySQL, PostgreSQL and Trino tables as its 4-byte FLOAT."""
        return "FLOAT"

    def visit_LARGEINT(self, type_, **kw):
        if getattr(type_, "display_width", None) is not None:
            return f"LARGEINT({type_.display_width})"
        return "LARGEINT"

    def visit_NVARCHAR(self, type_, **kw):
        return self.visit_VARCHAR(type_, **kw)

    def visit_STRING(self, type_, **kw):
        return "STRING"

    def visit_DATETIME(self, type_: sqltypes.DateTime, **kw: Any) -> str:
        """StarRocks DATETIME has no precision argument; ``DATETIME(6)`` is a syntax error."""
        return "DATETIME"

    def visit_TIMESTAMP(self, type_: sqltypes.TIMESTAMP, **kw: Any) -> str:
        """TIMESTAMP is not a StarRocks type keyword; DATETIME is the equivalent."""
        return "DATETIME"

    def visit_enum(self, type_: sqltypes.Enum, **kw: Any) -> str:
        """StarRocks has no ENUM type, so sa.Enum is always stored as VARCHAR.

        VARCHAR(n) counts bytes in StarRocks, so n is at least the longest value's UTF-8 length, not its character
        count, and at least the ``length`` the Enum asks for.
        """
        longest_value_bytes = max((len(value.encode("utf-8")) for value in type_.enums), default=None)
        if longest_value_bytes is not None and type_.length:
            longest_value_bytes = max(longest_value_bytes, type_.length)
        return self.visit_VARCHAR(sqltypes.String(longest_value_bytes), **kw)

    def visit_NCHAR(self, type_: sqltypes.NCHAR, **kw: Any) -> str:
        """StarRocks has no NATIONAL CHAR; its CHAR is UTF-8 already, as NVARCHAR's VARCHAR is."""
        return self.visit_CHAR(type_, **kw)

    def visit_CHAR(self, type_: sqltypes.CHAR, **kw: Any) -> str:
        """Render ``CHAR(n)`` or ``CHAR`` alone, as :meth:`visit_VARCHAR` renders VARCHAR.

        MySQL's compiler adds NATIONAL for ``mysql.NCHAR`` and ``CHAR(national=True)``, and COLLATE or BINARY for
        a collation, all of which StarRocks refuses in a column definition.
        """
        return "CHAR" if type_.length is None else f"CHAR({type_.length})"

    def visit_TEXT(self, type_: sqltypes.Text, **kw: Any) -> str:
        """StarRocks stores TEXT as varchar(65533), which is what STRING means."""
        return "STRING"

    def visit_VARCHAR(self, type_, **kw):
        # StarRocks supports unbounded strings via STRING. When no length is
        # provided (e.g. from SQLAlchemy String() without length), render
        # STRING instead of requiring a VARCHAR length.
        if getattr(type_, "length", None) is None or type_.length == 65533:
            return "STRING"
        return f"VARCHAR({type_.length})"

    def visit_BINARY(self, type_: sqltypes.BINARY, **kw: Any) -> str:
        return self._binary_with_length("BINARY", type_)

    def visit_VARBINARY(self, type_: sqltypes.VARBINARY, **kw: Any) -> str:
        return self._binary_with_length("VARBINARY", type_)

    @staticmethod
    def _binary_with_length(keyword: str, type_: sqltypes.TypeEngine) -> str:
        """Render a binary keyword with the declared length; StarRocks stores BINARY(n) as varbinary(n)."""
        length = getattr(type_, "length", None)
        return keyword if length is None else f"{keyword}({length})"

    def visit_ARRAY(self, type_: Union[ARRAY, sqltypes.ARRAY], **kw: Any) -> str:
        """Render ``ARRAY<item>``; SQLAlchemy's generic ARRAY is adapted first, so its ``dimensions`` nest."""
        if not isinstance(type_, ARRAY):
            type_ = type_.dialect_impl(self.dialect)
        inner_type_sql = self.process(type_.item_type, **kw)
        return f"ARRAY<{inner_type_sql}>"

    def visit_MAP(self, type_: MAP, **kw):
        # logger.debug("visit_MAP: type_: %r, kw: %s", type_, kw)
        key_type_sql = self.process(type_.key_type, **kw)
        value_type_sql = self.process(type_.value_type, **kw)
        return f"MAP<{key_type_sql}, {value_type_sql}>"

    def visit_STRUCT(self, type_: STRUCT, **kw: Any) -> str:
        """Render ``STRUCT<name type, ...>``, with each field name quoted by the identifier preparer.

        The preparer quotes a field name as it quotes a column name: a name StarRocks reserves, such as ``key``,
        or one that is not a plain lowercase identifier, is backquoted, and a ``%`` is doubled for a driver that
        formats parameters with ``%``. A name holding a backquote is refused, see
        :func:`~starrocks.datatype.check_struct_field_name`.
        """
        preparer = self.dialect.identifier_preparer
        fields_sql = []
        for name, field_type in type_.field_tuples:
            check_struct_field_name(name)
            fields_sql.append(f"{preparer.quote(name)} {self.process(field_type, **kw)}")
        return f"STRUCT<{', '.join(fields_sql)}>"

    def visit_HLL(self, type_, **kw):
        return "HLL"

    def visit_BITMAP(self, type_, **kw):
        return "BITMAP"

    def visit_PERCENTILE(self, type_: PERCENTILE, **kw: Any) -> str:
        return "PERCENTILE"

    def visit_VARIANT(self, type_, **kw):
        return "VARIANT"

    def visit_BLOB(self, type_: sqltypes.LargeBinary, **kw: Any) -> str:
        """StarRocks has no BLOB; a LargeBinary is a BINARY of its declared length."""
        return self._binary_with_length("BINARY", type_)


CAST_TARGET_COMPILE_KWARG: Final[str] = "starrocks_cast_target"
"""The type compiler keyword that marks the type compiled as a CAST's target, an ARRAY, MAP or STRUCT.

Each float element in it is then DOUBLE where a CAST to the element's type would be, see
:meth:`StarRocksSQLCompiler.casts_float_as_double`; a column of the type is still created with FLOAT.
"""

ResultMapAppender = Callable[[Any, Any, Tuple[Any, ...], sqltypes.TypeEngine], None]
"""The ``add_to_result_map`` callable through which the compiler records each column of a statement's result."""

STORED_SQL_TEXT_COMPILE_KWARG: Final[str] = "starrocks_stored_sql_text"
"""The compile keyword that marks SQL compiled to be stored, such as a view's definition, rather than run.

Such SQL is compiled with no server version, and every CAST it leaves out warns, see
:meth:`StarRocksSQLCompiler._warn_unless_read_as_result`.
"""


class StarRocksSQLCompiler(MySQLCompiler):
    render_table_with_column_in_update_from = False

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        """Set up what :meth:`visit_select` and :meth:`visit_label` track, before the statement compiles.

        SQLAlchemy compiles the statement in the constructor, so this comes before it.
        """
        self._selects_compiled_as_from: List[bool] = []
        self._labelled_select_columns: List[ClauseElement] = []
        super().__init__(*args, **kwargs)

    def visit_sysdate_func(self, fn: Any, **kw: Any) -> str:
        """StarRocks has no SYSDATE(); NOW() is its current-timestamp function, and takes the same precision."""
        return "now" + self.function_argspec(fn, **kw)

    def visit_delete(self, delete_stmt: Delete, **kw: Any) -> str:
        result: str = super().visit_delete(delete_stmt, **kw)
        compile_state: Any = delete_stmt._compile_state_factory(
            delete_stmt, self, **kw
        )
        delete_stmt = compile_state.statement
        table: str = self.delete_table_clause(
            delete_stmt, delete_stmt.table, False
        )
        if not delete_stmt._where_criteria:
            return "TRUNCATE TABLE " + table
        return result

    _rows_paged_by_dialect: bool = False
    """Whether an executemany of this INSERT is one the driver would send a row at a time; see :meth:`visit_insert`."""

    def visit_insert(self, insert_stmt: Insert, **kw: Any) -> str:
        """Render an INSERT, and note whether the dialect sends the rows of an executemany of it.

        The driver sends such an INSERT once per row when its VALUES row holds more than bare placeholders, as
        the bind expression of a JSON, ARRAY, MAP or STRUCT column does; :meth:`StarRocksDialect.do_executemany`
        then sends the rows itself.
        """
        toplevel = not self.stack
        text = self._render_overwrite_and_label(insert_stmt, super().visit_insert(insert_stmt, **kw))
        if toplevel and self.for_executemany:
            self._rows_paged_by_dialect = self.dialect._driver_sends_row_by_row(text)
        return text

    def _render_overwrite_and_label(self, insert_stmt: Insert, text: str) -> str:
        """Render ``INSERT OVERWRITE`` and ``WITH LABEL`` when the ``starrocks_overwrite`` and ``starrocks_label`` options ask.

        StarRocks takes the label straight after the table, ``INSERT INTO t WITH LABEL l (a, b) VALUES ...``, and
        replaces ``INTO`` with ``OVERWRITE``. The base compiler renders the whole statement, so the head is rewritten
        around the table name it just emitted.

        ``starrocks_overwrite`` takes only ``True`` or ``False``: text such as ``"False"`` from a setting would be
        true, and replace the table's data.
        """
        overwrite = insert_stmt.dialect_options[self.dialect.name]["overwrite"]
        if not isinstance(overwrite, bool):
            raise exc.CompileError(f"starrocks_overwrite must be True or False, not {overwrite!r}")
        label = insert_stmt.dialect_options[self.dialect.name]["label"]
        if not overwrite and label is None:
            return text
        into_table = "INTO " + self.preparer.format_table(insert_stmt.table)
        head, found, tail = text.partition(into_table)
        if not found:
            raise exc.CompileError(f"Cannot apply starrocks_overwrite or starrocks_label to: {text}")
        keyword = "OVERWRITE" if overwrite else "INTO"
        label_clause = "" if label is None else " WITH LABEL " + self._quoted_insert_label(label)
        return f"{head}{keyword} {into_table[len('INTO '):]}{label_clause}{tail}"

    _INSERT_LABEL: Final = re.compile(r"[-A-Za-z0-9_]{1,128}")
    """The labels StarRocks takes: ``^[-\\w]{1,128}$`` in its frontend, where ``\\w`` is ASCII."""

    def _quoted_insert_label(self, label: Any) -> str:
        """Quote ``label``, refusing one that StarRocks would refuse or record under another name.

        StarRocks refuses a label outside :attr:`_INSERT_LABEL`, and drops a backquote, which the identifier
        quoting doubles, so ``lbl`q`` would be recorded as ``lblq`` with no error.
        """
        if not isinstance(label, str) or self._INSERT_LABEL.fullmatch(label) is None:
            raise exc.CompileError(
                f"starrocks_label must be 1 to 128 ASCII letters, digits, '_' or '-', as StarRocks requires, "
                f"not {label!r}"
            )
        return self.preparer.quote(label)

    _JSON_ACCESS_OPERATORS: Final[Tuple[Any, ...]] = (operators.json_getitem_op, operators.json_path_getitem_op)

    def _render_json_extract_from_binary(self, binary: Any, operator: Any, **kw: Any) -> str:
        """Render a JSON index or path access with ``json_query`` or the ``get_json_*`` function for its type.

        StarRocks has no ``JSON_EXTRACT``. ``json_query`` returns JSON, with a JSON null kept as JSON null, and
        the ``get_json_*`` functions return the SQL type of the accessor (``as_integer()`` and the like): a
        missing key or a JSON null is SQL NULL, and a value of another type is converted as StarRocks casts it,
        so the JSON string ``"5"`` reads as 5 and ``1.5`` as 1.

        A chained access such as ``j["arr"][1]`` is one call with its paths joined at run time: StarRocks returns
        NULL when ``json_query`` indexes into an array an inner ``json_query`` returned.

        ``as_numeric(precision, scale)`` is rendered by :meth:`_render_json_decimal_access`.
        """
        decimal_type = self._exact_decimal_access_type(binary.type)
        if decimal_type is not None:
            return self._render_json_decimal_access(binary, decimal_type, **kw)
        return self._render_json_access(self._json_access_function(binary.type), binary, **kw)

    def _render_json_access(self, function: str, binary: Any, **kw: Any) -> str:
        """Render ``function(document, path)`` for a JSON access, a chain's paths joined into one."""
        document, paths = self._json_document_and_paths(binary, **kw)
        path = paths[0] if len(paths) == 1 else "concat(%s)" % ", ".join(
            [paths[0], *(f"substring({later}, 2)" for later in paths[1:])]
        )
        return f"{function}({document}, {path})"

    def _render_json_decimal_access(self, binary: Any, decimal_type: str, **kw: Any) -> str:
        """Render ``as_numeric(p, s)``: the value's text cast to the DECIMAL, which keeps every digit StarRocks stores.

        StarRocks stores a JSON number with a fraction as a DOUBLE, so ``99998969694839.983485848`` inside an
        object or array is stored, and read, as ``99998969694839.98``. An integer such as
        ``12345678901234567890``, and a number written as a JSON string, keep all their digits. Read through
        ``get_json_double``, a value past 2**53, or with more than about 16 digits, would be rounded.
        The text of a JSON ``true`` or ``false`` is not a number, so when the text cast is NULL the value is cast
        through a DOUBLE as well, which reads a boolean as 1 or 0, as ``get_json_double`` does, and anything else
        it cannot hold as NULL. That second read is ``json_query``, not ``get_json_double``: StarRocks 4.1.6
        refuses an expression combining ``get_json_string`` and ``get_json_double`` of one key, with "only found
        column statistics".
        """
        exact = self._render_json_access("get_json_string", binary, **kw)
        whole = self._render_json_access("json_query", binary, **kw)
        return f"COALESCE(CAST({exact} AS {decimal_type}), CAST(CAST({whole} AS DOUBLE) AS {decimal_type}))"

    @staticmethod
    def _exact_decimal_access_type(access_type: sqltypes.TypeEngine) -> Optional[str]:
        """Return ``DECIMAL(p, s)`` for an ``as_numeric(p, s)`` access, and ``None`` for any other."""
        if access_type._type_affinity is not sqltypes.Numeric:
            return None
        precision, scale = access_type.precision, access_type.scale
        if precision is None or scale is None:
            return None
        return f"DECIMAL({precision}, {scale})"

    def _json_document_and_paths(self, binary: Any, **kw: Any) -> Tuple[str, List[str]]:
        """Return the JSON document a chain of accesses starts from, and the path of each access in order.

        SQLAlchemy groups the inner access when the chain mixes an index with a path, as ``j[("a", 2)][1]``
        does, so the grouping is looked through to find it.
        """
        left = self._ungrouped(binary.left)
        if isinstance(left, BinaryExpression) and left.operator in self._JSON_ACCESS_OPERATORS:
            document, paths = self._json_document_and_paths(left, **kw)
        else:
            document, paths = self.process(binary.left, **kw), []
        return document, [*paths, self.process(binary.right, **kw)]

    @staticmethod
    def _ungrouped(element: Any) -> Any:
        while isinstance(element, Grouping):
            element = element.element
        return element

    def _json_access_function(self, access_type: sqltypes.TypeEngine) -> str:
        affinity = access_type._type_affinity
        if affinity is sqltypes.JSON:
            return "json_query"
        if affinity is sqltypes.Integer:
            return "get_json_int"
        if affinity is sqltypes.Boolean:
            return "get_json_bool"
        if affinity is sqltypes.String:
            return "get_json_string"
        if issubclass(affinity, NUMBER_TYPES):
            return "get_json_double"
        return "json_query"

    def update_tables_clause(
        self,
        update_stmt: Update,
        from_table: Any,
        extra_froms: list[Any],
        **kw: Any,
    ) -> str:
        """Render only the updated table; StarRocks takes the other tables from ``FROM``, not a comma list."""
        kw["asfrom"] = True
        return from_table._compiler_dispatch(self, **kw)

    def update_from_clause(
        self,
        update_stmt: Update,
        from_table: Any,
        extra_froms: list[Any],
        from_hints: Any,
        **kw: Any,
    ) -> str:
        """Render ``FROM b, c`` for the extra tables, as ``UPDATE a SET ... FROM b, c WHERE ...``."""
        kw["asfrom"] = True
        return "FROM " + ", ".join(
            t._compiler_dispatch(self, fromhints=from_hints, **kw) for t in extra_froms
        )

    def delete_extra_from_clause(
        self,
        delete_stmt: Delete,
        from_table: Any,
        extra_froms: list[Any],
        from_hints: Any,
        **kw: Any,
    ) -> str:
        """Render ``USING b, c`` for the extra tables only; StarRocks rejects the deleted table repeated in it."""
        kw["asfrom"] = True
        return "USING " + ", ".join(
            t._compiler_dispatch(self, fromhints=from_hints, **kw) for t in extra_froms
        )

    _LIMIT_FOR_OFFSET_ALONE: Final[int] = 2**62 - 1

    def limit_clause(self, select: Select, **kw: Any) -> str:
        """Render ``LIMIT <limit>`` and ``LIMIT <limit> OFFSET <offset>``, the forms StarRocks takes.

        StarRocks has no OFFSET without a LIMIT, so an offset alone gets a LIMIT of 2**62 - 1. StarRocks refuses
        a limit and offset whose sum overflows a signed 64-bit integer, which leaves room for any offset below 2**62.
        """
        text = ""
        if select._limit_clause is not None:
            text += "\n LIMIT " + self.process(select._limit_clause, **kw)
        elif select._offset_clause is not None:
            text += f"\n LIMIT {self._LIMIT_FOR_OFFSET_ALONE}"
        if select._offset_clause is not None:
            text += " OFFSET " + self.process(select._offset_clause, **kw)
        return text

    def visit_cast(self, cast: Any, **kw: Any) -> str:
        """Render a cast of a JSON expression to a string type as ``json_string``, which yields the JSON text.

        ``CAST(<JSON> AS VARCHAR)`` on StarRocks drops the quotes of a JSON string and turns a JSON null into SQL
        NULL, whereas SQLAlchemy documents the cast as the JSON text (``"value"``, ``null``). ``json_string``
        returns that text, and SQL NULL for a missing value.

        A CAST to ARRAY, MAP or STRUCT that StarRocks can't run is rendered as its operand alone, see
        :meth:`_leaves_out_collection_cast`, with a warning unless the CAST is a column of the statement's
        result, see :meth:`_warn_unless_read_as_result`.
        """
        casts_json_to_string = (
            cast.clause.type._type_affinity is sqltypes.JSON
            and cast.typeclause.type._type_affinity is sqltypes.String
        )
        if casts_json_to_string:
            return f"json_string({self.process(cast.clause, **kw)})"
        if self._leaves_out_collection_cast(cast):
            self._warn_unless_read_as_result(cast, cast, kw)
            return self.process(cast.clause.self_group(), **kw)
        return super().visit_cast(cast, **kw)

    def _leaves_out_collection_cast(self, cast: Any) -> bool:
        """Whether ``cast`` is a CAST to ARRAY, MAP or STRUCT that StarRocks can't run on its operand.

        Such a CAST is left out, as MySQL's compiler left out every CAST to these types, and the operand's text is
        read as the type by the type's result processing. That covers:

        - text: StarRocks refuses text to MAP and STRUCT, and its text cast to ARRAY is not a JSON parser, so it
          turns quoted dates, escaped quotes and fractions into NULL, where the reader reads them exactly;
        - an operand with no type, such as ``literal_column()``, ``text()`` or a typeless ``column()``, which can
          be text;
        - JSON, where :func:`server_casts_json_to` finds no such cast in the connected StarRocks.

        A collection operand, ``null()``, and any other operand keep the CAST.
        """
        if stored_collection_type(cast.typeclause.type, self.dialect) is None or isinstance(cast.clause, Null):
            return False
        operand_type = cast.clause.type
        if operand_type._isnull:
            return True
        operand_affinity = operand_type._type_affinity
        if isinstance(operand_affinity, type) and issubclass(operand_affinity, sqltypes.String):
            return True
        return operand_affinity is sqltypes.JSON and not server_casts_json_to(cast.typeclause.type, self.dialect)

    def visit_select(self, select_stmt: Select, asfrom: bool = False, **kw: Any) -> str:
        """Compile a SELECT, noting whether it is a FROM item, whose columns the enclosing query reads."""
        self._selects_compiled_as_from.append(asfrom)
        try:
            return super().visit_select(select_stmt, asfrom=asfrom, **kw)
        finally:
            self._selects_compiled_as_from.pop()

    def visit_label(
        self,
        label: Label,
        within_columns_clause: bool = False,
        within_label_clause: bool = False,
        render_label_as_label: Optional[Label] = None,
        **kw: Any,
    ) -> str:
        """Compile a label, noting the expression it names while it is a column of a SELECT.

        A label rendered by its name alone, as ORDER BY or GROUP BY refer to a column, is computed on, so a CAST
        left out behind it warns, see :meth:`_warn_unless_read_as_result`. A column of the result that is a
        left-out CAST is read from its operand's text, see :meth:`_result_map_reading_operand_text`.
        """
        label_kw = dict(
            within_columns_clause=within_columns_clause,
            within_label_clause=within_label_clause,
            render_label_as_label=render_label_as_label,
        )
        if render_label_as_label is label:
            left_out_cast = self._left_out_cast_behind(label)
            if left_out_cast is not None and not kw.get(STORED_SQL_TEXT_COMPILE_KWARG):
                self._warn_of_left_out_cast(left_out_cast, stored=False)
        elif within_columns_clause and not within_label_clause:
            column = self._select_column_expression(label.element)
            kw["add_to_result_map"] = self._result_map_reading_operand_text(column, kw.get("add_to_result_map"))
            self._labelled_select_columns.append(column)
            try:
                return super().visit_label(label, **label_kw, **kw)
            finally:
                self._labelled_select_columns.pop()
        return super().visit_label(label, **label_kw, **kw)

    def visit_column(self, column: ColumnClause, **kw: Any) -> str:
        """Compile a column; one of a subquery that a CAST left out warns where the query computes on it.

        See :meth:`_warn_unless_read_as_result`. As a column of the result, it is read from the operand's text,
        see :meth:`_result_map_reading_operand_text`.
        """
        if column._proxies and not kw.get(STORED_SQL_TEXT_COMPILE_KWARG):
            left_out_cast = self._left_out_cast_behind(column)
            if left_out_cast is not None:
                self._warn_unless_read_as_result(column, left_out_cast, kw)
                if self._is_select_column(column, kw):
                    kw["add_to_result_map"] = self._result_map_reading_operand_text(column, kw.get("add_to_result_map"))
        return super().visit_column(column, **kw)

    def _result_map_reading_operand_text(
        self, column: ClauseElement, add_to_result_map: Optional[ResultMapAppender]
    ) -> Optional[ResultMapAppender]:
        """Return ``add_to_result_map``, made to read ``column`` from its operand's text when it is a column of
        the statement's result that is a left-out CAST, or a subquery column that is one.

        The server sends the operand's text, so the column is read by
        :class:`~starrocks.datatype.LeftOutCastResult` rather than by the CAST type's own reader.
        """
        if (
            add_to_result_map is None
            or self._left_out_cast_behind(column) is None
            or self._how_select_columns_are_read() != "result"
        ):
            return add_to_result_map

        def add_column_read_from_operand_text(
            keyname: Any, name: Any, objects: Tuple[Any, ...], type_: sqltypes.TypeEngine
        ) -> None:
            add_to_result_map(keyname, name, objects, LeftOutCastResult(type_))

        return add_column_read_from_operand_text

    def _warn_unless_read_as_result(self, element: ClauseElement, left_out_cast: Cast, kw: Dict[str, Any]) -> None:
        """Warn of ``left_out_cast`` unless ``element`` is a column of the statement's result, read as its type.

        The type's result processing reads the value from the operand's text, which is right only where the
        dialect reads the value: a column of the result, or a column of a subquery that the enclosing query
        reads as it is, which is then checked where the enclosing query names it. Anywhere else StarRocks
        computes on the operand's own type: in a comparison, ORDER BY, GROUP BY, DISTINCT or UNION, a function's
        argument, a subquery the query computes on, and every stored definition, such as a view's or a
        materialized view's, see :data:`STORED_SQL_TEXT_COMPILE_KWARG`. A column of the result that DISTINCT or
        UNION deduplicates warns, and is still read from the operand's text.
        """
        stored = bool(kw.get(STORED_SQL_TEXT_COMPILE_KWARG))
        read_as_it_is = (
            self._is_select_column(element, kw)
            and self._how_select_columns_are_read() != "computed"
            and not self._select_deduplicates_its_columns()
        )
        if stored or not read_as_it_is:
            self._warn_of_left_out_cast(left_out_cast, stored)

    def _left_out_cast_behind(self, element: ClauseElement) -> Optional[Cast]:
        """Return the left-out CAST that ``element`` is, labels and groupings apart, or that a subquery column
        selects, through every subquery between them; otherwise None."""
        element = self._select_column_expression(element)
        if isinstance(element, Cast):
            return element if self._leaves_out_collection_cast(element) else None
        if isinstance(element, ColumnClause) and stored_collection_type(element.type, self.dialect) is not None:
            for proxied in element._proxies:
                left_out_cast = self._left_out_cast_behind(proxied)
                if left_out_cast is not None:
                    return left_out_cast
        return None

    @staticmethod
    def _select_column_expression(element: ClauseElement) -> ClauseElement:
        """Return the expression a SELECT column computes, through labels, groupings and the hex selection of
        binary elements, :class:`~starrocks.datatype.BinaryElementsAsHex`."""
        while isinstance(element, (Label, Grouping, BinaryElementsAsHex)):
            element = element.element
        return element

    def _is_select_column(self, element: ClauseElement, kw: Dict[str, Any]) -> bool:
        """Whether ``element`` is itself a column of the SELECT being compiled, rather than part of one.

        A labelled column is the one :meth:`visit_label` noted; an unlabelled one is compiled straight from the
        columns clause, and is one of the SELECT's selected columns.
        """
        if self._labelled_select_columns and self._labelled_select_columns[-1] is element:
            return True
        if not kw.get("within_columns_clause") or kw.get("within_label_clause") or not self.stack:
            return False
        select = self.stack[-1]["selectable"]
        return isinstance(select, Select) and any(column is element for column in select.selected_columns)

    def _how_select_columns_are_read(self) -> str:
        """How the columns of the SELECT being compiled are read: ``"result"``, ``"from"`` or ``"computed"``.

        They are the statement's ``"result"`` for the top SELECT, and for each SELECT of a top UNION, INTERSECT or
        EXCEPT: the server sends each column's value, which for a left-out CAST is its operand's text, whether
        or not the query deduplicates the rows, see :meth:`_select_deduplicates_its_columns`. A FROM item's
        columns are read by the enclosing query, ``"from"``, and :meth:`visit_column` checks each where that
        query names it. They are ``"computed"`` in every other subquery, such as a scalar one, or the SELECT of
        an INSERT.
        """
        depth = self._depth_of_select_in_its_compounds()
        if not depth:
            return "result"
        return "from" if self._selects_compiled_as_from and self._selects_compiled_as_from[-1] else "computed"

    def _select_deduplicates_its_columns(self) -> bool:
        """Whether StarRocks compares the columns of the SELECT being compiled to deduplicate its rows: under
        DISTINCT, and in every UNION, INTERSECT or EXCEPT but UNION ALL, however deeply compounds nest."""
        select = self.stack[-1]["selectable"]
        if getattr(select, "_distinct", False) or getattr(select, "_distinct_on", ()):
            return True
        compounds = (entry["selectable"] for entry in self.stack[self._depth_of_select_in_its_compounds() : -1])
        return any(self.compound_keywords[compound.keyword] != "UNION ALL" for compound in compounds)

    def _depth_of_select_in_its_compounds(self) -> int:
        """Return the depth in the compile stack of the outermost of the UNION, INTERSECT and EXCEPT compounds
        that the SELECT being compiled is a part of, or of the SELECT itself when it is not part of one."""
        depth = len(self.stack) - 1
        while depth and isinstance(self.stack[depth - 1]["selectable"], CompoundSelect):
            depth -= 1
        return depth

    def _warn_of_left_out_cast(self, left_out_cast: Cast, stored: bool) -> None:
        """Warn that StarRocks computes on the operand's own type where ``left_out_cast`` is left out."""
        target = self.dialect.type_compiler.process(stored_collection_type(left_out_cast.typeclause.type, self.dialect))
        if stored:
            consequence = (
                f"In a view, materialized view or other stored definition, which compiles with no server version, "
                f"StarRocks computes on the operand's own type, not on {target}, and the definition's column has "
                f"that type."
            )
        else:
            consequence = (
                f"Where the statement computes on the value, as here, StarRocks computes on the operand's own "
                f"type, not on {target}."
            )
        util.warn(
            f"The CAST to {target} is left out, since {self._why_collection_cast_is_left_out(left_out_cast)}. "
            f"{consequence}"
        )

    def _why_collection_cast_is_left_out(self, left_out_cast: Cast) -> str:
        """Say why :meth:`_leaves_out_collection_cast` leaves out ``left_out_cast``."""
        operand_type = left_out_cast.clause.type
        if operand_type._isnull:
            return "the operand has no type, and may be text"
        if operand_type._type_affinity is not sqltypes.JSON:
            return "StarRocks has no CAST of text to it that reads the text as JSON"
        version = self.dialect.server_version_info
        if not version:
            return "no server version is known, and not every supported StarRocks casts JSON to it"
        return f"StarRocks {'.'.join(map(str, version))} can't cast JSON to it"

    def visit_typeclause(
        self,
        typeclause: TypeClause,
        type_: Optional[sqltypes.TypeEngine] = None,
        **kw: Any,
    ) -> str:
        """Render a CAST target; booleans, integers and ARRAY, MAP and STRUCT are cast to StarRocks' own types.

        MySQL casts integers to ``SIGNED INTEGER``, which StarRocks reads as INT on 3.3 and 3.5 and as BIGINT on
        4.1, so a BIGINT or LARGEINT cast lost its range on one version or the other. See
        :meth:`_integer_cast_target` for the integer types, and :meth:`casts_float_as_double` for the float
        types, an ARRAY's, MAP's or STRUCT's elements among them, see :data:`CAST_TARGET_COMPILE_KWARG`.
        """
        if type_ is None:
            if self.casts_float_as_double(typeclause.type, self.dialect):
                return "DOUBLE"
            type_ = typeclause.type.dialect_impl(self.dialect)
        if isinstance(type_, sqltypes.Integer):
            return self._integer_cast_target(type_)
        if isinstance(type_, self._CAST_TARGETS_NAMED_AS_DECLARED):
            return self.dialect.type_compiler.process(type_, **{CAST_TARGET_COMPILE_KWARG: True})
        return super().visit_typeclause(typeclause, type_, **kw)

    _CAST_TARGETS_NAMED_AS_DECLARED: Final[Tuple[Type[sqltypes.TypeEngine], ...]] = (
        sqltypes.Boolean, ARRAY, MAP, STRUCT,
    )
    """The CAST targets MySQL has none for, which StarRocks casts to by the name its own DDL gives the type."""

    _SINGLE_PRECISION_DIGITS: Final[int] = 24
    """The largest ``FLOAT(p)`` precision MySQL stores in 4 bytes; a larger one is DOUBLE."""

    _FLOAT_VISIT_NAMES: Final[Tuple[str, ...]] = ("float", "FLOAT")
    """The generic ``Float``, and the ``FLOAT`` of SQLAlchemy, MySQL and StarRocks; REAL and DOUBLE are apart."""

    @classmethod
    def casts_float_as_double(cls, declared_type: sqltypes.TypeEngine, dialect: "StarRocksDialect") -> bool:
        """Whether a CAST to ``declared_type``, a float type, is sent as DOUBLE.

        StarRocks' FLOAT is 4 bytes, so ``CAST(123456789 AS FLOAT)`` reads 123456790. A float type with a
        precision above 24, such as ``Float(53)``, ``sa.FLOAT(53)`` or ``mysql.FLOAT(53)``, is cast to DOUBLE, as
        MySQL reads ``FLOAT(p)``; so is the generic ``Float`` with no precision, which SQLAlchemy maps to Python's
        8-byte float. ``FLOAT()``, ``FLOAT(24)`` and below, and ``REAL`` are cast to FLOAT, and so is
        ``mysql.FLOAT(M, D)``, which MySQL stores in 4 bytes whatever its M. A TypeDecorator is cast as the type
        it loads for the dialect, and a type with a variant for StarRocks, from ``with_variant()``, as the
        variant. A TypeDecorator that loads ``dialect.type_descriptor(sa.Float())`` loads MySQL's ``FLOAT``,
        which can't be told from a declared ``mysql.FLOAT()``, so it is cast to FLOAT.
        """
        declared_type = cls._declared_type_for(declared_type, dialect)
        if declared_type.__visit_name__ not in cls._FLOAT_VISIT_NAMES:
            return False
        precision = getattr(declared_type, "precision", None)
        if precision is None:
            return declared_type.__visit_name__ == "float"
        return precision > cls._SINGLE_PRECISION_DIGITS and getattr(declared_type, "scale", None) is None

    @staticmethod
    def _declared_type_for(declared_type: sqltypes.TypeEngine, dialect: "StarRocksDialect") -> sqltypes.TypeEngine:
        """Return the type declared for the dialect: through each TypeDecorator, and the variant for StarRocks.

        SQLAlchemy 1.4's ``with_variant()`` wraps the type in a TypeDecorator; 2.0's keeps the variants on the
        type itself.
        """
        while True:
            variant = getattr(declared_type, "_variant_mapping", {}).get(dialect.name)
            if variant is not None:
                declared_type = variant
            elif isinstance(declared_type, sqltypes.TypeDecorator):
                declared_type = declared_type.load_dialect_impl(dialect)
            else:
                return declared_type

    _INTEGER_CAST_TARGETS: Final[Tuple[Tuple[Type[sqltypes.Integer], str, str], ...]] = (
        (mysql_types.TINYINT, "TINYINT", "SMALLINT"),
        (sqltypes.SmallInteger, "SMALLINT", "INT"),
        (mysql_types.MEDIUMINT, "INT", "INT"),
        (sqltypes.INTEGER, "INT", "BIGINT"),
        (sqltypes.BigInteger, "BIGINT", "LARGEINT"),
        (LARGEINT, "LARGEINT", "LARGEINT"),
    )
    """Each integer type with the StarRocks type a cast to it names, signed and unsigned."""

    _GENERIC_INTEGER_CAST_TARGET: Final[str] = "BIGINT"
    """The generic ``Integer`` names no width, so it is cast to the 64 bits ``SIGNED INTEGER`` has on 4.1.

    A value that fits 64 bits, such as an id or an epoch in milliseconds, is therefore not turned into NULL.
    """

    def _integer_cast_target(self, type_: sqltypes.Integer) -> str:
        """Name the StarRocks integer type of the same width, without a display width, UNSIGNED or ZEROFILL.

        StarRocks has no unsigned integers and refuses those keywords, and MEDIUMINT, in a CAST. An unsigned type
        is widened to the next signed type that holds its whole range, and MEDIUMINT is INT.
        """
        unsigned = bool(getattr(type_, "unsigned", False))
        for integer_type, signed_target, unsigned_target in self._INTEGER_CAST_TARGETS:
            if isinstance(type_, integer_type):
                return unsigned_target if unsigned else signed_target
        return self._GENERIC_INTEGER_CAST_TARGET

    def visit_insert_into_files(self, insert_into, **kw):
        return (
            f"INSERT INTO {self.process(insert_into.target, **kw)}\n"
            f" {self.process(insert_into.from_, **kw)}"
        )

    def visit_files_target(self, files: Any, **kw: Any) -> str:
        return self._files_table_function(files, **kw)

    def _files_table_function(self, files: Any, **kw: Any) -> str:
        """Render ``FILES(<storage>, <format>, <options>)``, leaving out a section with no properties, such as an
        empty ``FilesTargetOptions()``, rather than writing the trailing comma StarRocks rejects."""
        sections = [self.process(files.storage, **kw), self.process(files.format, **kw)]
        if files.options is not None:
            sections.append(self.process(files.options, **kw))
        files_str = ",\n".join(section for section in sections if section)
        return f"FILES(\n{files_str}\n)"

    def _key_value_format(self, items: dict[str, Any]) -> str:
        """Render FILES() properties as ``'key' = 'value'`` pairs.

        A ``%`` is doubled for the driver's paramstyle, as SQLAlchemy does for text, so values such as SAS tokens
        (``se=...%3A...&sig=...%3D``) reach StarRocks intact instead of breaking the driver's parameter formatting.
        """
        return self.post_process_text(',\n'.join([
            f'{repr(k)} = {repr(self._files_property_text(k, v))}'
            for k, v in items.items()
        ]))

    @staticmethod
    def _files_property_text(key: str, value: Any) -> str:
        """Return a FILES() property value as the string StarRocks' grammar requires.

        A bool is written ``true`` or ``false``, the form StarRocks parses, and a string or number with ``str``, so
        ``trim_space=True`` or a size of ``1024`` is quoted rather than rejected as a syntax error. Any other value,
        ``None``, bytes or an enum among them, is refused rather than written as a string StarRocks would misread.
        That includes an enum that subclasses ``str`` or ``int``, whose ``str`` can be its member's name. The error
        names the value's type, not the value, which may be a credential.
        """
        from enum import Enum

        if value is None:
            raise exc.CompileError(f"FILES() property {key!r} has no value; StarRocks properties are strings")
        if isinstance(value, bool):
            return "true" if value else "false"
        if isinstance(value, (str, int, float)) and not isinstance(value, Enum):
            return str(value)
        raise exc.CompileError(
            f"FILES() property {key!r} is a {type(value).__name__}; StarRocks properties are strings, numbers or "
            "booleans"
        )

    def visit_cloud_storage(self, storage, **kw):
        return self._key_value_format(storage.options)

    def visit_files_format(self, files_format, **kw):
        return self._key_value_format(files_format.options)

    def visit_files_options(self, files_options, **kw):
        return self._key_value_format(files_options.options)

    def visit_insert_from_files(self, insert_from, **kw):
        target = (
            self.preparer.format_table(insert_from.target)
            if isinstance(insert_from.target, (TableClause,))
            else self.process(insert_from.target, **kw)
        )

        if isinstance(insert_from.columns, str):
            select_str = insert_from.columns
        else:
            select_str = ",".join(
                [
                    self.process(col, **kw)
                    for col in insert_from.columns
                ]
            )

        return (
            f"INSERT INTO {target}\n"
            f" SELECT {select_str}\n"
            f" FROM {self.process(insert_from.from_, **kw)}"
        )

    def visit_files_source(self, files: Any, **kw: Any) -> str:
        return self._files_table_function(files, **kw)

class StarRocksDDLCompiler(MySQLDDLCompiler):
    def __init__(self, *args, **kwargs):
        self.indent: Final[str] = "    "
        super().__init__(*args, **kwargs)

    def visit_alter_column(self, alter: AlterColumnOp, **kw):
        """
        Compile ALTER COLUMN statements.

        StarRocks does not support altering the aggregation type of a column.
        This method checks for such attempts and raises a NotImplementedError.
        """
        # The `starrocks_agg_type` is added to kwargs only when a change is detected
        # by the comparator. See `compare_starrocks_column_agg_type`.
        if ColumnAggInfoKeyWithPrefix.AGG_TYPE in alter.kwargs:
            raise NotImplementedError(
                f"StarRocks does not support changing the aggregation type of column '{alter.column_name}'."
            )
        return super().visit_alter_column(alter, **kw)

    def visit_create_table(self, create: sa_schema.CreateTable, **kw: Any) -> str:
        table: sa_schema.Table = create.element
        table_kind: str = table.info.get(TableObjectInfoKey.TABLE_KIND, TableKind.TABLE).upper()

        if table_kind == TableKind.VIEW:
            return self._compile_create_view_from_table(table, create, **kw)
        elif table_kind == TableKind.MATERIALIZED_VIEW:
            return self._compile_create_mv_from_table(table, create, **kw)
        else:
            return self._compile_create_table_original(table, create, **kw)

    def _compile_create_table_original(
            self,
            table: sa_schema.Table,
            create: sa_schema.CreateTable,
            **kw: Any) -> str:
        preparer = self.preparer

        text = "\nCREATE "
        if table._prefixes:
            text += " ".join(table._prefixes) + " "

        text += "TABLE "
        if create.if_not_exists:
            text += "IF NOT EXISTS "

        text += preparer.format_table(table) + " "

        # StarRocks-specific validation for all key types
        self._validate_key_definitions(table)

        if create_table_suffix := self.create_table_suffix(table):
            text += create_table_suffix + " "

        text += "(\n"

        column_text_list = list()
        # if only one primary key, specify it along with the column
        primary_keys: List[str] = list()
        for create_column in create.columns:
            column = create_column.element
            try:
                processed = self.process(create_column)
                # logger.debug("column desc for column: %r is '%s'", column.name, processed)
                if processed is not None:
                    column_text_list.append(f"{self.indent}{processed}")
                if column.primary_key:
                    primary_keys.append(column.name)
            except exc.CompileError as ce:
                raise exc.CompileError(
                    "(in table %r, column %r): %s"
                    % (self._get_simple_full_table_name(table.name, table.schema), column.name, ce.args[0])
                ) from ce
        text += ", \n".join(column_text_list)

        # N.B. Primary Key is specified in post_create_table
        #  Indexes are created by SQLA after the creation of the table using CREATE INDEX
        # const = self.create_table_constraints(
        #     table,
        #     _include_foreign_key_constraints=create.include_foreign_key_constraints,  # noqa
        # )
        # if const:
        #     text += separator + self.indent + const

        text += "\n)\n%s\n" % self.post_create_table(table, primary_keys=primary_keys, **kw)
        logger.debug("create table text for table: %s, schema: %s, text: %s", table.name, table.schema, text)

        return text

    def _get_simple_full_table_name(self, table_name: str, schema: Optional[str] = None) -> str:
        """Directly get the full table name without adding any quotes."""
        return f"{schema}.{table_name}" if schema else table_name

    def _validate_key_definitions(self, table: sa_schema.Table) -> None:
        """
        Validates key definitions for all StarRocks table types.

        This performs two checks:
        1. (All key types) Ensures that all columns specified in the table's key
           (e.g., `starrocks_primary_key`) are actually defined in the table.
        2. (AGGREGATE KEY only) Enforces StarRocks' strict column ordering rules.

        Args:
            table: The SQLAlchemy Table object to validate.

        Raises:
            CompileError: If any validation rule is violated.
        """
        key_kwarg_map = TableInfoKeyWithPrefix.KEY_KWARG_MAP

        key_str = None
        key_type = None

        for kwarg, name in key_kwarg_map.items():
            if kwarg in table.kwargs:
                key_str = table.kwargs[kwarg]
                key_type = name
                break  # Found the key, no need to check for others

        if not key_str:
            return  # No key defined, nothing to validate

        key_column_names = [k.strip() for k in key_str.split(',')]
        table_column_names = {c.name for c in table.columns}

        # 1. Generic Check: Ensure all key columns exist in the table definition.
        missing_keys = set(key_column_names) - table_column_names
        if missing_keys:
            raise exc.CompileError(
                f"Columns specified in {key_type} ('{key_str}') not found in table: {', '.join(missing_keys)}"
            )

        # 2. Specific Check: For AGGREGATE KEY tables, validate column order.
        if key_type == TableType.AGGREGATE_KEY:
            self._validate_aggregate_key_order(table, key_column_names)

    def _validate_aggregate_key_order(self, table: sa_schema.Table, key_column_names: List[str]) -> None:
        """
        Validates column order for AGGREGATE KEY tables.

        In StarRocks, for an AGGREGATE KEY table:
        1. All key columns must be defined before any value (aggregate) columns.
        2. The order of key columns in the table definition must match the order
           specified in the `starrocks_aggregate_key` argument.

        Args:
            table: The SQLAlchemy Table object to validate.
            key_column_names: The list of key column names from the kwarg.
        """
        key_cols_from_table = []

        # Separate table columns into key and value lists
        for col in table.columns:
            # Note: value columns are any columns not in the key list.
            if col.name in key_column_names:
                key_cols_from_table.append(col.name)

        # Rule 2: The order of key columns in the table definition must match
        if key_cols_from_table != key_column_names:
            raise exc.CompileError(
                "For AGGREGATE KEY tables, the order of key columns in the table definition "
                f"must match the order in starrocks_aggregate_key. "
                f"Expected order: {key_column_names}, Actual order: {key_cols_from_table}"
            )

        # Rule 1: All key columns must be defined before any value columns.
        last_key_col_index = -1
        col_list = list(table.columns)
        for i, col in enumerate(col_list):
            if col.name in key_column_names:
                last_key_col_index = i

        for i in range(last_key_col_index):
            if col_list[i].name not in key_column_names:
                raise exc.CompileError(
                    "For AGGREGATE KEY tables, all key columns must be defined before any value columns. "
                    f"Value column '{col_list[i].name}' appears before "
                    f"key column '{col_list[last_key_col_index].name}'."
                )

    def _refresh_clause_for_server(self, refresh: str, object_name: str) -> str:
        rendered = utils.render_refresh_for_server(refresh, self.dialect.server_version_info or ())
        if rendered != refresh and utils.is_untimed_async_refresh(refresh):
            import warnings

            warnings.warn(
                f"REFRESH ASYNC without EVERY is rejected from StarRocks 26.2 on; it was sent as "
                f"REFRESH ON_CHANGE for '{object_name}'. Declare ON_CHANGE in the metadata instead.",
                DeprecationWarning,
                stacklevel=4,
            )
        return rendered

    def post_create_table(self, table: sa_schema.Table, **kw: Any) -> str:
        """
        Appends StarRocks-specific clauses to a CREATE TABLE or CREATE MATERIALIZED VIEW statement.

        This method compiles StarRocks-specific table options provided as `starrocks_`
        kwargs on the `Table` object. It is responsible for constructing clauses
        that appear after the column definitions, such as:
        - `ENGINE`
        - `KEY`: `PRIMARY KEY`, `DUPLICATE KEY`, `AGGREGATE KEY`, `UNIQUE KEY`
        - `COMMENT`
        - `PARTITION BY`
        - `DISTRIBUTED BY`
        - `ORDER BY`
        - `PROPERTIES`
        - `REFRESH`  // for MV
        This method is called after the main CREATE TABLE statement is formed and
        appends clauses like PARTITION BY, DISTRIBUTED BY, PROPERTIES, etc.

        Args:
            table: The `sqlalchemy.schema.Table` object being compiled.
            **kw: Additional keyword arguments from the compiler.
                primary_keys: The list of primary key column names. We need to check it with a table's KEY attribute.

        Returns:
            A string containing all the compiled table-level DDL clauses.
        """
        import warnings
        table_opts: List[str] = []

        opts = utils.extract_dialect_options_as_case_insensitive(table)
        logger.debug("table original opts for table: %s, schema: %s, opts: %r", table.name, table.schema, opts)

        # ENGINE
        engine = opts.get(TableInfoKey.ENGINE)
        if engine and engine.upper() != TableEngine.OLAP:
            table_opts.append(f'ENGINE={engine}')

        # Key / Table Type (Primary key, Duplicate key, Aggregate key, Unique key)
        primary_keys = kw.get("primary_keys", [])
        if key_desc := self._get_create_table_key_desc(primary_keys, opts):
            table_opts.append(key_desc)

        # Comment
        table_comment = table.comment
        if table_comment is None:
            # For backward compatibility, check for 'starrocks_comment'
            if starrocks_comment := opts.get(TableInfoKey.COMMENT):
                warnings.warn(
                    f"The 'starrocks_comment' dialect argument is deprecated for table '{table.name}'. "
                    "Please use the standard 'comment' argument on the Table object instead.",
                    DeprecationWarning,
                    stacklevel=3,
                )
                table_comment = starrocks_comment

        if table_comment is not None:
            comment = self.sql_compiler.render_literal_value(table_comment, sqltypes.String())
            table_opts.append(f"COMMENT {comment}")

        # Partition
        if partition_by := opts.get(TableInfoKey.PARTITION_BY):
            table_opts.append(f'PARTITION BY {partition_by}')

        # Distribution
        distributed_by = opts.get(TableInfoKey.DISTRIBUTED_BY)
        if distributed_by is None:
            # For backward compatibility, check for 'distribution'
            if starrocks_distribution := opts.get("DISTRIBUTION"):
                warnings.warn(
                    f"The 'starrocks_distribution' dialect argument is deprecated for table '{table.name}'. "
                    "Please use 'starrocks_distributed_by' instead.",
                    DeprecationWarning,
                    stacklevel=3,
                )
                distributed_by = starrocks_distribution

        if distributed_by and utils.is_range_distribution(distributed_by):
            # Range distribution has no DISTRIBUTED BY syntax: StarRocks applies it when the clause
            # is omitted from a table that declares a key type or ORDER BY.
            parsed_distribution = StarRocksTableDefinitionParser.parse_distribution(distributed_by)
            if parsed_distribution and parsed_distribution.buckets is not None:
                logger.warning(
                    "Table %r: BUCKETS is ignored for RANGE distribution, which has no bucket count.", table.name)
            if not key_desc and not opts.get(TableInfoKey.ORDER_BY) and not opts.get(TableInfoKey.REFRESH):
                logger.warning(
                    "Table %r: RANGE distribution requires a key type or ORDER BY; without one, "
                    "StarRocks creates the table with RANDOM distribution.", table.name)
            distributed_by = None

        if distributed_by:
            table_opts.append(f'DISTRIBUTED BY {distributed_by}')

        # Order By
        if order_by := opts.get(TableInfoKey.ORDER_BY):
            order_by = TableAttributeNormalizer.remove_outer_parentheses(order_by)
            table_opts.append(f'ORDER BY ({order_by})')

        # Handle MV-specific REFRESH clause
        if refresh := opts.get(TableInfoKey.REFRESH):
            table_opts.append(f"REFRESH {self._refresh_clause_for_server(str(refresh), table.name)}")

        # Properties
        properties = opts.get(TableInfoKey.PROPERTIES)
        props_dict = {}
        if properties is not None:
            if isinstance(properties, (dict, list, tuple)):
                props_dict = dict(properties)
            else:
                raise exc.CompileError(
                    f"Unsupported type for PROPERTIES: {type(properties)}"
                )
        # if self.dialect.test_replication_num and "replication_num" not in props_dict:
        #     props_dict.setdefault("replication_num", str(self.dialect.test_replication_num))
        if props_dict:
            props = ",\n".join([f'{self.indent}"{k}"="{v}"' for k, v in props_dict.items()])
            table_opts.append(f"PROPERTIES(\n{props}\n)")

        logger.debug("table opts for table: %s, schema: %s, processed opts: %r", table.name, table.schema, table_opts)

        return "\n".join(table_opts)

    def _get_create_table_key_desc(self, primary_keys: List[str], opts: Dict[str, Any]) -> Optional[str]:
        """Visit create table key description.
        Args:
            primary_keys: The list of primary key column names. We need to check it with a talbe's KEY attribute.
            opts: The table options.

        Returns:
            The table key description. like "PRIMARY KEY (id, name)"
        """
        # Key / Table Type (Primary key, Duplicate key, Aggregate key, Unique key)
        key_type = None
        key_desc = None
        for tbl_kind_key_str, table_type in TableInfoKey.KEY_KWARG_MAP.items():
            kwarg_upper = tbl_kind_key_str.upper()
            if kwarg_upper in opts:
                if key_type:
                    raise exc.CompileError(f"Multiple key types found: {tbl_kind_key_str}, first_key_type: {key_type}")
                key_type = table_type
                key_columns_str: str = TableAttributeNormalizer.remove_outer_parentheses(opts[kwarg_upper])
                logger.debug("get table key info: key_type: %s, key_columns: %s", key_type, key_columns_str)
                # check if the key columns are valid
                if primary_keys:
                    key_columns_set = set(k.strip().strip('`') for k in key_columns_str.split(','))
                    primary_keys_set = set(k.strip().strip('`') for k in primary_keys)
                    logger.debug("check constraint keys. primary_key_set: %s, key_columns_set: [%s]", primary_keys, key_columns_str)
                    if primary_keys_set != key_columns_set:
                        raise exc.CompileError(f"Primary key columns doesn't equal to the table KEY columns. "
                                            f"primary_keys: {primary_keys}, SR's key_columns: ({key_columns_str})")
                key_desc = f"{key_type} ({key_columns_str})"
        return key_desc


    def _has_column_info_key(self, column: sa_schema.Column, key: str) -> bool:
        """Check if column has a specific info key (case-insensitive)."""
        return any(k.lower() == key.lower() for k in column.info.keys())

    def _get_column_info_value(self, column: sa_schema.Column, key: str, default: Any = None) -> Any:
        """Get column info value by key (case-insensitive)."""
        for k, v in column.info.items():
            if k.lower() == key.lower():
                return v
        return default

    def get_column_specification(self, column: sa_schema.Column, **kw: Any) -> str:
        """Builds column DDL for StarRocks, handling StarRocks-specific features.

        This method extends the base MySQL compiler to support:
        - **KEY specifier**: For AGGREGATE KEY tables, key columns can be marked
          with `Column(..., starrocks_is_agg_key=True)`. The compiler validates that
          a column is not both a key and an aggregate.
        - **Aggregate Functions**: For AGGREGATE KEY tables, value columns can have
          an aggregate function (e.g., 'SUM', 'REPLACE', or a state function such as
          'sum(BIGINT)') given as `Column(..., starrocks_agg_type='...')`.
        - **AUTO_INCREMENT**: Automatically renders `AUTO_INCREMENT` for columns
          with `autoincrement=True`. It also ensures these columns are `BIGINT`
          and `NOT NULL` as required by StarRocks.
        - **Generated Columns**: Compiles `sqlalchemy.Computed` constructs into
          StarRocks' `AS (...)` syntax.

        Args:
            column: The `sqlalchemy.schema.Column` object to process.
            **kw: Additional keyword arguments from the compiler.

        Returns:
            The full DDL string for the column definition.
        """
        # Name, type, others of a column for the output colspec
        _, idx_type = 0, 1

        # Get name and type first
        colspec: List[str] = [
            self.preparer.format_column(column),
            self.dialect.type_compiler.process(
                column.type, type_expression=column
            ),
        ]

        # Get and set column-level aggregate information
        if agg_info := self._get_column_agg_info(column):
            # logger.debug("agg info for column: %r is '%s'", column.name, agg_info)
            colspec.append(agg_info)

        # NULL or NOT NULL.
        if not column.nullable:
            colspec.append("NOT NULL")
        # else: omit explicit NULL (default)

        # AUTO_INCREMENT or default value or computed column
        # AUTO_INCREMENT columns must be NOT NULL
        if (
            column.table is not None
            and (
                # NOTE: we should not use column.table._autoincrement_column here.
                # because the column will be auto-incremented when it's set with `primary_key=True`.
                # column is column.table._autoincrement_column or
                column.autoincrement is True
            )
            and (
                column.server_default is None
                or isinstance(column.server_default, sa_schema.Identity)
            )
            and not (
                self.dialect.supports_sequences
                and isinstance(column.default, sa_schema.Sequence)
                and not column.default.optional
            )
        ):
            colspec[idx_type] = "BIGINT"  # AUTO_INCREMENT column must be BIGINT
            if column.nullable:
                colspec.append("NOT NULL")
            colspec.append("AUTO_INCREMENT")
        else:
            default = self.get_column_default_string(column)
            if default == "AUTO_INCREMENT":
                colspec[1] = "BIGINT"
                if column.nullable:
                    colspec.append("NOT NULL")
                colspec.append("AUTO_INCREMENT")

            elif default is not None:
                colspec.append("DEFAULT " + default)

        # Computed
        if column.computed is not None:
            colspec.append(self.process(column.computed))

        # Comment
        if column.comment is not None:
            literal = self.sql_compiler.render_literal_value(
                column.comment, sqltypes.String()
            )
            colspec.append("COMMENT " + literal)

        column_spec_str = " ".join(colspec)
        logger.debug("column spec for column: %s is [%s]", column.name, column_spec_str)
        return column_spec_str

    def get_column_spec_for_alter_column(self,
            name: str,
            nullable: Optional[bool],
            default: Optional[Any],
            type_: sqltypes.TypeEngine,
            autoincrement: Optional[bool],
            comment: Optional[Any],
             **kw: Any) -> str:
        """Builds ALTER COLUMN DDL for StarRocks, handling StarRocks-specific features.

        This method extends the base MySQL compiler to support:
        - **KEY specifier**: For AGGREGATE KEY tables, key columns can be marked
          with `Column(..., starrocks_is_agg_key=True)`. The compiler validates that
          a column is not both a key and an aggregate.
        - **Aggregate Functions**: For AGGREGATE KEY tables, value columns can have
          an aggregate function (e.g., 'SUM', 'REPLACE', or a state function such as
          'sum(BIGINT)') given as `Column(..., starrocks_agg_type='...')`.
        - **AUTO_INCREMENT**: Automatically renders `AUTO_INCREMENT` for columns
          with `autoincrement=True`. It also ensures these columns are `BIGINT`
          and `NOT NULL` as required by StarRocks.
        - **Generated Columns**: Compiles `sqlalchemy.Computed` constructs into
          StarRocks' `AS (...)` syntax.

        Args:
            column: The `sqlalchemy.schema.Column` object to process.
            **kw: Additional keyword arguments from the compiler.
                - aggregate info should be stored here. But, it's not passed now.

        Returns:
            The DDL string for the alter column definition, without name.
        """
        colspec: List[str] = []

        # type if set
        if type_:
            type_: str = self.dialect.type_compiler.process(type_)
            colspec.append(type_)

            # Get and set column-level aggregate information for aggregate key tables.
            # TODO: But currently it's not supported. we need to implement it.
            # if agg_info := self._get_column_agg_info(column):
            #     colspec.append(agg_info)

        # NULL or NOT NULL.
        if nullable is not None:
            colspec.append("NULL" if nullable else "NOT NULL")

        if autoincrement:
            colspec.append("AUTO_INCREMENT")
        # DEFAULT: include if provided (even if 0 or empty string), but not when False
        elif default is not False and default is not None:
            default = format_server_default(self, default)
            if default == "AUTO_INCREMENT":
                colspec.append("AUTO_INCREMENT")
            elif default is not None:
                colspec.append("DEFAULT " + default)

        # Computed is not supported in ALTER COLUMN
        # if computed is not None:
        #     colspec.append(self.process(computed))

        # Comment
        if comment:
            literal = self.sql_compiler.render_literal_value(
                comment, sqltypes.String()
            )
            colspec.append("COMMENT " + literal)

        return " ".join(colspec)

    def _get_table_agg_info(self, table: sa_schema.Table) -> Optional[bool]:
        """
        Get aggregate information for a table from its dialect_option.
        It will use cache to store, in `table.info`.
        Args:
            table: The `sqlalchemy.schema.Table` object to process.

        Returns:
            whether it's AGGREGATE table or not (None if unknown).
        """
        # In CREATE TABLE, table.dialect_options will contain StarRocks options.
        # In ALTER TABLE ADD/MODIFY COLUMN, Alembic/SQLAlchemy often provides a lightweight
        # Table placeholder without dialect options; in that case we treat the table type
        # as unknown and avoid raising on presence of KEY/agg markers so users can specify
        # them explicitly in ADD/MODIFY statements.
        if TableInfoKeyWithPrefix.AGGREGATE_KEY in table.info:
            is_agg_table: Optional[bool] = table.info.get(TableInfoKeyWithPrefix.AGGREGATE_KEY)
            # logger.debug("Cached is_agg_table for table: %s is '%s'", table.name, is_agg_table)
        else:
            # logger.debug("is_agg_table is not stored in cache for table: %s.", table.name)
            try:
                # Remove items with value being None, because the `defaults` has all the keys.
                dialect_options = utils.extract_dialect_options_as_case_insensitive(table)
                logger.debug("Extract dialect options to get aggr info fot table: %s, options=%s", table.name, dialect_options)
                if dialect_options:
                    is_agg_table = TableInfoKey.AGGREGATE_KEY in dialect_options
                    table.info[TableInfoKeyWithPrefix.AGGREGATE_KEY] = is_agg_table
                    # logger.debug("Cache is_agg_table for table: %s to '%s'", table.name, is_agg_table)
                else:
                    # Unknown table options in ALTER context; leave as None
                    is_agg_table = None
            except Exception:
                # No dialect options available; leave as unknown
                is_agg_table = None

        return is_agg_table

    def _get_column_agg_info(self, column: sa_schema.Column) -> Union[str, None]:
        """Get aggregate information for a column.
        Args:
            column: The `sqlalchemy.schema.Column` object to process.

        Returns:
            The aggregate information for the column (`KEY` or `agg_type`, such as `SUM`, or None).
        """
        is_agg_table = self._get_table_agg_info(column.table)

        # check agg key/type in the column
        opt_dict = utils.extract_dialect_options_as_case_insensitive(column)
        has_is_agg_key = ColumnAggInfoKey.IS_AGG_KEY in opt_dict
        has_agg_type = ColumnAggInfoKey.AGG_TYPE in opt_dict

        # If we can determine the table is NOT AGGREGATE KEY, disallow column-level
        # KEY/agg markers. If unknown (ALTER context), allow rendering markers.
        if is_agg_table is False and (has_is_agg_key or has_agg_type):
            raise exc.CompileError(
                "Column-level KEY/aggregate markers are only valid for AGGREGATE KEY tables; "
                "declare starrocks_aggregate_key at table level first."
            )

        # Disallow specifying both KEY and agg_type simultaneously.
        if has_is_agg_key and has_agg_type:
            raise exc.CompileError(
                f"Column '{column.name}' cannot be both KEY and aggregated "
                f"(has {ColumnAggInfoKey.AGG_TYPE})."
            )

        if has_is_agg_key:
            return ColumnAggType.KEY
        elif has_agg_type:
            agg_val = str(opt_dict[ColumnAggInfoKey.AGG_TYPE])
            if not ColumnAggType.is_valid(agg_val):
                raise exc.CompileError(
                    f"Unsupported aggregate type for column '{column.name}': {agg_val}"
                )
            return agg_val
        return None

    def visit_computed_column(self, generated: sa_schema.Computed, **kw: Any) -> str:
        text = "AS (%s)" % self.sql_compiler.process(
            generated.sqltext, include_table=False, literal_binds=True
        )
        return text

    def visit_set_table_comment(self, create: sa_schema.SetTableComment, **kw: Any) -> str:
        return "ALTER TABLE %s COMMENT=%s" % (
            self.preparer.format_table(create.element),
            self.sql_compiler.render_literal_value(
                create.element.comment, sqltypes.String()
            ),
        )

    def visit_drop_table_comment(self, drop: sa_schema.DropTableComment, **kw: Any) -> str:
        return "ALTER TABLE %s COMMENT=''" % (
            self.preparer.format_table(drop.element)
        )

    def visit_alter_view(self, alter: AlterView, **kw: Any) -> str:
        view = alter.element
        text = f"ALTER VIEW {self.preparer.format_table(view)}\n"

        if view.columns:
            text += self._get_view_column_clauses(view)

        # StarRocks does not support altering COMMENT or SECURITY via ALTER VIEW.
        # TODO: we can optimize it when StarRocks supports it in the future
        # Only redefine the SELECT statement.
        text += f"AS\n{view.definition}"

        logger.debug("Compiled SQL for AlterView: \n%s", text)
        return text

    def _get_view_column_clauses(self, view: View) -> str:
        """
        Helper method to format column clauses for a CREATE VIEW statement.

        StarRocks VIEW columns only support name and comment.

        Args:
            view: View object with columns

        Returns:
            Formatted column clauses string, e.g., " (\n    id,\n    name COMMENT 'User name'\n)"
        """
        column_clauses: List[str] = []
        for col in view.columns:
            col_name = self.preparer.quote(col.name)
            if col.comment:
                comment = self.sql_compiler.render_literal_value(
                    col.comment, sqltypes.String()
                )
                column_clauses.append(f'{self.indent}{col_name} COMMENT {comment}')
            else:
                column_clauses.append(f'{self.indent}{col_name}')
        return " (\n%s\n)" % ",\n".join(column_clauses)

    def _compile_create_view_from_table(self, table: Table, create: CreateView, **kw: Any) -> str:
        """
        Helper to compile CREATE VIEW from a CreateView DDL element or CreateTable for View.

        Args:
            create: CreateView DDL element or CreateTable element where table_kind='VIEW'
                the table may be not a View object, so we treat it as a normal Table.
            **kw: Additional compilation kwargs

        Returns:
            Compiled SQL string for CREATE VIEW statement
        """
        preparer = self.preparer

        view_name = preparer.format_table(table)
        definition = table.info.get(TableObjectInfoKey.DEFINITION)
        if not definition:
            raise exc.CompileError("View definition is required")
        security = utils.get_dialect_option(table, TableInfoKey.SECURITY)

        or_replace_clause = "OR REPLACE " if create.or_replace else ""
        if_not_exists_clause = "IF NOT EXISTS " if create.if_not_exists else ""

        text = f"CREATE {or_replace_clause}VIEW {if_not_exists_clause}{view_name}"

        # Add column definitions if present (only name and comment are supported)
        if table.columns:
            text += self._get_view_column_clauses(table)

        if table.comment:
            text += f"\nCOMMENT '{table.comment}'"
        if security:
            text += f"\nSECURITY {security}"
        text += f"\nAS\n{definition}"

        logger.debug("Compiled SQL for CreateView: \n%s", text)
        return text

    def visit_create_view(self, create: CreateView, **kw: Any) -> str:
        """
        CREATE VIEW is handled by `visit_create_table` dispatcher
        based on `table.info['table_type']`.
        But, this is still needed for alembic's `CreateViewOp`.
        """
        return self._compile_create_view_from_table(create.element, create, **kw)

    def visit_drop_view(self, drop: DropView, **kw: Any) -> str:
        view = drop.element
        text = "DROP VIEW "
        if drop.if_exists:
            text += "IF EXISTS "
        text += self.preparer.format_table(view)
        return text

    def visit_alter_materialized_view(self, alter: AlterMaterializedView, **kw: Any) -> str:
        """
        Compile ALTER MATERIALIZED VIEW statement.
        Each attribute will be generated as a separate statement.

        Only supports altering mutable attributes:
        - refresh: ALTER MATERIALIZED VIEW ... REFRESH <new_scheme>
        - properties: ALTER MATERIALIZED VIEW ... SET ("<key>" = "<value>")
        """
        preparer = self.preparer

        # Format MV name with schema
        if alter.schema:
            mv_name = f"{preparer.quote(alter.schema)}.{preparer.quote(alter.mv_name)}"
        else:
            mv_name = preparer.quote(alter.mv_name)

        statements = []

        # ALTER REFRESH
        if alter.refresh is not None:
            refresh = self._refresh_clause_for_server(str(alter.refresh), alter.mv_name)
            statements.append(f"ALTER MATERIALIZED VIEW {mv_name} REFRESH {refresh}")

        # ALTER PROPERTIES
        if alter.properties is not None:
            props_str = ", ".join([f'"{k}" = "{v}"' for k, v in alter.properties.items()])
            statements.append(f"ALTER MATERIALIZED VIEW {mv_name} SET ({props_str})")

        if not statements:
            raise exc.CompileError("ALTER MATERIALIZED VIEW requires at least one mutable attribute (refresh or properties)")

        # Return statements joined by semicolon
        return ";\n".join(statements)

    def _compile_create_mv_from_table(self, table: Table, create: CreateMaterializedView, **kw: Any) -> str:
        """
        Helper to compile CREATE MATERIALIZED VIEW from a CreateMaterializedView DDL element or CreateTable for MV.

        Args:
            create: CreateMaterializedView DDL element or CreateTable element where table_kind='MATERIALIZED_VIEW'
            **kw: Additional compilation kwargs

        Returns:
            Compiled SQL string for CREATE MATERIALIZED VIEW statement
        """
        preparer = self.preparer

        mv_name = preparer.format_table(table)
        definition = table.info.get(TableObjectInfoKey.DEFINITION)
        if not definition:
            raise ValueError(f"Materialized view '{table.name}' requires a definition.")

        # Handle or_replace and if_not_exists flags
        or_replace_clause = "OR REPLACE " if getattr(create, 'or_replace', False) else ""
        if_not_exists_clause = "IF NOT EXISTS " if getattr(create, 'if_not_exists', False) else ""

        text = f"CREATE {or_replace_clause}MATERIALIZED VIEW {if_not_exists_clause}{mv_name}"

        # Add column definitions if present (only name and comment are supported, same as View)
        if table.columns:
            text += self._get_view_column_clauses(table)

        clauses = []

        # Handle common clauses (COMMENT, PARTITION BY, etc.)
        common_clauses: str = self.post_create_table(table, **kw)
        clauses.append(common_clauses)

        if clauses:
            text += "\n" + "\n".join(clauses)

        text += f"\nAS\n{definition}"

        logger.debug("Compiled SQL for CreateMaterializedView: \n%s", text)
        return text

    def visit_create_materialized_view(self, create: CreateMaterializedView, **kw: Any) -> str:
        """
        The dispatch for creating a materialized view is from `CreateTable` DDL element
        with `table_kind='MATERIALIZED_VIEW'`.
        But, this is still needed for alembic's `CreateMaterializedViewOp`.
        """
        return self._compile_create_mv_from_table(create.element, create, **kw)

    def visit_drop_materialized_view(self, drop: DropMaterializedView, **kw: Any) -> str:
        mv = drop.element
        text = "DROP MATERIALIZED VIEW "
        if drop.if_exists:
            text += "IF EXISTS "
        text += self.preparer.format_table(mv)
        return text

    # Visit methods ordered according to StarRocks grammar:
    # engine → key → partition → distribution → order by → properties

    def visit_alter_table_engine(self, alter: AlterTableEngine, **kw: Any) -> str:
        """Compile ALTER TABLE ENGINE DDL for StarRocks.
        Not supported in StarRocks.
        """
        table_name = format_table_name(self, alter.table_name, alter.schema)
        return f"ALTER TABLE {table_name} ENGINE = {alter.engine}"

    def visit_alter_table_key(self, alter: AlterTableKey, **kw: Any) -> str:
        """Compile ALTER TABLE KEY DDL for StarRocks.
        Not supported in StarRocks yet.
        """
        table_name = format_table_name(self, alter.table_name, alter.schema)
        return f"ALTER TABLE {table_name} {alter.key_type} KEY ({alter.key_columns})"

    def visit_alter_table_partition(self, alter: AlterTablePartition, **kw: Any) -> str:
        """Compile ALTER TABLE PARTITION BY DDL for StarRocks.
        Not supported in StarRocks yet.
        """
        table_name = format_table_name(self, alter.table_name, alter.schema)
        return f"ALTER TABLE {table_name} PARTITION BY {alter.partition_by}"

    def visit_alter_table_columns(self, alter: AlterTableColumns, **kw: Any) -> str:
        """Compile a combined ALTER TABLE ADD/DROP COLUMN DDL for StarRocks.

        Renders every column change as a clause of a single ALTER TABLE
        statement so StarRocks submits them as one schema-change job:

            ALTER TABLE t ADD COLUMN a INT, DROP COLUMN c, ADD COLUMN b INT
        """
        table_name = format_table_name(self, alter.table_name, alter.schema)

        clauses: List[str] = []
        for column in alter.adds:
            clauses.append(f"ADD COLUMN {self.get_column_specification(column, **kw)}")
        for column_name in alter.drops:
            clauses.append(f"DROP COLUMN {self.preparer.quote(column_name)}")

        if not clauses:
            raise exc.CompileError(
                f"ALTER TABLE {table_name} has no column changes to apply."
            )

        # notice users about such a time consuming operation
        from_db_clause = f"FROM {alter.schema} " if alter.schema else ""
        show_clause = f"SHOW ALTER TABLE COLUMN {from_db_clause}WHERE TableName='{alter.table_name}'"
        logger.info(f"You probably should use ({show_clause}) to check the execution status "
                    f"of the column schema change before doing another ALTER TABLE statement.")

        return f"ALTER TABLE {table_name} " + ", ".join(clauses)

    def visit_alter_table_distribution(self, alter: AlterTableDistribution, **kw: Any) -> str:
        """Compile ALTER TABLE DISTRIBUTED BY DDL for StarRocks."""
        # TODO:
        table_name = format_table_name(self, alter.table_name, alter.schema)
        if utils.is_range_distribution(alter.distribution_method):
            raise exc.CompileError(
                f"Cannot ALTER table {table_name} to RANGE distribution: StarRocks has no "
                "DISTRIBUTED BY RANGE syntax. Range distribution can only be set when the table is created.")
        distribution_clause = f"DISTRIBUTED BY {alter.distribution_method}"
        if alter.buckets is not None:
            distribution_clause += f" BUCKETS {alter.buckets}"

        # notice users about such a time consuming operation
        from_db_clause = f"FROM {alter.schema} " if alter.schema else ""
        show_clause = f"SHOW ALTER TABLE OPTIMIZE {from_db_clause}WHERE TableName='{alter.table_name}'"
        logger.info(f"You probably should use ({show_clause}) to check the execution status "
                    f"of altering DISTRIBUTION before doing another ALTER TABLE statement.")

        return f"ALTER TABLE {table_name} {distribution_clause}"

    def visit_alter_table_order(self, alter: AlterTableOrder, **kw: Any) -> str:
        """Compile ALTER TABLE ORDER BY DDL for StarRocks."""

        table_name = format_table_name(self, alter.table_name, alter.schema)
        if isinstance(alter.order_by, list):
            order_by = ", ".join(alter.order_by)
        else:
            order_by = alter.order_by

        # notice users about such a time consuming operation
        from_db_clause = f"FROM {alter.schema} " if alter.schema else ""
        show_clause = f"SHOW ALTER TABLE OPTIMIZE {from_db_clause}WHERE TableName='{alter.table_name}'"
        logger.info(f"You probably should use ({show_clause}) to check the execution status "
                    f"of altering ORDER before doing another ALTER TABLE statement.")

        return f"ALTER TABLE {table_name} ORDER BY ({order_by})"

    def visit_alter_table_properties(self, alter: AlterTableProperties, **kw: Any) -> str:
        """Compile ALTER TABLE SET (...) DDL for StarRocks.

        Note:
            Currently, SR only support one property in an ALTER TABLE SET statement.
            So, we will generate multiple ALTER TABLE SET statements if there are multiple properties.
        """
        table_name = format_table_name(self, alter.table_name, alter.schema)
        # logger.debug("ALTER TABLE %r SET (%s)", table_name, alter.properties)

        # Escape double quotes in property values
        def escape_value(value: str) -> str:
            return value.replace('"', '\\"')

        multi_set_statement = "; ".join([f'ALTER TABLE {table_name} SET ("{k}" = "{escape_value(v)}")' for k, v in alter.properties.items()])
        logger.debug("Compiled SQL for AlterTableProperties: \n%s", multi_set_statement)
        return multi_set_statement


class StarRocksIdentifierPreparer(MySQLIdentifierPreparer):
    """
    We can add some starrocks specific identifier behavior here if needed.

    Currently, we don't force to use quote for identifier.

    for reserved words, we can use the same as MySQL, and add some starrocks specific reserved words later.
    such as: reserved_words = STARROCKS_RESERVED_WORDS | RESERVED_WORDS_MYSQL
    """

    def __init__(self, dialect, **kwargs):
        kwargs.pop("server_ansiquotes", None)
        super().__init__(dialect, server_ansiquotes=False, **kwargs)

    # We don't force to use quote for identifier. we can uncomment this if needed.
    # def _requires_quotes(self, ident):
    #     return True


@log.class_logger
class StarRocksDialect(MySQLDialect_pymysql):
    # Dialect name
    name: Final[str] = "starrocks"

    # Supported/Permitted StarRocks's dialect construct arguments for Table and Column
    # Supports both lower and upper case variants for the arguments (easier for users' usages).
    construct_arguments = [
        (Table, {variant: None for k in TableInfoKey.ALL for variant in (k.lower(), k.upper())}),
        (Column, {variant: None for k in ColumnAggInfoKey.ALL for variant in (k.lower(), k.upper())}),
        (Insert, {"overwrite": False, "label": None}),
        (sa_schema.PrimaryKeyConstraint, {"using": None}),
        (
            sa_schema.Index,
            {
                "using": None,
                "length": None,
                "prefix": None,
                "with_parser": None,
            },
        ),
    ]

    # Caching
    # Warnings are generated by SQLAlchemy if this flag is not explicitly set
    # and tests are needed before being enabled
    supports_statement_cache = True
    supports_native_enum = False
    supports_empty_insert = False

    @property
    def _support_float_cast(self) -> bool:
        """StarRocks runs a CAST to FLOAT or DOUBLE on every version.

        MySQL's dialect decides this from the MySQL version, 8.0.17 or later, which a StarRocks version number
        doesn't follow: SQLAlchemy 2.0 asks a property, and SQLAlchemy 2.1 assigns the answer when it connects.
        """
        return True

    @_support_float_cast.setter
    def _support_float_cast(self, value: bool) -> None:
        """Ignore the answer SQLAlchemy 2.1's MySQL dialect assigns when it connects; see the getter."""

    ischema_names = ischema_names
    colspecs = colspecs
    inspector = StarRocksInspector

    statement_compiler = StarRocksSQLCompiler
    ddl_compiler = StarRocksDDLCompiler
    type_compiler = StarRocksTypeCompiler
    preparer = StarRocksIdentifierPreparer

    # Used to get the partition info from the SHOW CREATE TABLE statement
    # Use regex to find the PARTITION BY clause. It can be multi-line.
    # _PARTITION_BY_PATTERN = re.compile(r"PARTITION BY\s+(.*?)(?:\s*DISTRIBUTED BY|\s*ORDER BY|\s*PROPERTIES|AS|;|$)", re.DOTALL | re.IGNORECASE)

    def __init__(self, *args, **kwargs):
        super(StarRocksDialect, self).__init__(*args, **kwargs)
        self.run_mode: Optional[str] = None
        # It may be error to explicitly instantiate the preparer here, `initialize` method will instance it.
        # self.preparer = self.preparer(self)

        # some test parameters
        # self.test_replication_num: Optional[int] = None

    def create_connect_args(self, url, _translate_args: Optional[Dict[str, Any]] = None):
        # Allow the superclass to create the base connect arguments
        _, connect_args = super(StarRocksDialect, self).create_connect_args(url, _translate_args)
        logger.debug("connect_args: %s", connect_args)

        # Handle the test-specific replication_num parameter
        # self.test_replication_num = connect_args.pop("test_replication_num", None)
        # if self.test_replication_num is not None:
        #     logger.info(
        #         f"set replication_num={self.test_replication_num} for small test environment"
        #     )

        return [], connect_args

    def initialize(self, connection: Connection) -> None:
        super().initialize(connection)
        self._init_run_mode(connection)

    def _init_run_mode(self, connection: Connection) -> None:
        if self.run_mode is None:
            self.run_mode = self._get_run_mode(connection)
            logger.debug("system run mode: %s" % self.run_mode)

    def _get_server_version_info(self, connection: Connection) -> Tuple[int, ...]:
        # get database server version info explicitly over the wire
        # to avoid proxy servers like MaxScale getting in the
        # way with their own values, see #4205
        dbapi_con = connection.connection
        cursor = dbapi_con.cursor()
        cursor.execute("SELECT CURRENT_VERSION()")
        val = cursor.fetchone()[0]
        cursor.close()
        if isinstance(val, bytes):
            val = val.decode()

        return self._parse_server_version(val)

    def _parse_server_version(self, val: str) -> Tuple[int, ...]:
        server_version_info: tuple[int, ...] = tuple()
        m = re.match(r"(\d+)\.?(\d+)?(?:\.(\d+))?(?:\.\d+)?(?:[-\s])?(?P<commit>.*)?", val)
        if m is not None:
            server_version_info = tuple([int(x) for x in m.group(1, 2, 3) if x is not None])

        # setting it here to help w the test suite
        self.server_version_info = server_version_info
        return server_version_info

    def _get_run_mode(self, connection: Connection) -> str:
        """Get the StarRocks system run_mode (shared_data or shared_nothing).

        Args:
            connection: The SQLAlchemy connection object.

        Prefers the read-only ``@@run_mode`` global variable, which needs no
        privilege (StarRocks PR #69247). Falls back to ``ADMIN SHOW FRONTEND
        CONFIG`` (needs OPERATE) for servers without that variable.

        Returns:
            The run_mode as a string ('shared_data' or 'shared_nothing').
        """
        try:
            value = connection.execute(text("SELECT @@run_mode")).scalar()
            if value:
                return value.lower()
        except exc.DBAPIError as e:
            logger.debug(f"@@run_mode unavailable, falling back to ADMIN SHOW FRONTEND CONFIG: {e}")

        try:
            result = connection.execute(text("ADMIN SHOW FRONTEND CONFIG LIKE 'run_mode'"))
            rows = result.fetchall()
            if rows and len(rows) > 0:
                # The result format is: | Key | AliasNames | Value | Type | IsMutable | Comment |
                return rows[0][2].lower()  # Value column
            else:
                # Default to shared_nothing if not found
                return SystemRunMode.SHARED_NOTHING
        except exc.DBAPIError as e:
            # Log the error but don't fail the entire operation
            logger.warning(f"Failed to get run_mode: {e}")
            # Default to shared_nothing if query fails
            return SystemRunMode.SHARED_NOTHING

    def _show_create_table(
        self,
        connection: Connection,
        table: Optional[Table],
        charset: Optional[str] = None,
        full_name: Optional[str] = None,
    ) -> str:
        try:
            return super()._show_create_table(
                connection,
                table,
                charset,
                full_name,
            )
        except exc.DBAPIError as e:
            if self._extract_error_code(e.orig) == 1064:  # type: ignore[arg-type] # noqa: E501
                raise exc.NoSuchTableError(full_name) from e
            else:
                raise

    @util.memoized_property
    def _tabledef_parser(self) -> _reflection.StarRocksTableDefinitionParser:
        """return the StarRocksTableDefinitionParser, generate if needed.

        The deferred creation ensures that the dialect has
        retrieved server version information first.

        """
        preparer = self.identifier_preparer
        return _reflection.StarRocksTableDefinitionParser(self, preparer)

    def _read_from_information_schema(
        self, connection: Connection, inf_sch_table: str, charset: Optional[str] = None, **kwargs: Any
    ) -> List[_DecodingRow]:
        st = text(dedent(
            f"""
            SELECT *
            FROM information_schema.{inf_sch_table}
            WHERE {" AND ".join([f"{k} = :{k}" for k in kwargs.keys()])}
        """
        )).bindparams(
            *[
                bindparam(k, type_=sqltypes.Unicode)
                for k in kwargs.keys()
            ]
        )
        try:
            rp = connection.execution_options(
                skip_user_error_events=False
            ).execute(st, kwargs)
            rows: list[_DecodingRow] = [
                _DecodingRow(row, charset)
                for row in rp.mappings().fetchall()
            ]
            # NOTE: We should not raise NoSuchTableError if the query returns empty rows.
            # if not rows:
            #     raise exc.NoSuchTableError(f"Empty response for query: '{st}'")
            return rows

        except exc.DBAPIError as e:
            if self._extract_error_code(e.orig) == 1146:
                raise exc.NoSuchTableError(
                    f"information_schema.{inf_sch_table}"
                ) from e
            else:
                raise

    @reflection.cache
    def _setup_parser(
        self, connection, table_name, schema = None, **kwargs
    ):
        """
        Override to return different ReflectedState subclasses based on object type.

        Key: Query table_kind only once here, leveraging @reflection.cache.
        """
        # logger.debug("setup parser for table object: %s, schema: %s", table_name, schema)
        # 1. Query object type (only once)
        table_kind = self._get_table_kind_from_db(connection, table_name, schema)

        # 2. Dispatch based on type
        if table_kind == TableKind.VIEW:
            return self._setup_view_parser(connection, table_name, schema, **kwargs)
        elif table_kind == TableKind.MATERIALIZED_VIEW:
            return self._setup_mv_parser(connection, table_name, schema, **kwargs)
        else:
            return self._setup_table_parser(connection, table_name, schema, **kwargs)

    def _get_table_kind_from_db(self, connection: Connection, table_name: str, schema: Optional[str]) -> str:
        """
        Query object type from the database (without cache).
        Only called once in _setup_parser.
        """
        if not schema:
            schema = connection.dialect.default_schema_name
        # 1. Query information_schema.tables
        table_rows = self._read_from_information_schema(
            connection, "tables", table_schema=schema, table_name=table_name
        )
        if not table_rows:
            raise exc.NoSuchTableError(table_name)

        table_type = table_rows[0].TABLE_TYPE

        # 2. BASE TABLE → "TABLE"
        if table_type == 'BASE TABLE':
            return TableKind.TABLE

        # 3. VIEW → Further Distinguish
        if table_type == 'VIEW':
            mv_rows = self._read_from_information_schema(
                connection, "materialized_views",
                table_schema=schema, table_name=table_name
            )
            return TableKind.MATERIALIZED_VIEW if mv_rows else TableKind.VIEW

        return TableKind.TABLE  # Default fallback

    @reflection.cache
    def get_table_kind(self, connection, table_name, schema = None, **kwargs):
        """
        Get the object's table_kind (from cache).
        Reuse _setup_parser's cache via _parsed_state_or_create.
        Pass kwargs with `info_cache=inspector.info_cache` if you want to use the cache.
        """
        parsed_state = self._parsed_state_or_create(connection, table_name, schema, **kwargs)
        return parsed_state.table_kind

    @reflection.cache
    def _setup_table_parser(
        self, connection, table_name, schema = None, **kwargs
    ):
        charset: Optional[str] = self._connection_charset
        parser: _reflection.StarRocksTableDefinitionParser = self._tabledef_parser
        # logger.debug("setup table parser for table: %s, schema: %s", table_name, schema)

        if not schema:
            schema = connection.dialect.default_schema_name

        table_rows: List[_DecodingRow] = self._read_from_information_schema(
            connection=connection,
            inf_sch_table="tables",
            charset=charset,
            table_schema=schema,
            table_name=table_name,
        )
        if not table_rows:
            raise exc.NoSuchTableError(table_name)
        if len(table_rows) > 1:
            raise exc.InvalidRequestError(
                f"Multiple tables found with name {table_name} in schema {schema}"
            )
        # logger.debug("reflected table row for table: %s, info: %s", table_name, dict(table_rows[0]))
        try:
            table_config_rows: List[_DecodingRow] = self._read_from_information_schema(
                connection=connection,
                inf_sch_table="tables_config",
                charset=charset,
                table_schema=schema,
                table_name=table_name,
            )
        except Exception as e:
            if 'Unknown table \'information_schema.tables_config\'' in str(e):
                table_config_rows = [{
                    'TABLE_ENGINE': table_rows[0].get('ENGINE'),
                }]
            else:
                raise
        if table_config_rows:
            if len(table_config_rows) > 1:
                raise exc.InvalidRequestError(
                    f"Multiple tables found with name {table_name} in schema {schema}"
                )
            table_config_row = table_config_rows[0]
        else:
            table_config_row = {}
        # logger.debug("reflected table config for table: %s, table_config: %s", table_name, dict(table_config_row))

        column_rows: List[_DecodingRow] = self._read_from_information_schema(
            connection=connection,
            inf_sch_table="columns",
            charset=charset,
            table_schema=schema,
            table_name=table_name,
        )

        full_name = self._get_quote_full_table_name(table_name, schema=schema)
        show_create_table = self._show_create_table(connection, None, charset, full_name)
        column_autoinc = self._get_autoinc_from_show_create_table(show_create_table)

        # Get aggregate info from `SHOW FULL COLUMNS`
        full_column_rows: List[Row] = self._get_show_full_columns(
            connection, table_name=table_name, schema=schema
        )
        column_2_agg_type: Dict[str, str] = {
            row.Field: row.Extra.upper()
            for row in full_column_rows
            if row.Extra
        }

        partition_clause = self._get_partition_clause_from_create_table(show_create_table)
        # Add the partition info into table_config row for convenience
        # But the row object is immutable, so we convert it to a dictionary to modify it.
        table_config_dict = dict(table_config_row)
        if partition_clause:
            table_config_dict['PARTITION_CLAUSE'] = partition_clause

        return parser.parse_table(
            table=table_rows[0],
            table_config=table_config_dict,
            columns=column_rows,
            column_2_agg_type=column_2_agg_type,
            column_autoinc=column_autoinc,
            charset=charset,
        )

    def _get_quote_full_table_name(
        self, table_name: str, schema: Optional[str] = None
    ) -> str:
        return ".".join(
            self.identifier_preparer._quote_free_identifiers(
                schema, table_name
            )
        )

    def _get_autoinc_from_show_create_table(self, create_table: str) -> Dict[str, Any]:
        """
        Get the auto increment info from the SHOW CREATE TABLE statement.

        Args:
            create_table: The SHOW CREATE TABLE statement.

        Returns:
            A dictionary of column names and their auto increment info.
            The key is the column name, the value is True/False whether the column has auto increment
            Example: `{"col1": True, "col2": False, ...}`
        """
        if create_table.lstrip().startswith("CREATE VIEW"):
            return dict()
        only_create = create_table.split('ENGINE=')[0]
        only_columns = only_create.split("\n")[1:-1]
        only_columns = [c.strip() for c in only_columns if c.strip().startswith("`")]
        col_autoinc = {
            c.split(' ')[0].strip('`'): 'AUTO_INCREMENT' in c
            for c in only_columns
        }
        # logger.debug("get auto increment info from show create table: %s", col_autoinc)
        return col_autoinc

    def _get_partition_clause_from_create_table(self, create_table: str) -> Optional[str]:
        """
        Get the PARTITION BY clause from the SHOW CREATE TABLE statement.
        Because we can't get the partition info from any information_schema views.
        """
        # Use regex to find the PARTITION BY clause. It can be multi-line.
        # match = self._PARTITION_BY_PATTERN.search(create_table_str)
        match = StarRocksTableDefinitionParser._PARTITION_BY_PATTERN.search(create_table)
        if match:
            partition_clause = match.group(1).strip()
            return partition_clause
        return None

    def _get_show_full_columns(
        self, connection: Connection, table_name: str, schema: Optional[str] = None, **kwargs: Any
    ) -> List[Row]:
        """Run SHOW FULL COLUMNS to get detailed column information.
        Currently, it's only used to get aggregate type of columns.
        Other column info are still mainly extracted from information_schema.columns.
        """
        full_table_name = self._get_quote_full_table_name(table_name, schema)
        try:
            st: str = "SHOW FULL COLUMNS FROM %s" % full_table_name
            # logger.debug(f"query special column info by using: {st}")
            return list(connection.exec_driver_sql(st).fetchall())
        except exc.DBAPIError as e:
            # 1146: Table ... doesn't exist
            if e.orig and e.orig.args[0] == 1146:
                raise exc.NoSuchTableError(table_name) from e
            raise
        except Exception as e:
            full_table_name = f"{schema}.{table_name}" if schema else table_name
            logger.warning(f"Could not get SHOW FULL COLUMNS for table {full_table_name}: {e}")
            return []

    @staticmethod
    def gen_show_alter_table_statement(table_name: str, alter_type: str,
            schema: Optional[str] = None, state: Optional[str] = 'RUNNING',
            order_by: Optional[str] = None, limit: Optional[int] = None,
            bind_table_name: bool = False) -> str:
        """Generate a SHOW ALTER TABLE [ COLUMN | OPTIMIZE ] statement for a table.

        Args:
            table_name: The name of the table to filter on.
            alter_type: ``COLUMN`` or ``OPTIMIZE``.
            schema: The schema (StarRocks database) of the table.
            state: Filter on a job state (e.g. ``RUNNING``); pass ``None`` to
                return jobs in any state.
            order_by: An ``ORDER BY`` expression, e.g. ``JobId DESC``.
            limit: A ``LIMIT`` row count.
            bind_table_name: Render the table predicate as the bound parameter
                ``:table_name`` instead of a literal, so the caller can pass it
                through the driver (the caller then binds ``table_name``).
        """
        from_db_clause = f"FROM `{schema}` " if schema else ""
        table_predicate = ":table_name" if bind_table_name else f"'{table_name}'"
        state_clause = f" AND State='{state}'" if state else ""
        order_by_clause = f" ORDER BY {order_by}" if order_by else ""
        limit_clause = f" LIMIT {int(limit)}" if limit else ""
        stmt = (f"SHOW ALTER TABLE {alter_type} {from_db_clause}"
                f"WHERE TableName={table_predicate}{state_clause}{order_by_clause}{limit_clause}")
        # logger.debug("generate show alter table statement: %s", stmt)
        return stmt

    @staticmethod
    def get_newest_schema_change_job(
        connection: Connection, table_name: str, alter_type: str, schema: Optional[str] = None
    ) -> Optional[SchemaChangeJob]:
        """Return the table's newest job that ``SHOW ALTER TABLE <alter_type>`` lists, in any state, or None.

        The newest job has the highest JobId, a unique counter that the FE increases, not the latest CreateTime:
        CreateTime has second granularity, so jobs submitted back to back on a table share it, and ordering by it
        returns an arbitrary one of them (observed: the oldest).
        """
        query = StarRocksDialect.gen_show_alter_table_statement(
            table_name, alter_type, schema=schema, state=None, order_by="JobId DESC", limit=1, bind_table_name=True
        )
        row = connection.execute(text(query), {"table_name": table_name}).mappings().first()
        return SchemaChangeJob.from_row(row)

    @staticmethod
    def get_show_alter_table(connection: Connection, table_name: str, alter_type: str,
            schema: Optional[str] = None, state: str = 'RUNNING') -> Optional[Row]:
        """Get the SHOW ALTER TABLE OPTIMIZE statement for a given table."""
        if alter_type.upper() not in ["COLUMN", "OPTIMIZE"]:
            raise exc.NotSupportedError("You can only SHOW ALTER TABLE [ COLUMN | OPTIMIZE ].")
        st: str = StarRocksDialect.gen_show_alter_table_statement(table_name, alter_type, schema, state)
        try:
            return connection.execute(text(st)).fetchone()
        except exc.DBAPIError as e:
            # 1146: Table ... doesn't exist
            if e.orig and e.orig.args[0] == 1146:
                raise exc.NoSuchTableError(table_name) from e
            raise
        except Exception as e:
            full_table_name = f"{schema}.{table_name}" if schema else table_name
            logger.warning(f"Could not get SHOW ALTER TABLE OPTIMIZE for table {full_table_name}: {e}")
            return None

    @reflection.cache
    def get_table_comment(
            self,
            connection,
            table_name,
            schema = None,
            **kw,
    ):
        """Get the table comment from the parsed state.
        Overrides the mysql's implementation, which will use 'mysql_comment' as the key,
        here the `comment` supports lower case only.
        """
        parsed_state = self._parsed_state_or_create(connection, table_name, schema, **kw)
        comment = parsed_state.table_options.get(TableInfoKeyWithPrefix.COMMENT, None)
        if comment is not None:
            return {"text": comment}
        else:
            return ReflectionTableDefaults.table_comment()

    @reflection.cache
    def get_indexes(
        self, connection, table_name, schema = None, **kwargs
    ):

        parsed_state: Any = self._parsed_state_or_create(
            connection, table_name, schema, **kwargs
        )

        indexes: List[Dict[str, Any]] = []

        # TODO: same logic as MySQL?
        for spec in parsed_state.keys:

            dialect_options: Dict[str, Any] = {}
            unique = False
            flavor: Optional[str] = spec["type"]
            if flavor == "PRIMARY":
                continue
            if flavor == "DUPLICATE":
                continue
            if flavor == "UNIQUE":
                unique = True
            elif flavor in ("FULLTEXT", "SPATIAL"):
                dialect_options["%s_prefix" % self.name] = flavor
            elif flavor is None:
                pass
            else:
                self.logger.info(
                    "Converting unknown KEY type %s to a plain KEY", flavor
                )
                pass

            if spec["parser"]:
                dialect_options["%s_with_parser" % (self.name)] = spec[
                    "parser"
                ]

            index_d: Dict[str, Any] = {}

            index_d["name"] = spec["name"]
            index_d["column_names"] = [s[0] for s in spec["columns"]]
            mysql_length: Dict[str, Any] = {
                s[0]: s[1] for s in spec["columns"] if s[1] is not None
            }
            if mysql_length:
                dialect_options["%s_length" % self.name] = mysql_length

            index_d["unique"] = unique
            if flavor:
                index_d["type"] = flavor

            if dialect_options:
                index_d["dialect_options"] = dialect_options

            indexes.append(index_d)
        return indexes

    @reflection.cache
    def has_table(
        self, connection, table_name, schema = None, **kwargs
    ):
        try:
            return super().has_table(connection, table_name, schema, **kwargs)
        except exc.DBAPIError as e:
            if self._extract_error_code(e.orig) in (5501, 5502):
                return False
            if 'not exists' in str(e.orig).lower():
                return False
            raise

    def get_view_names(self, connection: Connection, schema: Optional[str] = None, **kwargs: Any) -> List[str]:
        """Return all view names in a given schema."""
        if schema is None:
            schema = self.default_schema_name
        try:
            rows = self._read_from_information_schema(
                connection,
                "views",
                table_schema=schema,
            )
            return [row.TABLE_NAME for row in rows]
        except Exception:
            return []

    @reflection.cache
    def _setup_view_parser(
        self, connection, view_name, schema = None, **kwargs
    ):
        """
        Fetches raw data for a view and passes it to the parser.
        """
        if schema is None:
            schema = self.default_schema_name

        view_rows = self._read_from_information_schema(
            connection, "views", table_schema=schema, table_name=view_name
        )
        if not view_rows:
            raise exc.NoSuchTableError(view_name)
        view_row = view_rows[0]

        table_row = None
        try:
            table_rows = self._read_from_information_schema(
                connection, "tables", table_schema=schema, table_name=view_name
            )
            if table_rows:
                table_row = table_rows[0]
        except Exception as e:
            self.logger.info(f"Could not retrieve comment for View '{schema}.{view_name}': {e}")

        # Reflect columns for view (only name and comment are meaningful for views)
        column_rows: List[_DecodingRow] = self._read_from_information_schema(
            connection=connection,
            inf_sch_table="columns",
            table_schema=schema,
            table_name=view_name,
        )

        # Get SECURITY from SHOW CREATE VIEW
        # Note: information_schema.views.SECURITY_TYPE is always empty in StarRocks
        create_view_sql = None
        try:
            # Execute SHOW CREATE VIEW to get the full CREATE VIEW statement
            qualified_name = f"`{schema}`.`{view_name}`" if schema else f"`{view_name}`"
            result = connection.execute(text(f"SHOW CREATE VIEW {qualified_name}"))
            rows = result.fetchone()
            if rows:
                # SHOW CREATE VIEW returns: (View, Create View, character_set_client, collation_connection)
                create_view_sql = rows[1] if len(rows) > 1 else None
        except Exception as e:
            self.logger.warning(f"Could not retrieve CREATE VIEW statement for '{schema}.{view_name}': {e}")

        parser = self._tabledef_parser
        return parser.parse_view(view_row, table_row, column_rows, create_view_sql)

    def get_view(self, connection: Connection, view_name: str, schema: Optional[str] = None, **kwargs: Any
    ) -> ReflectedViewState:
        """
        Return a ReflectedViewState object for a single view.
        Pass kwargs with `info_cache=inspector.info_cache` if you want to use the cache.

        Raises NoSuchTableError if the view does not exist.
        """
        view_info = self._setup_view_parser(connection, view_name, schema=schema, **kwargs)
        logger.debug(
            "get_view normalized: schema=%s, name=%s, security=%s, definition=(%s)",
            schema, view_info.name, view_info.security, view_info.definition
        )
        return ReflectionViewDefaults.apply_info(view_info)

    def get_view_definition(
        self, connection: Connection, view_name: str, schema: Optional[str] = None, **kwargs: Any
    ) -> Optional[str]:
        """Return the definition of a view.
        Pass kwargs with `info_cache=inspector.info_cache` if you want to use the cache.
        """
        view_state = self._setup_view_parser(connection, view_name, schema=schema, **kwargs)
        return view_state.definition if view_state else None

    def get_materialized_view_names(
        self, connection: Connection, schema: Optional[str] = None, **kwargs: Any
    ) -> List[str]:
        """Return all materialized view names in a given schema."""
        if schema is None:
            schema = self.default_schema_name
        try:
            rows: List[_DecodingRow] = self._read_from_information_schema(
                connection,
                "materialized_views",
                table_schema=schema,
            )
            return [row.TABLE_NAME for row in rows]
        except Exception:
            return []

    @reflection.cache
    def _setup_mv_parser(
        self, connection, view_name, schema = None, **kwargs
    ):
        """
        Fetches all raw data for a Materialized View and passes it to the parser.
        """
        if schema is None:
            schema = self.default_schema_name

        try:
            # 1. Get MV row (contains DDL) from information_schema.materialized_views
            mv_rows = self._read_from_information_schema(
                connection, "materialized_views", table_schema=schema, table_name=view_name
            )
            if not mv_rows:
                raise exc.NoSuchTableError(view_name)
            mv_row = mv_rows[0]

            # 2. Get table row (for comment) from information_schema.tables
            table_row = None
            try:
                table_rows = self._read_from_information_schema(
                    connection, "tables", table_schema=schema, table_name=view_name
                )
                if table_rows:
                    table_row = table_rows[0]
            except Exception as e:
                self.logger.info(f"Could not retrieve comment for MV '{schema}.{view_name}': {e}")

            # 3. Get config row (for distribution, order_by) from information_schema.tables_config
            config_row = None
            try:
                config_rows = self._read_from_information_schema(
                    connection, "tables_config", table_schema=schema, table_name=view_name
                )
                if config_rows:
                    config_row = config_rows[0]
            except Exception as e:
                self.logger.info(f"Could not retrieve config for MV '{schema}.{view_name}': {e}")

            # 4. Pass all raw data to the parser
            parser = self._tabledef_parser
            return parser.parse_mv(mv_row, table_row, config_row)

        except Exception as e:
            self.logger.warning(f"Failed to get materialized view info for '{schema}.{view_name}': {e}")
            raise

    def get_materialized_view(
        self, connection: Connection, view_name: str, schema: Optional[str] = None, **kwargs: Any
    ) -> ReflectedMVState:
        """Return all information about a materialized view.
        Pass kwargs with `info_cache=inspector.info_cache` if you want to use the cache.
        """
        mv_info = self._setup_mv_parser(connection, view_name, schema=schema, **kwargs)
        logger.debug("get_materialized_view normalized: schema=%s, name=%s, definition=(%s)",
                     schema, view_name, mv_info.definition)
        return ReflectionMVDefaults.apply_info(mv_info)

    def get_materialized_view_options(
        self, connection: Connection, view_name: str, schema: Optional[str] = None, **kwargs: Any
    ) -> Dict[str, str]:
        """Return the physical properties of a materialized view.
        Pass kwargs with `info_cache=inspector.info_cache` if you want to use the cache.
        """
        mv_info = self._setup_mv_parser(connection, view_name, schema=schema, **kwargs)
        return mv_info.table_options

    def do_executemany(
        self,
        cursor: "DBAPICursor",
        statement: str,
        parameters: Any,
        context: Optional[ExecutionContext] = None,
    ) -> None:
        """Execute a statement for many parameter sets.

        The driver folds the parameter sets of an INSERT into multi-row INSERTs only when its VALUES row is bare
        placeholders, and otherwise sends one INSERT per row. Each is a load transaction and a tablet version of its
        own in StarRocks: a few hundred rows take a minute, a failure leaves the rows before it stored, and past
        about a thousand rows StarRocks refuses the next with "too many versions". The VALUES row of a JSON, ARRAY,
        MAP or STRUCT column holds its bind expression, so the dialect sends those rows itself, as the driver
        would bare placeholders; see :meth:`_values_pages`. Rows of bare placeholders go to the driver as before,
        unless there are more than one INSERT takes, which the driver would send in one statement all the same.
        ``INSERT OVERWRITE`` and ``INSERT ... WITH LABEL`` are sent the same way, whatever their VALUES row holds,
        and only in one statement; see :meth:`_refuse_rows_apart`.
        """
        keeps_rows_together = self._keeps_rows_together(statement, context)
        pages = None
        if (
            keeps_rows_together
            or self._pages_rows_of(context)
            or self._driver_passes_the_row_limit(statement, parameters)
        ):
            pages = self._values_pages(cursor, statement, parameters)
        if keeps_rows_together:
            self._refuse_rows_apart(pages)
        if pages is None:
            super().do_executemany(cursor, statement, parameters, context)
        else:
            self._execute_pages(cursor, pages)

    @staticmethod
    def _pages_rows_of(context: Optional[ExecutionContext]) -> bool:
        """Whether the INSERT being run is one whose rows the dialect sends; the compiler decided, once per statement."""
        return context is not None and context.isinsert and getattr(context.compiled, "_rows_paged_by_dialect", False)

    _VALUES_ROWS_PER_STATEMENT: Final[int] = 10000
    """The most rows StarRocks takes in one INSERT ... VALUES: its ``expr_children_limit``, 10,000 by default."""

    @classmethod
    def _driver_passes_the_row_limit(cls, statement: str, parameters: Any) -> bool:
        """Whether the driver would put more rows in one INSERT than StarRocks takes.

        The driver folds rows of bare placeholders into statements of up to ``max_stmt_length`` bytes, whatever
        their number, and StarRocks refuses an INSERT of more than 10,000 rows. Only such an executemany of more
        rows than that is looked at, so a smaller one goes to the driver untouched.
        """
        if len(parameters) <= cls._VALUES_ROWS_PER_STATEMENT:
            return False
        split = cls._split_off_values_row(statement)
        return split is not None and bool(cls._BARE_PLACEHOLDER_ROW.fullmatch(split[1]))

    _DRIVER_MAX_STMT_LENGTH: Final[int] = 1024000
    """The longest statement, in bytes, PyMySQL and asyncmy build from an executemany, when a cursor has no limit."""

    _BARE_PLACEHOLDER_ROW: Final[re.Pattern[str]] = re.compile(
        r"\(\s*(?:%s|%\([^()%]*\)s)(?:\s*,\s*(?:%s|%\([^()%]*\)s))*\s*\)"
    )

    @classmethod
    def _driver_sends_row_by_row(cls, statement: str) -> bool:
        """Whether the driver would send an executemany of this INSERT once per row.

        The driver folds the rows into one statement only when the one VALUES row is bare placeholders. No row of
        a multi-row INSERT can read the rows before it, since StarRocks takes no subquery in VALUES.
        """
        split = cls._split_off_values_row(statement)
        return split is not None and not cls._BARE_PLACEHOLDER_ROW.fullmatch(split[1])

    _DML_KEYWORDS: Final[frozenset[str]] = frozenset({"INSERT", "UPDATE", "DELETE"})
    _LEADING_COMMENTS: Final[re.Pattern[str]] = re.compile(r"(?:\s+|/\*.*?\*/|(?:--|#)[^\n]*(?:\n|$))*", re.DOTALL)
    _STATEMENT_TOKEN: Final[re.Pattern[str]] = re.compile(
        r"'(?:[^'\\]|\\.)*'|\"(?:[^\"\\]|\\.)*\"|`(?:[^`]|``)*`|/\*.*?\*/|(?:--|#)[^\n]*|\w+|[()]|[^\w\s()]",
        re.DOTALL,
    )

    @classmethod
    def _split_off_values_row(cls, statement: str) -> Optional[Tuple[str, str]]:
        """Split an INSERT into the text up to its one VALUES row, and the row with its parentheses.

        Return None unless the statement ends with exactly one parenthesised row after a VALUES keyword outside
        parentheses, with nothing after it but whitespace and a semicolon.
        """
        depth = 0
        after_values = False
        row_start: Optional[int] = None
        for token in cls._STATEMENT_TOKEN.finditer(statement):
            text = token.group(0)
            if text.startswith(("/*", "--", "#")):
                continue
            if row_start is None and depth == 0 and after_values and text == "(":
                row_start = token.start()
            depth += (text == "(") - (text == ")")
            if row_start is not None and depth == 0:
                rest = statement[token.end():]
                return (statement[:row_start], statement[row_start:token.end()]) if not rest.strip("; \t\r\n") else None
            after_values = depth == 0 and text.upper() == "VALUES"
        return None

    def _driver_cursor(self, cursor: "DBAPICursor") -> Any:
        """Return the driver's own cursor behind ``cursor``, which is that cursor for PyMySQL."""
        return cursor

    def _execute_pages(self, cursor: "DBAPICursor", pages: List[str]) -> None:
        """Run each multi-row INSERT of an executemany, and count the rows of all of them as its rowcount."""
        stored = 0
        for page in pages:
            cursor.execute(page)
            stored += cursor.rowcount
        self._driver_cursor(cursor).rowcount = stored

    def _values_pages(self, cursor: "DBAPICursor", statement: str, parameters: Any) -> Optional[List[str]]:
        """Render the rows of an executemany of ``statement`` into the multi-row INSERTs that carry them.

        Each row is rendered by the driver's own escaping, ``cursor.mogrify``, and a page holds as many rows as
        StarRocks takes in one INSERT and the driver puts in one statement, ``max_stmt_length`` bytes. A page is
        one load transaction: it is stored whole or not at all. Return None, for the driver to run the
        executemany as before, when ``statement`` has no one VALUES row to repeat, its text before the row holds
        a placeholder, or the driver's cursor can't render a row.
        """
        split = self._split_off_values_row(statement)
        driver_cursor = self._driver_cursor(cursor)
        render_row = getattr(driver_cursor, "mogrify", None)
        if split is None or render_row is None:
            return None
        head, row = split
        try:
            head = head % ()
        except (TypeError, ValueError, KeyError):
            return None
        max_length = getattr(driver_cursor, "max_stmt_length", self._DRIVER_MAX_STMT_LENGTH)
        pages: List[str] = []
        page: List[str] = []
        page_length = 0
        for parameter_set in parameters:
            values = render_row(row, parameter_set)
            length = self._utf8_length(values)
            if page and (len(page) == self._VALUES_ROWS_PER_STATEMENT or page_length + 1 + length > max_length):
                pages.append(head + ",".join(page))
                page = []
            page_length = (page_length + 1 if page else self._utf8_length(head)) + length
            page.append(values)
        if page:
            pages.append(head + ",".join(page))
        return pages

    @staticmethod
    def _utf8_length(text: str) -> int:
        """Return the bytes ``text`` takes in UTF-8, the encoding of every StarRocks connection; ASCII is quick."""
        return len(text) if text.isascii() else len(text.encode("utf-8", "surrogateescape"))

    _GAP: Final[str] = r"(?:\s|/\*.*?\*/|(?:--|#)[^\n]*(?:\n|$))"
    _IDENTIFIER: Final[str] = r"(`(?:[^`]|``)+`|\w+)"
    _QUALIFIED_NAME: Final[str] = (
        rf"{_IDENTIFIER}(?:{_GAP}*\.{_GAP}*{_IDENTIFIER})?(?:{_GAP}*\.{_GAP}*{_IDENTIFIER})?"
    )
    _INSERT_KEEPING_ROWS_TOGETHER: Final[re.Pattern[str]] = re.compile(
        rf"INSERT\b{_GAP}*(?:OVERWRITE\b|INTO\b{_GAP}*{_QUALIFIED_NAME}{_GAP}*"
        rf"(?:(?:TEMPORARY{_GAP}+)?PARTITION{_GAP}*\([^)]*\){_GAP}*)?WITH{_GAP}+LABEL\b)",
        re.IGNORECASE | re.DOTALL,
    )

    def _keeps_rows_together(self, statement: str, context: Optional[ExecutionContext]) -> bool:
        """Whether an executemany of ``statement`` is an ``INSERT OVERWRITE`` or ``INSERT ... WITH LABEL``.

        An ``insert()`` says so in its dialect options, and text in its INSERT keywords.
        """
        if context is not None and context.isinsert:
            options = context.compiled.statement.dialect_options[self.name]
            return bool(options["overwrite"]) or options["label"] is not None
        keyword = self._statement_keyword_token(statement)
        return keyword is not None and bool(self._INSERT_KEEPING_ROWS_TOGETHER.match(statement, keyword.start()))

    @classmethod
    def _statement_keyword_token(cls, statement: str) -> Optional[re.Match[str]]:
        """Return the token of the statement's first keyword, past leading comments.

        For ``WITH``, it is the keyword of the statement the common table expressions belong to: the first
        SELECT, INSERT, UPDATE or DELETE outside parentheses.
        """
        tokens = cls._STATEMENT_TOKEN.finditer(statement, cls._LEADING_COMMENTS.match(statement).end())
        first = next(tokens, None)
        if first is None or first.group(0).upper() != "WITH":
            return first
        depth = 0
        for token in tokens:
            text = token.group(0)
            if text == "(":
                depth += 1
            elif text == ")":
                depth -= 1
            elif depth == 0 and text.upper() in cls._DML_KEYWORDS | {"SELECT"}:
                return token
        return first

    def _refuse_rows_apart(self, pages: Optional[List[str]]) -> None:
        """Refuse an ``INSERT OVERWRITE`` or ``INSERT ... WITH LABEL`` whose rows can't all go in one statement.

        Each further overwrite would replace the rows the statement before it wrote, and each further statement
        would reuse a label whose load has already committed.
        """
        needs_one = (
            "INSERT OVERWRITE and INSERT ... WITH LABEL (starrocks_overwrite and starrocks_label) need all the rows "
            "in one statement"
        )
        if pages is None:
            raise exc.InvalidRequestError(
                f"{needs_one}, but the driver would send this executemany once per row: it needs one VALUES row of "
                "values to repeat, and no placeholder before it; pass the rows to insert().values([...]) instead"
            )
        if len(pages) > 1:
            raise exc.InvalidRequestError(
                f"{needs_one}, but these rows need {len(pages)}: one INSERT takes at most "
                f"{self._VALUES_ROWS_PER_STATEMENT:,} rows, and the driver's max_stmt_length bytes; send fewer rows "
                "at a time"
            )


# --- Alembic alter column compilers for StarRocks ---
"""
For MySQLModifyColumn, MySQLChangeColumn, MySQLAlterDefault,
We should register the 'starrocks' compiler for them.
In the future, we may implement StarRocks's alter_table in StarRocksImpl to override MySQL's alter_table.
TODO: Then, we can add more StarRocks specific attributes, such as KEY/agg_type.
"""


@compiles(MySQLModifyColumn, DialectName)
def _starrocks_modify_column(element: MySQLModifyColumn, compiler: StarRocksDDLCompiler, **kw: Any) -> str:
    return "%s MODIFY COLUMN %s %s" % (
        alter_table(compiler, element.table_name, element.schema),
        format_column_name(compiler, element.column_name),
        compiler.get_column_spec_for_alter_column(
            name=element.column_name,
            nullable=element.nullable,
            default=element.default,
            type_=element.type_,
            autoincrement=element.autoincrement,
            comment=element.comment,
        ),
    )


@compiles(MySQLChangeColumn, DialectName)
def _starrocks_change_column(element: MySQLChangeColumn, compiler: StarRocksDDLCompiler, **kw: Any) -> str:
    """
    It's a must for RENAMEing a column, because MODIFY COLUMN does not support changing the name.
    And in StarRocks, there should be two alter clauses if both RENAME and MODIFY

    NOTE: Currently, MySQL will pass column_type even for RENAME COLUMN. SO, it will also generate
    an MODIFY COLUMN clause, because we don't know whether the column_type is changed, and StarRocks
    doesn't support CHANGE COLUMN.
    """
    rename_clause = "RENAME COLUMN %s TO %s" % (
        format_column_name(compiler, element.column_name),
        format_column_name(compiler, element.newname),
    ) if element.newname else None

    modify_clause = "MODIFY COLUMN %s %s" % (
        format_column_name(compiler, element.column_name),
        compiler.get_column_spec_for_alter_column(
            name=element.column_name,
            nullable=element.nullable,
            default=element.default,
            type_=element.type_,
            autoincrement=element.autoincrement,
            comment=element.comment,
        ),
    ) if (element.nullable is not None
            or element.type_ is not None
            or element.autoincrement is not None
            or element.comment is not None
    ) else None

    alter_claus_header: str = alter_table(compiler, element.table_name, element.schema)
    if rename_clause and modify_clause:
        return "%s %s, %s" % (alter_claus_header, modify_clause, rename_clause)
    elif rename_clause:
        return "%s %s" % (alter_claus_header, rename_clause)
    else:
        return "%s %s" % (alter_claus_header, modify_clause)


@compiles(MySQLAlterDefault, DialectName)
def _starrocks_alter_default(element: MySQLAlterDefault, compiler: StarRocksDDLCompiler, **kw: Any) -> str:  # type: ignore[name-defined]
    """
    StarRocks only supports MODIFY DEFAULT, no DROP DEFAULT now.
    """
    return "%s MODIFY COLUMN %s %s" % (
        alter_table(compiler, element.table_name, element.schema),
        format_column_name(compiler, element.column_name),
        (
            "DEFAULT %s" % format_server_default(compiler, element.default)
        ),
    )
