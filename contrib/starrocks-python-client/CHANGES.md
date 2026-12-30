Version history
===============

**Unreleased**

- Upgrading from 1.3.x:
  - DOUBLE values read as `float` (1.3 returned `Decimal`), LARGEINT as `int`, MAP and STRUCT values as Python objects even where their text isn't JSON, and ARRAY<JSON> elements as JSON values (1.3 returned the server's text).
  - `func.array_agg()` results, and values read as the generic `sa.ARRAY`, are Python lists with typed elements, where 1.3 returned the server's text, such as `'[1,2]'`. Code that ran `json.loads` on them gets `TypeError`.
  - An ARRAY, MAP or STRUCT value that doesn't match its declared type, such as `ARRAY(INTEGER())` over `["a","b"]`, raises `ValueError` and fails the fetch, where 1.3 returned the server's text. Declare the type the server has. Through a CAST the dialect leaves out, array text that StarRocks' cast reads but that isn't JSON, such as `[a,b]`, is returned as the text, as 1.3 returned it.
  - A `cast()` to ARRAY, MAP or STRUCT is sent only where StarRocks can run it. One the dialect leaves out warns where StarRocks computes on the operand, as 1.3 warned of every such CAST, and a column of the result doesn't warn unless DISTINCT or UNION deduplicates it. The message is "The CAST to ... is left out, ...", so a filter for 1.3's "Datatype ... does not support CAST" no longer matches it.
  - A BOOLEAN inside an ARRAY, MAP or STRUCT reads only from 1, 0, `true` or `false`, or their text in any case. Any other value raises `ValueError`, where Python's `bool()` would read `"false"` as True.
  - `cast(<JSON>, String)` returns the JSON text, as SQLAlchemy documents it: a JSON string keeps its quotes, `'"s"'`, and a JSON null reads `'null'`. 1.3's CAST read `'s'` and SQL NULL. `cast(<JSON>, String(n))` renders `json_string(...)` and drops the length, where 1.3 sent `CAST(... AS CHAR(n))`.
  - A CAST to a float type is sent, where 1.3 left it out. The generic `sa.Float` with no precision, and a float type with a precision above 24, such as `Float(53)`, cast to DOUBLE, as MySQL reads `FLOAT(p)`. `FLOAT()`, `FLOAT(24)` or below, `mysql.FLOAT(M, D)` and REAL cast to StarRocks' 4-byte FLOAT, which keeps about 7 significant digits. Columns of these types are still created as FLOAT. A float element of a CAST to ARRAY, MAP or STRUCT follows the same rule, and a type with a StarRocks variant from `with_variant()` casts as the variant.
  - `ColumnAggType.COUNT` is removed, so code that names it gets `AttributeError`. StarRocks has no COUNT aggregate type, so no table could use it.
  - JSON scalars are stored as JSON scalars: a bound `5`, `True` or `None` is stored as a JSON number, boolean or null, where 1.3 stored the strings `"5"`, `"true"` and `"null"`. Rows 1.3 wrote still read as text, so one column can return both, and `col == 5` doesn't match the old rows.
- Queries and DML:
  - An executemany of ARRAY, MAP and STRUCT values works, as multi-row INSERTs, where 1.3 failed. JSON keeps one multi-row INSERT now that it binds through an expression. An executemany of a VARIANT column, or of SQL expressions in VALUES, goes as multi-row INSERTs instead of one INSERT per row. ORM flushes and Alembic's `bulk_insert` are included.
  - An INSERT executemany of more than 10,000 rows is split into INSERTs of at most 10,000 rows, which StarRocks requires. INSERT text whose VALUES hold more than placeholders is still sent by the driver, one row at a time.
  - `insert(...).with_dialect_options(starrocks_overwrite=True)` sends `INSERT OVERWRITE`, and `starrocks_label=` sends `INSERT ... WITH LABEL`. `starrocks_overwrite` takes only `True` or `False`, and any other value raises `CompileError`, such as the text `"False"`, which would be true. The label must be 1 to 128 ASCII letters, digits, `_` or `-`, as StarRocks requires, and any other label raises `CompileError`, including one with a backquote, which StarRocks would record under another name. An executemany of either goes as one INSERT, and raises when its rows need more than one, or when the driver would send it one row at a time.
  - A multi-table UPDATE renders as `UPDATE ... FROM`, and a multi-table DELETE with `USING`. `starrocks_limit` is refused on UPDATE and DELETE.
  - An OFFSET without LIMIT gets the LIMIT StarRocks needs, and `func.sysdate(n)` keeps its precision.
  - A CAST names the integer type asked for, with `sa.Integer` as BIGINT and unsigned types widened to a signed type. A CAST to Boolean works on SQLAlchemy 1.4, where it raised `AttributeError`. REAL compiles as FLOAT (#88935 by @rad-pat)
- JSON:
  - Index and path access render with `json_query` and the `get_json_*` functions; StarRocks has no `JSON_EXTRACT`. A chain of accesses compiles to one `json_query` or `get_json_*` call.
  - A key holding `\` is named exactly, and a key no StarRocks path can name raises.
  - `as_numeric(p, s)` reads the value's text, so it keeps every digit StarRocks stores, integers past 2**53 included. StarRocks stores a JSON number with a fraction, in an object or an array, as a DOUBLE, so the digits past a double's precision are lost at INSERT. JSON scalars round-trip as scalars.
  - Known issue: from StarRocks 4.0, Flat JSON stores a JSON null as `{}` when it shares an INSERT, or later a compaction, with JSON objects (StarRocks issue 81490). `"flat_json.enable" = "false"` keeps the null (#88935 by @rad-pat)
- Types:
  - `PERCENTILE` compiles, and `PERCENTILE_UNION` and the agg-state aggregate types are accepted.
  - BINARY and VARBINARY keep their lengths. `Text` compiles as STRING, `sa.Enum` as a VARCHAR that holds its longest value, and NCHAR or a collated CHAR as CHAR. `TIMESTAMP`, which StarRocks doesn't have, compiles as DATETIME, and a DATETIME or TIMESTAMP precision is left out, since StarRocks' DATETIME takes none.
  - A `REAL` column is created as FLOAT, since StarRocks has no REAL. Autogenerate takes a model's STRING, `Text` or `UnicodeText` as equal to a reflected `VARCHAR(65533)`, and BINARY, VARBINARY and `LargeBinary` as one family, so it no longer reports them as changed.
  - STRUCT field names are quoted with the identifier preparer, and a field name holding a backquote raises. STRUCT columns that StarRocks 4.1 shows with backquoted field names reflect as STRUCT.
  - An aware datetime renders as its wall time in a literal, and on SQLAlchemy 1.4 an aware datetime and a `date` render as DATETIME literals, where 1.3 raised `CompileError` (#88935 by @rad-pat)
- ARRAY, MAP and STRUCT:
  - Values bind element by element through each element's own type, so quotes, decimals, dates, binary, JSON, TypeDecorators, a TypeDecorator over an ARRAY, MAP or STRUCT inside another collection included, and nested values round-trip exactly on StarRocks 3.3 to 4.2. An element type's `with_variant()` for StarRocks is the type its values bind and read as, as a column's is, and a TIME element of a day or more round-trips. Where StarRocks writes nested binary raw (3.x, 4.0 before 4.0.10, and 4.1.0), non-UTF-8 bytes inside a MAP or STRUCT break the connection, and an ARRAY of binary is read as hex there. The generic `sa.ARRAY` is adapted, its `dimensions` and `as_tuple` included, so `as_tuple=True` reads tuples.
  - Values render as exact literals, for `literal_binds` and Alembic's offline output, where they raised `CompileError`.
  - Array text such as `"[1,2,3]"` still binds. Text that isn't a JSON array goes through StarRocks' own cast, as before. In an `in_()` list each value is rebuilt from its JSON document, so such text matches no row there.
  - Values are read with `json` first, and with the dialect's own scanner for what isn't JSON. Each column's converters are built once, so the columns 1.3 decoded, such as ARRAY<STRUCT> and ARRAY<DOUBLE>, read faster than in 1.3. MAP<INT, VARCHAR> and ARRAY<JSON> values, which 1.3 returned as text, take longer, since they are now decoded.
  - A CAST to ARRAY, MAP or STRUCT is sent where StarRocks can run it: on an ARRAY, MAP or STRUCT, on NULL, and on JSON where the server casts JSON to the type. That is MAP from 3.4.3 and STRUCT from 3.5.0, and never to an ARRAY element, MAP value or STRUCT field of a DATE, DATETIME, DECIMAL or binary type. It is left out for text, which StarRocks casts to ARRAY as no JSON parser would, for an expression with no type, and for the JSON casts StarRocks lacks. Any other operand keeps the CAST. A left-out CAST is read from the operand's text, element by element as StarRocks' cast of JSON reads it, in a column of the result or a subquery column selected as it is. Wherever StarRocks computes on the value, it computes on the operand's own type, and the dialect warns: in a comparison, ORDER BY, GROUP BY, DISTINCT, UNION, a function's argument, a subquery the query computes on, and INSERT or UPDATE values. A column of the result under DISTINCT or UNION is still read from the operand's text.
  - ARRAY, MAP and STRUCT values aren't hashable, as SQLAlchemy's ARRAY and JSON aren't, so a legacy `Query` of an entity and such a column reads its rows instead of raising `TypeError`.
  - `starrocks+asyncmy` binds binary values as `X'...'`. With `async_creator`, pass `conv=starrocks.asyncmy.hex_literal_conversions(...)`, or the bind raises a `TypeError` that says so (#88935 by @rad-pat)
- Fix the `FILES()` storage, unload and format options to write the properties StarRocks reads (by @rad-pat):
  - `AzureBlobStorage` takes `wasb://` and `wasbs://` paths instead of `azure://`, and adds `endpoint`, `storage_account` and `container`.
  - `AzureDataLakeStorage1` takes `adl://` paths and writes `azure.adls1.*` properties. Its `oauth2_client_credential` and `oauth2_client_endpoint` arguments are now `oauth2_credential` and `oauth2_endpoint`; the old names still work but are deprecated.
  - `AzureDataLakeStorage2` takes `abfs://` and `abfss://` paths, writes `azure.adls2.oauth2_use_managed_identity` instead of `oauth2_managed_identity`, and adds `sas_token`, `endpoint` and `oauth2_token_file`.
  - A path with the wrong scheme raises `ValueError`. The Data Lake classes no longer take `wasb://` paths; use `AzureBlobStorage` for those.
  - `FilesTargetOptions` writes `target_max_file_size` and `partition_by` instead of `target_max_files_size` and `partitioned_by`, which StarRocks ignored. The old argument names are deprecated but still work, so they now take effect: an unload with `partitioned_by` is partitioned, and fails where StarRocks refuses the partitioning, as with `single=True`.
  - `CSVFormat(line_delimiter=...)` writes `csv.row_delimiter`, which StarRocks reads for unloading as well as loading, instead of `csv.line_delimiter`, which it ignored; the row delimiter now takes effect. `line_delimiter` is now a deprecated old name of `row_delimiter`. `CSVFormat` gains `include_header` for unloading.
  - The deprecated argument names (`target_max_files_size`, `partitioned_by`, `line_delimiter`, `oauth2_client_credential` and `oauth2_client_endpoint`) issue a `DeprecationWarning`, and will be removed in a later release.
  - Every property value is written as a string, a bool as `true` or `false`: `trim_space=True` and `use_legacy_encoding=True` used to be a bare `True`, which is a syntax error. A missing value, an enum, or any other value that isn't a string, number or bool raises `CompileError`.
  - A `%` in a property value, as in a SAS token, is escaped for the driver instead of failing in pymysql's parameter formatting. Write it once: a `%%` doubled by hand now reaches StarRocks as `%%`.
- `CSVFormat`, `ParquetFormat`, `ORCFormat` and `AVROFormat` write any other keyword argument as a `FILES()` property verbatim, as the storage and options classes do, where they dropped it: `CSVFormat(**{"csv.skip_header": "1"})` now takes effect (#88935 by @rad-pat, issue #84673)
- Run every test, with SQLAlchemy's and Alembic's dialect suites, in one `pytest` run under SQLAlchemy's testing plugin, on SQLAlchemy 2.0 and 1.4 and in parallel, and the compiler and unit tests without a cluster, with `--db offline` (by @rad-pat)
- Autogenerate no longer resets a table or materialized view property the model omits back to a hardcoded default; it is left as the database has it. Many defaults depend on the StarRocks version or FE config (`replication_num`, `fast_schema_evolution`, `bucket_size`), so the reset was often spurious. To manage a property, declare it in the model (#80738 by @chris-celerdata)
- Stop phantom property ALTERs when StarRocks does not report a value the model sets: add defaults for properties only reported when non-default (`write_quorum`, `compaction_strategy`, `enable_load_profile`, `mutable_bucket_num`, `primary_index_cache_expire_sec`, `storage_type`), compare enum and boolean values case-insensitively, and warn instead of generating an ALTER for a property the table cannot hold (`storage_format`, `bucket_size` on a non-RANDOM table, `enable_persistent_index` on a non-PRIMARY KEY table) (#80738 by @chris-celerdata)
- Stop phantom ALTERs for materialized view properties `query_rewrite_consistency`, `force_external_table_query_rewrite` and `refresh_mode`: `information_schema.tables_config` omits them, so they are now reflected from the MV DDL, and their values (and `partition_refresh_strategy`'s) are compared case-insensitively (#80738 by @chris-celerdata)
- Stop phantom ALTERs for a materialized view's `force_external_table_query_rewrite` set to `true` or `false`, which StarRocks stores as `CHECKED` or `DISABLE`, and read it as `CHECKED`, its default, when the view's DDL leaves it out (#85264 by @rad-pat)
- Stop phantom ALTERs for `enable_statistic_auto_collect` set to `true`, which StarRocks only reports when it is false (#85264 by @rad-pat)
- Warn instead of generating an ALTER on every run for `primary_index_cache_expire_sec` set on a table that is not a PRIMARY KEY table, the only kind StarRocks reports it for (#85264 by @rad-pat)

**1.3.5**

- Stop autogenerate from resetting an unmanaged `bucket_size` on RANDOM-distributed tables to a hardcoded 4 GiB default; StarRocks 4.0+ defaults to 1 GiB (#80015 by @chris-celerdata)
- Reflect `TIME` and `VARIANT` columns instead of returning `NullType` (#77259 by @rad-pat)
- Reflect `colocate_with` for materialized views from the MV DDL (#77619 by @chris-celerdata)
- Detect `run_mode` via the privilege-free `@@run_mode` variable, falling back to `ADMIN SHOW FRONTEND CONFIG` on older servers (#79873 by @chris-celerdata)
- Support the `ON_CHANGE` refresh keyword that StarRocks 26.2 introduced for
  base-table-change-triggered materialized views, which rejects the bare `ASYNC` it replaces.
  Reflection accepts either spelling and keeps reporting `ASYNC`, Alembic autogenerate treats
  them as the same refresh mode, and DDL is emitted with the keyword the connected server
  accepts, so one metadata definition works against every supported release. The scheduled
  mode (`ASYNC EVERY(...)`) is unchanged. (#81635)
- Add the `starrocks_temp_view_schema` Alembic option (`context.configure(...)`) to designate
  the schema in which the transient view used to canonicalize view/MV definitions is created.
  Lets a locked-down migration user be granted the required privileges on a single schema
  (e.g. the same one as `version_table_schema`) instead of on every schema that holds a view.
  (#77276 by @chris-celerdata)
- Coalesce multiple `ADD`/`DROP COLUMN` autogenerate operations on a table into a single `ALTER TABLE` statement via the `combine_column_alters` rewriter, avoiding StarRocks in-progress schema-change failures (#78647 by @chris-celerdata)
- Add opt-in `starrocks_wait_for_schema_change` to block until a column schema-change job reaches a terminal state (#78647 by @chris-celerdata)
- Support RANGE distribution (StarRocks 4.1+, opt-in via `enable_range_distribution` on 4.1; the shared-data default from #76543): reflect it as `RANGE`, accept `starrocks_distributed_by="RANGE"` (compiled by omitting `DISTRIBUTED BY`), and stop autogenerate from raising on RANGE-distributed tables whose metadata leaves `DISTRIBUTED BY` unset (#80014 by @chris-celerdata)

**1.3.4**

- Add `to_diff_tuple` for Alembic alter operations (#70146 by @arvindKandpal-ksolves)
- Fix parsing of reflected nested `STRUCT` / `ARRAY` / `MAP` column types when inline field comments are present (#69817)
- Deserialize complex types to matching Python list, dict types (#70480 by @chris-celerdata)
- Add `__hash__` to reflected dataclasses to fix unhashable type errors (#70734 by @aholowko)
- Fix spurious Alembic regeneration for syntax and property changes using SQLGlot (#75984 by @chris-celerdata)
- Add `SCHEDULE` keyword to the Python parser (#76762 by @chris-celerdata)

**1.3.3**

- Add back support for SQLAlchemy 1.4 (#65976 by @rad-pat)
- Enable select from a FilesSource and support for Python 3.14 (#66797 by @rad-pat)
- Add support for async SQLAlchemy connection via asyncmy driver and
  ignore errors from querying tables_config on non-default catalog (#67479 by @rad-pat)

**1.3.2**
- Fix DEFAULT compilation, type comparison, and column ordering (#66125 by @jaogoy)

**1.3.1**
- Enable SQLAlchemy Test Suite (#65025 by @rad-pat)
- Supports Views and Materialized Views and enhance documentation (#65808 by @jaogoy)

**1.3.0**
- Support more attributes for comparing StarRocks tables by using Alembic (#64161 by jaogoy)

**1.2.3**
Older