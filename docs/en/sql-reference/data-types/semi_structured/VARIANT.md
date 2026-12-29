---
displayed_sidebar: docs
description: "The VARIANT type is supported only for tables in Iceberg Catalog and Paimon Catalog."
products: [oss, enterprise, cloud, anywhere]
---

# VARIANT

:::important
The VARIANT type is supported only for tables in Iceberg Catalog and Paimon Catalog. It is not supported by StarRocks native tables.
:::

From v4.1 onwards, StarRocks supports the VARIANT data type for querying semi-structured data from Iceberg tables in Parquet format. From v4.2 onwards, StarRocks also supports the VARIANT data type for querying semi-structured data from Paimon tables. This article introduces the basic concepts of VARIANT, and how StarRocks queries VARIANT-type data and processes it through VARIANT functions.

## What is VARIANT

VARIANT is a semi-structured data type that can store values of different data types, including primitive types (integers, floating-point numbers, strings, booleans, dates, timestamps), and complex types (structs, maps, arrays). VARIANT data is encoded in binary format for efficient storage and querying.

The VARIANT type is particularly useful when working with data from Apache Iceberg tables that use the Parquet format with variant encoding, which allows for flexible schema evolution and efficient storage of heterogeneous data.

For more information on the Parquet variant encoding format, see the [Parquet Variant Encoding specification](https://github.com/apache/parquet-format/blob/master/VariantEncoding.md).

## Using VARIANT Data

### Querying VARIANT-Type Data from Iceberg Tables

StarRocks supports querying VARIANT-type data from Iceberg tables stored in Parquet format. VARIANT columns are automatically recognized when querying Iceberg tables that use Parquet's variant encoding.

Example of querying an Iceberg table with VARIANT columns:

```SQL
-- Query a table with VARIANT columns
SELECT
    id,
    variant_col
FROM iceberg_catalog.db.table_with_variants;
```

### Extracting Values from VARIANT Data

StarRocks provides several functions to extract typed values from VARIANT data.

Example 1: Extract primitive values using typed getter functions.

```SQL
SELECT
    get_variant_int(variant_col, '$') AS int_value,
    get_variant_string(variant_col, '$') AS string_value,
    get_variant_bool(variant_col, '$') AS bool_value,
    get_variant_double(variant_col, '$') AS double_value
FROM iceberg_catalog.db.table_with_variants;
```

Example 2: Navigate nested structures using JSON path expressions.

```SQL
SELECT
    get_variant_string(variant_col, '$.user.name') AS user_name,
    get_variant_int(variant_col, '$.user.age') AS user_age,
    get_variant_string(variant_col, '$.address.city') AS city
FROM iceberg_catalog.db.table_with_variants;
```

Example 3: Access array elements.

```SQL
SELECT
    get_variant_int(variant_col, '$.scores[0]') AS first_score,
    get_variant_int(variant_col, '$.scores[1]') AS second_score
FROM iceberg_catalog.db.table_with_variants;
```

Example 4: Query nested variant data and return VARIANT type.

```SQL
SELECT
    variant_query(variant_col, '$.metadata') AS metadata,
    variant_query(variant_col, '$.items[0]') AS first_item
FROM iceberg_catalog.db.table_with_variants;
```

Example 5: Check the type of a VARIANT value.

```SQL
SELECT
    variant_typeof(variant_col) AS root_type,
    variant_typeof(variant_query(variant_col, '$.data')) AS data_type
FROM iceberg_catalog.db.table_with_variants;
```

### Casting JSON to VARIANT

StarRocks supports casting JSON values to VARIANT. If your input is a STRING, convert it to JSON first.

```SQL
SELECT
    CAST(parse_json('{"id": 1, "flags": {"active": true}, "scores": [1.5, null]}') AS VARIANT) AS variant_value;
```

```SQL
SELECT
    CAST(json_col AS VARIANT) AS variant_value
FROM db.table_with_json;
```

### Casting VARIANT Data to SQL Types

You can use the CAST function to convert VARIANT data to standard SQL types:

```SQL
SELECT
    CAST(variant_query(variant_col, '$.count') AS INT) AS count,
    CAST(variant_query(variant_col, '$.price') AS DECIMAL(10, 2)) AS price,
    CAST(variant_query(variant_col, '$.active') AS BOOLEAN) AS is_active,
    CAST(variant_query(variant_col, '$.name') AS STRING) AS name
FROM iceberg_catalog.db.table_with_variants;
```

Complex types can also be cast from VARIANT:

```SQL
SELECT
    CAST(variant_col AS STRUCT<id INT, name STRING>) AS user_struct,
    CAST(variant_col AS MAP<STRING, INT>) AS config_map,
    CAST(variant_col AS ARRAY<DOUBLE>) AS values_array
FROM iceberg_catalog.db.table_with_variants;
```

### Casting SQL Types to VARIANT

You can cast SQL values to VARIANT. Supported input types include BOOLEAN, integer types, FLOAT/DOUBLE, DECIMAL, STRING/CHAR/VARCHAR, JSON, DATE/DATETIME/TIME, and complex types (ARRAY, MAP, STRUCT). For MAP, keys are cast to strings during encoding. Types such as HLL, BITMAP, PERCENTILE, and VARBINARY are not supported.

```SQL
SELECT
    CAST(123 AS VARIANT) AS v_int,
    CAST(3.14 AS VARIANT) AS v_double,
    CAST(CAST('12.34' AS DECIMAL(10, 2)) AS VARIANT) AS v_decimal,
    CAST('hello' AS VARIANT) AS v_string,
    CAST(PARSE_JSON('{"k":1}') AS VARIANT) AS v_json;
```

## VARIANT Functions

VARIANT functions can be used to query and extract data from VARIANT columns. For detailed information, please refer to the individual function documentation:

- [variant_query](../../sql-functions/variant-functions/variant_query.md): Queries a path in a VARIANT value and returns a VARIANT
- [get_variant](../../sql-functions/variant-functions/get_variant.md): Extracts typed values (int, bool, double, string) from a VARIANT
- [variant_typeof](../../sql-functions/variant-functions/variant_typeof.md): Returns the type name of a VARIANT value

## VARIANT Path Expressions

VARIANT functions use JSON path expressions to navigate through the data structure. The path syntax is similar to JSON path:

- `$` represents the root of the VARIANT value
- `.` is used to access object fields
- `[index]` is used to access array elements (0-based indexing)
- Field names with special characters (like dots) can be quoted: `$."field.name"`

Examples of path expressions:

```plaintext
$                      -- Root element
$.field                -- Object field access
$.nested.field         -- Nested field access
$."field.with.dots"    -- Quoted field name
$[0]                   -- First array element
$.array[1]             -- Second element of array field
$.users[0].name        -- Nested array access
$.config["key"]        -- Map-style access
```

## Shredded VARIANT

From v4.2 onwards, StarRocks can read shredded VARIANT columns from Iceberg tables in Parquet format. In a shredded column, some fields of the value are stored as separate typed Parquet columns (`typed_value`) next to the binary `value` column. For more information, see the [Parquet Variant Shredding specification](https://github.com/apache/parquet-format/blob/master/VariantShredding.md).

- **Subfield pruning**: When a query reads a VARIANT column only through VARIANT functions with constant paths, such as `get_variant_int(v, '$.a.b')`, StarRocks reads only the Parquet columns that hold these paths. This is controlled by the session variable `cbo_prune_subfield` (Default: `true`).
- **Predicate pushdown**: When the session variable [`cbo_variant_path_rewrite`](../../System_variable.md#cbo_variant_path_rewrite) is set to `true` (Default: `false`), the optimizer rewrites the typed getter functions (`get_variant_bool`, `get_variant_int`, `get_variant_double`, `get_variant_string`, `get_variant_date`, `get_variant_datetime`, and `get_variant_time`) with constant paths that are made up of object field names into direct reads of the subfields. Predicates on these subfields can then use the statistics of the shredded Parquet columns to skip row groups and pages.

Example:

```SQL
SET cbo_variant_path_rewrite = true;

SELECT id
FROM iceberg_catalog.db.table_with_variants
WHERE get_variant_int(variant_col, '$.user.age') >= 18;
```

## Data Type Conversion

When data is read from Parquet files with variant encoding, the following type conversions are supported:

| Parquet Variant Type | StarRocks VARIANT Type |
| -------------------- | ------------ |
| INT8, INT16, INT32, INT64 | int8, int16, int32, int64 |
| FLOAT, DOUBLE | float, double |
| BOOLEAN | boolean |
| STRING | string |
| DATE | Date |
| TIMESTAMP, TIMESTAMP_NTZ | Timestamp |
| DECIMAL | Decimal, float, double|
| STRUCT | Object |
| MAP | Object |
| ARRAY | Array |

## Limitations and Considerations

- VARIANT is supported for reading data from Iceberg tables in Parquet format with variant encoding, and for writing Parquet files using StarRocks file writers.
- VARIANT is also supported for reading data from Paimon tables (Paimon requires Parquet for variant columns), but only for splits read by the native reader (append-only tables and compacted primary-key data). Reading VARIANT from uncompacted primary-key data requires the JNI reader and is not yet supported; such queries are rejected with a plan-time error.
- The size of a VARIANT value is limited to 16 MB.
- StarRocks reads both shredded and unshredded VARIANT values, but always writes VARIANT values unshredded (only the `metadata` and `value` fields).
- Reading a shredded field whose `typed_value` is an unsigned integer, or a FIXED_LEN_BYTE_ARRAY that is neither DECIMAL nor UUID, is not supported and returns an error.
- VARIANT can be created by casting from JSON values or supported SQL types (including ARRAY, MAP, and STRUCT).
- The maximum depth of nested structures depends on the underlying Parquet file structure.
