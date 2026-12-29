# UDF ADD

add two parameter
```
CREATE FUNCTION udf_add(int, int)
RETURNS int
properties (
	"symbol" = "com.starrocks.example.udf.UDFAdd",
	"type" = "StarrocksJar",
	"file" = "http://$HTTP_HOST:$PORT/xxx.jar"
);
```

usage:
```
> select udf_add(1, 2);
3
> select udf_add(NULL, 1);
NULL
```



# UDF JSON_AGG

add two parameter
```
CREATE AGGREGATE FUNCTION json_agg(String, String)
RETURNS string
properties (
	"symbol" = "com.starrocks.example.udf.JsonAgg",
	"type" = "StarrocksJar",
	"file" = "http://$HTTP_HOST:$PORT/xxx.jar"
);
```
#### usage:
```
mysql>select db_udf.json_agg(columnA, columnB)
>     from (
>         select "c1" as columnA, "111" as columnB
>         union all
>         select "c2" as columnA, "222" as columnB
>         union all
>         select "c1" as columnA, "333" as columnB
>         union all
>         select null as columnA, "333" as columnB
>         union all
>         select "c4" as columnA, null as columnB) tmp;

{"c1":"333","c2":"222","c4":null}
```

# Strict UDFs with primitive parameters

A parameter of a primitive Java type (`int`, `long`, ...) cannot hold NULL. Create such a
function with `"strict" = "true"`: a row with a NULL argument is then not passed to it.
Without it, a NULL argument for a primitive parameter is an error.

## UDF STRICT ADD

```
CREATE FUNCTION udf_strict_add(int, int)
RETURNS int
properties (
	"symbol" = "com.starrocks.example.udf.UDFStrictAdd",
	"type" = "StarrocksJar",
	"file" = "http://$HTTP_HOST:$PORT/xxx.jar",
	"strict" = "true"
);
```

usage:
```
> select udf_strict_add(1, 2);
3
> select udf_strict_add(NULL, 1);
NULL
```

Created without `"strict" = "true"`, the second query fails:
```
Java UDF udf_strict_add got NULL for argument 1, which its evaluate method takes as a primitive type. Use the boxed type (for example Integer for int) to accept NULL, or create the function with "strict" = "true"
```

## UDAF STRICT LONG SUM

The rows with a NULL argument are not passed to `update()`. A group whose rows all have one
still calls `finalize()`, which returns NULL for it, like `SUM`.
```
CREATE AGGREGATE FUNCTION strict_long_sum(bigint)
RETURNS bigint
properties (
	"symbol" = "com.starrocks.example.udf.StrictLongSum",
	"type" = "StarrocksJar",
	"file" = "http://$HTTP_HOST:$PORT/xxx.jar",
	"strict" = "true"
);
```

usage:
```
> select k, strict_long_sum(v)
  from (select 1 k, 10 v union all select 1, NULL union all select 1, 5 union all select 2, NULL) t
  group by k order by k;
1	15
2	NULL
```

## UDTF STRICT REPEAT

A row with a NULL argument is not passed to `process()` and produces no rows.
```
CREATE TABLE FUNCTION udtf_strict_repeat(string, int)
RETURNS string
properties (
	"symbol" = "com.starrocks.example.udf.UDTFStrictRepeat",
	"type" = "StarrocksJar",
	"file" = "http://$HTTP_HOST:$PORT/xxx.jar",
	"strict" = "true"
);
```

usage:
```
> select t.s, r.udtf_strict_repeat
  from (select 'a' s, 2 n union all select 'b', NULL union all select 'c', 1) t,
       udtf_strict_repeat(t.s, t.n) r
  order by 1;
a	a
a	a
c	c
```
