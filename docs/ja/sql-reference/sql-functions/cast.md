---
displayed_sidebar: docs
description: "入力を指定された型に変換します。"
sidebar_position: 0.9
products: [oss, enterprise, cloud, anywhere]
---

# CAST

入力を指定された型に変換します。例えば、`cast (input as BIGINT)` は入力を BIGINT 値に変換します。

異なる整数でも、`DOUBLE` に変換すると等しくなることがあります。たとえば、`9007199254740992` と `9007199254740993` は同じ `DOUBLE` 値に変換されます。整数の ID を正確に照合するには、整数のまま比較してください。

バージョン 2.4 から、StarRocks は ARRAY 型への変換をサポートしています。

:::note

`CAST(input AS CHAR(N))` は、MySQL と同様に結果を先頭 `N` 文字に切り詰めます。例えば `CAST(1775580223839 AS CHAR(10))` は `1775580223` を返します。長さを指定しない `CAST(input AS CHAR)` および `CAST(input AS VARCHAR(N))` は切り詰められません。

:::

## 構文

```Haskell
cast(input as type)
input :: type
```

## パラメータ

`input`: 変換したいデータ。
`type`: 変換先のデータ型。

## 戻り値

データ型が `type` と同じ値を返します。

## 例

例 1: 一般的なデータ変換

```Plain Text
    select cast('9.5' as DECIMAL(10,2));
    +--------------------------------+
    | CAST('9.5' AS DECIMAL64(10,2)) |
    +--------------------------------+
    |                           9.50 |
    +--------------------------------+
    
    select cast(NULL AS INT);
    +-------------------+
    | CAST(NULL AS INT) |
    +-------------------+
    |              NULL |
    +-------------------+
    
    select cast(true AS BOOLEAN);
    +-----------------------+
    | CAST(TRUE AS BOOLEAN) |
    +-----------------------+
    |                     1 |
    +-----------------------+
    
    select cast (1 as BIGINT);
    +-------------------+
    | CAST(1 AS BIGINT) |
    +-------------------+
    |                 1 |
    +-------------------+
```

例 2: `::` 短縮記法による同等の変換

```Plain Text
    select '9.5'::DECIMAL(10,2);
    select NULL::INT;
    select 1::BIGINT;
    select '5'::INT::STRING;       -- チェーン変換
    select (1 + 2)::DECIMAL(10,2); -- 括弧付きの式
```

`::` は `CAST(input AS type)` と等価であり、StarRocks の CAST セマンティクスを使用します。

:::warning

ビューまたはマテリアライズドビューの DDL で `::` を使用した場合、保存された元の定義に `::` が含まれることがあります。このような定義は、`::` 短縮構文を解析できない古い StarRocks バージョンやツールとは下位互換性がありません。

:::

例 3: 入力を ARRAY に変換

```Plain Text
    -- 文字列を ARRAY<ANY> に変換

    select cast('[1,2,3]' as array<int>);
    +-------------------------------+
    | CAST('[1,2,3]' AS ARRAY<INT>) |
    +-------------------------------+
    | [1,2,3]                       |
    +-------------------------------+

    select cast('[1,2,3]' as array<bigint>);
    +----------------------------------+
    | CAST('[1,2,3]' AS ARRAY<BIGINT>) |
    +----------------------------------+
    | [1,2,3]                          |
    +----------------------------------+

    select cast('[1,2,3]' as array<string>);
    +------------------------------------------+
    | CAST('[1,2,3]' AS ARRAY<VARCHAR(65533)>) |
    +------------------------------------------+
    | ["1","2","3"]                            |
    +------------------------------------------+

    select cast('["a", "b", "c"]' as array<string>);
    +--------------------------------------------------+
    | CAST('["a", "b", "c"]' AS ARRAY<VARCHAR(65533)>) |
    +--------------------------------------------------+
    | ["a","b","c"]                                    |
    +--------------------------------------------------+

    -- JSON 配列を ARRAY<ANY> に変換

    select cast(parse_json('[{"a":1}, {"a": 2}]')  as array<json>);
    +----------------------------------------------------------+
    | CAST((parse_json('[{"a":1}, {"a": 2}]')) AS ARRAY<JSON>) |
    +----------------------------------------------------------+
    | ['{"a": 1}','{"a": 2}']                                  |
    +----------------------------------------------------------+
    
    select cast(parse_json('[1, 2, 3]')  as array<int>);
    +-----------------------------------------------+
    | CAST((parse_json('[1, 2, 3]')) AS ARRAY<INT>) |
    +-----------------------------------------------+
    | [1,2,3]                                       |
    +-----------------------------------------------+
    
    select cast(parse_json('["1","2","3"]') as array<string>);
    +--------------------------------------------------------------+
    | CAST((parse_json('["1","2","3"]')) AS ARRAY<VARCHAR(65533)>) |
    +--------------------------------------------------------------+
    | ["1","2","3"]                                                |
    +--------------------------------------------------------------+
```

例 4: ロード中のデータ変換

```bash
    curl --location-trusted -u <username>:<password> -T ~/user_data/bigint \
        -H "columns: tmp_k1, k1=cast(tmp_k1 as BIGINT)" \
        http://host:port/api/test/bigint/_stream_load
```

> **Note**
>
> 元の値が浮動小数点値（例えば 12.0）の場合、NULL に変換されます。この型を強制的に BIGINT に変換したい場合は、以下の例を参照してください:

```bash
    curl --location-trusted -u <username>:<password> -T ~/user_data/bigint \
        -H "columns: tmp_k1, k1=cast(cast(tmp_k1 as DOUBLE) as BIGINT)" \
        http://host:port/api/test/bigint/_stream_load
```

```plain text
    MySQL > select cast(cast ("11.2" as double) as bigint);
    +----------------------------------------+
    | CAST(CAST('11.2' AS DOUBLE) AS BIGINT) |
    +----------------------------------------+
    |                                     11 |
    +----------------------------------------+
```
