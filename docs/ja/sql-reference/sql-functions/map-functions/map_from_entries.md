---
displayed_sidebar: docs
description: "キーと値のエントリの配列からMAP値を作成します。"
products: [oss, enterprise, cloud, anywhere]
---

# map_from_entries

エントリの配列から MAP 値を作成します。各エントリは STRUCT で、最初のフィールドがキー、2 番目のフィールドが値になります。

## Syntax

```Haskell
MAP map_from_entries(ARRAY<STRUCT<K, V>> entries)
```

## Parameters

- `entries`: 2 つのフィールドを持つ STRUCT 値の配列。最初のフィールドがキー、2 番目のフィールドが値で、フィールド名は関係ありません。キーは BITMAP、HLL、PERCENTILE 型にすることはできず、これらの型を含むこともできません。

## Return value

エントリの最初と 2 番目のフィールドをキーと値とする MAP を返します。

- `entries` が NULL の場合、この関数は NULL を返します。
- エントリが NULL の場合、この関数はエラーを返します。
- NULL のキーまたは値はそのまま保持されます。
- 同じキーが複数回現れる場合は最後のエントリが保持されるため、返される MAP 値はユニークなキーを持ちます。

## Examples

```Plaintext
select map_from_entries([row(1, 'Star'), row(2, 'Rocks')]);
+-----------------------------------------------------+
| map_from_entries([row(1, 'Star'), row(2, 'Rocks')]) |
+-----------------------------------------------------+
| {1:"Star",2:"Rocks"}                                |
+-----------------------------------------------------+
```

```Plaintext
select map_from_entries([row(1, 'a'), row(1, 'b'), row(NULL, 'c')]);
+--------------------------------------------------------------+
| map_from_entries([row(1, 'a'), row(1, 'b'), row(NULL, 'c')]) |
+--------------------------------------------------------------+
| {1:"b",null:"c"}                                             |
+--------------------------------------------------------------+
```

```Plaintext
select map_from_entries(map_entries(map{1: 'a', 2: 'b'}));
+-------------------------------------------------+
| map_from_entries(map_entries(map{1:'a',2:'b'})) |
+-------------------------------------------------+
| {1:"a",2:"b"}                                   |
+-------------------------------------------------+
```

```Plaintext
select map_from_entries(NULL);
+------------------------+
| map_from_entries(NULL) |
+------------------------+
| NULL                   |
+------------------------+
```
