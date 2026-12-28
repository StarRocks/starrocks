---
displayed_sidebar: docs
description: "将由 Key-Value 条目组成的数组转换为一个 Map。"
products: [oss, enterprise, cloud, anywhere]
---

# map_from_entries



将一个由条目组成的 ARRAY 转换为一个 MAP 对象。每个条目是一个 STRUCT，第一个字段作为 Key，第二个字段作为 Value。

## 语法

```Haskell
MAP map_from_entries(ARRAY<STRUCT<K, V>> entries)
```

## 参数说明

- `entries`: 由包含两个字段的 STRUCT 组成的数组。第一个字段为 Key，第二个字段为 Value，与字段名无关。Key 不能是 BITMAP、HLL 或 PERCENTILE 类型，也不能包含这些类型。

## 返回值说明

返回一个 MAP 值，Map 中的 Key 和 Value 分别为各条目的第一个和第二个字段。

返回规则如下：

- 如果 `entries` 为 NULL，则返回 NULL。

- 如果某个条目为 NULL，则返回报错。

- 为 NULL 的 Key 或 Value 会被保留。

- 如果同一个 Key 出现多次，保留最后一个条目，因此返回的 MAP 中 Key 不重复。

## 示例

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
