---
displayed_sidebar: docs
description: "Creates a MAP value from an array of key-value entries."
products: [oss, enterprise, cloud, anywhere]
---

# map_from_entries



Creates a MAP value from an array of entries, each a STRUCT whose first field is the key and second field is the value.

## Syntax

```Haskell
MAP map_from_entries(ARRAY<STRUCT<K, V>> entries)
```

## Parameters

- `entries`: an array of STRUCT values with two fields. The first field is the key and the second field is the value; the field names do not matter. The keys cannot be of the BITMAP, HLL, or PERCENTILE type, or contain these types.

## Return value

Returns a MAP whose keys and values are the first and second fields of the entries.

- If `entries` is NULL, this function returns NULL.
- If an entry is NULL, this function returns an error.
- A NULL key or value is kept.
- If a key appears more than once, the last entry with that key is kept, so the returned MAP value has distinct keys.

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
