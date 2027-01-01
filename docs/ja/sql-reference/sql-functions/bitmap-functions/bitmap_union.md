---
displayed_sidebar: docs
description: "グループ化後の値のセットに対して bitmap union を計算します。"
products: [oss, enterprise, cloud, anywhere]
---

# bitmap_union

グループ化後の値のセットに対して、bitmap union を計算します。一般的な使用シナリオには、PV や UV の計算が含まれます。

## Syntax

```Haskell
BITMAP BITMAP_UNION(BITMAP value)
```

## Examples

ユーザー ID が非負かつ NULL でない整数の場合は、`TO_BITMAP()` で変換してから `BITMAP_UNION()` で集約します。次の例では、`BITMAP_TO_STRING()` で集約した ID を表示し、`BITMAP_COUNT()` と `COUNT(DISTINCT user_id)` の結果を比較します。

```sql
WITH page_visits AS (
    SELECT 1 AS page_id, 100 AS user_id
    UNION ALL SELECT 1, 100
    UNION ALL SELECT 1, 200
    UNION ALL SELECT 2, 100
)
SELECT
    page_id,
    BITMAP_TO_STRING(BITMAP_UNION(TO_BITMAP(user_id))) AS user_ids,
    BITMAP_COUNT(BITMAP_UNION(TO_BITMAP(user_id))) AS bitmap_uv,
    COUNT(DISTINCT user_id) AS distinct_uv
FROM page_visits
GROUP BY page_id
ORDER BY page_id;
```

ページ `1` には 2 人のユニークユーザー（`100,200`）が、ページ `2` には 1 人（`100`）がいます。2 つの集計列の結果は同じになります。

## keyword

BITMAP_UNION, BITMAP