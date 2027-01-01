---
displayed_sidebar: docs
description: "Calculates the bitmap union of a set of values after grouping."
products: [oss, enterprise, cloud, anywhere]
---

# bitmap_union



Calculates the bitmap union of a set of values after grouping. Common usage scenarios include calculating PV and UV.

## Syntax

```Haskell
BITMAP BITMAP_UNION(BITMAP value)
```

## Examples

For non-negative, non-NULL integer user IDs, use `TO_BITMAP()` before aggregating with `BITMAP_UNION()`. This example uses `BITMAP_TO_STRING()` to display the resulting IDs and compares the count from `BITMAP_COUNT()` with `COUNT(DISTINCT user_id)`.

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

Page `1` has two unique users (`100,200`), and page `2` has one (`100`). Both count columns return the same result.

## keyword

BITMAP_UNION, BITMAP
