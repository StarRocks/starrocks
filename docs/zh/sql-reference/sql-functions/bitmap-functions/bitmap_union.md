---
displayed_sidebar: docs
description: "计算一组 Bitmap 值的并集。"
products: [oss, enterprise, cloud, anywhere]
---

# bitmap_union



输入一组 bitmap 值，求这一组 bitmap 值的并集。

## 语法

```Haskell
BITMAP_UNION(value)
```

## 参数说明

`value`: 支持的数据类型为 BITMAP。

## 返回值说明

返回值的数据类型为 BITMAP。

## 示例

如果用户 ID 是非负且非 NULL 的整数，请先使用 `TO_BITMAP()` 转换，再使用 `BITMAP_UNION()` 聚合。以下示例使用 `BITMAP_TO_STRING()` 显示聚合后的 ID，并比较 `BITMAP_COUNT()` 和 `COUNT(DISTINCT user_id)` 的结果。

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

网页 `1` 有两个独立用户（`100,200`），网页 `2` 有一个独立用户（`100`）。两个计数列的结果相同。
