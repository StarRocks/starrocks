---
displayed_sidebar: docs
description: "基準 bitmap の要素数と、他の各指定値の bitmap との差集合の要素数を含む配列を返します。"
products: [oss, enterprise, cloud, anywhere]
---

# bitmap_difference_count_each_column

基準値 `v1` の bitmap を他の各指定値の bitmap と個別に比較し、すべての件数を 1 つの配列で返します。1 回の集計で離脱を計算するのに使用します。たとえば初日にアクティブだったユーザーのうち、その後の各日にアクティブではなくなったユーザー数を求めます。

## 構文

```Haskell
ARRAY<BIGINT> BITMAP_DIFFERENCE_COUNT_EACH_COLUMN(bitmap_column, column_to_filter, v1[, v2, ...])
```

## パラメータ

- `bitmap_column`: 計算対象の BITMAP 列。
- `column_to_filter`: bitmap を選択するためのディメンション列（日付列やタグ列など）。定数ではなく列である必要があります。
- `v1, v2, ...`: `column_to_filter` の 1 つ以上の定数値。`v1` が基準値です。

## 戻り値

`ARRAY<BIGINT>` 型の値を返します: `[count(v1), count(v1 - v2), ..., count(v1 - vn)]`。`v1, v2, ...` の各値が配列の 1 要素に対応します。

## 使用上の注意

- `column_to_filter` の値が同じすべての行の bitmap をまず結合（和集合）し、その後 `v1, v2, ...` の間で結果を計算します。
- `v1, v2, ...` のうち、一致する行がない値は空の bitmap として扱われます。
- 集計対象の行が 1 行もない場合は NULL を返します。

## 例

日ごとのアクティブユーザーを格納する集計テーブルを作成し、データを挿入します。

```SQL
CREATE TABLE `tbl` (
  `dt` date NULL,
  `user_id` bitmap BITMAP_UNION NULL
) ENGINE=OLAP
AGGREGATE KEY(`dt`)
DISTRIBUTED BY HASH(`dt`);

INSERT INTO `tbl` VALUES
('2020-10-01', bitmap_from_string('1,2,3,4,5')),
('2020-10-02', bitmap_from_string('2,3,4,6')),
('2020-10-03', bitmap_from_string('3,4,7'));
```

2020-10-01 のアクティブユーザー数と、そのうち 2020-10-02 と 2020-10-03 にアクティブではなかったユーザー数を計算します。

```plaintext
mysql> SELECT bitmap_difference_count_each_column(user_id, dt, '2020-10-01', '2020-10-02', '2020-10-03') FROM tbl;
+--------------------------------------------------------------------------------------------+
| bitmap_difference_count_each_column(user_id, dt, '2020-10-01', '2020-10-02', '2020-10-03') |
+--------------------------------------------------------------------------------------------+
| [5,2,3]                                                                                    |
+--------------------------------------------------------------------------------------------+
```

要素数のみを返す [intersect_count](./intersect_count.md) も参照してください。
