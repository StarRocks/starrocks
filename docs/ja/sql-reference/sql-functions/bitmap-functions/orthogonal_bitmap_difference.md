---
displayed_sidebar: docs
description: "ディメンション列の基準値に対応する bitmap から、指定したすべての値の bitmap の共通部分を差し引いた結果を返します。"
products: [oss, enterprise, cloud, anywhere]
---

# orthogonal_bitmap_difference

基準値 `v1` の bitmap のうち、指定したすべての値の bitmap の共通部分に含まれない要素を返します。基準値の下に現れるが、他の指定値すべての下には現れないユーザー（たとえば初日にアクティブだったが、その後の毎日はアクティブではなかったユーザー）を取得するのに使用します。

## 構文

```Haskell
BITMAP ORTHOGONAL_BITMAP_DIFFERENCE(bitmap_column, column_to_filter, v1[, v2, ...])
```

## パラメータ

- `bitmap_column`: 計算対象の BITMAP 列。
- `column_to_filter`: bitmap を選択するためのディメンション列（日付列やタグ列など）。定数ではなく列である必要があります。
- `v1, v2, ...`: `column_to_filter` の 1 つ以上の定数値。`v1` が基準値です。

## 戻り値

BITMAP 型の値を返します: `bitmap(v1) - (bitmap(v1) & bitmap(v2) & ... & bitmap(vn))`。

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

2020-10-01 にアクティブだったが、3 日間すべてはアクティブではなかったユーザーを取得します。

```plaintext
mysql> SELECT bitmap_to_string(orthogonal_bitmap_difference(user_id, dt, '2020-10-01', '2020-10-02', '2020-10-03')) FROM tbl;
+-------------------------------------------------------------------------------------------------------+
| bitmap_to_string(orthogonal_bitmap_difference(user_id, dt, '2020-10-01', '2020-10-02', '2020-10-03')) |
+-------------------------------------------------------------------------------------------------------+
| 1,2,5                                                                                                 |
+-------------------------------------------------------------------------------------------------------+
```

### 大規模データの場合

GROUP BY 句がない場合、この関数は各フィルタ値の完全な bitmap を 1 つのノードで結合してから結果を計算するため、bitmap が非常に大きい場合はそのノードがボトルネックになる可能性があります。各ユーザー ID がちょうど 1 つのバケットに属し（たとえば `uid_bucket` がユーザー ID から算出される）、テーブルがそのバケット列で分散されている場合は、バケットごとに結果を計算し、各バケットの結果の和集合を取ります。分散列でグループ化すると、内側の集計は各バケット上でローカルに実行されます。各バケットの結果は重複しないため、その和集合はテーブル全体で計算した結果と同じになります。

```SQL
CREATE TABLE `tbl_bucket` (
  `uid_bucket` int NULL,
  `dt` date NULL,
  `user_id` bitmap BITMAP_UNION NULL
) ENGINE=OLAP
AGGREGATE KEY(`uid_bucket`, `dt`)
DISTRIBUTED BY HASH(`uid_bucket`);

SELECT bitmap_union(b)
FROM (
    SELECT orthogonal_bitmap_difference(user_id, dt, '2020-10-01', '2020-10-02', '2020-10-03') AS b
    FROM tbl_bucket
    GROUP BY uid_bucket
) t;
```

要素数のみを返す [intersect_count](./intersect_count.md) も参照してください。
