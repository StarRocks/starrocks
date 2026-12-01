---
displayed_sidebar: docs
sidebar_position: 53
description: "ネイティブ平面ポリゴンのウィンドウパーティションを共同で簡略化し、coverage のトポロジーを維持します。"
products: [oss, enterprise, cloud, anywhere]
---

# ST_CoverageSimplify

辺が一致するネイティブ Cartesian XY ポリゴンを、ウィンドウパーティション全体で共同簡略化します。共有辺を同時に処理するため、隣接する行の境界が一致します。結果は元の行と CRS を維持します。各ジオメトリを独立に処理するスカラー [ST_SimplifyPreserveTopology](st_simplifypreservetopology.md) とは異なります。

## 構文

```SQL
ST_CoverageSimplify(GEOMETRY geom, DOUBLE tolerance)
    OVER (PARTITION BY coverage_id)
ST_CoverageSimplify(GEOMETRY geom, DOUBLE tolerance, BOOLEAN simplify_boundary)
    OVER (PARTITION BY coverage_id)
```

`OVER ()` はすべての入力行を一つのパーティションとします。chunk 境界を越えてパーティション全体を処理します。OVER 内の ORDER BY、明示的な window frame、DISTINCT、IGNORE NULLS、RESPECT NULLS、分析実行 hint は未サポートです。外側の ORDER BY は使用できます。スカラー、配列、通常の集約 overload はありません。

## パラメータと入力

両パラメータは折り畳み可能なプラン定数である必要があります。許容値は有限かつ非負で、その二乗も有限 DOUBLE で表現可能でなければなりません。2 引数形式では `simplify_boundary = true` です。明示的な NULL にデフォルト値は適用されません。

許容値は有効三角形面積の平方根に関連する、面積ベースの Visvalingam–Whyatt パラメータです。入力の座標単位を使用し、EPSG:4326 は Cartesian 度、EPSG:3857 は投影メートルです。地表の測地距離ではありません。再投影、スナップ、座標の制限は行いません。Hausdorff/最大距離、面積不変、最大の頂点削減、PostGIS と同一の結果は保証しません。

`true` は共有辺と外側の境界を簡略化します。`false` は共有内部辺だけを簡略化し、外側の境界、隙間、未充填の穴の辺を維持します。他のメンバーに充填された穴は共有内部境界です。

同じ平面 GEOMETRY CRS descriptor を持つ POLYGON/MULTIPOLYGON のみを受け付けます。非空ポリゴンの内部は重ならず、共有辺の頂点は一致する必要があります。隙間は許可されます（`gapWidth = 0`）。この関数は入力が有効な coverage かどうかを検証しません。不正な入力では出力にアーティファクトが生じる場合があり、有効な coverage になる保証はありません。修復、union、自動 noding は行いません。GEOGRAPHY、POINT、LINESTRING、GEOMETRYCOLLECTION、Z/M は未サポートです。UNKNOWN/MIXED 次元メタデータは、実際の値が XY 検証を通った場合にのみ許可されます。

## 結果とエラー

入力 CRS のネイティブ XY WKB GEOMETRY を各入力行に返します。有効な coverage では、POLYGON/MULTIPOLYGON の型、メンバー順序、穴、環の向き、接触点、接合点、共有辺を維持します。単一メンバーの MULTIPOLYGON も MULTIPOLYGON のままです。行は位置で対応付け、同じジオメトリを重複排除しません。

- NULL ジオメトリは計算から除外され、元の位置に NULL を返します。
- POLYGON/MULTIPOLYGON EMPTY は型と位置を維持します。
- 許容値または明示的な境界パラメータが NULL の場合、カーネルを実行せず全行に NULL を返します。型と定数チェックは実施します。
- 許容値ゼロでも入力の構造チェックを行い、重複閉合座標を含む元の WKB を返します。
- 空入力や全 NULL/EMPTY でもパラメータを検証します。不正な WKB、構造が不正な環、未サポートの descriptor/次元、資源制限超過はパーティション結果の公開前にエラーとなります。

## 資源管理

ウィンドウ演算子とカバレッジカーネルが使用するメモリは StarRocks のクエリメモリ管理で計上されます。パーティションごとのサイズ上限はありません。カバレッジカーネル自体はクエリのキャンセルやクエリメモリ制限を確認しません。これらの確認はカーネル外のウィンドウ演算子で行われるため、カーネル実行中のパーティションは中断されません。入力の到着中に評価されるパーティションでは、メモリ割り当てがクエリメモリ制限を超えるとメモリ制限エラーになります。全入力の到着後に評価される最後のパーティションは、カーネル実行中にクエリメモリ制限を確認しません。ネイティブ WKB の構造上の境界と整数範囲チェックは引き続き適用されます。エラー時に部分的なパーティション結果は公開しません。固定のキャンセル遅延や実行時間は保証しません。

## 例

```SQL
WITH districts AS (
    SELECT 1 AS district_id, 7 AS coverage_id,
           'POLYGON ((0 0,0 8,4 8,4.1 6,3.8 4,4.2 2,4 0,0 0))' AS wkt
    UNION ALL
    SELECT 2, 7, 'POLYGON ((4 0,4.2 2,3.8 4,4.1 6,4 8,8 8,8 0,4 0))'
)
SELECT district_id,
       ST_AsText(ST_CoverageSimplify(ST_GeomFromText(wkt, 'EPSG:3857'), 1, false)
                 OVER (PARTITION BY coverage_id)) AS simplified
FROM districts ORDER BY district_id;
-- 1  POLYGON ((0 0, 0 8, 4 8, 4 0, 0 0))
-- 2  POLYGON ((4 0, 4 8, 8 8, 8 0, 4 0))

SELECT ST_AsText(ST_CoverageSimplify(
    ST_GeomFromText('MULTIPOLYGON EMPTY', 'EPSG:4326'), 1) OVER ());
-- MULTIPOLYGON EMPTY

SELECT ST_AsText(ST_CoverageSimplify(
    ST_GeomFromText('POLYGON EMPTY', 'EPSG:3857'), 0, NULL) OVER ());
-- NULL
```
