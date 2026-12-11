---
displayed_sidebar: docs
description: "ネイティブ GEOGRAPHY と GEOMETRY のオーバーロード、関数 ID、対応入力、実行時動作を示します。"
products: [oss, enterprise, cloud, anywhere]
---

# ネイティブ GEO 関数のオーバーロードマトリックス

このページでは、初期 GEO 関数セットで導入されたネイティブ `GEOGRAPHY` と `GEOMETRY` 関数のオーバーロード契約を定義します。関数 ID は FE から BE へのディスパッチに使用されます。オーバーロードは SQL 論理型で解決され、値のディスクリプタは実行時に別途検証されます。WKB バイトから球面または平面の意味を推測することはありません。

## 共通動作

- ネイティブのコンストラクタとシリアライザは、2 次元 OGC の 7 種類すべて（`POINT`、`LINESTRING`、`POLYGON`、`MULTIPOINT`、`MULTILINESTRING`、`MULTIPOLYGON`、`GEOMETRYCOLLECTION`）に対応します。型付き `EMPTY` と空の子要素にも対応します。
- 引数が `NULL` の場合は `NULL` を返します。不正な WKT/WKB または未対応のコンストラクタ引数に対しても、コンストラクタは `NULL` を返します。
- ネイティブ計算関数には XY 値と有効なディスクリプタが必要です。未対応のファミリ、次元、ディスクリプタは制御されたエラーになります。ただし、下表で `EMPTY` が `NULL` を返すと明記されている場合を除きます。
- `GEOGRAPHY` と `GEOMETRY` は異なる論理型です。型を混在させる呼び出しに対応するオーバーロードはなく、拒否されます。
- `GEOGRAPHY` は `OGC:CRS84`、球面エッジ、経度/緯度の座標順序、SRID 4326 を使用します。`GEOMETRY` は平面セマンティクスとディスクリプタ内の明示的な CRS を使用します。このマトリックスの関数は再投影を行いません。
- CRS の互換性を比較するときは、カスタム識別子を含めて ASCII 英字の大文字と小文字を区別しません。`scheme://...` または `urn:...` 形式の識別子は完全一致が必要です。`urn:` 接頭辞の認識では ASCII 英字の大文字と小文字を区別しません。メタデータと SQL 型の出力では元の表記を保持します。`EPSG:3857` と `epsg:3857` は互換性があります。`EPSG:03857` は別の CRS 識別子ですが、導出される SRID は同じ 3857 です。互換性は識別子で判定し、別名の展開や座標変換は行いません。

## コンストラクタ

| シグネチャ | 関数 ID | 戻り型 | 対応ファミリと次元 | CRS とディスクリプタの動作 |
| --- | ---: | --- | --- | --- |
| `ST_GeogFromText(VARCHAR wkt)` | 120020 | `GEOGRAPHY` | 2D の 7 ファミリすべてと `EMPTY` | ネイティブ `OGC:CRS84` 球面ディスクリプタと SRID 4326 を使用します。 |
| `ST_GeogFromText(VARCHAR wkt, INT srid)` | 120021 | `GEOGRAPHY` | 2D の 7 ファミリすべてと `EMPTY` | `srid` は 4326 である必要があります。 |
| `ST_GeomFromText(VARCHAR wkt, VARCHAR crs)` | 120022 | `GEOMETRY` | 2D の 7 ファミリすべてと `EMPTY` | `crs` は空でない文字列リテラルで、平面結果ディスクリプタになります。デフォルト CRS はありません。 |
| `ST_GeogFromWKB(VARBINARY wkb)` | 120030 | `GEOGRAPHY` | 2D の 7 ファミリすべてと `EMPTY`、両 WKB バイトオーダー | ネイティブ `OGC:CRS84` 球面ディスクリプタと SRID 4326 を使用します。EWKB は未対応です。 |
| `ST_GeogFromWKB(VARBINARY wkb, INT srid)` | 120031 | `GEOGRAPHY` | 2D の 7 ファミリすべてと `EMPTY`、両 WKB バイトオーダー | `srid` は 4326 である必要があります。EWKB は未対応です。 |
| `ST_GeomFromWKB(VARBINARY wkb, VARCHAR crs)` | 120032 | `GEOMETRY` | 2D の 7 ファミリすべてと `EMPTY`、両 WKB バイトオーダー | `crs` は空でない文字列リテラルで、平面結果ディスクリプタになります。EWKB と Z/M 座標は未対応です。 |

Geography 座標は対応する経度と緯度の範囲内である必要があります。Geometry コンストラクタは座標を再解釈せず、別の CRS に変換しません。[ST_GeogFromText](st_geogfromtext.md)、[ST_GeogFromWKB](st_geogfromwkb.md)、[ST_GeomFromText](st_geometryfromtext.md)、[ST_GeomFromWKB](st_geomfromwkb.md) を参照してください。

## シリアライザ

| シグネチャ | 関数 ID | 戻り型 | 動作 |
| --- | ---: | --- | --- |
| `ST_AsText(GEOGRAPHY value)` | 120040 | `VARCHAR` | 座標や入力ディスクリプタを変更せず WKT を出力します。 |
| `ST_AsText(GEOMETRY value)` | 120041 | `VARCHAR` | 座標や入力ディスクリプタを変更せず WKT を出力します。 |
| `ST_AsWKT(GEOGRAPHY value)` | 120050 | `VARCHAR` | ネイティブ `ST_AsText(GEOGRAPHY)` の別名です。 |
| `ST_AsWKT(GEOMETRY value)` | 120051 | `VARCHAR` | ネイティブ `ST_AsText(GEOMETRY)` の別名です。 |
| `ST_AsBinary(GEOGRAPHY value)` | 120060 | `VARBINARY` | WKB を出力します。論理型、CRS、エッジの意味は型メタデータのままで、EWKB には埋め込みません。 |
| `ST_AsBinary(GEOMETRY value)` | 120061 | `VARBINARY` | WKB を出力します。論理型と CRS は型メタデータのままで、EWKB には埋め込みません。 |
| `ST_AsWKB(GEOGRAPHY value)` | 120070 | `VARBINARY` | ネイティブ `ST_AsBinary(GEOGRAPHY)` の別名です。 |
| `ST_AsWKB(GEOMETRY value)` | 120071 | `VARBINARY` | ネイティブ `ST_AsBinary(GEOMETRY)` の別名です。 |

[ST_AsText と ST_AsWKT](st_astext.md)、[ST_AsBinary と ST_AsWKB](st_asbinary.md) を参照してください。

## 初期計算関数

| シグネチャ | 関数 ID | 戻り値と単位 | 対応する値 | `NULL`、`EMPTY`、ディスクリプタの動作 |
| --- | ---: | --- | --- | --- |
| `ST_X(GEOGRAPHY point)` | 120080 | `DOUBLE`、経度（度） | 空でない XY `POINT` | `NULL` は伝播します。`EMPTY`、非 `POINT`、未対応ディスクリプタはエラーです。 |
| `ST_X(GEOMETRY point)` | 120081 | `DOUBLE`、入力 CRS の単位 | 空でない XY `POINT` | `NULL` は伝播します。`EMPTY`、非 `POINT`、未対応ディスクリプタはエラーです。 |
| `ST_Y(GEOGRAPHY point)` | 120090 | `DOUBLE`、緯度（度） | 空でない XY `POINT` | `NULL` は伝播します。`EMPTY`、非 `POINT`、未対応ディスクリプタはエラーです。 |
| `ST_Y(GEOMETRY point)` | 120091 | `DOUBLE`、入力 CRS の単位 | 空でない XY `POINT` | `NULL` は伝播します。`EMPTY`、非 `POINT`、未対応ディスクリプタはエラーです。 |
| `ST_GeometryType(GEOGRAPHY value)` | 120170 | `VARCHAR` ファミリ名 | 対応するすべての XY ファミリ | `NULL` は伝播します。型付き `EMPTY` はファミリ名を保持します。未対応の次元またはディスクリプタはエラーです。 |
| `ST_GeometryType(GEOMETRY value)` | 120171 | `VARCHAR` ファミリ名 | 対応するすべての XY ファミリ | `NULL` は伝播します。型付き `EMPTY` はファミリ名を保持します。未対応の次元またはディスクリプタはエラーです。 |
| `ST_Distance(GEOGRAPHY lhs, GEOGRAPHY rhs)` | 120180 | `DOUBLE`、メートル | 球面 CRS84 契約の XY `POINT`/`POINT`、または `POINT` と `LINESTRING`/`MULTILINESTRING` | `NULL` または `EMPTY` は `NULL` です。未対応のファミリ、次元、ディスクリプタ、曖昧な対蹠線分はエラーです。 |
| `ST_Distance(GEOMETRY lhs, GEOMETRY rhs)` | 120181 | `DOUBLE`、入力 CRS の単位 | ディスクリプタが一致する XY `POINT`/`POINT`、または `POINT` と `LINESTRING`/`MULTILINESTRING` | `NULL` または `EMPTY` は `NULL` です。未対応のファミリ、次元、互換性のないディスクリプタはエラーです。 |
| `ST_DWithin(GEOGRAPHY lhs, GEOGRAPHY rhs, DOUBLE distance)` | 120230 | `BOOLEAN`、`distance` はメートル | XY `POINT` と `LINESTRING`/`MULTILINESTRING`（引数の順序は不問） | しきい値は等しい場合を含みます。`NULL` は伝播し、`EMPTY` は `false` です。しきい値は有限の非負値である必要があります。 |
| `ST_DWithin(GEOMETRY lhs, GEOMETRY rhs, DOUBLE distance)` | 120231 | `BOOLEAN`、`distance` は入力 CRS の単位 | ディスクリプタが一致する XY `POINT` と `LINESTRING`/`MULTILINESTRING`（引数の順序は不問） | しきい値は等しい場合を含みます。`NULL` は伝播し、`EMPTY` は `false` です。しきい値は有限の非負値である必要があります。 |

[ST_X](st_x.md)、[ST_Y](st_y.md)、[ST_GeometryType](st_geometrytype.md)、[ST_Distance](st_distance.md)、[ST_DWithin](st_dwithin.md) を参照してください。

## 包含関係の述語

| シグネチャ | 関数 ID | 境界の動作 |
| --- | ---: | --- |
| `ST_Contains(GEOGRAPHY polygon, GEOGRAPHY point)` | 120190 | 点がポリゴン内部にある場合のみ `true`。 |
| `ST_Contains(GEOMETRY polygon, GEOMETRY point)` | 120191 | 点がポリゴン内部にある場合のみ `true`。 |
| `ST_Within(GEOGRAPHY point, GEOGRAPHY polygon)` | 120200 | `ST_Contains` の逆で、境界を含みません。 |
| `ST_Within(GEOMETRY point, GEOMETRY polygon)` | 120201 | `ST_Contains` の逆で、境界を含みません。 |
| `ST_Covers(GEOGRAPHY polygon, GEOGRAPHY point)` | 120210 | 外周および内周の境界を含みます。 |
| `ST_Covers(GEOMETRY polygon, GEOMETRY point)` | 120211 | 外周および内周の境界を含みます。 |
| `ST_CoveredBy(GEOGRAPHY point, GEOGRAPHY polygon)` | 120220 | `ST_Covers` の逆で、境界を含みます。 |
| `ST_CoveredBy(GEOMETRY point, GEOMETRY polygon)` | 120221 | `ST_Covers` の逆で、境界を含みます。 |

これらのオーバーロードは、XY `POINT` と `POLYGON` または `MULTIPOLYGON` の組み合わせに対応します。`GEOGRAPHY` は球面 CRS84 エッジ、`GEOMETRY` は平面エッジで評価し、後者は一致するディスクリプタを必要とします。`NULL` は伝播し、`EMPTY` 入力は `false` を返します。未対応のファミリ、次元、ディスクリプタ、および `GEOGRAPHY`/`GEOMETRY` の混在呼び出しは拒否されます。[ST_Contains](st_contains.md)、[ST_Within](st_within.md)、[ST_Covers](st_covers.md)、[ST_CoveredBy](st_coveredby.md) を参照してください。

## 交差述語

| シグネチャ | 関数 ID | 境界の動作 |
| --- | ---: | --- |
| `ST_Intersects(GEOGRAPHY lhs, GEOGRAPHY rhs)` | 120240 | 球面上の重なり、包含、境界接触で `true` を返します。 |
| `ST_Intersects(GEOMETRY lhs, GEOMETRY rhs)` | 120241 | 平面上の重なり、包含、境界接触で `true` を返します。 |

これらのオーバーロードは XY `POLYGON` と `MULTIPOLYGON` をサポートします。`GEOMETRY` 入力には一致するディスクリプタが必要です。`NULL` は伝播し、`EMPTY` 入力は `false` を返します。未対応のファミリ、コレクション、ネイティブ論理型の混在は拒否されます。[ST_Intersects](st_intersects.md) を参照してください。

## 計測とプロパティ

| シグネチャ | 関数 ID | 結果と単位 | Family の動作 |
| --- | ---: | --- | --- |
| `ST_Area(GEOGRAPHY value)` | 120250 | `DOUBLE`、平方メートル | ポリゴン面積を再帰的に合計し、穴を減算し、低次元要素は 0。 |
| `ST_Area(GEOMETRY value)` | 120251 | `DOUBLE`、入力 CRS 単位の二乗 | ポリゴン面積を再帰的に合計し、穴を減算し、低次元要素は 0。 |
| `ST_Length(GEOGRAPHY value)` | 120260 | `DOUBLE`、メートル | 線の長さを再帰的に合計し、点とポリゴンは 0。 |
| `ST_Length(GEOMETRY value)` | 120261 | `DOUBLE`、入力 CRS 単位 | 線の長さを再帰的に合計し、点とポリゴンは 0。 |
| `ST_Perimeter(GEOGRAPHY value)` | 120270 | `DOUBLE`、メートル | ポリゴンの外側および内側リング長を再帰的に合計。 |
| `ST_Perimeter(GEOMETRY value)` | 120271 | `DOUBLE`、入力 CRS 単位 | ポリゴンの外側および内側リング長を再帰的に合計。 |
| `ST_Centroid(GEOGRAPHY value)` | 120280 | `GEOGRAPHY POINT`、同じ descriptor | 最も高い非空次元と球面サイズの重みを使用。 |
| `ST_Centroid(GEOMETRY value)` | 120281 | `GEOMETRY POINT`、同じ descriptor | 最も高い非空次元と平面サイズの重みを使用。 |
| `ST_IsValid(GEOGRAPHY value)` | 120290 | `BOOLEAN` | MultiPolygon の内部重なりを含む球面妥当性を使用。 |
| `ST_IsValid(GEOMETRY value)` | 120291 | `BOOLEAN` | 堅牢な平面トポロジ妥当性を使用。 |

すべての overload は 7 種類の XY OGC family を受け付け、必要に応じて `MULTI*` と `GEOMETRYCOLLECTION` を再帰処理します。`NULL` は伝播します。`EMPTY` に対して計測は 0、`ST_Centroid` は `POINT EMPTY`、`ST_IsValid` は `true` を返します。読み取り可能でもトポロジ的に無効な値は `ST_IsValid` だけが `false` を返し、計測と重心は拒否します。不正な WKB、未対応の次元または descriptor はエラーです。

球面ポリゴンのリングは向きに依存せず、小さい領域に正規化されます。1 個のリングで半球を超える領域は表現しません。[ST_Area](st_area.md)、[ST_Length](st_length.md)、[ST_Perimeter](st_perimeter.md)、[ST_Centroid](st_centroid.md)、[ST_IsValid](st_isvalid.md) を参照してください。
## CRS メタデータと座標変換

| シグネチャ | 関数 ID | 結果 | 動作 |
| --- | ---: | --- | --- |
| `ST_SRID(GEOMETRY value)` | 120300 | `INT` または `NULL` | descriptor の数値 EPSG 対応を読み取り、座標は変換しません。 |
| `ST_SetSRID(GEOMETRY value, INT constant)` | 120305 | `GEOMETRY`、ターゲット EPSG descriptor | メタデータのみ変更し、WKB と座標は保持します。 |
| `ST_Transform(GEOMETRY value, INT constant)` | 120310 | `GEOMETRY`、ターゲット EPSG descriptor | Web Mercator の数式で EPSG:4326 と EPSG:3857 の間の XY 座標を再投影します。 |

ターゲット SRID は FE が定数に畳み込める 4326 または 3857 に限ります。入力 CRS は EPSG:4326、EPSG:3857、または OGC:CRS84 です。`ST_Transform` は 7 種類の XY OGC family と collection を処理します。`NULL` は伝播し、`EMPTY` は空のままです。[ST_SRID](st_srid.md)、[ST_SetSRID](st_setsrid.md)、[ST_Transform](st_transform.md) を参照してください。

## レガシー互換性

ネイティブオーバーロードは、既存の `VARCHAR` 関数を再採番または置換しません。

| レガシーシグネチャ | 関数 ID |
| --- | ---: |
| `ST_X(VARCHAR)` | 120001 |
| `ST_Y(VARCHAR)` | 120002 |
| `ST_AsText(VARCHAR)` | 120004 |
| `ST_AsWKT(VARCHAR)` | 120005 |
| `ST_GeometryFromText(VARCHAR)` | 120006 |
| `ST_GeomFromText(VARCHAR)` | 120007 |
| `ST_Contains(VARCHAR, VARCHAR)` | 120014 |

## アップグレードと参照テストの契約

ローリングアップグレードでは、FE より先に BE をアップグレードしてください。ネイティブスカラー関数は通常の安定した関数 ID ディスパッチを使用し、独立した GEO バージョンゲートは導入しません。coverage のウィンドウレジストリについては後述します。新しい FE と古い BE の組み合わせは、サポートされるアップグレード順序ではありません。

この契約は、オーバーロード解決、戻り型、レガシー互換性、関数 ID を確認する FE analyzer テストと、各ネイティブ ID を確認する BE registry テストで検証されます。既存の BE 関数テストは、定数、Nullable、可変入力、`EMPTY`、不正入力、ファミリ、次元、CRS、ディスクリプタの動作を網羅します。

## ポリゴン overlay

互換性のある CRS を持つネイティブ XY ポリゴンとマルチポリゴンを処理します。4326 と 3857 はどちらも直交座標の意味を持ちます。NULL は NULL を返します。`ST_Union`、`ST_Difference`、`ST_SymDifference` は、成分が 1 つの場合は POLYGON、複数の場合は MULTIPOLYGON、空の場合は POLYGON EMPTY を返します。無効なトポロジーはエラーです。精度とリソース制限はリンク先に記載しています。

`ST_Intersection` は共有辺と孤立した接触点も保持します。面積がない場合は線または点のファミリ、複数の次元がある場合は GEOMETRYCOLLECTION を返します。より高い次元の結果に覆われる部分は重複して返しません。交差しない入力は POLYGON EMPTY を返します。

| Signature | Function ID | Reference |
| --- | ---: | --- |
| `ST_Intersection(GEOMETRY, GEOMETRY)` | 120341 | [ST_Intersection](st_intersection.md) |
| `ST_Union(GEOMETRY, GEOMETRY)` | 120351 | [ST_Union](st_union.md) |
| `ST_Difference(GEOMETRY, GEOMETRY)` | 120361 | [ST_Difference](st_difference.md) |
| `ST_SymDifference(GEOMETRY, GEOMETRY)` | 120371 | [ST_SymDifference](st_symdifference.md) |

## 直交座標バッファ

ネイティブ XY POINT、LINESTRING、POLYGON と各 MULTI 型に対応します。距離は入力 CRS 単位の有限な符号付き値です。丸い近似、NULL 伝播、多角形 EMPTY 結果を使用し、CRS を保持します。ST_Buffer は GEOGRAPHY、コレクション、Z/M、オプションをサポートしません。

| Signature | Function ID | Reference |
| --- | ---: | --- |
| `ST_Buffer(GEOMETRY, DOUBLE)` | 120401 | [ST_Buffer](st_buffer.md) |

## トポロジーを維持する簡略化

直交座標 XY のスカラージオメトリ。型、リング、接触、型付き EMPTY 子要素、CRS を維持します。許容値は入力座標単位です。GEOGRAPHY、Z/M、行をまたぐカバレッジ簡略化はサポートしません。

| Signature | Function ID | Reference |
| --- | ---: | --- |
| `ST_SimplifyPreserveTopology(GEOMETRY, DOUBLE)` | 120411 | [ST_SimplifyPreserveTopology](st_simplifypreservetopology.md) |

## H3 セル関数

ジオメトリ引数にはネイティブ XY CRS84 GEOGRAPHY が必要です。セル ID は符号付き BIGINT です。有効性、NULL/EMPTY、近似フィル、制限については [H3 関数](h3-functions.md) を参照してください。

| Signature | Function ID | Result |
| --- | ---: | --- |
| `H3_FromGeo(GEOGRAPHY, INT)` | 120500 | `BIGINT` |
| `H3_GridDisk(BIGINT, INT)` | 120501 | `ARRAY<BIGINT>` |
| `H3_ToParent(BIGINT, INT)` | 120502 | `BIGINT` |
| `H3_ToChildren(BIGINT, INT)` | 120503 | `ARRAY<BIGINT>` |
| `H3_Resolution(BIGINT)` | 120504 | `INT` |
| `H3_ToBoundary(BIGINT)` | 120505 | `GEOGRAPHY` |
| `H3_PolygonToCells(GEOGRAPHY, INT)` | 120506 | `ARRAY<BIGINT>` |

## 共同 coverage 簡略化（ウィンドウ）

両 overload はパーティション全体を共同処理し、元の型と CRS を維持する XY GEOMETRY を各行に返します。引数は折り畳み可能なプラン定数で、OVER が必須です。内部 ORDER BY、明示 frame、通常の集約は未サポートです。トポロジー、NULL/EMPTY、許容値と資源制限は [ST_CoverageSimplify](st_coveragesimplify.md) を参照してください。

| シグネチャ | 戻り値 |
| --- | --- |
| `ST_CoverageSimplify(GEOMETRY, DOUBLE) OVER (...)` | `GEOMETRY` |
| `ST_CoverageSimplify(GEOMETRY, DOUBLE, BOOLEAN) OVER (...)` | `GEOMETRY` |

GEOGRAPHY overload は未登録です。BE は名前と論理引数/結果型によってウィンドウレジストリで解決します。BE を FE より先にアップグレードしてください。
