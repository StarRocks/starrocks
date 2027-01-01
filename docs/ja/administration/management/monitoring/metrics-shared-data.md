---
displayed_sidebar: docs
description: "StarRocks の共有データクラスタ用に Shared-data Dashboard と Starlet Dashboard の監視メトリクスを提供します。"
sidebar_position: 30
products: [oss, enterprise, cloud, anywhere]
---

# 共有データクラスタの監視メトリクス

StarRocks は、共有データクラスタ用に 2 つのダッシュボードテンプレートを提供しています。

- [Shared-data Dashboard](#shared-data-dashboard)
- [Starlet Dashboard](#starlet-dashboard)

## Shared-data Dashboard

Shared-data Dashboard には、次のカテゴリの監視メトリクスが含まれています。

- [Publish Version](#publish-version)
- [Metadata](#metadata)
- [Metacache](#metacache)
- [Vacuum](#vacuum)
- [Loading](#loading)

### Publish Version

#### Latency / QPS

- 説明: Public Version タスクの分位数レイテンシー、平均レイテンシー、および QPS。

#### Queued Tasks

- 説明: キュー内の Public Version タスクの数。

#### Publish 不要ファイルのキャッシュ排除

以下はプロセス存続期間中の bvar Counter です。単位はファイル、ラベルはありません。`lake_drop_garbage_file_cache_on_publish` に適用し、レプリケーションバッチは除外します。

| Counter | 意味 |
| --- | --- |
| `lake_garbage_cache_drop_files` | 成功したローカルキャッシュ排除呼び出し数。 |
| `lake_garbage_cache_drop_failed` | 呼び出しまたはファイルシステム作成に失敗したファイル数。NotFound は除外し、再試行しません。 |
| `lake_garbage_cache_drop_skipped_shared` | 共有・バンドルの可能性により除外した重複排除済み候補数。 |
| `lake_garbage_cache_drop_skipped_live` | 最終的な参照中ファイルの安全フィルターが除外した重複排除済み候補数。期待値は常に **0**。非ゼロは不要ファイル生成の不整合を示し、安全でない排除の実行を示すものではありません。 |
| `lake_garbage_cache_drop_rejected` | バックグラウンドタスクの投入失敗で除外したファイル数。 |

NotFound は成功にも失敗にも加算しません。候補は publish ごとに重複排除し、参照中ファイルのフィルターを共有より優先します。オブジェクトストレージの削除数ではありません。キュー・実行中タスクのメトリクスはファイル削除と共用します。

### Metadata

#### Get Tablet Metadata

- 説明: Get Tablet Metadata タスクの分位数レイテンシー、平均レイテンシー、および QPS。

#### Put Tablet Metadata

- 説明: Put Tablet Metadata タスクの分位数レイテンシー、平均レイテンシー、および QPS。

#### Get Txn Log

- 説明: Get Txn Log タスクの分位数レイテンシー、平均レイテンシー、および QPS。

#### Put Txn Log

- 説明: Put Txn Log タスクの分位数レイテンシー、平均レイテンシー、および QPS。

### Metacache

#### Metacache Usage

- 説明: Metacache の利用率。

#### Delvec Cache Miss Per Minute

- 説明: Delvec Cache における 1 分あたりのキャッシュミスの数。

#### Metadata Cache Miss Per Minute

- 説明: Metadata Cache における 1 分あたりのキャッシュミスの数。

#### Txn Log Cache Miss Per Minute

- 説明: Txn Log Cache における 1 分あたりのキャッシュミスの数。

#### Segment Cache Miss Per Minute

- 説明: Segment Cache における 1 分あたりのキャッシュミスの数。

#### Metacache Adjustment Evictions

- 説明: メモリ逼迫時に容量が引き下げられたことで、Tablet メタデータキャッシュと Segment メタデータキャッシュから追い出されたエントリの累積バイト数（BE 設定項目 `lake_tablet_metadata_cache_min_limit` を参照）。キャッシュが満杯になったときの通常の追い出しは含まれません。BE または CN の起動時に 0 から数え始めます。bvar: `lake_metacache_adjust_evicted_bytes`。
- 導入バージョン: v4.2.1

### Vacuum

#### Vacuum Deletes

- 説明: Vacuum Deletes タスクの分位数レイテンシー、平均レイテンシー、および QPS。

#### Errors

- 説明: 失敗した Vacuum Deletes 操作の数。

### Loading

#### Queue Size

- 説明: BE Async Delta Writer のキューサイズ。

## Starlet Dashboard

Starlet Dashboard には、次のカテゴリの監視メトリクスが含まれています。

- [FSLIB READ IO METRICS](#fslib-read-io-metrics)
- [FSLIB WRITE IO METRICS](#fslib-write-io-metrics)
- [S3 IO METRICS](#s3-io-metrics)
- [FSLIB CACHE METRICS](#fslib-cache-metrics)
- [FSLIB FS METRICS](#fslib-fs-metrics)

### FSLIB READ IO METRICS

#### fslib read io_latency (quantile)

- タイプ: ヒストグラム
- 説明: S3 読み取りの分位数レイテンシー。

#### fslib read io_latency (average)

- タイプ: カウンター
- 説明: S3 読み取りの平均レイテンシー。

#### fslib total read data

- タイプ: カウンター
- 説明: S3 読み取りのデータ総サイズ。

#### fslib read iosize (quantile)

- タイプ: ヒストグラム
- 説明: S3 読み取りの分位数 I/O サイズ。

#### fslib read iosize (average)

- タイプ: カウンター
- 説明: S3 読み取りの平均 I/O サイズ。

#### fslib read throughput

- タイプ: カウンター
- 説明: S3 読み取りの 1 秒あたりの I/O スループット。

#### fslib read iops

- タイプ: カウンター
- 説明: S3 読み取りの 1 秒あたりの I/O 操作数。

### FSLIB WRITE IO METRICS

#### fslib write io_latency (quantile)

- タイプ: ヒストグラム
- 説明: アプリケーション書き込みの分位数レイテンシー。この値は、バッファに書き込まれたデータのみを監視するため、低く見える場合があります。

#### fslib write io_latency (average)

- タイプ: カウンター
- 説明: アプリケーション書き込みの平均レイテンシー。この値は、バッファに書き込まれたデータのみを監視するため、低く見える場合があります。

#### fslib total write data

- タイプ: カウンター
- 説明: アプリケーション書き込みのデータ総サイズ。

#### fslib write iosize (quantile)

- タイプ: ヒストグラム
- 説明: アプリケーション書き込みの分位数 I/O サイズ。

#### fslib write iosize (average)

- タイプ: カウンター
- 説明: アプリケーション書き込みの平均 I/O サイズ。

#### fslib write throughput

- タイプ: カウンター
- 説明: アプリケーション書き込みの 1 秒あたりの I/O スループット。

### S3 IO METRICS

#### fslib s3 single upload iops

- タイプ: カウンター
- 説明: S3 Put Object の 1 秒あたりの呼び出し回数。

#### fslib s3 single upload iosize (quantile)

- タイプ: ヒストグラム
- 説明: S3 Put Object の分位数 I/O サイズ。

#### fslib s3 single upload latency (quantile)

- タイプ: ヒストグラム
- 説明: S3 Put Object の分位数レイテンシー。

#### fslib s3 multi upload iops

- タイプ: カウンター
- 説明: S3 Multi Upload Object の 1 秒あたりの呼び出し回数。

#### fslib s3 multi upload iosize (quantile)

- タイプ: ヒストグラム
- 説明: S3 Multi Upload Object の分位数 I/O サイズ。

#### fslib s3 multi upload latency (quantile)

- タイプ: ヒストグラム
- 説明: S3 Multi Upload Object の分位数レイテンシー。

#### fslib s3 complete multi upload latency (quantile)

- タイプ: ヒストグラム
- 説明: S3 Complete Multi Upload Object の分位数レイテンシー。

### FSLIB CACHE METRICS

#### fslib cache hit ratio

- タイプ: カウンター
- 説明: キャッシュヒット率。

#### fslib cache hits/misses

- タイプ: カウンター
- 説明: 1 秒あたりのキャッシュヒット/ミスの数。

### FSLIB FS METRICS

#### fslib alive fs instances count

- タイプ: ゲージ
- 説明: 稼働中のファイルシステムインスタンスの数。

#### fslib open files

- タイプ: カウンター
- 説明: 開かれたファイルの累積数。

#### fslib create files

- タイプ: カウンター
- 説明: 1 秒あたりに作成されるファイルの平均数。

#### filesystem meta operations

- タイプ: カウンター
- 説明: 1 秒あたりのディレクトリリスト操作の平均数。

#### fslib async caches

- タイプ: カウンター
- 説明: 非同期キャッシュ内のファイルの累積数。

#### fslib create files (TOTAL)

- タイプ: カウンター
- 説明: 作成されたファイルの累積数。

#### fslib async tasks

- タイプ: カウンター
- 説明: キュー内の非同期タスクの累積数。
