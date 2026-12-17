---
displayed_sidebar: docs
description: "ALTER SYSTEM は、クラスタ内の FE、BE、CN、Broker ノード、およびメタデータスナップショットを管理します。"
products: [oss, enterprise, cloud, anywhere]
---

# ALTER SYSTEM

## 説明

クラスタ内の FE、BE、CN、Broker ノード、およびメタデータスナップショットを管理します。

> **注意**
>
> この操作を実行する権限を持つのは `cluster_admin` ロールのみです。

## 構文とパラメータ

### FE

- Follower FE を追加します。

  ```SQL
  ALTER SYSTEM ADD FOLLOWER "<fe_host>:<edit_log_port>"
  ```

  新しい Follower FE のステータスは `SHOW PROC '/frontends'\G` を実行して確認できます。

- Follower FE を削除します。

  ```SQL
  ALTER SYSTEM DROP FOLLOWER "<fe_host>:<edit_log_port>"
  ```

- Observer FE を追加します。

  ```SQL
  ALTER SYSTEM ADD OBSERVER "<fe_host>:<edit_log_port>"
  ```

  新しい Observer FE のステータスは `SHOW PROC '/frontends'\G` を実行して確認できます。

- Observer FE を削除します。

  ```SQL
  ALTER SYSTEM DROP OBSERVER "<fe_host>:<edit_log_port>"
  ```

- Leader ロールを別の Follower FE にグレースフルに引き継ぎます（プロセスを再起動せず、その場で降格）。

  ```SQL
  ALTER SYSTEM TRANSFER LEADER TO "<fe_host>:<edit_log_port>" [FORCE]
  ```

  ターゲットは稼働中の Follower FE である必要があります。このステートメントは現在の Leader FE 上で実行され、Leader ロールをターゲットの Follower に引き継ぎます。その後、元の Leader は再起動せずにその場で Follower に降格します。新しい Leader は `SHOW PROC '/frontends'\G` で確認できます。`FORCE` を指定すると、BDBJE レイヤーで既に進行中の Leader 切り替えを置き換えます。`FORCE` を指定しない場合、そのような切り替えが進行中であればこのステートメントは失敗します。並行して実行された `TRANSFER LEADER` ステートメントは Leader 上で直列に実行されます。待機中のステートメントは前のステートメントの完了を待ち、実行の順番が来た時点でこの FE が既に Leader でなければエラーを返します（2 回目の切り替えは発生しません）。

  失敗時のセマンティクス：切り替え自体が失敗した場合（例：ターゲットが内部の 30 秒ウィンドウ内に追いつけない、またはクラスタメンバーシップが未確定の場合）、ステートメントはエラーを返し、現在の Leader は変更されません（安全な結果であり、再試行できます）。切り替えが成功しても、元の Leader が `leader_demotion_drain_timeout_sec` 以内に処理中の作業を排出できない場合、元の Leader プロセスは終了して Follower として再起動します。新しい Leader には影響しません。

  共有データ（shared-data）クラスタではこのステートメントはサポートされておらず、エラーを返します。共有データモードでリーダーシップを移すには、現在の Leader FE を再起動して選挙をトリガーしてください。

| **パラメータ**      | **必須** | **説明**                                                     |
| ------------------ | ------------ | ------------------------------------------------------------------- |
| fe_host            | はい          | FE インスタンスのホスト名または IP アドレス。インスタンスに複数の IP アドレスがある場合は、設定項目 `priority_networks` の値を使用します。 |
| edit_log_port      | はい          | FE ノードの BDB JE 通信ポート。デフォルト: `9010`。          |
| FORCE              | いいえ        | BDBJE レイヤーで既に進行中の Leader 切り替えを置き換えます。指定しない場合、そのような切り替えが進行中であればステートメントは失敗します。並行する `TRANSFER LEADER` ステートメントは直列に実行されるため `FORCE` は不要です。 |

### BE

- BE ノードを追加します。

  ```SQL
  ALTER SYSTEM ADD BACKEND "<be_host>:<heartbeat_service_port>"[, ...]
  ```

  新しい BE のステータスは [SHOW BACKENDS](SHOW_BACKENDS.md) を実行して確認できます。

- BE ノードを削除します。

  > **注意**
  >
  > `FORCE` を指定しない場合、単一レプリカテーブルのタブレットを格納している BE ノードは削除できません。`FORCE` を指定すると、このチェックを行わずに BE ノードを削除します。その BE ノード上の単一レプリカテーブルのタブレットは失われる可能性があります。

  ```SQL
  ALTER SYSTEM DROP BACKEND "<be_host>:<heartbeat_service_port>"[, ...] [FORCE]
  ```

- BE ノードを退役させます。

  ```SQL
  ALTER SYSTEM DECOMMISSION BACKEND "<be_host>:<heartbeat_service_port>"[, ...]
  ```

  BE ノードを削除するのとは異なり、退役は安全に削除することを意味します。これは非同期操作です。BE が退役されると、BE 上のデータはまず他の BE に移行され、その後クラスタから削除されます。データ移行中にデータロードやクエリは影響を受けません。操作が成功したかどうかは [SHOW BACKENDS](SHOW_BACKENDS.md) を使用して確認できます。操作が成功した場合、退役された BE は返されません。操作が失敗した場合、BE はまだオンラインのままです。[CANCEL DECOMMISSION](CANCEL_DECOMMISSION.md) を使用して手動で操作をキャンセルできます。

  共有データクラスタでは、BE の退役は CN の退役と同じ動作になります。詳細は CN のセクションを参照してください。データは移行されず、BE がクラスタから自動的に削除されることもありません。

| **パラメータ**          | **必須** | **説明**                                                                            |
| ---------------------- | ------------ | ------------------------------------------------------------------------------------------ |
| be_host                | はい          | BE インスタンスのホスト名または IP アドレス。インスタンスに複数の IP アドレスがある場合は、設定項目 `priority_networks` の値を使用します。|
| heartbeat_service_port | はい          | BE ハートビートサービスポート。BE はこのポートを使用して FE からのハートビートを受信します。デフォルト: `9050`。|

### CN

- CN ノードを追加します。

  ```SQL
  ALTER SYSTEM ADD COMPUTE NODE "<cn_host>:<heartbeat_service_port>"[, ...]
  ```

  新しい CN のステータスは [SHOW COMPUTE NODES](SHOW_COMPUTE_NODES.md) を実行して確認できます。

- CN ノードを削除します。

  ```SQL
  ALTER SYSTEM DROP COMPUTE NODE "<cn_host>:<heartbeat_service_port>"[, ...] [FORCE]
  ```

  共有データクラスタでは、退役中の CN のタブレットがまだすべて他の CN に引き継がれていない場合、または完了していない処理が残っている場合、その CN を削除しようとするとエラーが返されます。エラーには、まだ引き継がれていないタブレットの数と CN に残っている処理が表示されます。[SHOW COMPUTE NODES](SHOW_COMPUTE_NODES.md) の出力の `DecommissionStatus` が `DRAINED` になってから CN を削除してください。`DecommissionStatus` が `DRAIN_TIMEOUT` の CN、つまり FE 設定項目 `decommission_max_drain_time_sec` より長く退役中の CN も、`FORCE` なしで削除できます。その CN でまだ実行中のクエリとロードは失敗し、まだ引き継がれていないタブレットは、引き継ぐ CN にキャッシュデータがありません。`FORCE` を指定すると、CN はステータスにかかわらず直ちに削除され、同じ結果になります。

- CN ノードを退役させます。この操作は共有データクラスタでのみサポートされます。

  ```SQL
  ALTER SYSTEM DECOMMISSION COMPUTE NODE "<cn_host>:<heartbeat_service_port>"[, ...]
  [TO "<cn_host>:<heartbeat_service_port>"[, ...]]
  [EXCLUDE "<cn_host>:<heartbeat_service_port>"[, ...]]
  ```

  退役中の CN のタブレットは、バックグラウンドで数回に分けて同じウェアハウス内の他の CN に引き継がれます。他の CN の準備ができるまでは退役中の CN がそのタブレットを担当し続けるため、これらのタブレットに対するクエリとロードは中断されません。外部テーブルへのクエリなど、タブレットに結び付かない処理は、その CN に送られなくなります。

  - `TO`：タブレットをこれらの CN にのみ引き継ぎます。これらの CN は稼働中で、退役中でない必要があります。退役中の CN が削除されるか、その退役がキャンセルされるまで、`TO` の CN には、退役中の CN から引き継ぐタブレット以外の新しいタブレットは割り当てられません。
  - `EXCLUDE`：タブレットをこれらの CN には引き継ぎません。

  `TO` と `EXCLUDE` の CN は、退役させる CN と同じウェアハウス内にある必要があり、退役させる CN 自身は指定できず、両方のリストに同時に指定することもできません。すでに退役中の CN に対して `TO` または `EXCLUDE` を指定してステートメントを実行すると、その CN のリストが置き換えられます。

  `TO` を指定しない場合、この操作には、同じウェアハウス内に、稼働中で、退役中でなく、`EXCLUDE` に含まれていない CN が他に少なくとも 1 つ必要です。そうでない場合はエラーが返されます。`TO` を指定した場合は `TO` の CN が引き継ぐため、他の CN は必要ありません。

  CN は自動的には削除されず、その CN 上のキャッシュデータも保持されます。進行状況は [SHOW COMPUTE NODES](SHOW_COMPUTE_NODES.md) で確認できます。CN のタブレットが他の CN に引き継がれている間、または CN に完了していない処理が残っている間は `DecommissionStatus` が `DRAINING` で、すべてのタブレットが引き継がれ、処理がなくなると `DRAINED` になります。`DRAINED` になってから CN を停止または削除してください。デフォルトでは、システムは CN のドレインを時間制限なしで待ちます。FE 設定項目 `decommission_max_drain_time_sec` が `0` より大きい値に設定されていて、退役の開始からその秒数が経過しても CN がドレインされていない場合、`DecommissionStatus` は `DRAIN_TIMEOUT` になり、CN を `FORCE` なしで削除できます。その場合でも、システムが CN を自動的に削除すること、CN 上の処理をキャンセルすること、タブレットの引き継ぎを停止することはありません。SHOW COMPUTE NODES の `NumPendingTablets` などの列で、その時点で CN を削除すると何が失われるかを確認できます。[CANCEL DECOMMISSION](CANCEL_DECOMMISSION.md) を使用して操作をキャンセルでき、キャンセル後は引き継ぎが停止し、CN は通常の CN に戻ります。

  ウェアハウス内の CN を 1 つずつ置き換え、新しい CN それぞれに古い CN ちょうど 1 つ分のタブレットを引き継がせるには、古い CN ごとに次の手順を繰り返します。

  ```SQL
  -- 新しい CN を追加します。
  ALTER SYSTEM ADD COMPUTE NODE "n1:9050";
  -- 新しい CN が稼働状態になったら、古い CN をその CN に退役させます。
  ALTER SYSTEM DECOMMISSION COMPUTE NODE "cn1:9050" TO "n1:9050";
  -- SHOW COMPUTE NODES で cn1 の DecommissionStatus が DRAINED になったら、古い CN を削除します。
  ALTER SYSTEM DROP COMPUTE NODE "cn1:9050";
  ```

  ウェアハウスをスケールインするには、削除するすべての CN を 1 つのステートメントで退役させ、タブレットが残る CN にのみ引き継がれるようにしてから、ドレインされた CN を順に削除します。

  ```SQL
  ALTER SYSTEM DECOMMISSION COMPUTE NODE "cn5:9050", "cn6:9050", "cn7:9050", "cn8:9050";
  -- SHOW COMPUTE NODES で CN の DecommissionStatus が DRAINED になったら、その CN を削除します。
  ALTER SYSTEM DROP COMPUTE NODE "cn5:9050";
  ```

| **パラメータ**          | **必須** | **説明**                                                                            |
| ---------------------- | ------------ | ------------------------------------------------------------------------------------------ |
| cn_host                | はい          | CN インスタンスのホスト名または IP アドレス。インスタンスに複数の IP アドレスがある場合は、設定項目 `priority_networks` の値を使用します。|
| heartbeat_service_port | はい          | CN ハートビートサービスポート。CN はこのポートを使用して FE からのハートビートを受信します。デフォルト: `9050`。|

### Broker

- Broker ノードを追加します。Broker ノードを使用して、HDFS やクラウドストレージから StarRocks にデータをロードできます。詳細は [Loading](../../../../loading/loading_introduction/loading_introduction.mdx) を参照してください。

  ```SQL
  ALTER SYSTEM ADD BROKER <broker_name> "<broker_host>:<broker_ipc_port>"[, ...]
  ```

  1 つの SQL で複数の Broker ノードを追加できます。各 `<broker_host>:<broker_ipc_port>` ペアは 1 つの Broker ノードを表し、共通の `broker_name` を共有します。新しい Broker ノードのステータスは [SHOW BROKER](SHOW_BROKER.md) を実行して確認できます。

- Broker ノードを削除します。

> **注意**
>
> Broker ノードを削除すると、現在その上で実行中のタスクが終了します。

  - 同じ `broker_name` を持つ 1 つまたは複数の Broker ノードを削除します。

    ```SQL
    ALTER SYSTEM DROP BROKER <broker_name> "<broker_host>:<broker_ipc_port>"[, ...]
    ```

  - 同じ `broker_name` を持つすべての Broker ノードを削除します。

    ```SQL
    ALTER SYSTEM DROP ALL BROKER <broker_name>
    ```

| **パラメータ**   | **必須** | **説明**                                                              |
| --------------- | ------------ | ---------------------------------------------------------------------------- |
| broker_name     | はい          | Broker ノードの名前。複数の Broker ノードが同じ名前を使用できます。 |
| broker_host     | はい          | Broker インスタンスのホスト名または IP アドレス。インスタンスに複数の IP アドレスがある場合は、設定項目 `priority_networks` の値を使用します。|
| broker_ipc_port | はい          | Broker ノードの Thrift サーバーポート。Broker ノードはこれを使用して FE または BE からのリクエストを受信します。デフォルト: `8000`。 |

### イメージの作成

イメージファイルを作成します。イメージファイルは FE メタデータのスナップショットです。

```SQL
ALTER SYSTEM CREATE IMAGE
```

イメージの作成は Leader FE でトリガーされる非同期操作です。操作の開始時刻と終了時刻は FE ログファイル **fe.log** で確認できます。Leader FE の **fe.log** にある `triggering a new checkpoint manually...` のようなログはイメージ作成が開始されたことを示し、`finished save image...` のようなログはイメージが作成されたことを示します。v3.4.0 以降、Leader FE はイメージを作成するチェックポイントワーカーとして FE を 1 つ選択し、Leader FE よりもヒープ使用率の低い FE を優先します（`checkpoint_only_on_leader` が `true` に設定されている場合を除く）。そのため、`finished save image...` のログはその FE の **fe.log** に出力されます。それより前のバージョンでは、イメージは Leader FE で作成されます。

## 使用上の注意

- FE、BE、CN、または Broker ノードの追加と削除は同期操作です。ノード削除操作をキャンセルすることはできません。
- 単一 FE クラスタでは FE ノードを削除することはできません。
- 複数 FE クラスタでは Leader FE ノードを直接削除することはできません。削除するには、まず再起動する必要があります。StarRocks が新しい Leader FE を選出した後、以前のものを削除できます。
- 共有なしクラスタでは、残りの利用可能な BE ノードの数がデータレプリカの数より少ない場合、BE ノードをデコミッションすることはできません。たとえば、クラスタに 3 つの BE ノードがあり、データを 3 つのレプリカで保存している場合、BE ノードをデコミッションすることはできません。また、4 つの BE ノードと 3 つのレプリカがある場合、1 つの BE ノードをデコミッションできます。`DROP BACKEND` はこのチェックを行いません。`FORCE` を指定しない場合、単一レプリカテーブルのタブレットを格納している BE ノードのみを拒否します。
- BE ノードを削除することと退役させることの違いは、BE ノードを削除する場合、StarRocks はそれをクラスタから強制的に削除し、削除後にタブレットを補完しますが、BE ノードを退役させる場合、StarRocks はまず退役された BE ノード上のタブレットを他のノードに移行し、その後ノードを削除します。

## 例

例 1: Follower FE ノードを追加します。

```SQL
ALTER SYSTEM ADD FOLLOWER "x.x.x.x:9010";
```

例 2: Observer FE ノードを削除します。

```SQL
ALTER SYSTEM DROP OBSERVER "x.x.x.x:9010";
```

例 3: BE ノードを追加します。

```SQL
ALTER SYSTEM ADD BACKEND "x.x.x.x:9050";
```

例 4: 2 つの BE ノードを同時に削除します。

```SQL
ALTER SYSTEM DROP BACKEND "x.x.x.x:9050", "x.x.x.x:9050";
```

例 5: 2 つの BE ノードを同時に退役させます。

```SQL
ALTER SYSTEM DECOMMISSION BACKEND "x.x.x.x:9050", "x.x.x.x:9050";
```

例 6: 同じ `broker_name` - `hdfs` を持つ 2 つの Broker ノードを追加します。

```SQL
ALTER SYSTEM ADD BROKER hdfs "x.x.x.x:8000", "x.x.x.x:8000";
```

例 7: `amazon_s3` から 2 つの Broker ノードを削除します。

```SQL
ALTER SYSTEM DROP BROKER amazon_s3 "x.x.x.x:8000", "x.x.x.x:8000";
```

例 8: `amazon_s3` のすべての Broker ノードを削除します。

```SQL
ALTER SYSTEM DROP ALL BROKER amazon_s3;
```

例 9: Leader ロールを特定の Follower FE に引き継ぎます。

```SQL
ALTER SYSTEM TRANSFER LEADER TO "x.x.x.x:9010";
```
