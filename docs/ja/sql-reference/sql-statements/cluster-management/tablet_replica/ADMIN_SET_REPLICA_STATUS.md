---
displayed_sidebar: docs
description: "ADMIN SET REPLICA STATUS は、指定されたレプリカのステータスを設定するために使用されます。"
products: [oss, enterprise, cloud, anywhere]
---

# ADMIN SET REPLICA STATUS

## 説明

このステートメントは、指定されたレプリカのステータスを設定するために使用されます。

このコマンドは現在、一部のレプリカのステータスを手動で BAD または OK に設定し、システムがこれらのレプリカを自動的に修復できるようにするためにのみ使用されます。

:::tip

この操作には、SYSTEM レベルの OPERATE 権限が必要です。[GRANT](../../account-management/GRANT.md) の指示に従って、この権限を付与できます。

:::

## 構文

```sql
ADMIN SET REPLICA STATUS
PROPERTIES ("key" = "value", ...)
```

現在サポートされている属性は以下の通りです:

"tablet_id": 必須。Tablet Id を指定します。

"backend_id": 必須。Backend Id を指定します。

"status": 必須。ステータスを指定します。現在サポートされているのは "bad" と "ok" のみです。

単一のレプリカを指定する `PROPERTIES` 構文では、対象のレプリカが存在しない場合や、すでに指定した状態の場合はスキップされます。

shared-nothing クラスターで複数のローカルレプリカを同じ状態に設定するには、`(tablet_id, backend_id)` の組を明示的に指定します。

```sql
ADMIN SET REPLICA STATUS
FOR REPLICAS ((tablet_id, backend_id), ...)
TO { BAD | OK }
```

- 重複しない組を 1 ～ 1000 個指定します。両方の ID は正の 64 ビット整数である必要があります。`MISSING` 行に表示される `BackendId = -1` はプレースホルダーです。
- FE は更新前にすべての対象を検証し、テーブルの書き込みロックを保持した状態でレプリカの識別情報を再確認します。`BAD` を指定した場合、状態が変わる各タブレットでは、そのタブレットの対象をすべて除外しても、稼働中の BE にクエリ可能なレプリカが残っている必要があります。
- 変更は入力順に適用され、個別にログに記録されます。バッチ操作はアトミックではありません。事前検証の後に実行が失敗した場合、それまでに適用された変更は有効なままです。エラーには処理の進捗と未実行の対象数が表示されます。再試行の前に、失敗した対象の状態を確認してください。
- 成功時は `Updated` と `Unchanged` の件数を 1 行で返します。すでに指定した状態のレプリカは `Unchanged` に数えられます。`OK` は不良フラグを解除します。データとバージョンの復旧はレプリカの修復に依存します。

注意:

Bad ステータスに設定されたレプリカはすぐに削除される可能性があるため、注意して進めてください。

## 例

1. tablet 10003 の BE 10001 上のレプリカステータスを bad に設定します。

    ```sql
    ADMIN SET REPLICA STATUS PROPERTIES("tablet_id" = "10003", "backend_id" = "10001", "status" = "bad");
    ```

2. tablet 10003 の BE 10001 上のレプリカステータスを ok に設定します。

    ```sql
    ADMIN SET REPLICA STATUS PROPERTIES("tablet_id" = "10003", "backend_id" = "10001", "status" = "ok");
    ```

3. 2 つのレプリカのステータスを 1 回のバッチで bad に設定します。

    ```sql
    ADMIN SET REPLICA STATUS FOR REPLICAS ((10003, 10001), (10004, 10002)) TO BAD;
    ```
