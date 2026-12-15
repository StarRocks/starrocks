---
sidebar_position: 35
displayed_sidebar: docs
description: "CloudDM を StarRocks に接続し、データソースの設定と SQL クエリの実行を行う方法を説明します。"
products: [oss, enterprise, cloud, anywhere]
---

# CloudDM

[CloudDM](https://www.cdmgr.com/) は、チームおよび個人ユーザー向けのオープンソースのデータベース開発・管理ツールで、StarRocks データソースをサポートしています。このドキュメントでは、CloudDM を StarRocks に接続し、SQL クエリを実行する方法を説明します。

## 前提条件

- CloudDM がインストールされており、ログインできること。インストール手順については、[CloudDM クイックスタート](https://github.com/ClouGence/open-cdm)を参照してください。
- StarRocks クラスターがデプロイされており、CloudDM が稼働するサーバーから StarRocks FE のクエリポートにアクセスできること。

## StarRocks に接続する

1. CloudDM にログインし、ワークスペースを開いて **Instances** > **New** をクリックします。

2. データソースの種類として **StarRocks** を選択します。

   ![CloudDM - データソースの種類を選択](../../_assets/clouddm1-en.png)

3. 接続設定ページで以下の情報を入力します。

   | パラメーター | 説明 |
   | --- | --- |
   | Data source name | CloudDM で接続を識別するための名前。 |
   | Environment | 利用シナリオに応じたデータソースの環境。 |
   | Address | StarRocks クラスターの FE ホストの IP アドレス。 |
   | Port | FE のクエリポート。例: `9030`。 |
   | Account | StarRocks クラスターへのログインに使用するユーザー名。例: `admin`。 |
   | Password | StarRocks ユーザーのパスワード。 |

   その他の接続オプションについては、[CloudDM データソース管理](https://www.cdmgr.com/en/docs/operation/dsmanager/)を参照してください。

   ![CloudDM - 接続を設定](../../_assets/clouddm2-en.png)

4. **Test Connection** をクリックして接続設定を確認します。テストが失敗した場合は、FE のアドレス、クエリポート、ネットワーク接続、ユーザー名、およびパスワードを確認してください。

5. テストが成功したら、**Add DataSource** をクリックして設定を保存します。

## StarRocks をクエリする

1. **SQL Query** ページを開きます。左側に、追加した StarRocks データソースが表示されます。

2. データソースを展開し、対象のデータベースをダブルクリックします。SQL エディターで SQL を記述して実行し、データのクエリやデータベースオブジェクトの管理を行えます。

   ![CloudDM - データをクエリ](../../_assets/clouddm3-en.png)
