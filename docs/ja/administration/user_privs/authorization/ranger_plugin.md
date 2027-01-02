---
displayed_sidebar: docs
description: "Apache Ranger を使用して StarRocks アクセス権限を一元管理し、きめ細かいデータアクセス制御を実行します。"
sidebar_position: 40
products: [oss, enterprise, cloud, anywhere]
---

# Apache Ranger で権限を管理する


[Apache Ranger](https://ranger.apache.org/) は、ユーザーが視覚的なウェブページを通じてアクセス ポリシーをカスタマイズできる集中型のセキュリティ管理フレームワークを提供します。これにより、どの役割がどのデータにアクセスできるかを決定し、Hadoop エコシステム内のさまざまなコンポーネントとサービスに対してきめ細かいデータ アクセス制御を実行できます。

Apache Ranger は次のコア モジュールを提供します。

- **Ranger Admin**: Ranger のコア モジュールで、組み込みのウェブページがあります。ユーザーはこのページまたは REST インターフェースを通じてセキュリティ ポリシーを作成および更新できます。Hadoop エコシステムのさまざまなコンポーネントのプラグインは、定期的にこれらのポリシーをポーリングして取得します。
- **Agent Plugin**: Hadoop エコシステムに埋め込まれたコンポーネントのプラグイン。これらのプラグインは、Ranger Admin から定期的にセキュリティ ポリシーを取得し、ポリシーをローカル ファイルに保存します。ユーザーがコンポーネントにアクセスすると、対応するプラグインが設定されたセキュリティ ポリシーに基づいてリクエストを評価し、認証結果を対応するコンポーネントに送信します。
- **User Sync**: ユーザーおよびユーザー グループ情報を取得し、ユーザーおよびユーザー グループの権限データを Ranger のデータベースに同期するために使用されます。

StarRocks v3.1.9 では、ネイティブの RBAC 特権システムに加えて、Apache Ranger を通じたアクセス制御もサポートしています。現在、StarRocks は以下をサポートしています。

- Apache Ranger を通じてアクセス ポリシー、マスキング ポリシー、および行レベル フィルタ ポリシーを作成します。
- Ranger の監査ログ。
- **Kerberos を使用して認証する Ranger サーバーはサポートされていません。**
- **JavaScript で評価される Ranger のポリシー条件はサポートされていません。** たとえば、`expression` 条件や、タグベースのポリシーの `accessed-after-expiry` 条件です。詳細は以下の注記を参照してください。
- 同じ Apache Ranger サービスに複数の StarRocks サービスを登録することで、異なる StarRocks クラスタでの権限管理を行うことができます。

:::note

StarRocks FE は JDK 17 以降で動作し、JavaScript エンジンを含みません。Ranger は JavaScript の条件を評価できない場合、その条件を満たしたものとして扱い、評価のたびに `failed to evaluate condition '<condition>': script engine not found` をログに出力します。たとえば、`expression` 条件を持つ許可項目は、式を確認せずにアクセスを許可します。StarRocks に適用されるポリシーではこれらの条件を使用しないでください。

FE はポリシーの読み込み時にも `failed to initialize condition 'accessed-after-expiry'` をログに出力します。これは、Ranger Admin がデフォルトでサービスに関連付けるタグサービスの `EXPIRES_ON` ポリシーによるものです。`EXPIRES_ON` タグを持つリソースがない限り、このメッセージは影響しません。このタグを持つリソースへのアクセスは、有効期限前でも拒否されます。

:::

このトピックでは、StarRocks と Apache Ranger の権限制御方法と統合プロセスについて説明します。Ranger でセキュリティ ポリシーを作成してデータ セキュリティを管理する方法については、[Apache Ranger 公式ウェブサイト](https://ranger.apache.org/) を参照してください。

## 権限制御方法

StarRocks は Apache Ranger と統合され、次の権限制御方法を提供します。

- Ranger で StarRocks Service を作成して権限制御を実装します。ユーザーが StarRocks の内部テーブル、外部テーブル、またはその他のオブジェクトにアクセスする際、StarRocks Service に設定されたアクセス ポリシーに従ってアクセス制御が実行されます。
- ユーザーが外部データ ソースにアクセスする場合、Apache Ranger 上の外部サービス (Hive Service など) を再利用してアクセス制御を行うことができます。StarRocks は、異なる External Catalog に対して Ranger サービスを一致させ、データ ソースに対応する Ranger サービスに基づいてアクセス制御を実装します。

StarRocks が Apache Ranger と統合された後、次のアクセス制御パターンを実現できます。

- Apache Ranger を使用して、StarRocks の内部テーブル、外部テーブル、およびすべてのオブジェクトへのアクセスを一元管理します。
- Apache Ranger を使用して、StarRocks の内部テーブルおよびオブジェクトへのアクセスを管理します。External Catalog については、Ranger 上の対応する外部サービスのポリシーを再利用してアクセス制御を行います。
- Apache Ranger を使用して、外部データ ソースに対応するサービスを再利用することで External Catalog へのアクセスを管理します。StarRocks の内部テーブルおよびオブジェクトへのアクセスは、StarRocks のネイティブ RBAC 特権システムを使用して管理します。

**認証プロセス**

1. ユーザー認証には LDAP を使用し、Ranger を使用して LDAP ユーザーを同期し、アクセス ルールを設定することもできます。StarRocks も LDAP を通じてユーザーのログイン認証を完了できます。
2. ユーザーがクエリを開始すると、StarRocks はクエリ文を解析し、ユーザー情報と必要な特権を Apache Ranger に渡します。Ranger は、対応するサービスに設定されたアクセス ポリシーに基づいてユーザーが必要な特権を持っているかどうかを判断し、認証結果を StarRocks に返します。ユーザーがアクセス権を持っている場合、StarRocks はクエリ データを返し、そうでない場合はエラーを返します。

## 前提条件

- Apache Ranger 2.1.0 以降がインストールされています。Apache Ranger のインストール方法については、[Ranger クイック スタート](https://ranger.apache.org/quick_start_guide.html) を参照してください。
- すべての StarRocks FE マシンが Apache Ranger にアクセスできること。各 FE マシンで次のコマンドを実行して確認できます。

   ```SQL
   telnet <ranger-ip> <ranger-port>
   ```

   `Connected to <ip>` と表示されれば、接続は成功です。

## StarRocks Service を Ranger と統合する

### (オプション) ranger-starrocks-plugin をインストールする

:::note
このステップの主な目的は、Ranger のリソース名自動補完機能を使用することです。Ranger Admin でポリシーを作成する際、ユーザーはアクセスを保護する必要があるリソースの名前を入力する必要があります。ユーザーがリソース名を入力しやすくするために、Ranger Admin は自動補完機能を提供しており、入力された内容に一致するサービス内の利用可能なリソースを検索し、リソース名を自動的に補完します。

Ranger クラスターを操作する権限がない場合や、この機能が必要ない場合は、このステップをスキップできます。

また、ranger-starrocks-plugin をインストールしなかった場合、StarRocks サービスを作成する際に `test connection` を使用できませんが、それはサービスを正常に作成できないことを意味するわけではありません。
:::

1. Ranger Admin ディレクトリ `ews/webapp/WEB-INF/classes/ranger-plugins` に `starrocks` フォルダーを作成します。

   ```SQL
   mkdir {path-to-ranger}/ews/webapp/WEB-INF/classes/ranger-plugins/starrocks
   ```

2. [plugin-starrocks/target/ranger-starrocks-plugin-3.0.0-SNAPSHOT.jar](https://www.starrocks.io/download/community) と [mysql-connector-j.jar](https://dev.mysql.com/downloads/connector/j/) をダウンロードし、`starrocks` フォルダーに配置します。

3. Ranger Admin を再起動します。

   -  Ranger 0.5.x:

      ```SQL
      ranger-admin restart
      ```
   - Ranger 2.x and above:
   
      ```SQL
      ./ews/ranger-admin-services.sh restart
      ```

### Ranger Admin で StarRocks Service を設定する

:::note
このステップでは、Ranger 上で StarRocks Service を設定し、ユーザーが Ranger を通じて StarRocks オブジェクトに対するアクセス制御を実行できるようにします。
:::

1. [ranger-servicedef-starrocks.json](https://github.com/StarRocks/starrocks/blob/main/conf/ranger/ranger-servicedef-starrocks.json) を StarRocks FE マシンまたは Ranger マシンの任意のディレクトリにコピーします。

   ```SQL
   wget https://raw.githubusercontent.com/StarRocks/starrocks/main/conf/ranger/ranger-servicedef-starrocks.json
   ```

   :::note
   Ranger の自動補完機能が必要ない場合 (つまり、ranger-starrocks-plugin をインストールしていない場合)、.json ファイルの `implClass` を空に設定する必要があります。

   ```JSON
   "implClass": "",
   ```

   Ranger の自動補完機能が必要な場合 (つまり、ranger-starrocks-plugin をインストールしている場合)、.json ファイルの `implClass` を `org.apache.ranger.services.starrocks.RangerServiceStarRocks` に設定する必要があります。

   ```JSON
   "implClass": "org.apache.ranger.services.starrocks.RangerServiceStarRocks",
   ```

   :::

   Ranger でビューおよびマテリアライズドビューに SELECT 権限を付与するには、.json ファイル内の `view` リソースと `materialized_view` リソースの `accessTypeRestrictions` に `"select"` が含まれている必要があります。含まれていない場合は、次の手順でサービス定義を追加または更新する前に追加してください。

   `accessed-from-cluster` 条件でポリシー項目を特定の StarRocks クラスタに限定するには、.json ファイルの `policyConditions` にこの条件を追加します。このファイルに登録されている条件は `ip-range` のみで、Ranger は登録されていない条件を無視するため、このエントリがないと、特定のクラスタに限定したポリシー項目がすべてのクラスタからのリクエストに一致します。StarRocks のアップグレード後などにサービス定義を再度更新する場合は、このエントリを残してください。リクエストに `starrocks` 以外のクラスタ名が含まれるのは、FE ノードで有効にした後のみです。後述の「FE ノードで Ranger を有効にする」を参照してください。

   ```JSON
   "policyConditions": [
     {
       "itemId": 100,
       "name": "ip-range",
       "evaluator": "org.apache.ranger.plugin.conditionevaluator.RangerIpMatcher",
       "evaluatorOptions": {},
       "label": "IP Address Range",
       "description": "IP Address Range"
     },
     {
       "itemId": 101,
       "name": "accessed-from-cluster",
       "evaluator": "org.apache.ranger.plugin.conditionevaluator.RangerAccessedFromClusterCondition",
       "evaluatorOptions": {},
       "label": "Accessed From Cluster",
       "description": "Accessed From Cluster"
     }
   ],
   ```

2. Ranger 管理者として次のコマンドを実行して StarRocks Service を追加します。

   ```Bash
   curl -u <ranger_adminuser>:<ranger_adminpwd> \
   -X POST -H "Accept: application/json" \
   -H "Content-Type: application/json" http://<ranger-ip>:<ranger-port>/service/plugins/definitions -d@ranger-servicedef-starrocks.json
   ```

   Ranger に StarRocks のサービス定義がすでに登録されている場合（StarRocks のアップグレード時など）は、再度追加せずに更新します:

   ```Bash
   curl -u <ranger_adminuser>:<ranger_adminpwd> \
   -X PUT -H "Accept: application/json" \
   -H "Content-Type: application/json" http://<ranger-ip>:<ranger-port>/service/public/v2/api/servicedef/name/starrocks -d@ranger-servicedef-starrocks.json
   ```

3. `http://<ranger-ip>:<ranger-host>/login.jsp` にアクセスして Apache Ranger ページにログインします。ページに STARROCKS サービスが表示されます。

   ![home](../../../_assets/ranger_home.png)

4. **STARROCKS** の後のプラス記号 (`+`) をクリックして StarRocks Service を設定します。

   ![service detail](../../../_assets/ranger_service_details.png)

   ![property](../../../_assets/ranger_properties.png)

   - `Service Name`: サービス名を入力する必要があります。
   - `Display Name`: STARROCKS の下に表示するサービスの名前。指定しない場合は `Service Name` が表示されます。
   - `Username` と `Password`: ポリシー作成時にオブジェクト名を自動補完するために使用される FE ユーザー名とパスワード。この 2 つのパラメーターは StarRocks と Ranger の接続性には影響しません。自動補完を使用する場合は、`db_admin` ロールがアクティブなユーザーを少なくとも 1 人設定してください。
   - `jdbc.url`: StarRocks FE の IP アドレスとポートを入力します。

   以下の図は、設定例を示しています。

   ![example](../../../_assets/ranger_show_config.png)

   以下の図は、追加されたサービスを示しています。

   ![added service](../../../_assets/ranger_added_service.png)

5. **Test connection** をクリックして接続性をテストし、接続が成功したら保存します。ranger-starrocks-plugin をインストールしていない場合は、接続テストをスキップして直接作成できます。

### FE ノードで Ranger を有効にする

1. StarRocks クラスターの各 FE マシンで、`fe/conf` フォルダーに [ranger-starrocks-security.xml](https://github.com/StarRocks/starrocks/blob/main/conf/ranger/ranger-starrocks-security.xml) を作成し、内容をコピーします。次の 2 つのパラメーターを変更し、変更を保存する必要があります。

   - `ranger.plugin.starrocks.service.name`: ステップ 4 で作成した StarRocks Service の名前に変更します。
   - `ranger.plugin.starrocks.policy.rest the url`: Ranger Admin のアドレスに変更します。

   他の設定を変更する必要がある場合は、Apache Ranger の公式ドキュメントを参照してください。たとえば、`ranger.plugin.starrocks.policy.pollIntervalMs` を変更してポリシー変更の取得間隔を変更できます。

   ```SQL
   vim ranger-starrocks-security.xml

   ...
       <property>
           <name>ranger.plugin.starrocks.service.name</name>
           <value>starrocks</value> -- StarRocks Service 名に変更します。
           <description>
               Name of the Ranger service containing policies for this StarRocks instance
           </description>
       </property>
   ...

   ...
       <property>
           <name>ranger.plugin.starrocks.policy.rest.url</name>
           <value>http://localhost:6080</value> -- Ranger Admin アドレスに変更します。
           <description>
               URL to Ranger Admin
           </description>
       </property>   
   ...
   ```

   同じ StarRocks Service を共有する複数の StarRocks クラスタを区別するには、`ranger.plugin.starrocks.access.cluster.name` にこのクラスタの名前を設定し、すべての FE で FE 設定項目 `ranger_plugin_cluster_name_enabled` を `true` に設定します。これによりアクセスリクエストにはこの名前が含まれ、Ranger の監査ログに表示されます。いずれかが設定されていない場合、リクエストには `starrocks` が含まれます。`accessed-from-cluster` 条件でポリシーにこの名前を照合するには、前述の「Ranger Admin で StarRocks Service を設定する」の説明に従って、先にサービス定義にこの条件を登録してください。Hive Service を再利用する External Catalog では、`ranger-hive-security.xml` で `ranger.plugin.hive.access.cluster.name` を設定し、Hive のサービス定義に同じ条件を登録します。このプロパティがすでに設定されているクラスタでは、この項目を有効にする前に `starrocks` を条件にしているポリシーを更新してください。リクエストに設定した名前が含まれるようになると、それらのポリシーは一致しなくなります。

2. (オプション) Ranger の監査ログサービスを使用する場合は、各 FE マシンの `fe/conf` フォルダーに [ranger-starrocks-audit.xml](https://github.com/StarRocks/starrocks/blob/main/conf/ranger/ranger-starrocks-audit.xml) ファイルを作成します。内容をコピーし、**`xasecure.audit.solr.solr_url` の `solr_url` を自分の `solr_url` に置き換えて**、ファイルを保存します。

   StarRocks は Ranger の監査ログの送信先として次をサポートします。

   - Solr (監査イベントごとに 1 リクエスト): テンプレートで使用されている `xasecure.audit.solr.*` プロパティを使用します。テンプレートの設定では、クエリはその監査イベントを Solr が受信するまで待機します。
   - Solr (バッチ): `xasecure.audit.destination.solr.*` プロパティを使用します。クエリは Solr を待機しません。以下の例を参照してください。
   - ローカルファイル: `xasecure.audit.destination.file` を `true` に、`xasecure.audit.destination.file.dir` を監査ファイルのディレクトリに設定します。

   `xasecure.audit.destination.*` プロパティのいずれかが有効になると、Ranger は Solr のものを含め、すべての `xasecure.audit.<destination>.*` プロパティを無視します。監査ログを Solr とローカルファイルの両方に書き込むには、`xasecure.audit.destination.solr` と `xasecure.audit.destination.file` の両方を有効にします。

   監査イベントをバッチで Solr に送信するには、次のプロパティを追加します。

   ```xml
   <property>
       <name>xasecure.audit.destination.solr</name>
       <value>true</value>
   </property>
   <property>
       <name>xasecure.audit.destination.solr.urls</name>
       <value>http://solr_host:8983/solr/ranger_audits</value>
   </property>
   <!-- オプション: Solr が利用できない間、監査イベントをディスクに保存します。 -->
   <property>
       <name>xasecure.audit.destination.solr.batch.filespool.enable</name>
       <value>true</value>
   </property>
   <property>
       <name>xasecure.audit.destination.solr.batch.filespool.dir</name>
       <value>/path/to/ranger_audit_spool</value>
   </property>
   ```

   - `xasecure.audit.destination.solr.urls`: Solr コレクションの URL。複数の URL はカンマで区切ります。SolrCloud の場合は、各ノードの URL を指定します。`xasecure.audit.destination.solr.zookeepers` による ZooKeeper アドレスの設定はサポートされていません。
   - `xasecure.audit.destination.solr.batch.filespool.*`: 有効にしない場合、Solr に送信できなかったイベントは破棄されます。有効にした場合、それらのイベントは FE マシンの指定したディレクトリに保存され、Solr の復旧後に再送信されます。その間に FE が再起動した場合も再送信されます。
   - `xasecure.audit.destination.solr.classname`: このプロパティは設定しないでください。Ranger の実装は FE に含まれない Jetty に依存するため、StarRocks が独自の実装を自動的に設定します。
   - このモードでは、Kerberos 認証が必要な Solr はサポートされていません。また、FE の JVM オプションで `java.security.auth.login.config` を設定しないでください。設定すると、Solr が Kerberos を使用していない場合でも、このモードでは監査イベントを Solr に送信できません。

   上記のルールは `ranger-hive-audit.xml` にも適用されます。

3. すべての FE 設定ファイルに `access_control = ranger` の設定を追加します。

   ```SQL
   vim fe.conf
   access_control=ranger 
   ```

4. すべての FE マシンを再起動します。

   ```SQL
   -- FE フォルダーに切り替えます。
   cd..

   bin/stop_fe.sh
   bin/start_fe.sh
   ```

## 他のサービスを再利用して外部テーブルへのアクセスを制御する

External Catalog については、外部サービス (Hive Service など) を再利用してアクセス制御を行うことができます。StarRocks は、異なる Catalog に対して異なる Ranger 外部サービスを一致させることをサポートしています。ユーザーが外部テーブルにアクセスする際、システムは対応する外部テーブルの Ranger サービスのアクセス ポリシーに基づいてアクセス制御を実施します。ユーザーの権限は、同じ名前の Ranger ユーザーと一致します。

1. Hive の Ranger 設定ファイル [ranger-hive-security.xml](https://github.com/StarRocks/ranger/blob/master/hive-agent/conf/ranger-hive-security.xml) と [ranger-hive-audit.xml](https://github.com/StarRocks/ranger/blob/master/hive-agent/conf/ranger-hive-audit.xml) をすべての FE マシンの `fe/conf` ファイルにコピーします。Ranger の IP とポートが正しいことを確認してください。
2. すべての FE マシンを再起動します。
3. External Catalog を設定します。

   - External Catalog を作成する際に、プロパティ `"ranger.plugin.hive.service.name"` を追加します。

      ```SQL
        CREATE EXTERNAL CATALOG hive_catalog_1
        PROPERTIES (
            "type" = "hive",
            "hive.metastore.type" = "hive",
            "hive.metastore.uris" = "thrift://xx.xx.xx.xx:9083",
            "ranger.plugin.hive.service.name" = "<ranger_hive_service_name>"
        )
      ```

   - 既存の External Catalog にもこのプロパティを追加できます。
  
       ```SQL
       ALTER CATALOG hive_catalog_1
       SET ("ranger.plugin.hive.service.name" = "<ranger_hive_service_name>");
       ```

​    この操作により、既存の Catalog の認証方法が Ranger ベースの認証に変更されます。

4. (オプション) データベース名の前に Catalog 名を付ける。`ranger.plugin.hive.service.name` を設定した External Catalog (Hive、Iceberg、Hudi Catalog など) であれば、本節が適用されます。

   Ranger の Hive Service が認識するのは `database`、`table`、`column` の 3 階層だけで、Catalog の階層はありません。そのため、複数の External Catalog が 1 つの Hive Service を共有している場合 (たとえば複数の AWS Glue Catalog)、複数の Catalog に同名のデータベースがあると同じポリシーにマッチしてしまいます。そのような Catalog にプロパティ `"ranger.plugin.hive.catalog_prefix.enabled" = "true"` を設定すると、StarRocks は Ranger に送る `database` リソースとして、素のデータベース名ではなく `<catalog_name>_<database_name>` を使用します。たとえば `glue_prod.sales.orders` へのクエリは、database が `glue_prod_sales` である Ranger ポリシーに対して権限チェックされます。

   ```SQL
   CREATE EXTERNAL CATALOG glue_prod
   PROPERTIES (
       "type" = "hive",
       "hive.metastore.type" = "glue",
       "aws.glue.region" = "us-west-2",
       "ranger.plugin.hive.service.name" = "<ranger_hive_service_name>",
       "ranger.plugin.hive.catalog_prefix.enabled" = "true"
   );

   -- 既存の Catalog にも設定できます。新しい値はステートメントが返った時点で有効になります。
   ALTER CATALOG glue_prod
   SET ("ranger.plugin.hive.catalog_prefix.enabled" = "true");
   ```

   - 有効な値は `true` と `false` のみです。それ以外の値を指定すると CREATE または ALTER CATALOG が失敗します。
   - このプロパティを設定しない場合、Catalog は FE 設定項目 `ranger_hive_catalog_prefix_enabled` (デフォルト `false`) に従います。`ranger.plugin.hive.service.name` を設定していない Catalog ではこのプロパティは無視されます。
   - Catalog 名とデータベース名の間の区切り文字は FE 設定項目 `ranger_hive_catalog_prefix_separator` (デフォルト `_`) で決まります。1 つの Ranger Service を共有するすべての Catalog で同じ区切り文字を使う必要があるため、この項目はグローバルにのみ設定できます。

## 次のステップ

StarRocks Service を追加した後、そのサービスをクリックしてアクセス制御ポリシーを作成し、異なるユーザーまたはユーザー グループに異なる権限を割り当てることができます。ユーザーが StarRocks データにアクセスする際、これらのポリシーに基づいてアクセス制御が実施されます。
