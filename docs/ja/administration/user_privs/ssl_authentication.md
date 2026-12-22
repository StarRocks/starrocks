---
displayed_sidebar: docs
description: "v3.4.1以降、SSL で暗号化されたセキュア接続をサポートしてエンドポイント認証とデータ暗号化を提供します。"
sidebar_position: 40
products: [oss, enterprise, anywhere]
---

# SSL 認証

v3.4.1以降、StarRocks は SSL で暗号化されたセキュアな接続をサポートしています。従来の DBMS への平文接続とは異なり、SSL 接続はエンドポイント認証とデータ暗号化を提供し、クライアントと StarRocks 間で送信されるデータが不正ユーザーに読み取られないようにします。

## SSL 認証の有効化

### FE ノードの構成

StarRocks で SSL 認証を有効にするには、FE 構成ファイル **fe.conf** で以下のパラメータを構成します：

- `ssl_keystore_location`：SSL 証明書とキーを格納するキーストアファイルへのパスを指定します。
- `ssl_keystore_type`：キーストアタイプ。デフォルト値は空で、StarRocks が JKS と PKCS12 を自動検出することを示します。BCFKS などの形式を使用する場合は、このパラメータを明示的に設定します。
- `ssl_keystore_provider`：キーストアのロードに使用するセキュリティ provider。このパラメータは任意です。
- `ssl_keystore_password`：キーストアファイルにアクセスするためのパスワード。StarRocks は、キーストアファイルを読み取るためにこのパスワードを要求します。
- `ssl_key_password`：キーにアクセスするためのパスワード。StarRocks は、キーストアからキーを取得するためにこのパスワードを要求します。
- `ssl_truststore_location`：トラストストアファイルのパスを指定します。このパラメータは任意です。
- `ssl_truststore_type`：MySQL SSL で使用するトラストストアタイプ。デフォルト値は空で、StarRocks が JKS と PKCS12 を自動検出することを示します。BCFKS などの形式を使用する場合は、このパラメータを明示的に設定します。
- `ssl_truststore_provider`：MySQL SSL トラストストアのロードに使用するセキュリティ provider。このパラメータは任意です。
- `ssl_truststore_password`：トラストストアファイルにアクセスするためのパスワード。`ssl_truststore_location` を設定する場合、このパラメータが必要です。
- `ssl_security_provider_class`：キーストアまたはトラストストアをロードする前に登録するセキュリティ provider クラス。このパラメータは任意です。
- `ssl_security_provider_name`：期待される provider 名。このパラメータは任意です。
- `ssl_security_provider_path`：provider JAR のパス。このパラメータは任意です。provider JAR がすでに FE classpath に追加されている場合、このパラメータを設定する必要はありません。
- `ssl_force_secure_transport`: SSL 認証を強制するかどうか。デフォルト値：`FALSE`。この項目を `TRUE` に設定すると、SSL で暗号化されていない接続はシステムによって拒否されます。
- `ssl_client_auth`：FE がクライアントに証明書を要求するかどうか。有効な値：`none`、`want`、`need`。デフォルト値：`none`。[クライアント証明書の検証](#verify-client-certificates) を参照してください。

例：

```Properties
ssl_keystore_location = // キーストアファイルへのパス。
ssl_keystore_type =
ssl_keystore_password = // キーストアファイルのパスワード
ssl_key_password = // キーにアクセスするためのパスワード
```

Bouncy Castle FIPS provider で BCFKS 形式のキーストアとトラストストアをロードするには、provider JAR を FE classpath (例: `$STARROCKS_HOME/lib`) に配置するか、`ssl_security_provider_path` を設定してから、以下の設定を追加します。これらのパラメータはキーストアとトラストストアのロードのみを構成します。これだけで TLS engine が FIPS validated JSSE provider を使用することは保証されません。

```Properties
ssl_keystore_location = /path/to/starrocks-keystore.bcfks
ssl_keystore_type = BCFKS
ssl_keystore_provider = BCFIPS
ssl_keystore_password = // キーストアファイルのパスワード
ssl_key_password = // キーにアクセスするためのパスワード

ssl_truststore_location = /path/to/starrocks-truststore.bcfks
ssl_truststore_type = BCFKS
ssl_truststore_provider = BCFIPS
ssl_truststore_password = // トラストストアファイルのパスワード

ssl_security_provider_class = org.bouncycastle.jcajce.provider.BouncyCastleFipsProvider
ssl_security_provider_name = BCFIPS
ssl_security_provider_path = /path/to/bc-fips.jar
```

### SSL 証明書の生成

本番環境では、認証局が提供する証明書を使用することをお勧めします。

開発環境では、カスタム SSL 証明書を生成できます。SSL 証明書を生成するには、以下のコマンドを使用します：

```Bash
keytool -genkeypair -alias starrocks \
    -keypass <ssl_key_password> \
    -keyalg RSA -keysize 1024 -validity 365 \
    -keystore <ssl_keystore_location> \
    -storepass <ssl_keystore_password>
```

パラメータ：

- `-keypass`：鍵のパスワード。**fe.conf** の `ssl_key_password` に対応します。
- `-storepass`：キーストアファイルのパスワード。**fe.conf** の `ssl_keystore_password` に対応します。
- `-keystore`：**fe.conf** の `ssl_keystore_location` に対応するキーストアファイルの保存パス。

### クライアントで SSL を有効にする

StarRocks は MySQL プロトコルと互換性があります。MySQL クライアントの場合、SSL 認証はデフォルトで有効になっています。

JDBC 接続の場合は、以下のオプションを追加します：

```Properties
useSSL=true
verifyServerCertificate=false
```

## クライアント証明書の検証 {/* #verify-client-certificates */}

デフォルトでは、FE はクライアントに証明書を要求しません。MySQL プロトコルポートへの TLS 接続で FE にクライアント証明書を検証させるには、`ssl_client_auth` と、クライアント証明書に署名する CA 証明書を格納したトラストストアを設定します：

```Properties
ssl_client_auth = need
ssl_truststore_location = // クライアント CA 証明書を格納したトラストストアファイルへのパス
ssl_truststore_password = // トラストストアファイルのパスワード
```

- `want`：FE は証明書を要求します。証明書を提示しないクライアントも接続できます。トラストストアで検証できない証明書を提示したクライアントは拒否されます。
- `need`：FE は、証明書を提示しない、またはトラストストアで検証できない証明書を提示したクライアントの TLS 接続を拒否します。

`ssl_client_auth` は TLS 接続にのみ適用されます。TLS を使用しない MySQL 接続を拒否するには、`ssl_force_secure_transport` も `true` に設定します。

`ssl_client_auth` を `want` または `need` に設定し、`ssl_keystore_location` または `ssl_truststore_location` が空の場合、FE は起動しません。変更を反映するには FE の再起動が必要です。

## TLS 鍵交換の設定 {/* #configure-tls-key-exchange */}

FE パラメータ `ssl_named_groups` を使用して、FE が TLS 接続で受け入れる鍵交換グループを制限できます。FE で脆弱なアルゴリズムを排除する方法については、[FE ノードの TLS 強化](./tls_hardening.md) を参照してください。

## SSL 認証を無効にする

SSL認証を無効にするには、以下の手順に従う：

- **MySQL クライアント**：`--ssl-mode=DISABLED` オプションを追加する。
- **JDBC**：`useSSL=true` および `verifyServerCertificate=false` を削除する。

## LDAP 認証

LDAP 認証を有効にする方法の詳細については、[認証方法](./authentication/ldap_authentication.md)を参照してください。

JDBC 接続については、 StarRocks は SSL 認証をサポートしているので、`AuthPlugin` をカスタマイズする必要はありません。組み込みの `MysqlClearPasswordPlugin` を使用できます。

- LDAP 認証で JDBC 5 を使用する場合は、以下の設定を行います：

  ```Properties
  authenticationPlugins: com.mysql.jdbc.authentication.MysqlClearPasswordPlugin
  defaultAuthenticationPlugin: com.mysql.jdbc.authentication.MysqlClearPasswordPlugin
  disabledAuthenticationPlugins: com.mysql.jdbc.authentication.MysqlNativePasswordPlugin
  ```

- LDAP 認証で JDBC 8 を使用する場合は、以下の設定を行います：

  ```Properties
  authenticationPlugins: com.mysql.cj.protocol.a.authentication.MysqlClearPasswordPlugin
  defaultAuthenticationPlugin: com.mysql.cj.protocol.a.authentication.MysqlClearPasswordPlugin
  disabledAuthenticationPlugins: com.mysql.cj.protocol.a.authentication.MysqlNativePasswordPlugin
  ```

## FAQ

#### Q1: DBeaver を使って StarRocks に接続すると、"Unable to load authentication plugin 'mysql_native_password'" というエラーが返ってきます

A: JDBC 5 をバージョン 5.1.46 以降にアップグレードする必要があります。
