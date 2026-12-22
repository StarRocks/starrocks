---
displayed_sidebar: docs
sidebar_position: 45
keywords: ['ssl', 'tls', 'hardening', 'key exchange', 'cipher', '鍵交換']
description: "FE ノードの TLS 接続で、脆弱な鍵交換グループ、暗号スイート、プロトコルバージョンを拒否するように設定します。"
products: [oss, enterprise, anywhere]
---

# FE ノードの TLS 強化

このトピックでは、FE ノードの MySQL プロトコルポート（`query_port`、デフォルト `9030`）と HTTPS ポート（`https_port`、デフォルト `8443`）への TLS 接続から脆弱なアルゴリズムを排除する方法を説明します。設定後、これらの TLS 接続は TLS 1.2 または TLS 1.3、P-384 または P-521 による鍵交換、AES-256-GCM による暗号化のみを使用します。

## 始める前に

FE とクライアントで SSL を有効にする方法については、[SSL 認証](./ssl_authentication.md) を参照してください。

### 方法の選択 {/* #choose-a-method */}

:::product oss
v4.2 以降では、FE パラメータ `ssl_named_groups` で鍵交換グループを制限します。それより前のバージョンはこのパラメータをサポートしていないため、代わりに JVM オプション `-Djdk.tls.namedGroups` を使用します。
:::

### 設定の適用範囲 {/* #understand-what-the-settings-cover */}

これらの設定は、FE ノードの `query_port` と `https_port` への TLS 接続にのみ適用されます。次のものは対象外です。

- TLS を使用しない MySQL 接続。これらを拒否するには、[ステップ 6](#refuse-mysql-connections-without-tls) を参照してください。
- HTTP ポート（`http_port`、デフォルト `8030`）。`enable_https = true` を設定しても、TLS なしの HTTP を引き続き提供します。
- BE ノードと CN ノード、およびクラスターノード間の通信。
- オブジェクトストレージや LDAP サーバーなど、FE から外部システムへの接続。JVM オプション `-Djdk.tls.namedGroups` は、これらの接続の鍵交換グループも制限します。使用する前に、これらのシステムが P-384 または P-521 を受け入れることを確認してください。`ssl_named_groups` を使用する場合にこれらの接続も制限するには、**fe.conf** の `JAVA_OPTS` の下にあるコメントに示された JVM オプションを追加します。

HTTP ポートとクラスターノード間の通信は、ファイアウォールルールやプライベートネットワークなどにより、ネットワークレベルで保護してください。

### 証明書の準備 {/* #prepare-a-certificate */}

3072 ビット以上の RSA 鍵、または P-384 上の EC 鍵を持つサーバー証明書を使用してください。P-256 上の EC 証明書を使用すると、`ssl_named_groups` では FE が起動せず、JVM オプションでは FE が TLS 1.2 接続を受け入れなくなります。

たとえば、秘密鍵と、認証局（CA）に提出する証明書署名要求（CSR）を作成するには、次のコマンドを実行します。

```Bash
# P-384 上の EC 鍵
openssl req -new -newkey ec -pkeyopt ec_paramgen_curve:P-384 -nodes \
    -keyout fe.key -out fe.csr -subj "/CN=<fe_host>"
# または 3072 ビットの RSA 鍵
openssl req -new -newkey rsa:3072 -nodes \
    -keyout fe.key -out fe.csr -subj "/CN=<fe_host>"
```

CA から証明書 `fe.crt` が発行されたら、秘密鍵および CA 証明書 `ca.crt` とともに PKCS12 キーストアにまとめます。コマンドの実行時にパスワードの入力を求められます。このパスワードを `ssl_keystore_password` と `ssl_key_password` の両方に使用します。

```Bash
openssl pkcs12 -export -in fe.crt -inkey fe.key -certfile ca.crt -name starrocks -out fe.p12
```

### クライアントの確認 {/* #check-your-clients */}

クライアントは、TLS 1.2 または TLS 1.3、P-384 または P-521 による鍵交換、および AES-256-GCM 暗号化をサポートしている必要があります。JDK 17 以降の Java クライアント（MySQL Connector/J など）と、OpenSSL 3.0 以降を使用するクライアント（Ubuntu 24.04 の MySQL クライアントなど）は、デフォルト設定のままでこれらをサポートしています。

## 脆弱なアルゴリズムの排除 {/* #remove-weak-algorithms */}

### ステップ 1: キーストアのコピー {/* #step-1-copy-the-keystore */}

キーストアをすべての FE ノードにコピーし、FE を実行するユーザーだけが読み取れるようにします。

### ステップ 2: FE の設定

すべての FE ノードの **fe.conf** に次の行を追加します。HTTPS ポートを使用する場合は、`enable_https = true` も設定します。同じ設定が HTTPS ポートにも適用されます。

```Properties
ssl_keystore_location = /path/to/fe.p12
ssl_keystore_password = <keystore_password>
ssl_key_password = <keystore_password>
ssl_named_groups = secp384r1,secp521r1
ssl_cipher_whitelist = TLS_AES_256_GCM_SHA384,TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384,TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384
```

- `ssl_named_groups` は鍵交換を P-384 と P-521 に限定します。
- `ssl_cipher_whitelist` は暗号スイートを AES-256-GCM に限定し、TLS 1.2 では ECDHE 鍵交換を必須にします。この設定がない場合、FE は CBC と AES-128 の暗号スイートを引き続き受け入れます。

`ssl_named_groups` をサポートしていないバージョン（[方法の選択](#choose-a-method) を参照）では、`ssl_named_groups` の行を省きます。代わりに、**fe.conf** の `JAVA_OPTS` の末尾に次の JVM オプションを追加します（**fe.conf** で `JAVA_OPTS_FOR_JDK_11` を設定している場合は、そちらに追加します）。このオプションは鍵交換を P-384 と P-521 に限定します。

```Bash
JAVA_OPTS="<existing_options> -Djdk.tls.namedGroups=secp384r1,secp521r1"
```

### ステップ 3: FE ノードの再起動

FE ノードを再起動して、設定を適用します。

### ステップ 4: FE ログの確認

`ssl_named_groups` を設定した場合、各 FE ノードの **fe.log** には、有効な設定が次のように記録されます。

```Plain
TLS key exchange of the MySQL port: named groups=secp384r1,secp521r1, refused groups=x25519,secp256r1,x448,ffdhe2048,ffdhe3072,ffdhe4096,ffdhe6144,ffdhe8192
TLS key exchange of the HTTPS port: named groups=secp384r1,secp521r1, refused groups=x25519,secp256r1,x448,ffdhe2048,ffdhe3072,ffdhe4096,ffdhe6144,ffdhe8192
```

`refused groups` には、FE の JVM で有効になっているその他の鍵交換グループが表示されます。2 行目は `enable_https = true` の場合にのみ出力されます。

### ステップ 5: 設定の確認

FE に到達できる任意のホストから、OpenSSL 3.5 以降を使用して確認します。`<fe_host>` と `<query_port>` は実際の値に置き換えてください。HTTPS ポートを確認するには、`<query_port>` を `<https_port>` に置き換え、`-starttls mysql` を削除します。

| コマンド | 期待される結果 |
| --- | --- |
| `openssl s_client -connect <fe_host>:<query_port> -starttls mysql -tls1_3 -groups P-384 </dev/null` | 成功します。出力に `Cipher is TLS_AES_256_GCM_SHA384` が含まれます。 |
| `openssl s_client -connect <fe_host>:<query_port> -starttls mysql -tls1_2 </dev/null` | 成功します。出力に `Cipher is ECDHE-RSA-AES256-GCM-SHA384`（EC 証明書の場合は `ECDHE-ECDSA-AES256-GCM-SHA384`）が含まれます。 |
| `openssl s_client -connect <fe_host>:<query_port> -starttls mysql -tls1_3 -groups X25519 </dev/null` | 失敗します。 |
| `openssl s_client -connect <fe_host>:<query_port> -starttls mysql -tls1_2 -cipher DHE-RSA-AES256-GCM-SHA384 </dev/null` | 失敗します。 |
| `openssl s_client -connect <fe_host>:<query_port> -starttls mysql -tls1_2 -cipher ECDHE-RSA-AES256-SHA:ECDHE-ECDSA-AES256-SHA </dev/null` | 失敗します（CBC）。 |
| `openssl s_client -connect <fe_host>:<query_port> -starttls mysql -tls1_3 -ciphersuites TLS_AES_128_GCM_SHA256:TLS_CHACHA20_POLY1305_SHA256 </dev/null` | 失敗します。 |
| `openssl s_client -connect <fe_host>:<query_port> -starttls mysql -tls1_1 -cipher 'DEFAULT:@SECLEVEL=0' </dev/null` | 失敗します。 |

### ステップ 6（オプション）: TLS を使用しない MySQL 接続の拒否 {/* #refuse-mysql-connections-without-tls */}

TLS を使用せずに `query_port` に接続するクライアントを拒否するには、すべての FE ノードの **fe.conf** に次の行を追加し、FE ノードを再起動します。

```Properties
ssl_force_secure_transport = true
```

設定する前に、コネクタ、BI ツール、監視スクリプトを含むすべてのクライアントが TLS を使用していることを確認してください。FE ホスト自身の `127.0.0.1` からの接続は、TLS なしでも引き続き受け入れられます。

確認するには、FE 以外のホストから次のコマンドを実行します。`ERROR 5205 (HY000): Connections using insecure transport are prohibited` で失敗する必要があります。

```Bash
mysql -h <fe_host> -P <query_port> -u <user> -p --ssl-mode=DISABLED
```

## 制限事項 {/* #limitations */}

- `ssl_named_groups` には有限体グループ（`ffdhe2048`～`ffdhe8192`）を指定できません。設定すると FE は DHE を拒否するため、TLS 1.2 クライアントは ECDHE を使用する必要があります。JDK 17 と JDK 21 の TLS 実装では、DHE を特定のグループに限定できないためです。
- JDK 17 と JDK 21 の TLS 実装は、`X25519MLKEM768` などのハイブリッド耐量子鍵交換グループをサポートしていません。
- `ssl_named_groups` 内の順序は優先順位を表しません。双方が受け入れるグループのうち、FE はクライアントが最初に提示したグループを使用します。

## ロールバック

**fe.conf** から `ssl_named_groups`（または JVM オプション `-Djdk.tls.namedGroups`）と `ssl_cipher_whitelist` を削除し、FE ノードを再起動します。TLS を使用しない MySQL 接続を再び受け入れる場合は、`ssl_force_secure_transport` も削除します。

## パラメータ {/* #parameters */}

これらのパラメータは **fe.conf** で設定します。`ssl_named_groups`、`ssl_cipher_whitelist`、`enable_https` は起動時にのみ有効になります。

| パラメータ | デフォルト | 説明 |
| --- | --- | --- |
| `ssl_named_groups` | 空 | 受け入れる鍵交換グループのコンマ区切りリスト。例：`secp384r1,secp521r1`。空の場合は JVM で有効なすべてのグループ（DHE を含む）を受け入れます。JVM で有効なグループのうち有限体グループ以外を指定でき、設定すると DHE も拒否します。 |
| `ssl_cipher_whitelist` | 空 | 受け入れる暗号スイートのコンマ区切りリスト。TLS 1.2 と TLS 1.3 の両方に適用されます。各エントリは正規表現です。空の場合は JVM のデフォルトの暗号スイートを受け入れます。 |
| `ssl_force_secure_transport` | `false` | TLS を使用しない MySQL 接続を拒否するかどうか（`127.0.0.1` からの接続を除く）。 |
| `enable_https` | `false` | `https_port` で HTTPS 接続を受け入れるかどうか。 |
| `ssl_keystore_location`、`ssl_keystore_password`、`ssl_key_password` | 空 | サーバー証明書とその秘密鍵を格納するキーストア、およびそのパスワード。 |

`ssl_named_groups` には、FE の JVM で有効になっている鍵交換グループのうち、有限体グループ以外を指定できます。`JAVA_OPTS` で `-Djdk.tls.namedGroups` を設定している場合、JVM はそこに列挙されたグループのみを有効にします。JDK 17 と JDK 21 のデフォルト設定では、次のグループを指定できます。

| グループ | 種類 |
| --- | --- |
| `secp256r1`、`secp384r1`、`secp521r1` | NIST 曲線 P-256、P-384、P-521 上の楕円曲線 Diffie-Hellman |
| `x25519`、`x448` | Curve25519、Curve448 上の楕円曲線 Diffie-Hellman |
