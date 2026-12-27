---
displayed_sidebar: docs
description: "HTTP リクエストを実行し、レスポンスを JSON 文字列として返します。"
products: [oss, enterprise, cloud, anywhere]
---

# http_request

HTTP リクエストを実行し、レスポンスを JSON 文字列として返します。名前付き引数と位置引数の両方をサポートしています。

## 制限事項

| 項目 | 値 |
|-------|-------|
| レスポンスサイズの上限 | 1 MB |
| リダイレクト | 追従しない |
| タイムアウトの下限 | 1 ミリ秒 |
| タイムアウトの上限 | 300,000 ミリ秒（5 分） |
| サポートされるプロトコル | HTTP と HTTPS のみ |

## 構文

```sql
-- 名前付き引数（推奨）
http_request(
    url => <url>,
    [method => <method>,]
    [body => <body>,]
    [headers => <headers>,]
    [timeout_ms => <timeout_ms>,]
    [ssl_verify => <ssl_verify>,]
    [username => <username>,]
    [password => <password>]
)

-- 位置引数
http_request(<url>[, <method>[, <body>[, <headers>[, <timeout_ms>[, <ssl_verify>[, <username>[, <password>]]]]]]])
```

## パラメータ

| パラメータ | 型 | 必須 | デフォルト | 説明 |
|-----------|------|----------|---------|-------------|
| `url` | VARCHAR | はい | - | リクエスト先の URL。HTTP または HTTPS である必要があります。 |
| `method` | VARCHAR | いいえ | `'GET'` | HTTP メソッド。`GET`、`POST`、`PUT`、`DELETE`、`HEAD`、`OPTIONS` のいずれかです。 |
| `body` | VARCHAR | いいえ | `''` | リクエストボディ。 |
| `headers` | VARCHAR | いいえ | `'{}'` | カスタム HTTP ヘッダー。JSON オブジェクト形式の文字列で指定します。 |
| `timeout_ms` | INT | いいえ | `30000` | リクエストのタイムアウト（ミリ秒）。範囲は 1 ~ 300,000 です。 |
| `ssl_verify` | BOOLEAN | いいえ | `true` | SSL 証明書を検証するかどうか。 |
| `username` | VARCHAR | いいえ | `''` | HTTP Basic 認証のユーザー名。 |
| `password` | VARCHAR | いいえ | `''` | HTTP Basic 認証のパスワード。 |

## 戻り値

JSON オブジェクトを格納した VARCHAR 値を返します。

**成功時:**
```json
{"status": <http_code>, "body": <response_content>}
```

**エラー時:**
```json
{"status": -1, "body": null, "error": "<error_message>"}
```

## 例

### シンプルな GET リクエスト

```sql
SELECT http_request(url => 'https://httpbin.org/get');
```

### json_query でステータスコードを取り出す

```sql
SELECT json_query(
    http_request(url => 'https://httpbin.org/get'),
    '$.status'
) AS status_code;
```

### JSON ボディを含む POST リクエスト

```sql
SELECT http_request(
    url => 'https://httpbin.org/post',
    method => 'POST',
    headers => '{"Content-Type": "application/json"}',
    body => '{"name": "StarRocks", "type": "database"}'
);
```

### カスタムヘッダー

```sql
SELECT http_request(
    url => 'https://api.example.com/data',
    headers => '{"Authorization": "Bearer token123", "Accept": "application/json"}'
);
```

### HTTP Basic 認証

```sql
SELECT http_request(
    url => 'https://httpbin.org/basic-auth/user/passwd',
    username => 'user',
    password => 'passwd'
);
```

### タイムアウトの指定

```sql
SELECT http_request(
    url => 'https://slow-api.example.com/data',
    timeout_ms => 60000
);
```

### 名前付き引数を任意の順序で指定する

```sql
SELECT http_request(
    method => 'POST',
    timeout_ms => 5000,
    url => 'https://httpbin.org/post',
    body => '{"key": "value"}'
);
```

### 位置引数

```sql
SELECT http_request('https://httpbin.org/post', 'POST', '{"key": "value"}');
```

### Slack Webhook で通知を送信する

```sql
SELECT http_request(
    url => 'https://hooks.slack.com/services/YOUR/WEBHOOK/URL',
    method => 'POST',
    headers => '{"Content-Type": "application/json"}',
    body => '{"text": "Alert: Daily report generated from StarRocks!"}'
);
```

### ネストされた JSON レスポンスを解析する

```sql
SELECT json_query(
    json_query(
        http_request(url => 'https://jsonplaceholder.typicode.com/posts/1'),
        '$.body'
    ),
    '$.title'
) AS post_title;
```

### SSL 検証を無効にする

```sql
SELECT http_request(
    url => 'https://self-signed.example.com/api',
    ssl_verify => false
);
```

:::note
`http_request_ssl_verification_required` のデフォルトは `true` です。この場合、`ssl_verify` を `false` に設定すると、`status` が `-1` のエラーレスポンスが返されます。この例を実行するには、管理者が事前に `http_request_ssl_verification_required` を `false` に設定する必要があります。
:::

## セキュリティ設定 \{#security-configuration}

この関数には SSRF（サーバーサイドリクエストフォージェリ）保護が組み込まれており、DNS リバインディングを防止します。また、リダイレクトには追従しません。

### セキュリティレベル

| レベル | 名前 | 説明 |
|-------|------|-------------|
| 1 | TRUSTED | プライベート IP アドレスへのリクエストを含むすべてのリクエストを許可します。 |
| 2 | PUBLIC | プライベート IP アドレスをブロックし、すべてのパブリックホストを許可します。 |
| 3 | RESTRICTED | 許可リストに含まれるホストのみを許可します。**（デフォルト）** |
| 4 | PARANOID | すべてのリクエストをブロックします。 |

### 設定項目

| 設定項目 | 型 | デフォルト | 説明 |
|--------|------|---------|-------------|
| `http_request_security_level` | INT | `3` | セキュリティレベル（1-4）。 |
| `http_request_host_allowlist_regexp` | VARCHAR | `''` | アクセスを許可するホスト名の正規表現。 |
| `http_request_ip_allowlist` | VARCHAR | `''` | アクセスを許可する IPv4 アドレス。複数のアドレスはカンマで区切ります。 |
| `http_request_allow_private_in_allowlist` | BOOLEAN | `false` | 許可リストに含まれるプライベート IP アドレスへのアクセスを許可するかどうか。 |
| `http_request_ssl_verification_required` | BOOLEAN | `true` | SSL 検証を強制するかどうか（ユーザーは無効にできません）。 |

```sql
ADMIN SET FRONTEND CONFIG ("http_request_security_level" = "3");
ADMIN SET FRONTEND CONFIG ("http_request_host_allowlist_regexp" = "api\\.example\\.com|.*\\.trusted\\.org");
ADMIN SET FRONTEND CONFIG ("http_request_ip_allowlist" = "203.0.113.1,198.51.100.0");
```

### 許可リストの動作

| 宛先 | レベル 2（PUBLIC） | レベル 3（RESTRICTED） |
|--------|------------------|---------------------|
| パブリック IP（許可リスト外） | 許可 | ブロック |
| パブリック IP（許可リスト内） | 許可 | 許可 |
| プライベート IP（許可リスト外） | ブロック | ブロック |
| プライベート IP（許可リスト内、かつ `allow_private=true`） | 許可 | 許可 |

### ブロックされる IP アドレス範囲（レベル 2-4）

`127.0.0.0/8`、`10.0.0.0/8`、`172.16.0.0/12`、`192.168.0.0/16`、`169.254.0.0/16`、`0.0.0.0/8`、IPv6 のループバックアドレス（`::1`）、リンクローカルアドレス（`fe80::/10`）、ユニークローカルアドレス（`fc00::/7`）。

## キーワード

HTTP, REQUEST, API, CALL
