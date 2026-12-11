---
displayed_sidebar: docs
description: "发送 HTTP 请求，并以 JSON 字符串的形式返回响应。"
products: [oss, enterprise, cloud, anywhere]
---

# http_request

发送 HTTP 请求，并以 JSON 字符串的形式返回响应。支持命名参数和位置参数两种传参方式。

## 使用限制

| 限制项 | 取值 |
|-------|------|
| 响应大小上限 | 1 MB |
| 重定向 | 不跟随 |
| 超时时间下限 | 1 毫秒 |
| 超时时间上限 | 300,000 毫秒（5 分钟） |
| 支持的协议 | 仅支持 HTTP 和 HTTPS |

## 语法

```sql
-- 命名参数（推荐）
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

-- 位置参数
http_request(<url>[, <method>[, <body>[, <headers>[, <timeout_ms>[, <ssl_verify>[, <username>[, <password>]]]]]]])
```

## 参数说明

| 参数 | 类型 | 是否必填 | 默认值 | 说明 |
|-----------|------|----------|---------|-------------|
| `url` | VARCHAR | 是 | - | 目标 URL，必须是 HTTP 或 HTTPS 地址。 |
| `method` | VARCHAR | 否 | `'GET'` | HTTP 方法，取值：`GET`、`POST`、`PUT`、`DELETE`、`HEAD`、`OPTIONS`。 |
| `body` | VARCHAR | 否 | `''` | 请求体内容。 |
| `headers` | VARCHAR | 否 | `'{}'` | 自定义 HTTP 请求头，格式为 JSON 对象字符串。 |
| `timeout_ms` | INT | 否 | `30000` | 请求超时时间，单位为毫秒，取值范围为 1 ~ 300,000。 |
| `ssl_verify` | BOOLEAN | 否 | `true` | 是否校验 SSL 证书。 |
| `username` | VARCHAR | 否 | `''` | HTTP Basic 认证的用户名。 |
| `password` | VARCHAR | 否 | `''` | HTTP Basic 认证的密码。 |

## 返回值说明

返回 VARCHAR 类型的值，内容是一个 JSON 对象。

**请求成功：**
```json
{"status": <http_code>, "body": <response_content>}
```

**请求出错：**
```json
{"status": -1, "body": null, "error": "<error_message>"}
```

## 示例

### 发送简单的 GET 请求

```sql
SELECT http_request(url => 'https://httpbin.org/get');
```

### 用 json_query 提取状态码

```sql
SELECT json_query(
    http_request(url => 'https://httpbin.org/get'),
    '$.status'
) AS status_code;
```

### 发送带 JSON 请求体的 POST 请求

```sql
SELECT http_request(
    url => 'https://httpbin.org/post',
    method => 'POST',
    headers => '{"Content-Type": "application/json"}',
    body => '{"name": "StarRocks", "type": "database"}'
);
```

### 自定义请求头

```sql
SELECT http_request(
    url => 'https://api.example.com/data',
    headers => '{"Authorization": "Bearer token123", "Accept": "application/json"}'
);
```

### 使用 HTTP Basic 认证

```sql
SELECT http_request(
    url => 'https://httpbin.org/basic-auth/user/passwd',
    username => 'user',
    password => 'passwd'
);
```

### 自定义超时时间

```sql
SELECT http_request(
    url => 'https://slow-api.example.com/data',
    timeout_ms => 60000
);
```

### 命名参数不限顺序

```sql
SELECT http_request(
    method => 'POST',
    timeout_ms => 5000,
    url => 'https://httpbin.org/post',
    body => '{"key": "value"}'
);
```

### 使用位置参数

```sql
SELECT http_request('https://httpbin.org/post', 'POST', '{"key": "value"}');
```

### 发送 Slack Webhook 通知

```sql
SELECT http_request(
    url => 'https://hooks.slack.com/services/YOUR/WEBHOOK/URL',
    method => 'POST',
    headers => '{"Content-Type": "application/json"}',
    body => '{"text": "Alert: Daily report generated from StarRocks!"}'
);
```

### 解析嵌套的 JSON 响应

```sql
SELECT json_query(
    json_query(
        http_request(url => 'https://jsonplaceholder.typicode.com/posts/1'),
        '$.body'
    ),
    '$.title'
) AS post_title;
```

### 关闭 SSL 校验

```sql
SELECT http_request(
    url => 'https://self-signed.example.com/api',
    ssl_verify => false
);
```

:::note
`http_request_ssl_verification_required` 默认为 `true`，此时将 `ssl_verify` 设为 `false` 会返回错误响应（`status` 为 `-1`）。管理员将 `http_request_ssl_verification_required` 设为 `false` 后，本示例才能执行成功。
:::

## 安全配置 \{#security-configuration}

该函数内置 SSRF（服务端请求伪造）防护，能够防御 DNS 重绑定（DNS rebinding）攻击，并且不会跟随重定向。

### 安全级别

| 级别 | 名称 | 说明 |
|-------|------|-------------|
| 1 | TRUSTED | 允许所有请求，包括访问内网 IP 地址的请求。 |
| 2 | PUBLIC | 拦截内网 IP 地址，允许访问所有公网主机。 |
| 3 | RESTRICTED | 只允许访问白名单中的主机。**（默认值）** |
| 4 | PARANOID | 拦截所有请求。 |

### 相关配置项

| 配置项 | 类型 | 默认值 | 说明 |
|--------|------|---------|-------------|
| `http_request_security_level` | INT | `3` | 安全级别（1-4）。 |
| `http_request_host_allowlist_regexp` | VARCHAR | `''` | 允许访问的主机名的正则表达式。 |
| `http_request_ip_allowlist` | VARCHAR | `''` | 允许访问的 IPv4 地址，多个地址用逗号分隔。 |
| `http_request_allow_private_in_allowlist` | BOOLEAN | `false` | 是否允许访问白名单中的内网 IP 地址。 |
| `http_request_ssl_verification_required` | BOOLEAN | `true` | 是否强制校验 SSL 证书（用户无法关闭校验）。 |

```sql
ADMIN SET FRONTEND CONFIG ("http_request_security_level" = "3");
ADMIN SET FRONTEND CONFIG ("http_request_host_allowlist_regexp" = "api\\.example\\.com|.*\\.trusted\\.org");
ADMIN SET FRONTEND CONFIG ("http_request_ip_allowlist" = "203.0.113.1,198.51.100.0");
```

### 白名单规则

| 目标地址 | 级别 2（PUBLIC） | 级别 3（RESTRICTED） |
|--------|------------------|---------------------|
| 公网 IP（不在白名单中） | 允许 | 拦截 |
| 公网 IP（在白名单中） | 允许 | 允许 |
| 内网 IP（不在白名单中） | 拦截 | 拦截 |
| 内网 IP（在白名单中，且 `allow_private=true`） | 允许 | 允许 |

### 拦截的 IP 地址段（级别 2-4）

`127.0.0.0/8`、`10.0.0.0/8`、`172.16.0.0/12`、`192.168.0.0/16`、`169.254.0.0/16`、`0.0.0.0/8`，以及 IPv6 环回地址（`::1`）、链路本地地址（`fe80::/10`）和唯一本地地址（`fc00::/7`）。

## 关键字

HTTP, REQUEST, API, CALL
