---
displayed_sidebar: docs
sidebar_position: 45
keywords: ['ssl', 'tls', 'hardening', 'key exchange', 'cipher', '密钥交换', '安全加固']
description: "配置 FE 节点的 TLS 连接，拒绝弱密钥交换组、弱密码套件和旧版 TLS 协议。"
products: [oss, enterprise, anywhere]
---

# FE 节点 TLS 安全加固

本文介绍如何为 FE 节点 MySQL 协议端口（`query_port`，默认 `9030`）和 HTTPS 端口（`https_port`，默认 `8443`）上的 TLS 连接移除弱算法。配置完成后，这两个端口上的 TLS 连接只使用 TLS 1.2 或 TLS 1.3、基于 P-384 或 P-521 的密钥交换以及 AES-256-GCM 加密。

## 准备工作

如何在 FE 和客户端上开启 SSL，参见 [SSL 认证](./ssl_authentication.md)。

### 选择配置方式 {/* #choose-a-method */}

:::product oss
自 v4.2 起，通过 FE 参数 `ssl_named_groups` 限制密钥交换组。更早的版本不支持该参数，请改用 JVM 参数 `-Djdk.tls.namedGroups`。
:::

### 了解配置的适用范围 {/* #understand-what-the-settings-cover */}

本文的配置只作用于 FE 节点 `query_port` 和 `https_port` 上的 TLS 连接，不涵盖以下内容：

- 不使用 TLS 的 MySQL 连接。如需拒绝这类连接，参见[步骤六](#refuse-mysql-connections-without-tls)。
- HTTP 端口（`http_port`，默认 `8030`）。设置 `enable_https = true` 后，该端口仍以明文提供 HTTP 服务。
- BE 和 CN 节点，以及集群节点之间的通信。
- FE 主动连向外部系统的连接，例如对象存储或 LDAP 服务器。JVM 参数 `-Djdk.tls.namedGroups` 同样会限制这些连接的密钥交换组，使用前请确认这些系统接受 P-384 或 P-521。使用 `ssl_named_groups` 时，如需同时限制这些连接，可添加 **fe.conf** 中 `JAVA_OPTS` 下方注释给出的 JVM 参数。

HTTP 端口和集群节点之间的通信请在网络层面加以保护，例如配置防火墙规则，或将集群节点部署在私有网络中。

### 准备证书 {/* #prepare-a-certificate */}

服务端证书须使用不少于 3072 位的 RSA 密钥，或 P-384 曲线上的 EC 密钥。如果使用 P-256 曲线上的 EC 证书，配置 `ssl_named_groups` 后 FE 无法启动；改用 JVM 参数时，FE 不再接受 TLS 1.2 连接。

例如，可以用以下命令生成私钥，以及提交给证书颁发机构（CA）的证书签名请求（CSR）：

```Bash
# P-384 曲线上的 EC 密钥
openssl req -new -newkey ec -pkeyopt ec_paramgen_curve:P-384 -nodes \
    -keyout fe.key -out fe.csr -subj "/CN=<fe_host>"
# 或者 3072 位的 RSA 密钥
openssl req -new -newkey rsa:3072 -nodes \
    -keyout fe.key -out fe.csr -subj "/CN=<fe_host>"
```

CA 签发证书 `fe.crt` 后，将它与私钥、CA 证书 `ca.crt` 一起打包为 PKCS12 格式的 keystore。命令执行时会提示输入密码，`ssl_keystore_password` 和 `ssl_key_password` 都使用该密码：

```Bash
openssl pkcs12 -export -in fe.crt -inkey fe.key -certfile ca.crt -name starrocks -out fe.p12
```

### 检查客户端 {/* #check-your-clients */}

客户端须支持 TLS 1.2 或 TLS 1.3、基于 P-384 或 P-521 的密钥交换以及 AES-256-GCM 加密。JDK 17 及以上版本的 Java 客户端（例如 MySQL Connector/J），以及基于 OpenSSL 3.0 及以上版本的客户端（例如 Ubuntu 24.04 自带的 MySQL 客户端），使用默认设置即可满足要求。

## 移除弱算法 {/* #remove-weak-algorithms */}

### 步骤一：复制 keystore {/* #step-1-copy-the-keystore */}

将 keystore 复制到每个 FE 节点，并设置为只有运行 FE 的用户可读。

### 步骤二：配置 FE

在每个 FE 节点的 **fe.conf** 中添加以下配置。如果使用 HTTPS 端口，还需设置 `enable_https = true`，上述配置会同样作用于该端口。

```Properties
ssl_keystore_location = /path/to/fe.p12
ssl_keystore_password = <keystore_password>
ssl_key_password = <keystore_password>
ssl_named_groups = secp384r1,secp521r1
ssl_cipher_whitelist = TLS_AES_256_GCM_SHA384,TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384,TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384
```

- `ssl_named_groups` 将密钥交换限定为 P-384 和 P-521。
- `ssl_cipher_whitelist` 将密码套件限定为 AES-256-GCM，在 TLS 1.2 下还要求使用 ECDHE 密钥交换。不配置该参数时，FE 仍接受 CBC 和 AES-128 密码套件。

如果所用版本不支持 `ssl_named_groups`（参见[选择配置方式](#choose-a-method)），请去掉 `ssl_named_groups` 这一行，改为在 **fe.conf** 的 `JAVA_OPTS` 末尾追加以下 JVM 参数（如果 **fe.conf** 设置了 `JAVA_OPTS_FOR_JDK_11`，则追加到该变量中），将密钥交换限定为 P-384 和 P-521：

```Bash
JAVA_OPTS="<existing_options> -Djdk.tls.namedGroups=secp384r1,secp521r1"
```

### 步骤三：重启 FE

重启所有 FE 节点，使配置生效。

### 步骤四：检查 FE 日志

配置 `ssl_named_groups` 后，每个 FE 节点的 **fe.log** 都会记录实际生效的配置，例如：

```Plain
TLS key exchange of the MySQL port: named groups=secp384r1,secp521r1, refused groups=x25519,secp256r1,x448,ffdhe2048,ffdhe3072,ffdhe4096,ffdhe6144,ffdhe8192
TLS key exchange of the HTTPS port: named groups=secp384r1,secp521r1, refused groups=x25519,secp256r1,x448,ffdhe2048,ffdhe3072,ffdhe4096,ffdhe6144,ffdhe8192
```

`refused groups` 是 FE 所在 JVM 已启用、但 FE 不再接受的其余密钥交换组。只有设置了 `enable_https = true`，才会出现第二行。

### 步骤五：验证配置

在任意一台能访问 FE 的主机上，使用 OpenSSL 3.5 或以上版本进行验证。将命令中的 `<fe_host>` 和 `<query_port>` 替换为实际值。如需检查 HTTPS 端口，将 `<query_port>` 换成 `<https_port>`，并去掉 `-starttls mysql`。

| 命令 | 预期结果 |
| --- | --- |
| `openssl s_client -connect <fe_host>:<query_port> -starttls mysql -tls1_3 -groups P-384 </dev/null` | 成功，输出中包含 `Cipher is TLS_AES_256_GCM_SHA384`。 |
| `openssl s_client -connect <fe_host>:<query_port> -starttls mysql -tls1_2 </dev/null` | 成功，输出中包含 `Cipher is ECDHE-RSA-AES256-GCM-SHA384`（使用 EC 证书时为 `ECDHE-ECDSA-AES256-GCM-SHA384`）。 |
| `openssl s_client -connect <fe_host>:<query_port> -starttls mysql -tls1_3 -groups X25519 </dev/null` | 失败。 |
| `openssl s_client -connect <fe_host>:<query_port> -starttls mysql -tls1_2 -cipher DHE-RSA-AES256-GCM-SHA384 </dev/null` | 失败。 |
| `openssl s_client -connect <fe_host>:<query_port> -starttls mysql -tls1_2 -cipher ECDHE-RSA-AES256-SHA:ECDHE-ECDSA-AES256-SHA </dev/null` | 失败（CBC）。 |
| `openssl s_client -connect <fe_host>:<query_port> -starttls mysql -tls1_3 -ciphersuites TLS_AES_128_GCM_SHA256:TLS_CHACHA20_POLY1305_SHA256 </dev/null` | 失败。 |
| `openssl s_client -connect <fe_host>:<query_port> -starttls mysql -tls1_1 -cipher 'DEFAULT:@SECLEVEL=0' </dev/null` | 失败。 |

### 步骤六（可选）：拒绝未使用 TLS 的 MySQL 连接 {/* #refuse-mysql-connections-without-tls */}

如需拒绝不使用 TLS 连接 `query_port` 的客户端，请在每个 FE 节点的 **fe.conf** 中添加以下配置，然后重启 FE：

```Properties
ssl_force_secure_transport = true
```

设置之前，请确认连接器、BI 工具、监控脚本等所有客户端都已使用 TLS。来自 FE 本机 `127.0.0.1` 的连接仍可不使用 TLS。

验证方法：在 FE 以外的主机上执行以下命令，应返回 `ERROR 5205 (HY000): Connections using insecure transport are prohibited`：

```Bash
mysql -h <fe_host> -P <query_port> -u <user> -p --ssl-mode=DISABLED
```

## 使用限制 {/* #limitations */}

- `ssl_named_groups` 不能填写有限域组（`ffdhe2048` 至 `ffdhe8192`）。设置后 FE 会拒绝 DHE，TLS 1.2 客户端须使用 ECDHE。原因是 JDK 17 和 JDK 21 自带的 TLS 实现无法只放行指定的 DHE 组。
- JDK 17 和 JDK 21 自带的 TLS 实现不支持混合后量子密钥交换组，例如 `X25519MLKEM768`。
- `ssl_named_groups` 中的先后顺序不代表优先级：在双方都接受的组中，FE 选用客户端最先提供的那个。

## 回退

从 **fe.conf** 中删除 `ssl_named_groups`（或 JVM 参数 `-Djdk.tls.namedGroups`）和 `ssl_cipher_whitelist`，然后重启 FE。如需重新接受不使用 TLS 的 MySQL 连接，也请删除 `ssl_force_secure_transport`。

## 参数说明 {/* #parameters */}

以下参数均在 **fe.conf** 中配置。其中 `ssl_named_groups`、`ssl_cipher_whitelist` 和 `enable_https` 只在启动时生效。

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `ssl_named_groups` | 空 | FE 接受的密钥交换组，多个组之间用逗号分隔，例如 `secp384r1,secp521r1`。为空时接受 JVM 启用的全部组，包括 DHE。可以填写 JVM 启用的任意组（有限域组除外）；设置后 FE 同时拒绝 DHE。 |
| `ssl_cipher_whitelist` | 空 | FE 接受的密码套件，多个套件之间用逗号分隔，同时作用于 TLS 1.2 和 TLS 1.3。每一项都是正则表达式。为空时接受 JVM 的默认密码套件。 |
| `ssl_force_secure_transport` | `false` | 是否拒绝不使用 TLS 的 MySQL 连接（来自 `127.0.0.1` 的连接除外）。 |
| `enable_https` | `false` | 是否在 `https_port` 上接受 HTTPS 连接。 |
| `ssl_keystore_location`、`ssl_keystore_password`、`ssl_key_password` | 空 | 存放服务端证书及其私钥的 keystore，以及相应的密码。 |

`ssl_named_groups` 可以填写 FE 所在 JVM 启用的密钥交换组，有限域组除外。如果 `JAVA_OPTS` 中设置了 `-Djdk.tls.namedGroups`，JVM 只启用其中列出的组。在 JDK 17 和 JDK 21 上使用默认设置时，`ssl_named_groups` 支持以下密钥交换组：

| 密钥交换组 | 类型 |
| --- | --- |
| `secp256r1`、`secp384r1`、`secp521r1` | 基于 NIST 曲线 P-256、P-384、P-521 的椭圆曲线 Diffie-Hellman |
| `x25519`、`x448` | 基于 Curve25519、Curve448 的椭圆曲线 Diffie-Hellman |
