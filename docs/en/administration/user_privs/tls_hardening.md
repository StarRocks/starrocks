---
displayed_sidebar: docs
sidebar_position: 45
keywords: ['ssl', 'tls', 'hardening', 'key exchange', 'cipher']
description: "Configure FE nodes so that their TLS connections refuse weak key exchange groups, cipher suites, and protocol versions."
products: [oss, enterprise, anywhere]
---

# Harden TLS on FE Nodes

This topic describes how to remove weak algorithms from TLS connections to the MySQL protocol port (`query_port`, default `9030`) and the HTTPS port (`https_port`, default `8443`) of FE nodes. After the change, these connections use TLS 1.2 or TLS 1.3, key exchange on P-384 or P-521, and AES-256-GCM encryption only.

## Before you begin

For how to enable SSL on the FE and on clients, see [SSL Authentication](./ssl_authentication.md).

### Choose a method {/* #choose-a-method */}

:::product oss
From v4.2 onwards, limit the key exchange groups with the FE parameter `ssl_named_groups`. Earlier versions do not support it. On them, use the JVM option `-Djdk.tls.namedGroups` instead.
:::

### Understand what the settings cover {/* #understand-what-the-settings-cover */}

The settings apply only to TLS connections to `query_port` and `https_port` of FE nodes. They do not cover:

- MySQL connections without TLS. To refuse them, see [Step 6](#refuse-mysql-connections-without-tls).
- The HTTP port (`http_port`, default `8030`), which keeps serving HTTP without TLS when `enable_https = true`.
- BE and CN nodes, and the traffic between cluster nodes.
- Connections that the FE opens to other systems, such as object storage or LDAP servers. The JVM option `-Djdk.tls.namedGroups` limits their key exchange groups as well. Before you use it, make sure that these systems accept P-384 or P-521. With `ssl_named_groups`, you can limit these connections as well with the JVM options that the comment below `JAVA_OPTS` in **fe.conf** shows.

Protect the HTTP port and the traffic between cluster nodes at the network level, for example with firewall rules and a private network.

### Prepare a certificate {/* #prepare-a-certificate */}

Use a server certificate with an RSA key of at least 3072 bits or an EC key on P-384. With an EC certificate on P-256, the FE does not start with `ssl_named_groups`, and it accepts no TLS 1.2 connections with the JVM option.

For example, to create a private key and a certificate signing request (CSR) for your certificate authority (CA):

```Bash
# EC key on P-384
openssl req -new -newkey ec -pkeyopt ec_paramgen_curve:P-384 -nodes \
    -keyout fe.key -out fe.csr -subj "/CN=<fe_host>"
# Or an RSA key of 3072 bits
openssl req -new -newkey rsa:3072 -nodes \
    -keyout fe.key -out fe.csr -subj "/CN=<fe_host>"
```

When the CA returns the certificate `fe.crt`, package it with the private key and the CA certificate `ca.crt` into a PKCS12 keystore. The command asks for a password, which you use for both `ssl_keystore_password` and `ssl_key_password`:

```Bash
openssl pkcs12 -export -in fe.crt -inkey fe.key -certfile ca.crt -name starrocks -out fe.p12
```

### Check your clients {/* #check-your-clients */}

Clients must support TLS 1.2 or TLS 1.3 with key exchange on P-384 or P-521 and AES-256-GCM encryption. Java clients on JDK 17 or later, such as MySQL Connector/J, and clients built on OpenSSL 3.0 or later, such as the MySQL client of Ubuntu 24.04, support it with their default settings.

## Remove weak algorithms

### Step 1: Copy the keystore

Copy the keystore to every FE node. Make it readable only by the user that runs the FE.

### Step 2: Configure the FE

Add the following lines to **fe.conf** of every FE node. If you use the HTTPS port, also set `enable_https = true`. The same settings then apply to it.

```Properties
ssl_keystore_location = /path/to/fe.p12
ssl_keystore_password = <keystore_password>
ssl_key_password = <keystore_password>
ssl_named_groups = secp384r1,secp521r1
ssl_cipher_whitelist = TLS_AES_256_GCM_SHA384,TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384,TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384
```

- `ssl_named_groups` limits key exchange to P-384 and P-521.
- `ssl_cipher_whitelist` limits the cipher suites to AES-256-GCM, with ECDHE key exchange in TLS 1.2. Without it, the FE still accepts CBC and AES-128 cipher suites.

On versions that do not support `ssl_named_groups` (see [Choose a method](#choose-a-method)), leave out the `ssl_named_groups` line. Instead, append the JVM option to `JAVA_OPTS` in **fe.conf**, or to `JAVA_OPTS_FOR_JDK_11` if **fe.conf** sets it. The option limits key exchange to P-384 and P-521:

```Bash
JAVA_OPTS="<existing_options> -Djdk.tls.namedGroups=secp384r1,secp521r1"
```

### Step 3: Restart the FE nodes

Restart the FE nodes to apply the settings.

### Step 4: Check the FE log

With `ssl_named_groups`, **fe.log** of each FE node records the settings in effect, for example:

```Plain
TLS key exchange of the MySQL port: named groups=secp384r1,secp521r1, refused groups=x25519,secp256r1,x448,ffdhe2048,ffdhe3072,ffdhe4096,ffdhe6144,ffdhe8192
TLS key exchange of the HTTPS port: named groups=secp384r1,secp521r1, refused groups=x25519,secp256r1,x448,ffdhe2048,ffdhe3072,ffdhe4096,ffdhe6144,ffdhe8192
```

`refused groups` lists the other key exchange groups that the JVM of the FE enables. The second line appears only when `enable_https = true`.

### Step 5: Verify the configuration

Verify the configuration from any host that can reach the FE, with OpenSSL 3.5 or later. Replace `<fe_host>` and `<query_port>`. To check the HTTPS port, replace `<query_port>` with `<https_port>` and remove `-starttls mysql`.

| Command | Expected result |
| --- | --- |
| `openssl s_client -connect <fe_host>:<query_port> -starttls mysql -tls1_3 -groups P-384 </dev/null` | Succeeds. The output contains `Cipher is TLS_AES_256_GCM_SHA384`. |
| `openssl s_client -connect <fe_host>:<query_port> -starttls mysql -tls1_2 </dev/null` | Succeeds. The output contains `Cipher is ECDHE-RSA-AES256-GCM-SHA384`, or `ECDHE-ECDSA-AES256-GCM-SHA384` with an EC certificate. |
| `openssl s_client -connect <fe_host>:<query_port> -starttls mysql -tls1_3 -groups X25519 </dev/null` | Fails. |
| `openssl s_client -connect <fe_host>:<query_port> -starttls mysql -tls1_2 -cipher DHE-RSA-AES256-GCM-SHA384 </dev/null` | Fails. |
| `openssl s_client -connect <fe_host>:<query_port> -starttls mysql -tls1_2 -cipher ECDHE-RSA-AES256-SHA:ECDHE-ECDSA-AES256-SHA </dev/null` | Fails (CBC). |
| `openssl s_client -connect <fe_host>:<query_port> -starttls mysql -tls1_3 -ciphersuites TLS_AES_128_GCM_SHA256:TLS_CHACHA20_POLY1305_SHA256 </dev/null` | Fails. |
| `openssl s_client -connect <fe_host>:<query_port> -starttls mysql -tls1_1 -cipher 'DEFAULT:@SECLEVEL=0' </dev/null` | Fails. |

### Step 6 (optional): Refuse MySQL connections without TLS {/* #refuse-mysql-connections-without-tls */}

To refuse clients that connect to `query_port` without TLS, add the following line to **fe.conf** of every FE node, and restart the FE nodes:

```Properties
ssl_force_secure_transport = true
```

Before you set it, make sure that all clients use TLS, including connectors, BI tools, and monitoring scripts. Connections from `127.0.0.1` on the FE host itself are still accepted without TLS.

To check it, run the following command from a host other than the FE. It must fail with `ERROR 5205 (HY000): Connections using insecure transport are prohibited`:

```Bash
mysql -h <fe_host> -P <query_port> -u <user> -p --ssl-mode=DISABLED
```

## Limitations {/* #limitations */}

- `ssl_named_groups` cannot list the finite field groups `ffdhe2048` to `ffdhe8192`, and once it is set, the FE refuses DHE, so TLS 1.2 clients must use ECDHE. The JDK TLS implementation of JDK 17 and JDK 21 cannot limit DHE to selected groups.
- The JDK TLS implementation of JDK 17 and JDK 21 does not support hybrid post-quantum key exchange groups, such as `X25519MLKEM768`.
- The order of the groups in `ssl_named_groups` does not set a preference. Among the groups that both sides accept, the FE uses the first one that the client offers.

## Roll back

Remove `ssl_named_groups` or the `-Djdk.tls.namedGroups` option, and `ssl_cipher_whitelist`, from **fe.conf**, and restart the FE nodes. To accept MySQL connections without TLS again, also remove `ssl_force_secure_transport`.

## Parameters {/* #parameters */}

Configure these parameters in **fe.conf**. `ssl_named_groups`, `ssl_cipher_whitelist`, and `enable_https` take effect only at startup.

| Parameter | Default | Description |
| --- | --- | --- |
| `ssl_named_groups` | Empty | Comma-separated list of the key exchange groups to accept, for example `secp384r1,secp521r1`. Empty accepts all groups that the JVM enables, including DHE. The list can contain the groups that the JVM enables, except the finite field groups, and once the list is set, the FE also refuses DHE. |
| `ssl_cipher_whitelist` | Empty | Comma-separated list of the cipher suites to accept, for both TLS 1.2 and TLS 1.3. Each entry is a regular expression. Empty accepts the default cipher suites of the JVM. |
| `ssl_force_secure_transport` | `false` | Refuse MySQL connections without TLS, except from `127.0.0.1`. |
| `enable_https` | `false` | Accept HTTPS connections on `https_port`. |
| `ssl_keystore_location`, `ssl_keystore_password`, `ssl_key_password` | Empty | The keystore that holds the server certificate and its private key, and its passwords. |

`ssl_named_groups` accepts the key exchange groups that the JVM of the FE enables, except the finite field groups. If `JAVA_OPTS` sets `-Djdk.tls.namedGroups`, the JVM enables only the groups that it lists. On JDK 17 and JDK 21 with default settings, `ssl_named_groups` accepts the following groups:

| Group | Type |
| --- | --- |
| `secp256r1`, `secp384r1`, `secp521r1` | Elliptic curve Diffie-Hellman on the NIST curves P-256, P-384, and P-521 |
| `x25519`, `x448` | Elliptic curve Diffie-Hellman on Curve25519 and Curve448 |
