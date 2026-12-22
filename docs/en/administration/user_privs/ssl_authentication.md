---
displayed_sidebar: docs
sidebar_position: 40
keywords: ['ssl', 'tls']
description: "From v3.4.1 onwards, StarRocks supports secure connections encrypted by SSL."
products: [oss, enterprise, anywhere]
---

# SSL Authentication

From v3.4.1 onwards, StarRocks supports secure connections encrypted by SSL. Unlike the traditional cleartext connections to DBMS, SSL connections provide endpoint verification and data encryption to ensure that the data transmitted between clients and StarRocks cannot be read by unauthorized users.

## Enable SSL authentication

### Configure FE nodes

To enable SSL authentication in StarRocks, configure the following parameters in the FE configuration file **fe.conf**:

- `ssl_keystore_location`: Specifies the path to the keystore file that stores the SSL certificate and key.
- `ssl_keystore_type`: The keystore type. Default value: empty, which means StarRocks automatically detects JKS and PKCS12. Set this parameter explicitly for formats such as BCFKS.
- `ssl_keystore_provider`: The security provider used to load the keystore. This parameter is optional.
- `ssl_keystore_password`: The password for accessing the keystore file. StarRocks requires this password to read the keystore file.
- `ssl_key_password`: The password for accessing the key. StarRocks requires this password to retrieve the key from the keystore.
- `ssl_truststore_location`: Specifies the path to the truststore file. This parameter is optional.
- `ssl_truststore_type`: The truststore type for MySQL SSL. Default value: empty, which means StarRocks automatically detects JKS and PKCS12. Set this parameter explicitly for formats such as BCFKS.
- `ssl_truststore_provider`: The security provider used to load the truststore for MySQL SSL. This parameter is optional.
- `ssl_truststore_password`: The password for accessing the truststore file. This parameter is required when `ssl_truststore_location` is set.
- `ssl_security_provider_class`: The security provider class to register before loading the keystore or truststore. This parameter is optional.
- `ssl_security_provider_name`: The expected provider name. This parameter is optional.
- `ssl_security_provider_path`: The provider JAR path. This parameter is optional. If the provider JAR has already been added to the FE classpath, you do not need to set this parameter.
- `ssl_force_secure_transport`: Whether to force SSL authentication. Default value: `FALSE`. If this item is set to `TRUE`, the system will reject connections that are not encrypted with SSL.
- `ssl_client_auth`: Whether the FE asks clients for a certificate. Valid values: `none`, `want`, and `need`. Default value: `none`. See [Verify client certificates](#verify-client-certificates).

Example:

```Properties
ssl_keystore_location = // Path to the keystore file  
ssl_keystore_type =
ssl_keystore_password = // Password for the keystore file  
ssl_key_password = // Password for accessing the key  
```

To load a BCFKS keystore and truststore with the Bouncy Castle FIPS provider, put the provider JAR in the FE classpath, for example `$STARROCKS_HOME/lib`, or configure `ssl_security_provider_path`, and then add the following configurations. These parameters configure keystore and truststore loading only. They do not by themselves guarantee that the TLS engine uses a FIPS-validated JSSE provider.

```Properties
ssl_keystore_location = /path/to/starrocks-keystore.bcfks
ssl_keystore_type = BCFKS
ssl_keystore_provider = BCFIPS
ssl_keystore_password = // Password for the keystore file
ssl_key_password = // Password for accessing the key

ssl_truststore_location = /path/to/starrocks-truststore.bcfks
ssl_truststore_type = BCFKS
ssl_truststore_provider = BCFIPS
ssl_truststore_password = // Password for the truststore file

ssl_security_provider_class = org.bouncycastle.jcajce.provider.BouncyCastleFipsProvider
ssl_security_provider_name = BCFIPS
ssl_security_provider_path = /path/to/bc-fips.jar
```

### Generate SSL certificate

In a production environment, it is recommended to use certificates provided by certificate authorities.

In a development environment, you can generate a custom SSL certificate. Use the following command to generate an SSL certificate:

```Bash
keytool -genkeypair -alias starrocks \
    -keypass <ssl_key_password> \
    -keyalg RSA -keysize 1024 -validity 365 \
    -keystore <ssl_keystore_location> \
    -storepass <ssl_keystore_password>
```

Parameters:

- `-keypass`: The key password, corresponding to `ssl_key_password` in  **fe.conf**.
- `-storepass`: The keystore file password, corresponding to `ssl_keystore_password` in  **fe.conf**.
- `-keystore`: The storage path of the keystore file, corresponding to `ssl_keystore_location` in  **fe.conf**.

### Enable SSL on client

StarRocks is compatible with the MySQL protocol. For MySQL clients, SSL authentication is enabled by default.

For JDBC connections, add the following options:

```Properties
useSSL=true
verifyServerCertificate=false
```

## Verify client certificates

By default, the FE does not ask clients for a certificate. To have the FE verify client certificates on TLS connections to the MySQL protocol port, set `ssl_client_auth` and a truststore that holds the CA certificates that sign the client certificates:

```Properties
ssl_client_auth = need
ssl_truststore_location = // Path to the truststore file with the client CA certificates
ssl_truststore_password = // Password for the truststore file
```

- `want`: The FE asks for a certificate. A client that presents no certificate can still connect. A client that presents a certificate that the truststore does not verify is refused.
- `need`: The FE refuses TLS connections whose client presents no certificate or a certificate that the truststore does not verify.

`ssl_client_auth` applies only to TLS connections. To refuse MySQL connections without TLS, also set `ssl_force_secure_transport` to `true`.

The FE does not start if `ssl_client_auth` is `want` or `need` while `ssl_keystore_location` or `ssl_truststore_location` is empty. Changes require FE restart.

## Configure TLS key exchange

You can limit the key exchange groups that the FE accepts on TLS connections with the FE parameter `ssl_named_groups`. To remove weak algorithms on the FE, see [Harden TLS on FE Nodes](./tls_hardening.md).

## Disable SSL authentication

To disable SSL authentication, follow these steps:

- **MySQL client**: Add the option `--ssl-mode=DISABLED`.
- **JDBC**: Remove `useSSL=true` and `verifyServerCertificate=false`.

## LDAP authentication

See [Authentication methods](./authentication/ldap_authentication.md) for detailed instructions on enabling LDAP authentication.

For JDBC connections, since StarRocks supports SSL authentication, you do not need to customize `AuthPlugin`. You can use the built-in `MysqlClearPasswordPlugin`.

- When using JDBC 5 with LDAP authentication, configure the following settings:

  ```Properties
  authenticationPlugins: com.mysql.jdbc.authentication.MysqlClearPasswordPlugin
  defaultAuthenticationPlugin: com.mysql.jdbc.authentication.MysqlClearPasswordPlugin
  disabledAuthenticationPlugins: com.mysql.jdbc.authentication.MysqlNativePasswordPlugin
  ```

- When using JDBC 8 with LDAP authentication, configure the following settings:

  ```Properties
  authenticationPlugins: com.mysql.cj.protocol.a.authentication.MysqlClearPasswordPlugin
  defaultAuthenticationPlugin: com.mysql.cj.protocol.a.authentication.MysqlClearPasswordPlugin
  disabledAuthenticationPlugins: com.mysql.cj.protocol.a.authentication.MysqlNativePasswordPlugin
  ```

## FAQ

#### Q1: When I connect to StarRocks using DBeaver, an error is returned "Unable to load authentication plugin 'mysql_native_password'"

A: You need to upgrade JDBC 5 to version 5.1.46 or later.
