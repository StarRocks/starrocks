---
displayed_sidebar: docs
sidebar_position: 40
description: "From v3.5.0 onwards, StarRocks supports authenticating client access using JSON Web Tokens."
products: [oss, enterprise, cloud, anywhere]
---

# JSON Web Token Authentication

This topic describes how to enable JSON Web Token authentication in StarRocks.

From v3.5.0 onwards, StarRocks supports authenticating client access using JSON Web Tokens.

JSON Web Token (JWT) is an open standard (RFC 7519) that defines a compact and self-contained way for securely transmitting information between parties as a JSON object. This information can be verified and trusted because it is digitally signed. JWTs can be signed using a secret (with the HMAC algorithm) or a public/private key pair using RSA or ECDSA.

This topic describes how to manually create and authenticate users using JWT in StarRocks. For instructions on how to integrate StarRocks with JWT authentication using security integration, see [Authenticate with Security Integration](./security_integration.md). For more information on how to authenticate user groups using JWT, see [Authenticate User Groups](../group_provider.md).

## Prerequisites

If you want to connect to StarRocks from a MySQL client, the MySQL client version must be 9.1 or later. From 9.1, the `authentication_openid_connect_client` plugin ships with all MySQL client distributions, community distributions included.

## Create a user with JWT

When creating a user, specify the authentication method as JWT by `IDENTIFIED WITH authentication_jwt [AS '{xxx}']`. `{xxx}` is the JWT properties of the user. In addition to the following method, you can configure the default JWT properties in the FE configuration file. You need to manually modify all **fe.conf** files and restart all FEs for configuration to take effect. After the FE configurations are set, StarRocks will use the default properties specified in your configuration file and you can omit the `AS '{xxx}'` part.

Syntax:

```SQL
CREATE USER <username> IDENTIFIED WITH authentication_jwt [AS 
'{
  "jwks_url": "<jwks_url>",
  "principal_field": "<principal_field>",
  "required_issuer": "<required_issuer>",
  "required_audience": "<required_audience>"
}']
```

| Property            | Corresponding FE Configuration | Description                                                                                                            |
| ------------------- | ------------------------------ | ---------------------------------------------------------------------------------------------------------------------- |
| `jwks_url`          | `jwt_jwks_url`                 | The URL to the JSON Web Key Set (JWKS) service or the path to the public key local file under the `fe/conf` directory. |
| `principal_field`   | `jwt_principal_field`          | The field in the JWT that identifies the subject. The default value is `sub`. The value of this field must be identical with the username for logging in to StarRocks. From v4.2.1 onwards, to extract a value from a nested claim, specify an [RFC 6901 JSON Pointer](https://datatracker.ietf.org/doc/html/rfc6901) (a path starting with `/`). Use `~1` to escape `/` and `~0` to escape `~` in key names. |
| `required_issuer`   | `jwt_required_issuer`          | (Optional) The list of strings used to identify the issuers (`iss`) in the JWT. The JWT is considered valid only if one of the values in the list match the JWT issuer. |
| `required_audience` | `jwt_required_audience`        | (Optional) The list of strings used to identify the audience (`aud`) in the JWT. The JWT is considered valid only if one of the values in the list match the JWT audience. |

Example:

```SQL
CREATE USER tom IDENTIFIED WITH authentication_jwt AS
'{
  "jwks_url": "http://localhost:38080/realms/master/protocol/jwt/certs",
  "principal_field": "preferred_username",
  "required_issuer": "http://localhost:38080/realms/master",
  "required_audience": "starrocks"
}';
```

If you have set the JWT properties in the FE configuration files, you can directly execute the following statement:

```SQL
CREATE USER tom IDENTIFIED WITH authentication_jwt;
```

## Connect from MySQL client with JWT

To connect from a MySQL client to StarRocks using JWT, you need to enable the `authentication_openid-connect_client` plugin, and pass the necessary token (using the path to the token file) to authenticate the mapped user.

Syntax:

```Bash
mysql -h <hostname> -P <query_port> --authentication-openid-connect-client-id-token-file=<path_to_token_file> -u <username>
```

Example:

```Bash
mysql -h 127.0.0.1 -P 9030 --authentication-openid-connect-client-id-token-file=/path/to/token/file -u tom
```

## Connect from a custom MySQL client with JWT

The `mysql` command-line client builds the authentication response for you. If you connect with a driver or your own client code (for example Node.js, Python, Go, or a custom JDBC plugin), your client must build it itself.

When a user authenticated by JWT connects, StarRocks asks the client to switch to the `authentication_openid_connect_client` client plugin. Your client must answer the switch request with the following payload:

| Part | Size | Description |
| --- | --- | --- |
| Capability flag | 1 byte | Client capability flag. Send `0x00`. |
| JWT | MySQL length-encoded string | The token, prefixed by its length in bytes. |

The length prefix of the token follows the standard MySQL length-encoded integer format:

| Token length | Prefix |
| --- | --- |
| Less than 251 bytes | 1 byte holding the length |
| 251 to 65,535 bytes | `0xFC`, then the length as a 2-byte little-endian integer |
| 65,536 to 16,777,215 bytes | `0xFD`, then the length as a 3-byte little-endian integer |
| 16,777,216 bytes or more | `0xFE`, then the length as an 8-byte little-endian integer |

Do not send the raw token bytes. StarRocks reads the first byte after the capability flag as the length prefix, so a raw token is cut short or rejected as malformed, and the authentication fails with an invalid-token error.

The following Python function builds the payload for a token:

```Python
def jwt_auth_response(token: str) -> bytes:
    data = token.encode("utf-8")
    n = len(data)
    if n < 251:
        prefix = bytes([n])
    elif n < 1 << 16:
        prefix = b"\xfc" + n.to_bytes(2, "little")
    elif n < 1 << 24:
        prefix = b"\xfd" + n.to_bytes(3, "little")
    else:
        prefix = b"\xfe" + n.to_bytes(8, "little")
    return b"\x00" + prefix + data
```

For example, a token of 1,300 bytes produces a payload that starts with `00 fc 14 05` and is 1,304 bytes long.

## Connect over HTTP or Arrow Flight with JWT

Users of a JWT security integration can also send the token as `Authorization: Bearer <token>` to the HTTP API (SQL API, Stream Load, Web UI) and to Arrow Flight SQL, with no user name. See [Connect over HTTP and Arrow Flight](./security_integration.md#connect-over-http-and-arrow-flight).

> A user created with `IDENTIFIED WITH authentication_jwt` can present its token only over the MySQL protocol, where the handshake carries the user name. To use a JWT on the HTTP API or Arrow Flight SQL, create a JWT [security integration](./security_integration.md) instead, and see [Where each authentication method works](./authentication.mdx#where-each-authentication-method-works).
