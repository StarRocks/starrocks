---
displayed_sidebar: docs
description: "Create and manage users in StarRocks using native password-based authentication through SQL commands for local identity verification."
sidebar_position: 10
products: [oss, enterprise, cloud, anywhere]
---

# 本地身份验证


通过 SQL 命令在 StarRocks 中使用本地身份验证创建和管理用户。

StarRocks 本地身份验证是一种基于密码的身份验证方法。此外，StarRocks 还支持与外部身份验证系统集成，如 LDAP。更多说明，请参见[通过安全集成认证用户](./security_integration.md)。

:::note

具有系统定义角色 `user_admin` 的用户可以在 StarRocks 中创建用户、修改用户和删除用户。

:::

StarRocks 集群最初创建时，系统会自动生成 `root` 用户，该用户拥有 root 权限。由于 `root` 用户、角色的权限范围过大，建议您在后续使用和维护集群时创建新的用户和角色，避免直接使用此用户和角色。`root` 用户的密码请您妥善保管。

:::product oss enterprise anywhere

## 设置 root 用户的初始密码

默认情况下，新集群的 `root` 用户没有密码。如需让 FE 在接受连接之前为其设置密码，请在启动集群之前，在所有 FE 节点的 **fe/conf/fe.conf** 中设置 `initial_root_password_mode`。仅当 `root` 使用本地身份验证且没有密码时，FE 才会设置密码，不会替换已有的密码。

### 生成随机密码

1. 在所有 FE 节点的 **fe/conf/fe.conf** 中添加以下配置项，然后启动 FE：

   ```Properties
   initial_root_password_mode = generate
   ```

2. 在 Leader FE 上读取密码。`<meta_dir>` 为 FE 的元数据目录。如果首次启动后 Leader 发生过切换，请在 **fe.log** 中搜索 `generated the initial password of root`，查找该文件所在的 FE。

   ```Bash
   cat <meta_dir>/initial_root_password
   ```

3. 使用该密码以 `root` 用户连接 StarRocks，并[修改密码](#重置用户密码)。之后可以删除该文件。

### 提供密码的哈希值

使用这种方式时，集群不会接触到明文密码。

1. 选定密码，并在可信的机器上计算其哈希值。命令等待输入时，输入密码：

   ```Bash
   IFS= read -rs PASSWORD
   echo "*$(printf '%s' "$PASSWORD" | openssl dgst -sha1 -binary | openssl dgst -sha1 | awk '{print $NF}')"
   ```

   哈希值由一个星号（`*`）和 40 位十六进制数字组成。`password()` 函数返回相同的哈希值，字母为大写。

2. 在所有 FE 节点上，将哈希值保存到 FE 可以读取的文件中，在 **fe/conf/fe.conf** 中添加以下配置项，然后启动 FE：

   ```Properties
   initial_root_password_mode = hash
   initial_root_password_hash_file = <path_of_the_hash_file>
   ```

   如果 FE 无法读取到有效的哈希值，会将原因写入 **fe.log** 并退出。

3. 使用选定的密码以 `root` 用户连接 StarRocks。之后可以删除哈希值文件。

:::

:::product oss

### 在 Kubernetes 上设置初始密码

FE、BE 和 CN Pod 以 `root` 用户登录来加入集群，因此需要通过环境变量 `MYSQL_PWD` 获取密码。请使用 `hash` 模式，因为在 Pod 启动之前无法得知 `generate` 模式生成的密码。

1. 分别为密码和哈希值创建 Secret：

   ```Bash
   kubectl create secret generic starrocks-root-pass --from-literal=password='<password>'
   kubectl create secret generic starrocks-root-hash --from-literal=hash='<hash>'
   ```

2. 在 `kube-starrocks` Helm Chart 的 values 文件中添加以下设置，并保留 `starrocksFESpec.config` 中已有的其他配置项。`initPassword` 用于将密码传递给各 Pod。

   ```YAML
   starrocks:
     initPassword:
       enabled: true
       passwordSecret: starrocks-root-pass
     starrocksFESpec:
       config: |
         initial_root_password_mode = hash
         initial_root_password_hash_file = /etc/starrocks-root-hash/hash
       secrets:
         - name: starrocks-root-hash
           mountPath: /etc/starrocks-root-hash
   ```

3. 使用该 values 文件部署集群。参见[使用 Helm 部署 StarRocks 集群](../../../deployment/helm.md)。

:::

## 创建用户

您可以通过指定用户身份、身份验证方法以及可选的默认角色来创建用户。要为用户启用本地身份验证，您需要明确指定明文或密文密码。

以下示例创建用户 `jack`，仅允许其从 IP 地址 `172.10.1.10` 连接，启用本地身份验证，将密码设置为明文 `12345`，并将角色 `example_role` 作为其默认角色分配给它：

```SQL
CREATE USER jack@'172.10.1.10' IDENTIFIED BY '12345' DEFAULT ROLE 'example_role';
```

:::note
- StarRocks 在存储用户密码之前会对其进行加密。您可以使用 password() 函数获取加密后的密码。
- 如果在创建用户时未指定默认角色，则会为用户分配系统定义的默认角色 `PUBLIC`。
:::

用户的默认角色在连接到 StarRocks 时会自动激活。有关如何在连接后为用户启用所有（默认和授予的）角色的说明，请参见[启用所有角色](../authorization/User_privilege.md#启用所有角色)。

有关创建用户的更多信息和高级说明，请参见[CREATE USER](../../../sql-reference/sql-statements/account-management/CREATE_USER.md)。

## 变更用户

您可以更改用户的密码、默认角色或属性。

有关如何更改用户默认角色的说明，请参见[更改用户的默认角色](../authorization/User_privilege.md#更改用户的默认角色)。

### 变更用户属性

您可以使用 [ALTER USER](../../../sql-reference/sql-statements/account-management/ALTER_USER.md) 设置用户的属性。

以下示例将用户 `jack` 的最大连接数设置为 `1000`。具有相同用户名的用户身份共享相同的属性。

因此，您只需为 `jack` 设置属性，此设置将对所有具有用户名 `jack` 的用户身份生效。

```SQL
ALTER USER 'jack' SET PROPERTIES ("max_user_connections" = "1000");
```

### 重置用户密码

您可以使用 [SET PASSWORD](../../../sql-reference/sql-statements/account-management/SET_PASSWORD.md) 或 [ALTER USER](../../../sql-reference/sql-statements/account-management/ALTER_USER.md) 重置用户的密码。

> **NOTE**
>
> - 任何用户都可以在不需要任何权限的情况下重置自己的密码。

以下两个示例都将 `jack` 的密码重置为 `54321`：

- 使用 SET PASSWORD 重置密码：

  ```SQL
  SET PASSWORD FOR jack@'172.10.1.10' = PASSWORD('54321');
  ```

- 使用 ALTER USER 重置密码：

  ```SQL
  ALTER USER jack@'172.10.1.10' IDENTIFIED BY '54321';
  ```

#### 重置遗失的 root 用户密码

只有 `root` 用户本身可以设置其密码。如果您丢失了 `root` 用户的密码并且无法连接到 StarRocks，可以通过以下步骤重置：

1. 在 **所有 FE 节点** 的配置文件 **fe/conf/fe.conf** 中添加以下配置项以禁用用户身份验证：

   ```YAML
   enable_auth_check = false
   ```

2. 重启 **所有 FE 节点** 以使配置生效。

   ```Bash
   ./fe/bin/stop_fe.sh
   ./fe/bin/start_fe.sh
   ```

3. 从 MySQL 客户端通过 `root` 用户连接到 StarRocks。禁用用户身份验证时，无需指定密码。

   ```Bash
   mysql -h <fe_ip_or_fqdn> -P<fe_query_port> -uroot
   ```

4. 重置 `root` 用户的密码。

   ```SQL
   SET PASSWORD for root = PASSWORD('xxxxxx');
   ```

5. 通过在 **所有 FE 节点** 的配置文件 **fe/conf/fe.conf** 中将配置项 `enable_auth_check` 设置为 `true` 来重新启用用户身份验证。

   ```YAML
   enable_auth_check = true
   ```

6. 重启 **所有 FE 节点** 以使配置生效。

   ```Bash
   ./fe/bin/stop_fe.sh
   ./fe/bin/start_fe.sh
   ```

7. 从 MySQL 客户端使用 `root` 用户和新密码连接到 StarRocks，以验证密码是否重置成功。

   ```Bash
   mysql -h <fe_ip_or_fqdn> -P<fe_query_port> -uroot -p<xxxxxx>
   ```

## 删除用户

您可以使用 [DROP USER](../../../sql-reference/sql-statements/account-management/DROP_USER.md) 删除用户。

以下示例删除用户 `jack`：

```SQL
DROP USER jack@'172.10.1.10';
```

## 查看用户

您可以使用 SHOW USERS 查看 StarRocks 集群中的所有用户。

```SQL
SHOW USERS;
```

## 查看用户属性

您可以使用 [SHOW PROPERTY](../../../sql-reference/sql-statements/account-management/SHOW_PROPERTY.md) 查看用户的属性。

以下示例显示用户 `jack` 的属性：

```SQL
SHOW PROPERTY FOR 'jack';
```

或者查看特定属性：

```SQL
SHOW PROPERTY FOR 'jack' LIKE 'max_user_connections';
```
