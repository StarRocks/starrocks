---
displayed_sidebar: docs
description: "SHOW GRANTS displays all privileges and roles granted to a user or role."
products: [oss, enterprise, cloud, anywhere]
---

# SHOW GRANTS

## 説明

ユーザーまたはロールに付与されたすべての権限を表示します。

ロールと権限の詳細については、[権限の概要](../../../administration/user_privs/authorization/user_privs.md)を参照してください。

AI 権限も同じ出力形式を使用します。`CREATE AI PROVIDER ON SYSTEM`、`USAGE ON AI FUNCTION`、`USAGE ON ALL AI FUNCTIONS`、および `AI PROVIDER` または `ALL AI PROVIDERS` に対する `USAGE`、`ALTER`、`DROP` 権限が表示されます。プロバイダー名は引用され、削除済みプロバイダーへの付与は省略されます。付与は UUID に結び付くため、同じ名前で再作成しても以前の付与は復元されません。

:::tip
すべてのロールとユーザーは、自分に付与された権限や割り当てられたロールを確認できます。指定されたユーザーまたはロールの権限を表示できるのは、`user_admin` ロールを持つユーザーのみです。
:::

## 構文

```SQL
SHOW GRANTS; -- 現在のユーザーの権限を表示します。
SHOW GRANTS FOR CURRENT_USER[()]; -- 現在のユーザーの権限を表示します（MySQL互換構文）。
SHOW GRANTS FOR ROLE <role_name>; -- 特定のロールの権限を表示します。
SHOW GRANTS FOR <user_identity>; -- 特定のユーザーの権限を表示します。
```

## パラメータ

- `CURRENT_USER[()]`: 現在のセッションユーザーの権限を返します。括弧は省略可能です。この形式は `SHOW GRANTS` と同等であり、接続初期化時にこのステートメントを自動的に発行する MySQL クライアント（Metabase、DBeaver など）との互換性のために提供されています。
- role_name
- user_identity

返されるフィールド:

```SQL
-- 特定のユーザーの権限を表示します。
+--------------+--------+---------------------------------------------+
|UserIdentity  |Catalog | Grants                                      |
+--------------+--------+---------------------------------------------+

-- 特定のロールの権限を表示します。
+-------------+--------+-------------------------------------------------------+
|RoleName     |Catalog | Grants                                                |
+-------------+-----------------+----------------------------------------------+
```

| **フィールド** | **説明** |
| ------------ | ------------------------------------------------------------ |
| UserIdentity | ユーザーの権限を照会したときに表示されるユーザーの識別情報です。 |
| RoleName     | ロールの権限を照会したときに表示されるロール名です。 |
| Catalog      | カタログ名です。<br />StarRocks 内部カタログで GRANT 操作が行われた場合は `default` が返されます。<br />外部カタログで GRANT 操作が行われた場合は外部カタログの名前が返されます。<br />`Grants` 列に表示される操作がロールの割り当てである場合は `NULL` が返されます。 |
| Grants       | 特定の GRANT 操作です。 |

## 例

```SQL
mysql> SHOW GRANTS;
+--------------+---------+----------------------------------------+
| UserIdentity | Catalog | Grants                                 |
+--------------+---------+----------------------------------------+
| 'root'@'%'   | NULL    | GRANT 'root', 'testrole' TO 'root'@'%' |
+--------------+---------+----------------------------------------+

mysql> SHOW GRANTS FOR CURRENT_USER();
+--------------+---------+----------------------------------------+
| UserIdentity | Catalog | Grants                                 |
+--------------+---------+----------------------------------------+
| 'root'@'%'   | NULL    | GRANT 'root', 'testrole' TO 'root'@'%' |
+--------------+---------+----------------------------------------+

mysql> SHOW GRANTS FOR 'user_g'@'%';
+-------------+-------------+-----------------------------------------------------------------------------------------------+
|UserIdentity |Catalog      |Grants                                                                                         |
+-------------+-------------------------------------------------------------------------------------------------------------+
|'user_g'@'%' |NULL         |GRANT role_g, public to `user_g`@`%`;                                                          | 
|'user_g'@'%' |NULL         |GRANT IMPERSONATE ON USER `user_a`@`%` TO USER `user_g`@`%`;                                |    
|'user_g'@'%' |default      |GRANT CREATE_DATABASE ON CATALOG default_catalog TO USER `user_g`@`%`;                         | 
|'user_g'@'%' |default      |GRANT ALTER, DROP, CREATE_TABLE ON DATABASE db1 TO USER `user_g`@`%`;                          | 
|'user_g'@'%' |default      |GRANT CREATE_VIEW ON DATABASE db1 TO USER `user_g`@`%` WITH GRANT OPTION;                      | 
|'user_g'@'%' |default      |GRANT ALTER, DROP, SELECT, INGEST, EXPORT, DELETE, UPDATE ON TABLE db.* TO USER `user_g`@`%`;  | 
|'user_g'@'%' |default      |GRANT ALTER, DROP, SELECT ON VIEW db2.view TO USER `user_g`@`%`;                               | 
|'user_g'@'%' |Hive_catalog |GRANT USAGE ON CATALOG Hive_catalog TO USER `user_g`@`%`                                       |
+-------------+--------------+-----------------------------------------------------------------------------------------------+

mysql> SHOW GRANTS FOR ROLE role_g;
+-------------+--------+-------------------------------------------------------+
|RoleName     |Catalog | Grants                                                |
+-------------+-----------------+----------------------------------------------+
|role_g       |NULL    | GRANT role_p, role_test TO ROLE role_g;               | 
|role_g       |default | GRANT SELECT ON *.* TO ROLE role_g WITH GRANT OPTION; | 
+-------------+--------+--------------------------------------------------------+
```

## 参照

[GRANT](GRANT.md)
