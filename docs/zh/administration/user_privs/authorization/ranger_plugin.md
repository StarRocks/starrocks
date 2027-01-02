---
displayed_sidebar: docs
description: "Manage StarRocks access permissions with Apache Ranger for centralized, fine-grained access control across the data ecosystem."
sidebar_position: 40
products: [oss, enterprise, cloud, anywhere]
---

# 使用 Apache Ranger 管理权限


[Apache Ranger](https://ranger.apache.org/) 提供了一个集中式的安全管理框架，用户可以通过可视化的 Web 页面来定制各种访问策略，决定哪些角色能访问哪些数据，对 Hadoop 生态的各个组件和服务进行细粒度的数据访问控制，确保数据的安全性和合规性。

Apache Ranger 提供以下核心模块：

- Ranger Admin：Ranger 的核心模块，内置了一个 Web 界面，用户可以通过界面或者 REST 接口来创建和更新安全策略。Hadoop 生态各个组件的 Plugin 定期对这些策略进行轮询和拉取。
- Agent Plugin：嵌入到 Hadoop 生态圈组件的 Plugin，定期从 Ranger Admin 拉取安全策略，存储在本地文件中。当用户访问组件时，Plugin 会根据安全策略对请求进行安全评估，将结果反馈给相应组件。
- User Sync：用于拉取用户和用户组的信息，将用户和用户组的权限数据同步到 Ranger 的数据库中。

除了原生的 RBAC 权限系统，StarRocks 3.1.9 及后续版本还支持通过 Apache Ranger 来进行访问控制。目前 StarRocks 在能力上支持：

- 通过 Ranger 创建 Access policy、Masking policy、Row-level filter policy。
- 支持 Ranger 审计日志。
- 暂不支持 Kerberos 认证的 Ranger Server。
- 暂不支持由 JavaScript 求值的 Ranger 策略条件，例如 `expression` 条件和 tag 策略的 `accessed-after-expiry` 条件，详见下方说明。
- 同一个 Apache Ranger 中可以注册多个 StarRocks Service 管理不同 StarRocks 集群的权限。

:::note

StarRocks FE 运行在 JDK 17 及以上版本，其中不带 JavaScript 引擎。Ranger 无法对 JavaScript 条件求值时，会把该条件当作满足，并在每次求值时打印 `failed to evaluate condition '<condition>': script engine not found`。例如，带 `expression` 条件的允许项会不检查表达式而直接放行。因此，不要在作用于 StarRocks 的策略中使用这类条件。

FE 加载策略时还会打印 `failed to initialize condition 'accessed-after-expiry'`。它来自 Ranger Admin 默认为 service 关联的 tag service 中的 `EXPIRES_ON` 策略。只要没有资源带 `EXPIRES_ON` 标签，这条日志就没有影响。带该标签的资源在过期日期之前也会被拒绝访问。

:::

本文介绍 StarRocks 与 Apache Ranger 集成后的权限控制方式以及集成过程。关于如何在 Ranger 上创建权限策略来管理数据安全，参见 [Apache Ranger 官网](https://ranger.apache.org/)。

## 权限控制方式

StarRocks 集成 Apache Ranger 后可以实现以下权限控制方式：

- 在 Ranger 中创建 StarRocks Service 实现权限控制。用户访问 StarRocks 内表、外表或其他对象时，会根据 StarRocks Service 中配置的访问策略来进行访问控制。
- 对于 External Catalog，可以复用 Ranger 上的外部 Service（如 Hive Service）实现访问控制。StarRocks 支持对于不同的 Catalog 匹配不同的 Ranger service。用户访问外部数据源时，会直接根据数据源对应的 Service 来进行访问控制。

通过集成 Apache Ranger，您可以实现以下访问控制模式：

- 全部使用 Ranger 进行权限管理，在 StarRocks Service 内统一管理内表、外表及所有对象。
- 全部使用 Ranger 进行权限管理。对于内表及内部对象，在 StarRocks Service 内管理；对于 External Catalog，无需额外创建，直接复用对应外部数据源对应的 Ranger Service。
- External Catalog 使用 Ranger 进行权限管理，复用外部数据源对应的 Ranger Service；内部对象及内部表使用StarRocks 原生 RBAC 鉴权模式，不集成 Ranger。

**权限管理流程：**

1. 对于用户认证，您也可以选择通过 LDAP 来完成。Ranger 可以同步 LDAP 用户，并对其进行权限规则配置。StarRocks 也可以通过 LDAP 完成用户登录认证。
2. 在用户发起查询时，StarRocks 会对查询语句进行解析，向 Ranger 传递用户信息及所需权限；Ranger 则会在对应 Service 中根据创建的访问策略来判断用户是否有访问权限，并向 StarRocks 返回鉴权结果。如果用户有访问权限，StarRocks 会返回查询数据；如果用户无访问权限，StarRocks 会返回报错。

## 前提条件

- 已经部署安装 Apache Ranger 2.1.0 及以上版本。详细的部署步骤，参见 [快速开始](https://ranger.apache.org/quick_start_guide.html)。
- 确保 StarRocks 所有 FE 机器都能够访问 Ranger。您可以在 FE 节点的机器上执行以下语句来判断:

  ```SQL
  telnet <ranger-ip> <ranger-port>
  ```

  如果显示 `Connected to <ip>`，则表示连接成功。

## 在 Ranger 上集成 StarRocks Service

### 安装 ranger-starrocks-plugin（可选）

:::note
本步骤的主要目的是使用 Ranger 的对象名称自动补全功能，非必要步骤。在 Ranger 中授权时，通常对象的数量都较多、名称较长，Ranger 提供了自动补全功能，即输入对象名称的一部分时，Ranger 可以自动补全对象的完整名称，从而方便授权。如果您没有 Ranger 集群的操作权限或不需要此功能，可以跳过本步骤。
需要注意，如果您并未安装此plugin，则无法使用测试连接（Test connection）功能，但这并不代表您无法成功创建 StarRocks Service。
:::

1. 在 Ranger Admin 的 `ews/webapp/WEB-INF/classes/ranger-plugins` 目录下创建 `starrocks` 文件夹。

   ```SQL
   mkdir {path-to-ranger}/ews/webapp/WEB-INF/classes/ranger-plugins/starrocks
   ```

2. 下载 [plugin-starrocks/target/ranger-starrocks-plugin-3.0.0-SNAPSHOT.jar](https://www.starrocks.io/download/community) 和 [mysql-connector-j.jar](https://dev.mysql.com/downloads/connector/j/)，并放入 `starrocks` 文件夹内。

3. 重启 Ranger Admin。

   -  Ranger 0.5.x:

      ```SQL
      ranger-admin restart
      ```
   - Ranger 2.x and above:
   
      ```SQL
      ./ews/ranger-admin-services.sh restart
      ```

### 在 Ranger Admin 上配置 StarRocks Service

:::note
本步骤的目的是在 Ranger Admin 上配置 StarRocks 服务，通过 Ranger 对 StarRocks 的对象进行权限管控。
:::

1. 拷贝 [ranger-servicedef-starrocks.json](https://github.com/StarRocks/starrocks/blob/main/conf/ranger/ranger-servicedef-starrocks.json) 至 StarRocks FE 机器或 Ranger 集群机器上的任意目录。

   ```SQL
   wget https://raw.githubusercontent.com/StarRocks/starrocks/main/conf/ranger/ranger-servicedef-starrocks.json
   ```

   :::note
   如果不需要开启 Ranger 的自动补全功能，即在上一步中没有安装 ranger-starrocks-plugin，您需要修改 .json 文件中的 `implClass` 为空，即：

   ```JSON
   "implClass": "",
   ```

   如果需要开启 Ranger 的自动补全功能，即在上一步中安装了 ranger-starrocks-plugin，需要修改 .json 文件中的 `implClass` 为 `org.apache.ranger.services.starrocks.RangerServiceStarRocks`，即：

   ```JSON
   "implClass": "org.apache.ranger.services.starrocks.RangerServiceStarRocks",
   ```

   :::

   如需通过 Ranger 授予视图和物化视图的 SELECT 权限，.json 文件中 `view` 和 `materialized_view` 两个资源的 `accessTypeRestrictions` 必须包含 `"select"`。如果没有，请先添加，再在下一步中添加或更新 service definition。

   如需通过 `accessed-from-cluster` 条件将策略项限定在特定的 StarRocks 集群，请将该条件添加到 .json 文件的 `policyConditions` 中。该文件只注册了 `ip-range`，而 Ranger 会忽略未注册的条件，因此如果没有该条目，限定某个集群的策略项会匹配来自所有集群的请求。之后再次更新 service definition（例如升级 StarRocks 后）时请保留该条目。只有在 FE 节点上启用后，请求才会携带 `starrocks` 以外的集群名称，详见下文“在 FE 节点上启用 Ranger”。

   ```JSON
   "policyConditions": [
     {
       "itemId": 100,
       "name": "ip-range",
       "evaluator": "org.apache.ranger.plugin.conditionevaluator.RangerIpMatcher",
       "evaluatorOptions": {},
       "label": "IP Address Range",
       "description": "IP Address Range"
     },
     {
       "itemId": 101,
       "name": "accessed-from-cluster",
       "evaluator": "org.apache.ranger.plugin.conditionevaluator.RangerAccessedFromClusterCondition",
       "evaluatorOptions": {},
       "label": "Accessed From Cluster",
       "description": "Accessed From Cluster"
     }
   ],
   ```

2. 使用 Ranger 的管理员账户运行以下命令，添加 StarRocks Service。

   ```Bash
   curl -u <ranger_adminuser>:<ranger_adminpwd> \
   -X POST -H "Accept: application/json" \
   -H "Content-Type: application/json" http://<ranger-ip>:<ranger-port>/service/plugins/definitions -d@ranger-servicedef-starrocks.json
   ```

   如果 Ranger 中已经注册过 StarRocks 的 service definition（例如升级 StarRocks 时），请改为更新，而不是重新添加：

   ```Bash
   curl -u <ranger_adminuser>:<ranger_adminpwd> \
   -X PUT -H "Accept: application/json" \
   -H "Content-Type: application/json" http://<ranger-ip>:<ranger-port>/service/public/v2/api/servicedef/name/starrocks -d@ranger-servicedef-starrocks.json
   ```

3. 登录 Ranger 界面 `http://<ranger-ip>:<ranger-host>/login.jsp`。可以看到界面上出现了 STARROCKS 服务。

   ![home](../../../_assets/ranger_home.png)

4. 点击 **STARROCKS** 后的加号 (`+`) 配置 StarRocks Service 信息。

   ![service config](../../../_assets/ranger_service_details.png)

   ![property](../../../_assets/ranger_properties.png)

   - `Service Name`: 服务名称，必填。
   - `Display Name`: 要显示在 STARROCKS 下的服务名称。如果不指定，则显示 `Service Name`。
   - `Username` 和 `Password`：FE 的账号和密码。用于后续创建 Policy 时对象名的自动补全，不影响 StarRocks 与 Ranger 的连通性。如果您希望使用自动补全功能，请至少配置一个默认激活 `db_admin` 角色的用户。
   - `jdbc.url`：填写 StarRocks 集群 FE 的 IP 及端口。

   下图展示了一个填写示例。

   ![example](../../../_assets/ranger_show_config.png)

   下图展示了页面上配置好的 service。

   ![service](../../../_assets/ranger_added_service.png)

5. 点击 **Test connection** 测试连通性，连通成功后保存。需要注意，如果您没有安装 ranger-starrocks-plugin，则可以跳过测试直接保存。

### 在 FE 节点上启用 Ranger

1. 在 StarRocks 集群的每一台 FE 机器上，在 `fe/conf` 文件夹内创建 [ranger-starrocks-security.xml](https://github.com/StarRocks/starrocks/blob/main/conf/ranger/ranger-starrocks-security.xml)，并将内容拷贝，必须修改两处内容并保存：

   - `ranger.plugin.starrocks.service.name` 改为刚刚创建的 StarRocks Service 的名称。
   - `ranger.plugin.starrocks.policy.rest.url` 改为 Ranger Admin 的地址。

   如需修改其他配置也可根据 Ranger 官方文档进行对应修改。比如可以修改 `ranger.plugin.starrocks.policy.pollIntervalMs` 来更改拉取权限变更的时间。

   ```SQL
   vim ranger-starrocks-security.xml

   ...
       <property>
           <name>ranger.plugin.starrocks.service.name</name>
           <value>starrocks</value> --改为 StarRocks Service 的名称。
           <description>
               Name of the Ranger service containing policies for this StarRocks instance
           </description>
       </property>
   ...


   ...
       <property>
           <name>ranger.plugin.starrocks.policy.rest.url</name>
           <value>http://localhost:6080</value> --改为 Ranger admin 的地址。
           <description>
               URL to Ranger Admin
           </description>
       </property>   
   ...
   ```

   如需区分共用同一个 StarRocks Service 的多个 StarRocks 集群，可将 `ranger.plugin.starrocks.access.cluster.name` 设置为当前集群的名称，并在所有 FE 上将 FE 配置项 `ranger_plugin_cluster_name_enabled` 设置为 `true`。此后访问请求会携带该名称，Ranger 审计日志会显示它。任意一项未设置时，请求携带 `starrocks`。如需在策略中通过 `accessed-from-cluster` 条件匹配该名称，请先按上文“在 Ranger Admin 上配置 StarRocks Service”中的说明在 service definition 中注册该条件。对于复用 Hive Service 的 External Catalog，需要在 `ranger-hive-security.xml` 中设置 `ranger.plugin.hive.access.cluster.name`，并在 Hive 的 service definition 中注册同样的条件。如果集群此前已经设置了该属性，请在启用该配置项前先更新条件匹配 `starrocks` 的策略，因为请求携带配置的名称后这些策略将不再匹配。

2. （可选）如果您希望使用 Ranger 的 Audit Log 功能，则需要在 StarRocks 集群每一台 FE 机器的 `fe/conf` 文件夹内创建 [ranger-starrocks-audit.xml](https://github.com/StarRocks/starrocks/blob/main/conf/ranger/ranger-starrocks-audit.xml)。将内容拷贝，**修改 `xasecure.audit.solr.solr_url` 中的 `solr_url` 为自己的 `solr_url`**，并保存文件。

   StarRocks 支持以下 Ranger 审计日志目的地：

   - Solr（逐条写入）：使用模板中的 `xasecure.audit.solr.*` 配置项。按模板的设置，查询会等待 Solr 收到该查询的审计事件。
   - Solr（批量写入）：使用 `xasecure.audit.destination.solr.*` 配置项。查询不会等待 Solr。请参考下面的示例。
   - 本地文件：把 `xasecure.audit.destination.file` 设为 `true`，并把 `xasecure.audit.destination.file.dir` 设为审计文件所在的目录。

   只要启用了任何一个 `xasecure.audit.destination.*` 配置项，Ranger 就会忽略所有 `xasecure.audit.<destination>.*` 配置项，包括 Solr 的配置项。如果需要同时写入 Solr 和本地文件，请同时启用 `xasecure.audit.destination.solr` 和 `xasecure.audit.destination.file`。

   如果需要把审计事件批量写入 Solr，请添加以下配置项：

   ```xml
   <property>
       <name>xasecure.audit.destination.solr</name>
       <value>true</value>
   </property>
   <property>
       <name>xasecure.audit.destination.solr.urls</name>
       <value>http://solr_host:8983/solr/ranger_audits</value>
   </property>
   <!-- 可选：Solr 不可用时，把审计事件保存在磁盘上。 -->
   <property>
       <name>xasecure.audit.destination.solr.batch.filespool.enable</name>
       <value>true</value>
   </property>
   <property>
       <name>xasecure.audit.destination.solr.batch.filespool.dir</name>
       <value>/path/to/ranger_audit_spool</value>
   </property>
   ```

   - `xasecure.audit.destination.solr.urls`：Solr collection 的 URL。多个 URL 之间用逗号分隔。如果使用 SolrCloud，请填写各节点的 URL。不支持通过 `xasecure.audit.destination.solr.zookeepers` 配置 ZooKeeper 地址。
   - `xasecure.audit.destination.solr.batch.filespool.*`：如果不启用，无法写入 Solr 的审计事件会被丢弃。如果启用，这些事件会保存在 FE 机器的指定目录中，待 Solr 恢复后重新发送；即使期间 FE 发生重启，也会重新发送。
   - `xasecure.audit.destination.solr.classname`：请勿设置。StarRocks 会自动将其设为自己的实现，因为 Ranger 自带的实现依赖 Jetty，而 FE 不包含 Jetty。
   - 批量写入不支持需要 Kerberos 认证的 Solr。此外，请勿在 FE 的 JVM 参数中设置 `java.security.auth.login.config`，否则即使 Solr 不使用 Kerberos，审计事件也无法批量写入 Solr。

   以上规则同样适用于 `ranger-hive-audit.xml`。

3. 修改所有 FE 的配置文件，添加 `access_control=ranger`。

   ```SQL
   vim fe.conf
   access_control=ranger 
   ```

4. 重启所有 FE。

   ```SQL
   -- 回到 FE 文件夹内
   cd..

   bin/stop_fe.sh
   bin/start_fe.sh
   ```

## 复用其他 Service 来为外表鉴权

对于 External Catalog，可以复用外部 Service（如 Hive Service）实现访问控制。StarRocks 支持对于不同的 Catalog 匹配不同的 Ranger service。用户访问外表时，会直接根据对应外表的 Service 来进行访问控制。用户权限与 Ranger 同名用户一致。

1. 复制您 Hive 集群中的 Ranger 相关配置文件 [ranger-hive-security.xml](https://github.com/StarRocks/ranger/blob/master/hive-agent/conf/ranger-hive-security.xml) 和 [ranger-hive-audit.xml](https://github.com/StarRocks/ranger/blob/master/hive-agent/conf/ranger-hive-audit.xml) 拷贝至所有 FE 机器的 `fe/conf` 文件下，请确保配置文件中 Ranger 的 IP 以及端口正确。
2. 重启所有 FE。
3. 配置 Catalog。

   - 创建 External Catalog 时，添加 PROPERTIES `"ranger.plugin.hive.service.name"`.

    ```SQL
      CREATE EXTERNAL CATALOG hive_catalog_1
      PROPERTIES (
          "type" = "hive",
          "hive.metastore.type" = "hive",
          "hive.metastore.uris" = "thrift://xx.xx.xx.xx:9083",
          "ranger.plugin.hive.service.name" = "<ranger_hive_service_name>"
      )
    ```

    - 也可以对已有的 External Catalog 添加该属性。将已有的 Catalog 转换为通过 Ranger 鉴权。

    ```SQL
      ALTER CATALOG hive_catalog_1
      SET ("ranger.plugin.hive.service.name" = "<ranger_hive_service_name>");
    ```

4. （可选）在库名前拼接 Catalog 名。只要 External Catalog 设置了 `ranger.plugin.hive.service.name`（例如 Hive、Iceberg、Hudi Catalog），本节就适用。

   Ranger 的 Hive Service 只有 `database`、`table`、`column` 三级，没有 Catalog 这一层。当多个 External Catalog 共用同一个 Hive Service（例如多个 AWS Glue Catalog）时，出现在多个 Catalog 里的同名库会命中同一批策略。为这类 Catalog 设置属性 `"ranger.plugin.hive.catalog_prefix.enabled" = "true"` 后，StarRocks 向 Ranger 发送的 `database` 资源会变成 `<catalog_name>_<database_name>`，而不是裸库名。例如，访问 `glue_prod.sales.orders` 时，会按 database 为 `glue_prod_sales` 的 Ranger 策略进行鉴权。

   ```SQL
   CREATE EXTERNAL CATALOG glue_prod
   PROPERTIES (
       "type" = "hive",
       "hive.metastore.type" = "glue",
       "aws.glue.region" = "us-west-2",
       "ranger.plugin.hive.service.name" = "<ranger_hive_service_name>",
       "ranger.plugin.hive.catalog_prefix.enabled" = "true"
   );

   -- 也可以对已有的 Catalog 设置，语句返回后新值即生效。
   ALTER CATALOG glue_prod
   SET ("ranger.plugin.hive.catalog_prefix.enabled" = "true");
   ```

   - 取值只能是 `true` 或 `false`，其他值会导致 CREATE 或 ALTER CATALOG 失败。
   - 未设置该属性时，Catalog 跟随 FE 配置项 `ranger_hive_catalog_prefix_enabled`（默认 `false`）。未设置 `ranger.plugin.hive.service.name` 的 Catalog 会忽略该属性。
   - Catalog 名与库名之间的分隔符由 FE 配置项 `ranger_hive_catalog_prefix_separator` 决定（默认 `_`）。共用同一个 Ranger Service 的所有 Catalog 必须使用相同的分隔符，因此该项只在全局配置。

## 后续步骤

添加完 StarRocks Service 后，您可以点击该服务，为服务创建权限策略，给不同的用户或用户组分配不同的权限。后续用户在访问 StarRocks 数据时，会根据这些策略进行访问控制。
