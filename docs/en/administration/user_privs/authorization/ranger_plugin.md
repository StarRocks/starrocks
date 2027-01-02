---
displayed_sidebar: docs
sidebar_position: 40
description: "How to manage StarRocks access permissions with Apache Ranger for centralized, fine-grained access control."
products: [oss, enterprise, cloud, anywhere]
---

# Manage permissions with Apache Ranger


[Apache Ranger](https://ranger.apache.org/) provides a centralized security management framework that allows users to customize access policies through a visual web page. This helps determine which roles can access which data and exercise fine-grained data access control for various components and services in the Hadoop ecosystem.

Apache Ranger provides the following core modules:

- **Ranger Admin**: the core module of Ranger with a built-in web page. Users can create and update security policies on this page or through a REST interface. Plugins of various components of the Hadoop ecosystem poll and pull these policies at a regular basis.
- **Agent Plugin**: plugins of components embedded in the Hadoop ecosystem. These plugins pull security policies from Ranger Admin on a regular basis and store the policies in local files. When users access a component, the corresponding plugin assesses the request based on the configured security policy and sends the authentication results to the corresponding component.
- **User Sync**: used to pull user and user group information, and synchronize the permission data of users and user groups to Ranger's database.

In addition to the native RBAC privilege system, StarRocks v3.1.9 also supports access control through Apache Ranger. Currently, StarRocks supports:

- Creates access policies, masking policies, and row-level filter policies through Apache Ranger.
- Ranger audit logs.
- **Ranger Servers that use Kerberos for authentication are not supported.**
- **Ranger policy conditions that are evaluated by JavaScript are not supported**, such as the `expression` condition and the `accessed-after-expiry` condition of tag-based policies. See the note below.
- You can register multiple StarRocks Services in the same Apache Ranger service to manage privileges in different StarRocks clusters.

:::note

StarRocks FE runs on JDK 17 or later, which does not include a JavaScript engine. When Ranger cannot evaluate a JavaScript condition, it treats the condition as satisfied and logs `failed to evaluate condition '<condition>': script engine not found` each time. For example, an allow item with an `expression` condition then grants access without checking the expression. Do not use these conditions in the policies that apply to StarRocks.

When it loads policies, the FE also logs `failed to initialize condition 'accessed-after-expiry'`. This comes from the `EXPIRES_ON` policy of the tag service that Ranger Admin links to a service by default. The message has no effect as long as no resource has the `EXPIRES_ON` tag. Access to a resource with this tag is denied even before its expiry date.

:::

This topic describes the permission control methods and integration process of StarRocks and Apache Ranger. For information on how to create security policies on Ranger to manage data security, see the [Apache Ranger official website](https://ranger.apache.org/).

From v3.5.0 onwards, StarRocks supports Group Provider to collect group information from external authentication systems for user group management. For more information, see [Authenticate User Groups](../group_provider.md).

## Permission control method

StarRocks integrated with Apache Ranger provides the following permission control methods:

- Create StarRocks Service in Ranger to implement permission control. When users access StarRocks internal tables, external tables, or other objects, access control is performed according to the access policies configured in StarRocks Service.
- When users access an external data source, the external service (such as the Hive Service) on Apache Ranger can be reused for access control. StarRocks can match Ranger services with different External Catalogs and implements access control based on the Ranger service corresponding to the data source.

After StarRocks is integrating with Apache Ranger, you can achieve the following access control patterns:

- Use Apache Ranger to uniformly manage access to StarRocks internal tables, external tables, and all objects.
- Use Apache Ranger to manage access to StarRocks internal tables and objects. For External Catalogs, reuse the policy of the corresponding external service on Ranger for access control.
- Use Apache Ranger to manage access to External Catalogs by reusing the Service corresponding to the external data source. Use StarRocks native RBAC privilege system to manage access to StarRocks internal tables and objects.

**Authentication process**

1. You can also use LDAP for user authentication, then use Ranger to synchronize LDAP users and configure access rules for them. StarRocks can also complete user login authentication through LDAP.
2. When users initiate a query, StarRocks parses the query statement, passes user information and required privileges to Apache Ranger. Ranger determines whether the user has the required privilege based on the access policy configured in the corresponding Service, and returns the authentication result to StarRocks. If the user has access, StarRocks returns the query data; if not, StarRocks returns an error.

## Prerequisites

- Apache Ranger 2.1.0 or later has been installed. For the instructions on how to install Apache Ranger, see [Ranger quick start](https://ranger.apache.org/quick_start_guide.html).
- All StarRocks FE machines have access to Apache Ranger. You can check this by running the following command on each FE machine:

   ```SQL
   telnet <ranger-ip> <ranger-port>
   ```

   If `Connected to <ip>` is displayed, the connection is successful.

## Integrate StarRocks Service with Ranger

### (Optional) Install ranger-starrocks-plugin

:::note
The main purpose of this step is to use Ranger's resource name autocomplete feature. When authoring policies in Ranger Admin, users need to enter the name of the resources whose access need to be protected. To make it easier for users to enter the resource names, Ranger Admin provides the autocomplete feature, which looks up the available resources in the service that match the input entered so far and automatically completes the resource name.

If you do not have the permissions to operate the Ranger cluster or do not need this feature, you can skip this step.

Also, please notice that if you didn't install the ranger-starrocks-plugin, then you cannot use `test connection` when creating StarRocks service. However, that doesn't mean that you can not create the service successfully.
:::

1. Create the `starrocks` folder in the Ranger Admin directory `ews/webapp/WEB-INF/classes/ranger-plugins`.

   ```SQL
   mkdir {path-to-ranger}/ews/webapp/WEB-INF/classes/ranger-plugins/starrocks
   ```

2. Download [plugin-starrocks/target/ranger-starrocks-plugin-3.0.0-SNAPSHOT.jar](https://www.starrocks.io/download/community) and [mysql-connector-j.jar](https://dev.mysql.com/downloads/connector/j/), and place them in the `starrocks` folder.

3. Restart Ranger Admin.

   -  Ranger 0.5.x:

      ```SQL
      ranger-admin restart
      ```
   - Ranger 2.x and above:
   
      ```SQL
      ./ews/ranger-admin-services.sh restart
      ```

### Configure StarRocks Service on Ranger Admin

:::note
This step configures the StarRocks Service on Ranger so that users can perform access control on StarRocks objects through Ranger.
:::

1. Copy [ranger-servicedef-starrocks.json](https://github.com/StarRocks/starrocks/blob/main/conf/ranger/ranger-servicedef-starrocks.json) to any directory of the StarRocks FE machine or Ranger machine.

   ```SQL
   wget https://raw.githubusercontent.com/StarRocks/starrocks/main/conf/ranger/ranger-servicedef-starrocks.json
   ```

   :::note
   If you do not need Ranger's autocomplete feature (which means you did not install the ranger-starrocks-plugin), you must set `implClass` in the .json file to empty:

   ```JSON
   "implClass": "",
   ```

   If you need Ranger's autocomplete feature (which means you have installed the ranger-starrocks-plugin), you must set `implClass` in the .json file to `org.apache.ranger.services.starrocks.RangerServiceStarRocks`:

   ```JSON
   "implClass": "org.apache.ranger.services.starrocks.RangerServiceStarRocks",
   ```

   :::

   To grant SELECT on views and materialized views through Ranger, the `accessTypeRestrictions` of the `view` and `materialized_view` resources in the .json file must include `"select"`. If they do not, add it before you add or update the service definition in the next step.

   To restrict policy items to particular StarRocks clusters with the `accessed-from-cluster` condition, add the condition to `policyConditions` in the .json file. The file registers only `ip-range`, and Ranger ignores a condition that is not registered, so without this entry a policy item restricted to one cluster matches requests from every cluster. Keep the entry when you update the service definition again, for example after you upgrade StarRocks. Requests carry a cluster name other than `starrocks` only after you enable it on the FE nodes. See [Enable Ranger on the FE nodes](#enable-ranger-on-the-fe-nodes).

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

2. Add StarRocks Service by running the following command as a Ranger administrator.

   ```Bash
   curl -u <ranger_adminuser>:<ranger_adminpwd> \
   -X POST -H "Accept: application/json" \
   -H "Content-Type: application/json" http://<ranger-ip>:<ranger-port>/service/plugins/definitions -d@ranger-servicedef-starrocks.json
   ```

   If the StarRocks service definition is already registered in Ranger, for example when you upgrade StarRocks, update it instead of adding it again:

   ```Bash
   curl -u <ranger_adminuser>:<ranger_adminpwd> \
   -X PUT -H "Accept: application/json" \
   -H "Content-Type: application/json" http://<ranger-ip>:<ranger-port>/service/public/v2/api/servicedef/name/starrocks -d@ranger-servicedef-starrocks.json
   ```

3. Access `http://<ranger-ip>:<ranger-host>/login.jsp` to log in to the Apache Ranger page. The STARROCKS service appears on the page.

   ![home](../../../_assets/ranger_home.png)

4. Click the plus sign (`+`) after **STARROCKS** to configure StarRocks Service.

   ![service detail](../../../_assets/ranger_service_details.png)

   ![property](../../../_assets/ranger_properties.png)

   - `Service Name`: You must enter a service name.
   - `Display Name`: The name you want to display for the service under STARROCKS. If it is not specified, `Service Name` will be displayed.
   - `Username` and `Password`: FE username and password, used to auto-complete object names when creating policies. The two parameters do not affect the connectivity between StarRocks and Ranger. If you want to use auto-completion, configure at least one user with the `db_admin` role activated.
   - `jdbc.url`: Enter the StarRocks FE IP address and port.

   The following figure shows a configuration example.

   ![example](../../../_assets/ranger_show_config.png)

   The following figure shows the added service.

   ![added service](../../../_assets/ranger_added_service.png)

5. Click **Test connection** to test the connectivity, and save it after the connection is successful. If you didn't install ranger-starrocks-plugin, then you can skip test connection and create directly.

### Enable Ranger on the FE nodes

1. On each FE machine of the StarRocks cluster, create [ranger-starrocks-security.xml](https://github.com/StarRocks/ranger/blob/master/plugin-starrocks/conf/ranger-starrocks-security.xml) in the `fe/conf` folder and copy the content. You must modify the following two parameters and save the modifications:

   - `ranger.plugin.starrocks.service.name`: Change to the name of the StarRocks Service you created in Step 4.
   - `ranger.plugin.starrocks.policy.rest the url`: Change to the address of the Ranger Admin.

   If you need to modify other configurations, refer to official documentation of Apache Ranger. For example, you can modify `ranger.plugin.starrocks.policy.pollIntervalMs` to change the interval for pulling policy changes.

   ```SQL
   vim ranger-starrocks-security.xml

   ...
       <property>
           <name>ranger.plugin.starrocks.service.name</name>
           <value>starrocks</value> -- Change it to the StarRocks Service name.
           <description>
               Name of the Ranger service containing policies for this StarRocks instance
           </description>
       </property>
   ...

   ...
       <property>
           <name>ranger.plugin.starrocks.policy.rest.url</name>
           <value>http://localhost:6080</value> -- Change it to Ranger Admin address.
           <description>
               URL to Ranger Admin
           </description>
       </property>   
   ...
   ```

   To tell apart StarRocks clusters that share one StarRocks Service, set `ranger.plugin.starrocks.access.cluster.name` to a name for this cluster, and set the FE configuration item `ranger_plugin_cluster_name_enabled` to `true` on all FEs. Access requests then carry this name, and the Ranger audit shows it. If either is not set, requests carry `starrocks`. To match the name in policies with the `accessed-from-cluster` condition, register the condition in the service definition first, as described in [Configure StarRocks Service on Ranger Admin](#configure-starrocks-service-on-ranger-admin). For an External Catalog that reuses a Hive Service, set `ranger.plugin.hive.access.cluster.name` in `ranger-hive-security.xml`, and register the same condition in the Hive service definition. Before you enable the item on a cluster that already has the property set, update the policies whose conditions match `starrocks`, because they stop matching once requests carry the configured name.

2. (Optional) If you want to use the Audit Log service of Ranger, you need to create the [ranger-starrocks-audit.xml](https://github.com/StarRocks/starrocks/blob/main/conf/ranger/ranger-starrocks-audit.xml) file in the `fe/conf` folder of each FE machine. Copy the content, **replace `solr_url` in `xasecure.audit.solr.solr_url` with your own `solr_url`**, and save the file.

   StarRocks supports the following destinations for Ranger audit logs:

   - Solr, one request per audit event: Use the `xasecure.audit.solr.*` properties that the template uses. With the template settings, a query waits until Solr has received its audit events.
   - Solr, in batches: Use the `xasecure.audit.destination.solr.*` properties. Queries do not wait for Solr. See the example below.
   - Local file: Set `xasecure.audit.destination.file` to `true` and `xasecure.audit.destination.file.dir` to the directory of the audit files.

   Once any `xasecure.audit.destination.*` property is enabled, Ranger ignores all the `xasecure.audit.<destination>.*` properties, including the Solr ones. To write audit logs to both Solr and local files, enable both `xasecure.audit.destination.solr` and `xasecure.audit.destination.file`.

   To send audit events to Solr in batches, add the following properties:

   ```xml
   <property>
       <name>xasecure.audit.destination.solr</name>
       <value>true</value>
   </property>
   <property>
       <name>xasecure.audit.destination.solr.urls</name>
       <value>http://solr_host:8983/solr/ranger_audits</value>
   </property>
   <!-- Optional: keep the events on disk while Solr is unavailable. -->
   <property>
       <name>xasecure.audit.destination.solr.batch.filespool.enable</name>
       <value>true</value>
   </property>
   <property>
       <name>xasecure.audit.destination.solr.batch.filespool.dir</name>
       <value>/path/to/ranger_audit_spool</value>
   </property>
   ```

   - `xasecure.audit.destination.solr.urls`: The URL of the Solr collection. Separate multiple URLs with commas. For SolrCloud, specify the URLs of its nodes. Configuring ZooKeeper addresses with `xasecure.audit.destination.solr.zookeepers` is not supported.
   - `xasecure.audit.destination.solr.batch.filespool.*`: If you do not enable the file spool, the events that cannot be sent to Solr are discarded. If you enable it, they are saved in the specified directory of the FE machine and sent again after Solr recovers, even if the FE has restarted in the meantime.
   - `xasecure.audit.destination.solr.classname`: Do not set this property. StarRocks sets it to its own implementation, because the one in Ranger depends on Jetty, which the FE does not include.
   - Solr that requires Kerberos authentication is not supported in this mode. In addition, do not set `java.security.auth.login.config` in the JVM options of the FE. Otherwise, no audit event can be sent to Solr in this mode, even if Solr does not use Kerberos.

   The preceding rules also apply to `ranger-hive-audit.xml`.

3. Add the configuration `access_control = ranger` to all FE configuration files.

   ```SQL
   vim fe.conf
   access_control=ranger 
   ```

4. Restart all FE machines.

   ```SQL
   -- Switch to the FE folder. 
   cd..

   bin/stop_fe.sh
   bin/start_fe.sh
   ```

## Reuse other services to control access to external tables

For External Catalog, you can reuse external services (such as Hive Service) for access control. StarRocks supports matching different Ranger external services for different Catalogs. When users access an external table, the system implements access control based on the access policy of the Ranger Service corresponding to the external table. The user permissions are consistent with the Ranger user with the same name.

1. Copy Hive's Ranger configuration files [ranger-hive-security.xml](https://github.com/StarRocks/ranger/blob/master/hive-agent/conf/ranger-hive-security.xml) and [ranger-hive-audit.xml](https://github.com/StarRocks/ranger/blob/master/hive-agent/conf/ranger-hive-audit.xml) to the `fe/conf` file of all FE machines. Make sure Ranger's IP and port are correct.
2. Restart all FE machines.
3. Configure External Catalog.

   - When you create an External Catalog, add the property `"ranger.plugin.hive.service.name"`.

      ```SQL
        CREATE EXTERNAL CATALOG hive_catalog_1
        PROPERTIES (
            "type" = "hive",
            "hive.metastore.type" = "hive",
            "hive.metastore.uris" = "thrift://xx.xx.xx.xx:9083",
            "ranger.plugin.hive.service.name" = "<ranger_hive_service_name>"
        )
      ```

   - You can also add this property to an existing External Catalog.
  
       ```SQL
       ALTER CATALOG hive_catalog_1
       SET ("ranger.plugin.hive.service.name" = "<ranger_hive_service_name>");
       ```

​    This operation changes the authentication method of an existing Catalog to Ranger-based authentication.

4. (Optional) Prefix the database name with the catalog name. This applies to every External Catalog that sets `ranger.plugin.hive.service.name`, such as Hive, Iceberg, and Hudi catalogs.

   The Ranger Hive Service only knows `database`, `table`, and `column`. It has no catalog level, so when several External Catalogs share one Hive Service (for example, several AWS Glue catalogs), a database that exists in more than one catalog matches the same policies. Set the property `"ranger.plugin.hive.catalog_prefix.enabled"` to `"true"` on such a catalog, and StarRocks sends `<catalog_name>_<database_name>` as the `database` resource to Ranger instead of the bare database name. For example, a query against `glue_prod.sales.orders` is checked against a Ranger policy whose database is `glue_prod_sales`.

   ```SQL
   CREATE EXTERNAL CATALOG glue_prod
   PROPERTIES (
       "type" = "hive",
       "hive.metastore.type" = "glue",
       "aws.glue.region" = "us-west-2",
       "ranger.plugin.hive.service.name" = "<ranger_hive_service_name>",
       "ranger.plugin.hive.catalog_prefix.enabled" = "true"
   );

   -- Or on an existing catalog. The new value takes effect when the statement returns.
   ALTER CATALOG glue_prod
   SET ("ranger.plugin.hive.catalog_prefix.enabled" = "true");
   ```

   - Valid values are `true` and `false`. Any other value makes CREATE or ALTER CATALOG fail.
   - When the property is not set, the catalog follows the FE configuration item `ranger_hive_catalog_prefix_enabled` (default `false`). Catalogs that do not set `ranger.plugin.hive.service.name` ignore this property.
   - The separator between the catalog name and the database name is the FE configuration item `ranger_hive_catalog_prefix_separator` (default `_`). It is global because every catalog that shares one Ranger Service must use the same separator.

## What to do next

After adding a StarRocks Service, you can click the service to create access control policies for the service and assign different permissions to different users or user groups. When users access StarRocks data, access control will be implemented based on these policies.
