---
sidebar_position: 35
displayed_sidebar: docs
description: "Connect CloudDM to StarRocks, configure a data source, and execute SQL queries."
products: [oss, enterprise, cloud, anywhere]
---

# CloudDM

[CloudDM](https://www.cdmgr.com/) is an open-source database development and management tool for teams and individual users. It supports StarRocks data sources. This document describes how to connect CloudDM to StarRocks and execute SQL queries.

## Prerequisites

- CloudDM is installed and you can log in. For installation instructions, see the [CloudDM quick start](https://github.com/ClouGence/open-cdm).
- A StarRocks cluster is deployed, and the server running CloudDM can access the query port of the StarRocks FE.

## Connect to StarRocks

1. Log in to CloudDM, open the workspace, and click **Instances** > **New**.

2. Select **StarRocks** as the data source type.
   ![CloudDM - Select a data source type](../../_assets/clouddm1-en.png)

3. Enter the following information on the connection configuration page:

   | Parameter | Description |
   | --- | --- |
   | Data source name | A name to identify the connection in CloudDM. |
   | Environment | The environment for the data source, based on your usage scenario. |
   | Address | The IP address of an FE host in your StarRocks cluster. |
   | Port | The FE query port, for example, `9030`. |
   | Account | The username used to log in to your StarRocks cluster, for example, `admin`. |
   | Password | The password for the StarRocks user. |

   For other connection options, see [CloudDM data source management](https://www.cdmgr.com/en/docs/operation/dsmanager/).

   ![CloudDM - Configure the connection](../../_assets/clouddm2-en.png)

4. Click **Test Connection** to verify the configuration. If the test fails, check the FE address, query port, network connectivity, username, and password.

5. After the test succeeds, click **Add DataSource** to save the configuration.

## Query StarRocks

1. Open the **SQL Query** page. The StarRocks data source you just added appears on the left.

2. Expand the data source and double-click the target database. You can then write and execute SQL in the SQL editor to query data or manage database objects.

   ![CloudDM - Query data](../../_assets/clouddm3-en.png)
