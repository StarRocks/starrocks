---
sidebar_position: 30
displayed_sidebar: docs
description: "How to use BladePipe to replicate data in real time from databases and message queues into StarRocks."
products: [oss, enterprise, anywhere]
---

# BladePipe

## Introduction

BladePipe is a **real-time end-to-end data replication tool**, moving data between **60+** databases, message queues, search engines, caching systems, real-time data warehouses, data lakes and more, with **ultra-low latency**. It features efficiency, stability and scalability, compatibility with diverse database engines, one-stop management, enhanced security, and complex data transformation. BladePipe helps to break down data silos, increasing the value of data.

![image.png](../../_assets/3.11-1.png)


## Features

BladePipe provides a visual interface for migrating or synchronizing data from various sources to StarRocks, including:

| Data source category | Example sources |
| --- | --- |
| Relational databases | MySQL, MariaDB, Oracle, PostgreSQL, SQL Server, Db2, SAP HANA |
| Distributed and domestic Chinese databases | TiDB, OceanBase (MySQL mode), PolarDB-X, Dameng, KingbaseES, Vastbase |
| Cloud databases | Aurora MySQL/PostgreSQL, PolarDB MySQL/PostgreSQL, TDSQL MySQL/PostgreSQL, TDSQL-C MySQL, Google Cloud Spanner |
| NoSQL databases | MongoDB, AWS DynamoDB |
| Messaging systems | Kafka, AutoMQ, Amazon MSK |
| Analytical databases | ClickHouse, StarRocks |

:::info
Supported features vary by connection and include schema migration, full data migration, incremental synchronization, and data verification and correction.

For the complete list of sources, supported features, and limitations, refer to the [BladePipe connection documentation](https://www.bladepipe.com/docs/dataMigrationAndSync/connection/mysql-to-starrocks/).

:::

## Installation

[BladePipe](https://www.bladepipe.com/docs/quick/quick_start/)

## Example

Taking a MySQL instance as an example, the following section describes how to migrate data from MySQL to StarRocks.

### Add DataSources

1. Log in to the BladePipe console. Click **DataSource** > **Add DataSource**.
2. Select **StarRocks** as the **Type**, and fill in the setup form.
   - **Client Address**：The port StarRocks provided to MySQL Client. BladePipe queries the metadata in databases via it. 
   - **Account**: The user name of the StarRocks database. The INSERT privilege is required to write data to StarRocks. Follow the instruction provided in [GRANT](../../sql-reference/sql-statements/account-management/GRANT.md) to grant the database user the INSERT privilege.
   - **Http Address**：The port used to receive the request from BladePipe to write data to StarRocks.

   ![image.png](../../_assets/3.11-2.png)

3. Click **Test Connection**. After the connection is successful, click **Add DataSource** to add the DataSource.
4. Add a MySQL DataSource following the above steps.

### Create DataJob

1. Click **DataJob** > [**Create DataJob**](https://www.bladepipe.com/docs/operation/job_manage/create_job/create_full_incre_task/).

2. Select the source and target DataSources, and click **Test Connection** to ensure the connection to the source and target DataSources are both successful.

   ![image.png](../../_assets/3.11-3.png)

3. Select **Incremental** for DataJob Type, together with the **Full Data** option.

   ![image.png](../../_assets/3.11-4.png)

4. Select the tables to be replicated. **Note that the target StarRocks tables automatically created after Schema Migration have primary keys, so source tables without primary keys are not supported currently**.

   ![image.png](../../_assets/3.11-5.png)

5. Select the columns to be replicated.

   ![image.png](../../_assets/3.11-6.png)

6. Confirm the DataJob creation.

   ![image.png](../../_assets/3.11-7.png)

7. The DataJob runs automatically. BladePipe will automatically run the following DataTasks:
   - **Schema Migration**: The schemas of the source tables will be migrated to the target instance.
   - **Full Data**: All existing data of the source tables will be fully migrated to the target instance.
   - **Incremental**: Ongoing data changes will be continuously synchronized to the target instance (with latency less than a minute).

   ![image.png](../../_assets/3.11-8.png)

