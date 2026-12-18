---
sidebar_position: 35
displayed_sidebar: docs
description: "使用 CloudDM 连接 StarRocks，配置数据源并执行 SQL 查询。"
products: [oss, enterprise, cloud, anywhere]
---

# CloudDM

[CloudDM](https://www.cdmgr.com/) 是一款面向团队和个人用户的开源数据库开发和管理工具，支持 StarRocks 数据源。本文介绍如何在 CloudDM 中连接 StarRocks 并执行 SQL 查询。

## 前提条件

- 已安装 CloudDM 并可以登录。安装说明请参阅 [CloudDM 快速开始](https://github.com/ClouGence/open-cdm/blob/main/docs/README.cn.md#%E5%BF%AB%E9%80%9F%E5%BC%80%E5%A7%8B)。
- 已部署 StarRocks 集群，且 CloudDM 所在的服务器可以访问 StarRocks FE 的查询端口。


## 连接到 StarRocks

1. 登录 CloudDM，进入工作台，点击 **实例** > **新增**。
   
2. 选择 **StarRocks** 数据源类型。

   ![CloudDM添加数据源](../../_assets/clouddm1-cn.png)

3. 在连接配置页面填写以下信息：

   | 参数 | 说明 |
   | --- | --- |
   | 数据源名称 | 用于在 CloudDM 中识别该连接的名称。 |
   | 环境 | 根据实际使用场景选择数据源所属环境。 |
   | 地址 | StarRocks 集群的 FE 主机 IP 地址。 |
   | 端口 | FE 的查询端口，例如 `9030`。 |
   | 账号 | 用于登录 StarRocks 集群的用户名，例如 `admin`。 |
   | 密码 | 对应 StarRocks 用户的密码。 |

   其他连接选项请参阅 [CloudDM 数据源管理](https://www.cdmgr.com/docs/operation/dsmanager/)。
   
   ![CloudDM配置信息](../../_assets/clouddm2-cn.png)

4. 点击**测试连接**，验证连接配置。如果测试失败，请检查 FE 地址、查询端口、网络连通性及账号密码。
5. 测试成功后，点击**新增数据源**保存配置。
   

## 查询 StarRocks

1. 进入**数据查询**页面，在左侧可以查看刚刚添加的 StarRocks 数据源。
   
2. 展开数据源，双击目标数据库，可以在 SQL 编辑器中编写并执行 SQL，查询数据或管理数据库对象。

   ![CloudDM查询数据](../../_assets/clouddm3-cn.png)