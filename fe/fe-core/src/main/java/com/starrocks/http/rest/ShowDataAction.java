// Copyright 2021-present StarRocks, Inc. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// This file is based on code available under the Apache license here:
//   https://github.com/apache/incubator-doris/blob/master/fe/fe-core/src/main/java/org/apache/doris/http/rest/ShowDataAction.java

// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package com.starrocks.http.rest;

import com.google.common.base.Strings;
import com.starrocks.authorization.AccessDeniedException;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Table;
import com.starrocks.common.Config;
import com.starrocks.common.util.Util;
import com.starrocks.common.util.concurrent.lock.LockType;
import com.starrocks.common.util.concurrent.lock.Locker;
import com.starrocks.http.ActionController;
import com.starrocks.http.BaseRequest;
import com.starrocks.http.BaseResponse;
import com.starrocks.http.IllegalArgException;
import com.starrocks.server.GlobalStateMgr;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpResponseStatus;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;

public class ShowDataAction extends RestBaseAction {
    private static final Logger LOG = LogManager.getLogger(ShowDataAction.class);

    public ShowDataAction(ActionController controller) {
        super(controller);
    }

    public static void registerAction(ActionController controller) throws IllegalArgException {
        controller.registerHandler(HttpMethod.GET, "/api/show_data", new ShowDataAction(controller));
    }

    // Historically anonymous; gated for backward compatibility until enable_http_auth flips on.
    @Override
    public boolean needAuth() {
        return Config.enable_http_auth;
    }

    private long getDataSizeOfTable(Database db, long tableId) {
        Locker locker = new Locker();
        if (!locker.lockTableAndCheckDbExist(db, tableId, LockType.READ)) {
            return -1L;
        }
        try {
            Table table = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getId(), tableId);
            if (table == null || !table.isNativeTableOrMaterializedView()) {
                return 0L;
            }
            return ((OlapTable) table).getDataSize();
        } finally {
            locker.unLockTableWithIntensiveDbLock(db.getId(), tableId, LockType.READ);
        }
    }

    private long getDataSizeOfTable(Database db, String tableName) {
        long tableId;
        Locker locker = new Locker();
        if (!locker.lockDatabaseAndCheckExist(db, LockType.INTENTION_SHARED)) {
            return -1L;
        }
        try {
            Table table = db.getTable(tableName);
            if (table == null) {
                return -1L;
            }
            tableId = table.getId();
        } finally {
            locker.unLockDatabase(db.getId(), LockType.INTENTION_SHARED);
        }

        if (!locker.lockTableAndCheckDbExist(db, tableId, LockType.READ)) {
            return -1L;
        }
        try {
            Table lockedTable = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getId(), tableId);
            if (lockedTable == null || !lockedTable.getName().equals(tableName)) {
                return -1L;
            }
            if (!lockedTable.isNativeTableOrMaterializedView()) {
                return 0L;
            }
            return ((OlapTable) lockedTable).getDataSize();
        } finally {
            locker.unLockTableWithIntensiveDbLock(db.getId(), tableId, LockType.READ);
        }
    }

    public long getDataSizeOfDatabase(Database db) {
        long totalSize = 0;
        List<Long> tableIds = new ArrayList<>();
        Locker locker = new Locker();
        if (!locker.lockDatabaseAndCheckExist(db, LockType.INTENTION_SHARED)) {
            return 0;
        }
        try {
            db.getTables().forEach(x -> tableIds.add(x.getId()));
        } finally {
            locker.unLockDatabase(db.getId(), LockType.INTENTION_SHARED);
        }
        for (long tableId : tableIds) {
            long tableSize = getDataSizeOfTable(db, tableId);
            if (tableSize < 0) {
                return 0;
            }
            totalSize += tableSize;
        }
        return totalSize;
    }

    @Override
    protected void executeWithoutPassword(BaseRequest request, BaseResponse response) throws AccessDeniedException {
        response.setContentType("text/plain; charset=UTF-8");
        requireOperateIfHttpAuthEnabled();

        String dbName = request.getSingleParameter("db");
        if (Strings.isNullOrEmpty(dbName)) {
            dbName = null;
        }
        String tableName = request.getSingleParameter("table");
        if (Strings.isNullOrEmpty(tableName)) {
            tableName = null;
        } else {
            tableName = Util.normalizeName(tableName);
        }

        ConcurrentHashMap<String, Database> fullNameToDb = GlobalStateMgr.getCurrentState().getLocalMetastore().getFullNameToDb();
        long totalSize = 0;
        if (dbName != null) {
            Database db = fullNameToDb.get(dbName);
            if (db == null) {
                response.getContent().append("database " + dbName + " not found.");
                sendResult(request, response, HttpResponseStatus.NOT_FOUND);
                return;
            }
            if (tableName == null) {
                totalSize = getDataSizeOfDatabase(db);
            } else {
                long tableSize = getDataSizeOfTable(db, tableName);
                if (tableSize < 0) {
                    response.getContent().append("table " + tableName + " not found.");
                    sendResult(request, response, HttpResponseStatus.NOT_FOUND);
                    return;
                }
                totalSize = tableSize;
            }
        } else {
            if (tableName == null) {
                for (Database db : fullNameToDb.values()) {
                    totalSize += getDataSizeOfDatabase(db);
                }
            } else {
                boolean found = false;
                for (Database db : fullNameToDb.values()) {
                    long tableSize = getDataSizeOfTable(db, tableName);
                    if (tableSize >= 0) {
                        found = true;
                        totalSize += tableSize;
                    }
                }
                if (!found) {
                    response.getContent().append("table " + tableName + " not found.");
                    sendResult(request, response, HttpResponseStatus.NOT_FOUND);
                    return;
                }
            }
        }
        response.getContent().append(String.valueOf(totalSize));
        sendResult(request, response);
    }
}
