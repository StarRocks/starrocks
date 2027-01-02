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
import com.starrocks.server.LocalMetastore;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpResponseStatus;

import java.util.ArrayList;
import java.util.List;
import java.util.OptionalLong;

public class ShowDataAction extends RestBaseAction {
    private static final String PLAIN_TEXT_CONTENT_TYPE = "text/plain; charset=UTF-8";

    private static final class LookupResult {
        private enum Status {
            FOUND,
            DB_NOT_FOUND,
            TABLE_NOT_FOUND
        }

        private static final LookupResult DB_NOT_FOUND = new LookupResult(Status.DB_NOT_FOUND, 0L);
        private static final LookupResult TABLE_NOT_FOUND = new LookupResult(Status.TABLE_NOT_FOUND, 0L);

        private final Status status;
        private final long dataSize;

        private LookupResult(Status status, long dataSize) {
            this.status = status;
            this.dataSize = dataSize;
        }

        private static LookupResult found(long dataSize) {
            return new LookupResult(Status.FOUND, dataSize);
        }

        private static LookupResult dbNotFound() {
            return DB_NOT_FOUND;
        }

        private static LookupResult tableNotFound() {
            return TABLE_NOT_FOUND;
        }
    }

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

    private OptionalLong getDataSizeOfTable(Database db, long tableId) {
        Locker locker = new Locker();
        if (!locker.lockTableAndCheckDbExist(db, tableId, LockType.READ)) {
            return OptionalLong.empty();
        }
        try {
            Table table = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getId(), tableId);
            if (table == null || !table.isNativeTableOrMaterializedView()) {
                return OptionalLong.of(0L);
            }
            return OptionalLong.of(((OlapTable) table).getDataSize());
        } finally {
            locker.unLockTableWithIntensiveDbLock(db.getId(), tableId, LockType.READ);
        }
    }

    private LookupResult getDataSizeOfTable(Database db, String tableName) {
        Locker locker = new Locker();
        for (int attempt = 0; attempt < 2; attempt++) {
            long tableId;
            if (!locker.lockDatabaseAndCheckExist(db, LockType.READ)) {
                return LookupResult.dbNotFound();
            }
            try {
                Table table = db.getTable(tableName);
                if (table == null) {
                    return LookupResult.tableNotFound();
                }
                if (!table.isNativeTableOrMaterializedView()) {
                    return LookupResult.found(0L);
                }
                tableId = table.getId();
            } finally {
                locker.unLockDatabase(db.getId(), LockType.READ);
            }

            if (!locker.lockTableAndCheckDbExist(db, tableId, LockType.READ)) {
                return LookupResult.dbNotFound();
            }
            try {
                Table lockedTable = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getId(), tableId);
                if (lockedTable == null || !lockedTable.getName().equals(tableName)) {
                    continue;
                }
                if (!lockedTable.isNativeTableOrMaterializedView()) {
                    return LookupResult.found(0L);
                }
                return LookupResult.found(((OlapTable) lockedTable).getDataSize());
            } finally {
                locker.unLockTableWithIntensiveDbLock(db.getId(), tableId, LockType.READ);
            }
        }
        return LookupResult.tableNotFound();
    }

    private OptionalLong getDataSizeOfDatabaseIfExist(Database db) {
        List<Long> tableIds = new ArrayList<>();
        Locker locker = new Locker();
        if (!locker.lockDatabaseAndCheckExist(db, LockType.READ)) {
            return OptionalLong.empty();
        }
        try {
            db.getTables().forEach(x -> tableIds.add(x.getId()));
        } finally {
            locker.unLockDatabase(db.getId(), LockType.READ);
        }

        long totalSize = 0L;
        for (long tableId : tableIds) {
            OptionalLong tableSize = getDataSizeOfTable(db, tableId);
            if (tableSize.isEmpty()) {
                return OptionalLong.empty();
            }
            totalSize += tableSize.getAsLong();
        }
        return OptionalLong.of(totalSize);
    }

    public long getDataSizeOfDatabase(Database db) {
        return getDataSizeOfDatabaseIfExist(db).orElse(0L);
    }

    private void sendPlainTextResult(BaseRequest request, BaseResponse response,
                                     HttpResponseStatus status, String content) {
        response.setContentType(PLAIN_TEXT_CONTENT_TYPE);
        response.getContent().append(content);
        sendResult(request, response, status);
    }

    @Override
    protected void executeWithoutPassword(BaseRequest request, BaseResponse response) throws AccessDeniedException {
        requireOperateIfHttpAuthEnabled();

        String dbName = request.getSingleParameter("db");
        dbName = Strings.isNullOrEmpty(dbName) ? null : Util.normalizeName(dbName);
        String tableName = request.getSingleParameter("table");
        tableName = Strings.isNullOrEmpty(tableName) ? null : Util.normalizeName(tableName);

        LocalMetastore localMetastore = GlobalStateMgr.getCurrentState().getLocalMetastore();
        long totalSize = 0L;
        if (dbName != null) {
            Database db = localMetastore.getDb(dbName);
            if (db == null) {
                sendPlainTextResult(request, response, HttpResponseStatus.NOT_FOUND,
                        "database " + dbName + " not found.");
                return;
            }
            if (tableName == null) {
                OptionalLong dbSize = getDataSizeOfDatabaseIfExist(db);
                if (dbSize.isEmpty()) {
                    sendPlainTextResult(request, response, HttpResponseStatus.NOT_FOUND,
                            "database " + dbName + " not found.");
                    return;
                }
                totalSize = dbSize.getAsLong();
            } else {
                LookupResult res = getDataSizeOfTable(db, tableName);
                if (res.status == LookupResult.Status.DB_NOT_FOUND) {
                    sendPlainTextResult(request, response, HttpResponseStatus.NOT_FOUND,
                            "database " + dbName + " not found.");
                    return;
                }
                if (res.status == LookupResult.Status.TABLE_NOT_FOUND) {
                    sendPlainTextResult(request, response, HttpResponseStatus.NOT_FOUND,
                            "table " + tableName + " not found.");
                    return;
                }
                totalSize = res.dataSize;
            }
        } else {
            if (tableName == null) {
                for (Database db : localMetastore.getIdToDb().values()) {
                    totalSize += getDataSizeOfDatabase(db);
                }
            } else {
                boolean found = false;
                for (Database db : localMetastore.getIdToDb().values()) {
                    if (db.isSystemDatabase()) {
                        continue;
                    }
                    LookupResult res = getDataSizeOfTable(db, tableName);
                    if (res.status == LookupResult.Status.FOUND) {
                        found = true;
                        totalSize += res.dataSize;
                    }
                }
                if (!found) {
                    sendPlainTextResult(request, response, HttpResponseStatus.NOT_FOUND,
                            "table " + tableName + " not found.");
                    return;
                }
            }
        }
        sendPlainTextResult(request, response, HttpResponseStatus.OK, String.valueOf(totalSize));
    }
}
