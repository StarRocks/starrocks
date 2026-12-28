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

package com.starrocks.catalog;

import com.google.common.base.Strings;
import com.google.common.base.Supplier;
import com.google.common.base.Suppliers;
import com.google.gson.annotations.SerializedName;
import com.starrocks.persist.proto.MvIdPB;
import com.starrocks.server.GlobalStateMgr;

import java.util.Objects;

public class MvId {
    @SerializedName(value = "dbId")
    private final long dbId;
    @SerializedName(value = "id")
    private final long id;

    // ignore in gson serialization
    private final transient Supplier<String> lazyName;

    public MvId(long dbId, long id) {
        this.dbId = dbId;
        this.id = id;
        this.lazyName = Suppliers.memoize(() -> getNameByMVId());
    }

    public long getDbId() {
        return dbId;
    }

    public long getId() {
        return id;
    }

    public MvIdPB toProto() {
        return MvIdPB.newBuilder().setDbId(dbId).setId(id).build();
    }

    public static MvId fromProto(MvIdPB pb) {
        return new MvId(pb.getDbId(), pb.getId());
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        MvId mvId = (MvId) o;
        return dbId == mvId.dbId && id == mvId.id;
    }

    @Override
    public int hashCode() {
        return Objects.hash(dbId, id);
    }

    public String getName() {
        // gson does not call the constructor, so a deserialized MvId has no lazyName
        return lazyName != null ? lazyName.get() : getNameByMVId();
    }

    /**
     * Get the mv's name
     */
    private String getNameByMVId() {
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbId);
        if (db == null) {
            return "";
        }
        Table table = db.getTable(id);
        if (table == null) {
            return "";
        }
        return String.format("%s.%s", db.getFullName(), table.getName());
    }

    @Override
    public String toString() {
        String name =  getName();
        if (Strings.isNullOrEmpty(name)) {
            return String.format("%s.%s", dbId, id);
        } else {
            return name;
        }
    }
}