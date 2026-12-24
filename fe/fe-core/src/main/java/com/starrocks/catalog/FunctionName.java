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

import com.google.gson.annotations.SerializedName;
import com.starrocks.common.io.Writable;
import com.starrocks.persist.proto.FunctionNamePB;
import com.starrocks.thrift.TFunctionName;

import java.util.Locale;
import java.util.Objects;

/**
 * Class to represent a function name. Function names are specified as
 * db.function_name.
 */
public class FunctionName implements Writable {
    public static final String GLOBAL_UDF_DB = "__global_udf_db__";

    @SerializedName(value = "db")
    private String db;
    @SerializedName(value = "fn")
    private String fn;

    private FunctionName() {
    }

    public FunctionName(String db, String fn) {
        this.db = db;
        this.fn = fn.toLowerCase(Locale.ROOT);
    }

    public FunctionName(String fn) {
        db = null;
        this.fn = fn.toLowerCase(Locale.ROOT);
    }

    public FunctionNamePB toProto() {
        FunctionNamePB.Builder builder = FunctionNamePB.newBuilder();
        if (db != null) {
            builder.setDb(db);
        }
        if (fn != null) {
            builder.setFn(fn);
        }
        return builder.build();
    }

    public static FunctionName fromProto(FunctionNamePB pb) {
        // The same constructor GSON uses; the public ones lower-case the name.
        FunctionName name = new FunctionName();
        if (pb.hasDb()) {
            name.db = pb.getDb();
        }
        name.fn = pb.getFn();
        return name;
    }

    public static FunctionName createFnName(String fn) {
        final String[] dbWithFn = fn.split("\\.");
        if (dbWithFn.length == 2) {
            return new FunctionName(dbWithFn[0], dbWithFn[1]);
        } else {
            return new FunctionName(null, fn);
        }
    }

    @Override
    public boolean equals(Object obj) {
        if (!(obj instanceof FunctionName)) {
            return false;
        }
        FunctionName o = (FunctionName) obj;
        return Objects.equals(db, o.db) && Objects.equals(fn, o.fn);
    }

    public String getDb() {
        return db;
    }

    public void setDb(String db) {
        this.db = db;
    }

    public String getFunction() {
        return fn;
    }

    public boolean isGlobalFunction() {
        return GLOBAL_UDF_DB.equals(db);
    }

    public void setAsGlobalFunction() {
        db = GLOBAL_UDF_DB;
    }

    @Override
    public String toString() {
        if (db == null) {
            return fn;
        }
        return db + "." + fn;
    }

    public TFunctionName toThrift() {
        TFunctionName name = new TFunctionName(fn);
        name.setDb_name(db);
        name.setFunction_name(Function.rectifyFunctionName(fn));
        return name;
    }

    @Override
    public int hashCode() {
        return 31 * Objects.hashCode(db) + Objects.hashCode(fn);
    }
}
