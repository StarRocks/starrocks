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

package com.starrocks.load;

import com.google.common.base.Objects;
import com.google.gson.annotations.SerializedName;
import com.starrocks.common.io.Writable;
import com.starrocks.persist.image.ProtoEnums;
import com.starrocks.persist.proto.ExportFailMsgPB;

public class ExportFailMsg implements Writable {
    public enum CancelType {
        BE_STATUS_ERR,
        USER_CANCEL,
        SUBMIT_FAIL,
        RUN_FAIL,
        TIMEOUT,
        UNKNOWN
    }

    @SerializedName("cancelType")
    private CancelType cancelType;
    @SerializedName("msg")
    private String msg;

    public ExportFailMsg() {
        this.cancelType = CancelType.UNKNOWN;
        this.msg = "";
    }

    public ExportFailMsg(CancelType cancelType, String msg) {
        this.cancelType = cancelType;
        this.msg = msg;
    }

    public CancelType getCancelType() {
        return cancelType;
    }

    public void setCancelType(CancelType cancelType) {
        this.cancelType = cancelType;
    }

    public String getMsg() {
        return msg;
    }

    public void setMsg(String msg) {
        this.msg = msg;
    }

    @Override
    public String toString() {
        return "ExportFailMsg [cancelType=" + cancelType + ", msg=" + msg + "]";
    }




    @Override
    public int hashCode() {
        return Objects.hashCode(cancelType, msg);
    }

    @Override
    public boolean equals(Object obj) {
        if (obj == this) {
            return true;
        }

        if (!(obj instanceof ExportFailMsg)) {
            return false;
        }

        ExportFailMsg failMsg = (ExportFailMsg) obj;

        return cancelType.equals(failMsg.cancelType) && msg.equals(failMsg.msg);
    }

    public ExportFailMsgPB toProto() {
        ExportFailMsgPB.Builder builder = ExportFailMsgPB.newBuilder();
        if (cancelType != null) {
            builder.setCancelType(ProtoEnums.toProto(cancelType, ExportFailMsgPB.CancelType.class));
        }
        if (msg != null) {
            builder.setMsg(msg);
        }
        return builder.build();
    }

    public static ExportFailMsg fromProto(ExportFailMsgPB pb) {
        ExportFailMsg failure = new ExportFailMsg();
        if (pb.hasCancelType()) {
            failure.cancelType = ProtoEnums.fromProto(pb.getCancelType(), pb.getCancelTypeValue(),
                    CancelType.class, CancelType.UNKNOWN);
        }
        if (pb.hasMsg()) {
            failure.msg = pb.getMsg();
        }
        return failure;
    }
}
