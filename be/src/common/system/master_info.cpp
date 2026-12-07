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

#include "common/system/master_info.h"

#include "base/uid_util.h"
#include "gen_cpp/HeartbeatService_constants.h"

namespace starrocks {

static butil::DoublyBufferedData<TMasterInfo>* get_or_create_data() {
    // Intentionally leaked: background threads (e.g. ReportOlapTableTaskWorkerPool)
    // may still call get_master_info() during process shutdown. If this singleton
    // were destroyed at exit, its internal TLS key would be invalidated to -1 and
    // subsequent reads would fire the `Invalid id=-1` CHECK in butil.
    static auto* obj = new butil::DoublyBufferedData<TMasterInfo>();
    return obj;
}

static bool update(TMasterInfo& bg, const TMasterInfo& new_value) {
    if (new_value.epoch >= bg.epoch) {
        bg = new_value;
        return true;
    }
    return false;
}

bool get_master_info(MasterInfoPtr* ptr) {
    auto* data = get_or_create_data();
    return data->Read(ptr) == 0;
}

TMasterInfo get_master_info() {
    MasterInfoPtr ptr;
    if (get_master_info(&ptr)) {
        return *ptr;
    }
    return {};
}

bool update_master_info(const TMasterInfo& master_info) {
    auto* data = get_or_create_data();
    return data->Modify(update, master_info);
}

std::string get_master_token() {
    MasterInfoPtr ptr;
    if (get_master_info(&ptr)) {
        return ptr->token;
    }
    return "";
}

TNetworkAddress get_master_address() {
    MasterInfoPtr ptr;
    if (get_master_info(&ptr)) {
        return ptr->network_address;
    }
    return {};
}

std::optional<int64_t> get_backend_id() {
    MasterInfoPtr ptr;
    if (get_master_info(&ptr) && ptr->__isset.backend_id) {
        return ptr->backend_id;
    }
    return {};
}

const TUniqueId& get_process_uid() {
    static const TUniqueId process_uid = UniqueId::gen_uid().to_thrift();
    return process_uid;
}

std::optional<TRunMode::type> get_master_run_mode() {
    MasterInfoPtr ptr;
    if (get_master_info(&ptr) && ptr->__isset.run_mode) {
        return ptr->run_mode;
    }
    return {};
}

bool master_matches_alter_finish_by_job_id() {
    MasterInfoPtr ptr;
    return get_master_info(&ptr) && ptr->__isset.heartbeat_flags &&
           (ptr->heartbeat_flags & g_HeartbeatService_constants.IS_ALTER_FINISH_MATCHED_BY_JOB_ID_BIT) != 0;
}

} // namespace starrocks
