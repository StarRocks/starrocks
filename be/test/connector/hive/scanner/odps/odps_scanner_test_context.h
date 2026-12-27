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

#pragma once

#include "connector/hive/scanner/hdfs_scanner_context.h"
#include "gen_cpp/CloudConfiguration_types.h"
#include "gen_cpp/PlanNodes_types.h"

namespace starrocks {

// Tests calling do_open or injecting batches bypass HdfsScanner::open, which normally
// binds the filter timer to scanner statistics. Keep both borrowed objects alive through close.
struct OdpsScannerTestContext final : HdfsScannerContext {
    static TCloudConfiguration cloud_configuration() {
        TCloudConfiguration cloud;
        cloud.__set_cloud_type(TCloudType::ALIYUN);
        cloud.__set_cloud_properties({{"aliyun.oss.access_key", "test-ak"}, {"aliyun.oss.secret_key", "test-sk"}});
        return cloud;
    }

    OdpsScannerTestContext() {
        scan_range = &_range;
        format_scan_context.stats = &_stats;
    }

private:
    THdfsScanRange _range;
    FormatScannerStats _stats;
};

} // namespace starrocks
