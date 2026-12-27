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

#include <functional>
#include <map>
#include <memory>
#include <stop_token>
#include <string>
#include <string_view>

#include "common/statusor.h"
#include "connector/hive/scanner/hdfs_scanner.h"
#include "connector/hive/scanner/odps/odps_arrow_converter.h"
#include "connector/hive/scanner/odps/odps_rest_reader.h"

namespace starrocks {

class TCloudConfiguration;

class OdpsNativeScanner final : public HdfsScanner {
public:
    static StatusOr<std::unique_ptr<OdpsNativeScanner>> create(const std::map<std::string, std::string>& params,
                                                               const TCloudConfiguration* cloud_configuration,
                                                               std::stop_token scan_stop);

    int64_t estimated_mem_usage() const override;
    Status do_init(RuntimeState* state, const HdfsScannerContext& params) override;
    Status do_open(RuntimeState* state) override;
    Status do_get_next(RuntimeState* state, ChunkPtr* chunk) override;
    void do_close(RuntimeState* state) noexcept override;
    void do_update_counter(HdfsScannerProfile* profile) override;
    // ODPS errors have no HDFS path. Even a request ID can contain "404".
    Status reinterpret_status(const Status& st) override { return st; }

private:
    friend class OdpsNativeScannerInMemoryTest;

    using NextBatch = std::function<StatusOr<OdpsRestReader::BatchPtr>()>;
    Status read_chunk(int64_t chunk_size, const std::function<bool()>& cancelled, const NextBatch& next_batch,
                      Chunk* chunk);

    OdpsNativeScanner(OdpsReadSplit split, std::string access_id, std::string access_key, std::stop_token scan_stop);

    bool scan_stopped(RuntimeState* state) const;
    Status scan_status(const Status& status, RuntimeState* state, std::string_view phase) const;

    OdpsReadSplit _split;
    std::string _access_id;
    std::string _access_key;
    const std::stop_token _scan_stop;
    std::shared_ptr<OdpsRestReader::Stats> _reader_stats = std::make_shared<OdpsRestReader::Stats>();
    // Buffers returned by the reader borrow this pool. Destroy them before the pool.
    arrow::ProxyMemoryPool _pool{arrow::default_memory_pool()};
    std::unique_ptr<OdpsRestReader> _reader;
    OdpsRestReader::BatchPtr _batch;
    int64_t _batch_offset = 0;
    int64_t _peak_arrow_batch_bytes = 0;
    std::unique_ptr<OdpsArrowConverter> _converter;
};

} // namespace starrocks
