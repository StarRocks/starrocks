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

#include <memory>
#include <vector>

#include "common/statusor.h"
#include "storage/rowset/base_rowset.h"
#include "storage_primitive/tablet_basic_info.h"

namespace starrocks {
class TabletSchema;
class TabletMetadataPB;
class Schema;
class ThreadPool;
} // namespace starrocks

namespace starrocks::lake {

class Rowset;
class TabletManager;
class TabletMetadataCacheEntry;
class TabletWriter;
class TabletReader;
enum WriterType : int;

// A tablet contains shards of data. There can be multiple versions of the same
// tablet. This class represents a specific version of a tablet.
class VersionedTablet {
    using RowsetPtr = std::shared_ptr<Rowset>;
    using RowsetList = std::vector<RowsetPtr>;
    using TabletMetadataPtr = std::shared_ptr<const TabletMetadataPB>;
    using TabletSchemaPtr = std::shared_ptr<const TabletSchema>;

public:
    // Default constructor. After construction, valid() is false
    VersionedTablet() : _tablet_mgr(nullptr), _metadata() {}

    // |tablet_mgr| cannot be nullptr and must outlive this VersionedTablet.
    // |metadata| cannot be nullptr.
    explicit VersionedTablet(TabletManager* tablet_mgr, TabletMetadataPtr metadata)
            : _tablet_mgr(tablet_mgr), _metadata(std::move(metadata)) {}

    bool valid() const { return _metadata != nullptr; }

    // Same as metadata()->id()
    int64_t id() const;

    // Same as metadata()->version()
    int64_t version() const;

    const TabletMetadataPtr& metadata() const { return _metadata; }

    TabletSchemaPtr get_schema() const;
    StatusOr<TabletSchemaPtr> get_schema_for_scan() const;

    // Prerequisite: valid() == true
    RowsetList get_rowsets() const;

    // `segment_max_rows` is used in vertical writer
    // create a tablet writer with given `tablet_schema`
    StatusOr<std::unique_ptr<TabletWriter>> new_writer_with_schema(
            WriterType type, int64_t txn_id, uint32_t max_rows_per_segment, ThreadPool* flush_pool, bool is_compaction,
            const std::shared_ptr<const TabletSchema>& tablet_schema);

    StatusOr<std::unique_ptr<TabletWriter>> new_writer(WriterType type, int64_t txn_id,
                                                       uint32_t max_rows_per_segment = 0,
                                                       ThreadPool* flush_pool = nullptr, bool is_compaction = false);

    StatusOr<std::unique_ptr<TabletReader>> new_reader(Schema schema);

    StatusOr<std::unique_ptr<TabletReader>> new_reader(Schema schema, bool could_split, bool could_split_physically,
                                                       const std::vector<BaseRowsetSharedPtr>& base_rowsets,
                                                       std::shared_ptr<const TabletSchema> tablet_schema = nullptr);

    TabletManager* tablet_manager() const { return _tablet_mgr; }

    bool has_delete_predicates() const;

    TabletBasicInfo get_basic_info() const;

private:
    friend class TabletManager;
    VersionedTablet(TabletManager* tablet_mgr, TabletMetadataPtr metadata,
                    std::shared_ptr<const TabletMetadataCacheEntry> metadata_entry)
            : _tablet_mgr(tablet_mgr), _metadata(std::move(metadata)), _metadata_entry(std::move(metadata_entry)) {}

    TabletManager* _tablet_mgr;
    TabletMetadataPtr _metadata;
    std::shared_ptr<const TabletMetadataCacheEntry> _metadata_entry;
};

} // namespace starrocks::lake
