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

#include <span>

#include "common/statusor.h"
#include "storage/lake/options.h"
#include "storage/lake/tablet_metadata.h"

namespace starrocks {
class TxnInfoPB;
class TxnLogPB;
} // namespace starrocks

namespace starrocks::lake {

class TabletManager;
class PublishTabletInfo;

// Publish a new version of tablet metadata by applying a set of transactions.
//
// This function does the following:
//
// 1. Load the base tablet metadata with id 'tablet_id' and version 'base_version'.
// 2. Read the transaction logs for all 'txns' sequentially and apply them to the base metadata.
// 3. Save the result as a new tablet metadata with version 'new_version'.
// 4. Update the metadata's commit timestamp to 'commit_time'.
// 5. Persist the new metadata to the object storage or cache the new metadata
//     a. if skip_write_tablet_metadata is true, we will combined all tablets metadata and only write
//        one metadata file
//     b. if skip_write_tablet_metadata is false, each tablet will write its own metadata file
//
// Parameters:
// - tablet_mgr A pointer to the TabletManager object managing the tablet, cannot be nullptr
// - tablet_id Id of the tablet
// - base_version Version of the base metadata
// - new_version The new version to be published
// - txns Transactions to apply in sequence
// - commit_time New commit timestamp
//
// Return:
// - StatusOr containing the new published TabletMetadataPtr on success.
// |base_version_order| carries FE's prefer_shared_initial_metadata hint into the base-version reads:
// kSharedFirst tells them to try the partition-shared version-1 object before the per-tablet key that
// a bundled partition never writes. A preference only -- either order resolves the metadata. Has no
// effect unless |base_version| is 1. See InitialMetadataOrder.
// |is_retry_publish| carries PublishVersionRequest::is_retry_publish: on a metacache miss, read
// |new_version| from storage (the tablet's partial_meta first under file bundling) before applying anything
// and return it if it is already written.
StatusOr<TabletMetadataPtr> publish_version(
        TabletManager* tablet_mgr, const PublishTabletInfo& tablet_info, int64_t base_version, int64_t new_version,
<<<<<<< HEAD
        std::span<const TxnInfoPB> txns, bool skip_write_tablet_metadata, int64_t fe_built_version = 0,
        InitialMetadataOrder base_version_order = InitialMetadataOrder::kPerTabletFirst, bool is_retry_publish = false);
=======
        std::span<const TxnInfoPB> txns, bool skip_write_tablet_metadata,
        std::optional<PublishPropertyPBRef> publish_property, int64_t fe_built_version = 0,
        InitialMetadataOrder base_version_order = InitialMetadataOrder::kPerTabletFirst,
        std::vector<std::string>* collected_files_to_delete = nullptr, bool is_retry_publish = false,
        bool enable_tablet_write_log = false);
>>>>>>> 54b6f6c860a... [Enhancement][RB-2332] Support enabling the tablet write log per table (#72583)

// Publish a batch new versions of transaction logs.
//
// For every transaction log, this function does the following:
// 1. copy the transaction log identified by 'txn_id' to a new file identified by 'log_version'
// 2. Delete the transaction log identified by 'txn_id' in an asynchronous manner
//
// Parameters:
// - tablet_mgr A pointer to the TabletManager object managing the tablet, cannot be nullptr
// - tablet_id Id of the tablet
// - txn_infos Transactions to apply
// - log_version Version of the new file
//
// Return:
// - Returns OK if the copy was successful, asynchronous deletion does not affect the return value.
Status publish_log_version(TabletManager* tablet_mgr, int64_t tablet_id, std::span<const TxnInfoPB> txn_infos,
                           const int64_t* log_versions);

// Aborts a transaction with the specified transaction IDs on the given tablet.
//
// This function does the following:
//
// 1. Read the transaction logs for all 'txn_ids' sequentially
// 2. Collects the list of files logged in the transaction logs
// 3. Delete all collected files and transaction logs
//
// Parameters:
// - tablet_mgr A pointer to the TabletManager object managing the tablet, cannot be nullptr
// - tablet_id The ID of the tablet where the transaction will be aborted.
// - txns A `std::span` of `TxnInfoPB` containing information of the transactions to be aborted.
//
void abort_txn(TabletManager* tablet_mgr, int64_t tablet_id, std::span<const TxnInfoPB> txns);

// Collect files to delete for `abort_txn` in transaction log
void collect_files_in_log(TabletManager* tablet_mgr, const TxnLogPB& txn_log,
                          std::vector<std::string>* files_to_delete);

// Reserve a per-tablet publish slot. Returns false if another publish task
// (publish_version or publish_resharding_tablet) is already running on this
// tablet — callers should surface this as Status::ResourceBusy and let the
// scheduler retry. Must be paired with release_publish_tablet on every path.
bool acquire_publish_tablet(int64_t tablet_id);

// Release a slot previously reserved by acquire_publish_tablet.
void release_publish_tablet(int64_t tablet_id);

} // namespace starrocks::lake
