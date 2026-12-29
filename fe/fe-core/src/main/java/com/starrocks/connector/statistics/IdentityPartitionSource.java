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
package com.starrocks.connector.statistics;

import java.util.function.Supplier;

/**
 * What a connector gives {@link IdentityPartitionCount#countOrRequest} to count a scan over the partition summary of
 * its table and to have that summary built.
 *
 * @param tableKey    the key of the table's summary in the store: the connector and the table's identity
 * @param version     the version the scan reads
 * @param lineage     which kept summary of an earlier version may stand in meanwhile
 * @param name        for the log: the table and the version
 * @param notBuiltFor why no summary is built for this scan (a time travel), for the trace; null to build one
 * @param builder     builds the summary, asked for only when one is to be built; it may give null to build none
 */
public record IdentityPartitionSource(String tableKey, long version, SummaryLineage lineage, String name,
                                      String notBuiltFor, Supplier<ConnectorMetadataSummaryStore.Builder> builder) {
}
