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

#include <glog/logging.h>

#include <boost/algorithm/string.hpp>
#include <optional>
#include <orc/OrcFile.hh>
#include <unordered_map>
#include <variant>

#include "common/status.h"
#include "formats/utils.h"
#include "gutil/strings/substitute.h"
#include "runtime/descriptors.h"
#include "types/type_descriptor.h"

namespace starrocks {

class OrcMapping;
using OrcMappingPtr = std::shared_ptr<OrcMapping>;

struct OrcMappingOptions {
    std::string filename;
    bool case_sensitive;
    // Only used by hive
    // TODO(SmithCruise) Not develop now
    bool invalid_as_null;
    // Set for an Iceberg file whose ORC types carry `iceberg.id`: complex-type children are then matched
    // by field id instead of by name, so a renamed subfield still reads its data.
    const TIcebergSchema* iceberg_schema = nullptr;
};

// For a primitive type, it only contain orc_type
// For a complex type, it contains orc_mapping and orc_type both
struct OrcMappingOrcType {
    const OrcMappingPtr orc_mapping = nullptr;
    // nullptr for an Iceberg struct subfield missing from the file: it reads initial_default, or NULL.
    const orc::Type* orc_type = nullptr;
    const std::optional<std::string> initial_default = std::nullopt;
};

// OrcMapping is used to create a global mapping for orc
// Why we need this?
// One reason is that in orc, field name is not unique, different nested level may have the same field name.
// But luckily, orc provide a global unique column id, so we can do
// subfield materialized, subfield lazy materialized according global unique column id.
// Another reason is that in orc, struct subfield position may different from position in create table sql.
// So we need to find specific column by subfield name rather than column position.
// And considering that we will frequently access this mapping relationship, we need to maintain an OrcMapping globally.
//
// ============NOTICE============
// OrcMapping's structure liking struct, it has a nested relationship (Only complex types will have nested mapping).
//
// First level: std::vector(SlotDescriptor) => Top level of orc type.
// Second level(Only SlotDescriptor's type is complex type will contain this level): subfield position => second level position of orc.
// If current level is Array Type, it will has only one child mapping.
// If current level is Map Type, it will has only two child mapping(Key & Value).
// ==============Example============
// Define a table:
// {
//      col1: INT,
//      col2: MAP<INT, STRUCT<col2_1: INT, col2_2: INT>>
//      col3: ARRAY<STRUCT<col3_1: INT, col3_2: INT>>
// }
// Orc file content, orc is a flatten structure:
// root: 0
// ├── col1: 1
// ├── col2: 2
// │   ├── key: 3
// │   └── value: 4
// │       ├── col2_1: 5
// │       └── col2_2: 6
// └── col3: 7
//     └── col3.element: 8
//         ├── col3_1: 9
//         └── col3_2: 10
//
// The result of OrcMapping, left is src_pos, right is orc column id.
// 0->1
// 1->2
// ├── 0->3
// └── 1->4
//     ├── 0->5
//     └── 1->6
// 2->7
// └── 0->8
//     ├── 0->9
//     └── 1->10
class OrcMapping {
public:
    // Only Array, Map, Struct contains child mapping, other logical types will return nullptr directly.
    // src_pos is origin column position in table definition.
    const OrcMappingOrcType& get_orc_type_child_mapping(size_t original_pos_in_table_definition);

    bool contains(size_t original_pos_in_table_definition) const;

    void add_mapping(size_t pos_in_src, const OrcMappingPtr& child_mapping, const orc::Type* orc_type,
                     std::optional<std::string> initial_default = std::nullopt);

    void clear();

    // Only include leaf node
    Status set_include_column_id(const uint64_t slot_pos, const TypeDescriptor& desc,
                                 std::list<uint64_t>* column_id_list);

    // Include in slot_descriptor level, complex type's lazy load is not support now.
    Status set_lazy_load_column_id(const uint64_t slot_pos, std::list<uint64_t>* column_id_list);

private:
    std::unordered_map<size_t, const OrcMappingOrcType> _mapping;

    Status set_include_column_id_by_type(const OrcMappingPtr& mapping, const orc::Type* orc_type,
                                         const TypeDescriptor& desc, std::list<uint64_t>* column_id_list);
};

class OrcMappingFactory {
public:
    // NOTICE: orc_use_column_names will only control first level behavior, but struct subfield will still use
    // column name rather than position in table definition.
    static StatusOr<std::unique_ptr<OrcMapping>> build_mapping(const std::vector<SlotDescriptor*>& slot_descs,
                                                               const orc::Type& root_orc_type,
                                                               const bool orc_use_column_names,
                                                               const std::vector<std::string>* hive_column_names,
                                                               const OrcMappingOptions& options);

    // Iceberg resolves ORC columns by the field id in the `iceberg.id` attribute, not by name. Returns the
    // current Iceberg name of each top-level ORC column ("" when its id is no longer in the schema), for use as
    // positional hive_column_names. Returns nullopt when the file carries no field ids.
    static std::optional<std::vector<std::string>> iceberg_column_names(const orc::Type& root_orc_type,
                                                                        const TIcebergSchema& schema);

    // A file without field ids is matched by name, so a column renamed after the file was written is stored under
    // an older name. The table's name mapping keeps those names in TIcebergSchemaField::mapped_names. Returns the name
    // of each top-level ORC column with such an older name replaced by the current one, for use as positional
    // hive_column_names; the other columns keep the names they are stored under. Returns nullopt when no column needs
    // a new name. Subfields are still matched by name.
    static std::optional<std::vector<std::string>> iceberg_mapped_column_names(const orc::Type& root_orc_type,
                                                                               const TIcebergSchema& schema,
                                                                               bool case_sensitive);

private:
    static Status _check_orc_type_can_convert_2_logical_type(const orc::Type* orc_source_type,
                                                             const TypeDescriptor& slot_target_type,
                                                             const OrcMappingOptions& options);

    static Status _init_orc_mapping_with_orc_column_names(std::unique_ptr<OrcMapping>& mapping,
                                                          const std::vector<SlotDescriptor*>& slot_descs,
                                                          const orc::Type* orc_root_type,
                                                          const OrcMappingOptions& options);

    static Status _init_orc_mapping_with_hive_column_names(std::unique_ptr<OrcMapping>& mapping,
                                                           const std::vector<SlotDescriptor*>& slot_descs,
                                                           const orc::Type* orc_root_type,
                                                           const std::vector<std::string>* hive_column_names,
                                                           const OrcMappingOptions& options);

    // lake_field is the Iceberg schema field of origin_type when children are matched by field id, else nullptr.
    static Status _set_child_mapping(const OrcMappingPtr& mapping, const TypeDescriptor& origin_type,
                                     const orc::Type* orc_type, const OrcMappingOptions& options,
                                     const TIcebergSchemaField* lake_field);
};

} // namespace starrocks
