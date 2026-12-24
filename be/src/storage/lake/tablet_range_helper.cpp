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

#include "storage/lake/tablet_range_helper.h"

#include <memory>
#include <numeric>

#include "column/binary_column.h"
#include "column/column_helper.h"
#include "column/datum_convert.h"
#include "column/raw_data_visitor.h"
#include "column/schema.h"
#include "common/logging.h"
#include "fmt/format.h"
#include "runtime/current_thread.h"
#include "storage/chunk_helper.h"
#include "storage/datum_variant.h"
#include "storage/types.h"
#include "storage/variant_tuple.h"
#include "storage_primitive/primary_key_encoder.h"
#include "storage_primitive/schema_helper.h"
#include "types/storage_type_traits.h"
#include "types/type_descriptor.h"

namespace starrocks::lake {

// Defensive caps applied to an untrusted range to bound allocation: at ingest (before the thrift->proto
// copy in convert_t_range_to_pb_range) and again at apply/replay (validate_range_structural).
constexpr int kMaxRangeSortKeyArity = 128;
constexpr int64_t kMaxRangeValueBytes = 16LL * 1024 * 1024; // per value
constexpr int64_t kMaxRangeTotalBytes = 64LL * 1024 * 1024; // whole range (both bounds)

std::vector<ColumnId> TabletRangeHelper::range_key_idxes(const TabletSchema& tablet_schema) {
    if (tablet_schema.keys_type() == KeysType::PRIMARY_KEYS) {
        std::vector<ColumnId> key_idxes(tablet_schema.num_key_columns());
        std::iota(key_idxes.begin(), key_idxes.end(), 0);
        return key_idxes;
    }
    return tablet_schema.sort_key_idxes();
}

// Produce a Datum holding the minimum value for the given logical type.
// Uses TypeInfo::set_to_min() which calls std::numeric_limits<CppType>::lowest().
// Covers all PK-supported types (APPLY_FOR_ALL_PK_SUPPORT_TYPE in logical_type_infra.h).
template <LogicalType TYPE>
static Datum datum_from_type_min_impl() {
    using CppType = StorageCppType<TYPE>;
    CppType value{};
    get_type_info(TYPE)->set_to_min(&value);
    Datum d;
    d.set(value);
    return d;
}

static StatusOr<Datum> datum_from_type_min(LogicalType type) {
    switch (type) {
    case TYPE_BOOLEAN: {
        bool v;
        get_type_info(TYPE_BOOLEAN)->set_to_min(&v);
        Datum d;
        d.set_int8(v);
        return d;
    }
    case TYPE_TINYINT:
        return datum_from_type_min_impl<TYPE_TINYINT>();
    case TYPE_SMALLINT:
        return datum_from_type_min_impl<TYPE_SMALLINT>();
    case TYPE_INT:
        return datum_from_type_min_impl<TYPE_INT>();
    case TYPE_BIGINT:
        return datum_from_type_min_impl<TYPE_BIGINT>();
    case TYPE_LARGEINT:
        return datum_from_type_min_impl<TYPE_LARGEINT>();
    case TYPE_DATE:
        return datum_from_type_min_impl<TYPE_DATE>();
    case TYPE_DATETIME:
        return datum_from_type_min_impl<TYPE_DATETIME>();
    case TYPE_VARCHAR: {
        Datum d;
        d.set_slice(Slice("", 0));
        return d;
    }
    default:
        return Status::NotSupported(fmt::format("unsupported type for PK min datum: {}", type));
    }
}

Status TabletRangeHelper::validate_tablet_range(const TabletRangePB& tablet_range_pb) {
    if (!tablet_range_pb.has_lower_bound() && !tablet_range_pb.has_upper_bound()) {
        return Status::OK();
    }

    if (tablet_range_pb.has_upper_bound()) {
        if (!tablet_range_pb.has_upper_bound_included()) {
            return Status::Corruption("upper_bound_included is required");
        }
        if (tablet_range_pb.upper_bound_included()) {
            return Status::Corruption("Upper bound is inclusive");
        }
    }

    if (tablet_range_pb.has_lower_bound()) {
        if (!tablet_range_pb.has_lower_bound_included()) {
            return Status::Corruption("lower_bound_included is required");
        }
        if (!tablet_range_pb.lower_bound_included()) {
            return Status::Corruption("Lower bound is exclusive");
        }
    }

    return Status::OK();
}

// The value old rows of a segment read for a sort-key column added later by a metadata-only fast schema
// evolution, mirroring DefaultValueColumnIterator::init: a declared default of the literal "NULL", or no
// declared default on a nullable column, reads as NULL; otherwise the declared default parsed to its type.
static StatusOr<DatumVariant> read_time_default(const TabletColumn& column) {
    const TypeInfoPtr& type_info = get_type_info(column);
    Datum datum;
    if (column.has_default_value()) {
        if (column.default_value() == "NULL") {
            datum.set_null();
        } else {
            RETURN_IF_ERROR(datum_from_string(type_info.get(), &datum, column.default_value(), nullptr));
        }
    } else if (column.is_nullable()) {
        datum.set_null();
    } else {
        return Status::Corruption(
                fmt::format("added sort-key column {} has no default and is not nullable", column.name()));
    }
    return DatumVariant(type_info, datum);
}

// Whether two range-bound values are the SAME sort-key value, comparing semantically (variant kind,
// logical type, and decoded value) rather than by raw proto bytes. The FE re-encodes a reprojected
// range's leading Variants -- and a reshard persists boundary Variants through a different path -- so
// byte-identical protos are not guaranteed even when the value is unchanged (e.g. an optional type or
// variant_type field present on one side and defaulted on the other). Used to check that a trailing ADD
// preserves the existing range prefix without spuriously rejecting an equivalent re-encoding.
static Status validate_variant_type_shape(const VariantPB& value) {
    if (!value.has_type()) {
        return Status::OK();
    }
    const auto& type = value.type();
    if (type.types_size() != 1) {
        return Status::InvalidArgument(
                fmt::format("range-bound variant type must contain exactly one node, got {}", type.types_size()));
    }
    const auto& node = type.types(0);
    if (static_cast<TTypeNodeType::type>(node.type()) != TTypeNodeType::SCALAR || !node.has_scalar_type()) {
        return Status::InvalidArgument(
                fmt::format("range-bound variant type must be scalar (node_type={}, has_scalar_type={})", node.type(),
                            node.has_scalar_type()));
    }
    return Status::OK();
}

static StatusOr<bool> leading_value_preserved(const VariantPB& old_value, const VariantPB& new_value) {
    if (old_value.variant_type() != new_value.variant_type()) {
        return false;
    }
    if (old_value.has_type() != new_value.has_type()) {
        return false;
    }
    RETURN_IF_ERROR(validate_variant_type_shape(old_value));
    RETURN_IF_ERROR(validate_variant_type_shape(new_value));
    if (old_value.has_type()) {
        const auto old_type = TypeDescriptor::from_protobuf(old_value.type());
        const auto new_type = TypeDescriptor::from_protobuf(new_value.type());
        if (old_type.type != new_type.type) {
            return false;
        }
    }
    // Only NORMAL_VALUE carries a payload to compare; NULL/MIN/MAX are fully described by variant_type.
    if (old_value.variant_type() != VariantTypePB::NORMAL_VALUE) {
        return true;
    }
    Datum old_datum;
    Datum new_datum;
    RETURN_IF_ERROR(DatumVariant::from_proto(old_value, &old_datum));
    RETURN_IF_ERROR(DatumVariant::from_proto(new_value, &new_datum));
    const auto type_info = get_type_info(TypeDescriptor::from_protobuf(old_value.type()));
    if (type_info == nullptr) {
        return false;
    }
    return type_info->cmp(old_datum, new_datum) == 0;
}

StatusOr<SeekRange> TabletRangeHelper::create_seek_range_from(const TabletRangePB& tablet_range_pb,
                                                              const TabletSchemaCSPtr& tablet_schema, MemPool* mem_pool,
                                                              const TabletSchemaCSPtr& current_schema) {
    SeekRange tablet_range;
    RETURN_IF_ERROR(validate_tablet_range(tablet_range_pb));
    if (!tablet_range_pb.has_lower_bound() && !tablet_range_pb.has_upper_bound()) {
        // (-inf, +inf)
        return tablet_range;
    }
    const auto& sort_key_idxes = tablet_schema->sort_key_idxes();
    DCHECK(!sort_key_idxes.empty());
    const size_t seg_arity = sort_key_idxes.size();

    // Decode the leading `seg_arity` values of a bound with `tablet_schema` so the SeekTuple's positional
    // field ids align with the target segment.
    auto decode_leading = [&](const TuplePB& tuple) -> StatusOr<SeekTuple> {
        Schema schema;
        std::vector<Datum> values;
        values.reserve(seg_arity);
        for (size_t i = 0; i < seg_arity; i++) {
            const int idx = sort_key_idxes[i];
            schema.append_sort_key_idx(idx);
            auto f = std::make_shared<Field>(StorageSchemaHelper::convert_field(idx, tablet_schema->column(idx)));
            schema.append(f);

            Datum datum;
            RETURN_IF_ERROR(DatumVariant::from_proto(tuple.values(i), &datum, nullptr, nullptr, mem_pool));
            values.emplace_back(std::move(datum));
        }
        return SeekTuple(std::move(schema), std::move(values));
    };

    // Sign of (added-column defaults D) minus (a bound's dropped trailing values at [seg_arity, m)), a
    // lexicographic NULL-aware comparison. D comes from `current_schema`'s sort-key columns [seg_arity, m):
    // for an old segment every row reads those columns as their default, so D vs the trailing decides how a
    // boundary-prefix row routes.
    auto compare_default_to_trailing = [&](const TuplePB& tuple) -> StatusOr<int> {
        const int m = tuple.values_size();
        if (current_schema == nullptr) {
            return Status::Corruption("current schema is required to project a wider range bound");
        }
        const auto& cur_sort_key_idxes = current_schema->sort_key_idxes();
        if (static_cast<int>(cur_sort_key_idxes.size()) < m) {
            return Status::Corruption(fmt::format("current schema sort-key arity {} < range bound arity {}",
                                                  cur_sort_key_idxes.size(), m));
        }
        VariantTuple default_trailing;
        VariantTuple bound_trailing;
        default_trailing.reserve(m - seg_arity);
        bound_trailing.reserve(m - seg_arity);
        for (int i = static_cast<int>(seg_arity); i < m; i++) {
            ASSIGN_OR_RETURN(auto d, read_time_default(current_schema->column(cur_sort_key_idxes[i])));
            default_trailing.append(std::move(d));
            DatumVariant bound_value;
            RETURN_IF_ERROR(bound_value.from_proto(tuple.values(i)));
            bound_trailing.append(std::move(bound_value));
        }
        return default_trailing.compare(bound_trailing);
    };

    // Decode a bound into a SeekTuple and its (possibly projected) inclusivity.
    auto build_bound = [&](const TuplePB& tuple, bool pb_included, bool is_lower, SeekTuple* out_tuple,
                           bool* out_included) -> Status {
        const int m = tuple.values_size();
        if (m < static_cast<int>(seg_arity)) {
            return Status::Corruption(fmt::format(
                    "Unexpected number of values in TabletRangePB bound value, expected at least: {}, actual: {}",
                    seg_arity, m));
        }
        ASSIGN_OR_RETURN(*out_tuple, decode_leading(tuple));
        if (m == static_cast<int>(seg_arity)) {
            *out_included = pb_included;
            return Status::OK();
        }
        // The bound is wider than this segment's sort key: project it onto the leading `seg_arity` columns
        // and derive inclusivity from D (what old rows read for the dropped columns) vs the trailing values.
        // A boundary-prefix row (prefix, D) is on the >= side of a lower bound iff D >= trailing, and on the
        // < side of an upper bound iff D < trailing.
        ASSIGN_OR_RETURN(const int cmp, compare_default_to_trailing(tuple));
        if (is_lower) {
            *out_included = pb_included ? (cmp >= 0) : (cmp > 0);
        } else {
            *out_included = pb_included ? (cmp <= 0) : (cmp < 0);
        }
        return Status::OK();
    };

    SeekTuple lower;
    SeekTuple upper;
    bool inclusive_lower = tablet_range_pb.lower_bound_included();
    bool inclusive_upper = tablet_range_pb.upper_bound_included();
    if (tablet_range_pb.has_lower_bound()) {
        RETURN_IF_ERROR(build_bound(tablet_range_pb.lower_bound(), tablet_range_pb.lower_bound_included(),
                                    /*is_lower=*/true, &lower, &inclusive_lower));
    }
    if (tablet_range_pb.has_upper_bound()) {
        RETURN_IF_ERROR(build_bound(tablet_range_pb.upper_bound(), tablet_range_pb.upper_bound_included(),
                                    /*is_lower=*/false, &upper, &inclusive_upper));
    }

    tablet_range = SeekRange(std::move(lower), std::move(upper));
    tablet_range.set_inclusive_lower(inclusive_lower);
    tablet_range.set_inclusive_upper(inclusive_upper);
    return tablet_range;
}

bool TabletRangeHelper::needs_current_schema(const TabletRangePB& tablet_range_pb, const TabletSchema& tablet_schema) {
    // Mirrors build_bound() in create_seek_range_from(): only a bound wider than the sort key is projected, and
    // only the projection reads the current schema.
    const auto seg_arity = static_cast<int>(tablet_schema.sort_key_idxes().size());
    return (tablet_range_pb.has_lower_bound() && tablet_range_pb.lower_bound().values_size() > seg_arity) ||
           (tablet_range_pb.has_upper_bound() && tablet_range_pb.upper_bound().values_size() > seg_arity);
}

// TabletRangePB should always be [lower_bound, upper_bound) which is consistent with the SstSeekRange.
StatusOr<SstSeekRange> TabletRangeHelper::create_sst_seek_range_from(const TabletRangePB& tablet_range_pb,
                                                                     const TabletSchemaCSPtr& tablet_schema) {
    SstSeekRange sst_seek_range;
    RETURN_IF_ERROR(validate_tablet_range(tablet_range_pb));
    if (!tablet_range_pb.has_lower_bound() && !tablet_range_pb.has_upper_bound()) {
        // (-inf, +inf)
        return sst_seek_range;
    }

    const auto key_idxes = range_key_idxes(*tablet_schema);
    DCHECK(!key_idxes.empty());
    RETURN_IF(tablet_schema->keys_type() != KeysType::PRIMARY_KEYS,
              Status::InvalidArgument("SST seek range requires a primary-key tablet"));

    auto parse_bound_to_seek_string = [&](const TuplePB& tuple) -> StatusOr<std::string> {
        DCHECK_EQ(tuple.values_size(), static_cast<int>(key_idxes.size()));
        if (tuple.values_size() != key_idxes.size()) {
            return Status::Corruption(
                    fmt::format("Unexpected number of values in TabletRangePB bound value, expected: {}, actual: {}",
                                key_idxes.size(), tuple.values_size()));
        }

        auto chunk = std::make_unique<Chunk>();
        for (int i = 0; i < tuple.values_size(); i++) {
            const int idx = key_idxes[i];

            Datum datum;
            TypeDescriptor type_desc;
            RETURN_IF_ERROR(DatumVariant::from_proto(tuple.values(i), &datum, &type_desc));
            const bool is_nullable = tablet_schema->column(idx).is_nullable();
            if (!is_nullable && datum.is_null()) {
                // PK columns are non-nullable, so a NULL variant in the range boundary
                // can only represent a MIN sentinel (FE maps MIN → NULL_VALUE).
                // Fill with the per-type minimum value for correct PK encoding.
                ASSIGN_OR_RETURN(datum, datum_from_type_min(type_desc.type));
                auto column = ColumnHelper::create_column(type_desc, false);
                column->append_datum(datum);
                chunk->append_column(std::move(column), (SlotId)idx);
            } else {
                auto column = ColumnHelper::create_column(type_desc, is_nullable);
                column->append_datum(datum);
                chunk->append_column(std::move(column), (SlotId)idx);
            }
        }

        std::vector<ColumnId> pk_columns(tablet_schema->num_key_columns());
        for (int i = 0; i < tablet_schema->num_key_columns(); i++) {
            pk_columns[i] = (ColumnId)i;
        }
        auto pkey_schema = ChunkHelper::convert_schema(tablet_schema, pk_columns);
        MutableColumnPtr pk_column;
        ASSIGN_OR_RETURN(auto pk_encoding_type, tablet_schema->primary_key_encoding_type_or_error());
        RETURN_IF(pk_encoding_type != PrimaryKeyEncodingType::PK_ENCODING_TYPE_V2,
                  Status::InvalidArgument(
                          "Big-endian encoding is required for range-distribution table in share data mode"));
        RETURN_IF_ERROR(PrimaryKeyEncoder::create_column(pkey_schema, &pk_column, pk_encoding_type));
        PrimaryKeyEncoder::encode(pkey_schema, *chunk, 0, 1, pk_column.get(), pk_encoding_type);
        if (pk_column->is_binary()) {
            return down_cast<BinaryColumn*>(pk_column.get())->get_slice(0).to_string();
        } else {
            RawDataVisitor visitor;
            RETURN_IF_ERROR(pk_column->accept(&visitor));
            return std::string(reinterpret_cast<const char*>(visitor.result()), pk_column->type_size());
        }
    };

    if (tablet_range_pb.has_lower_bound()) {
        ASSIGN_OR_RETURN(sst_seek_range.seek_key, parse_bound_to_seek_string(tablet_range_pb.lower_bound()));
    }
    if (tablet_range_pb.has_upper_bound()) {
        ASSIGN_OR_RETURN(sst_seek_range.stop_key, parse_bound_to_seek_string(tablet_range_pb.upper_bound()));
    }

    return sst_seek_range;
}

StatusOr<PrimaryKeyRangeFilter> PrimaryKeyRangeFilter::create(const TabletRangePB& tablet_range_pb,
                                                              const TabletSchemaCSPtr& tablet_schema) {
    RETURN_IF(tablet_schema == nullptr, Status::InvalidArgument("tablet schema is null"));
    RETURN_IF(tablet_schema->keys_type() != KeysType::PRIMARY_KEYS,
              Status::InvalidArgument("PK range filter requires a primary-key tablet"));
    ASSIGN_OR_RETURN(auto encoding_type, tablet_schema->primary_key_encoding_type_or_error());
    // The comparison below is a bytewise Slice::compare against the encoded bounds, which only
    // matches key order under the order-preserving big-endian encoding.
    RETURN_IF(encoding_type != PrimaryKeyEncodingType::PK_ENCODING_TYPE_V2,
              Status::InvalidArgument("Big-endian encoding is required for a PK range filter"));

    PrimaryKeyRangeFilter f;
    ASSIGN_OR_RETURN(f._seek_range, TabletRangeHelper::create_sst_seek_range_from(tablet_range_pb, tablet_schema));
    f._pkey_schema = ChunkHelper::convert_schema(tablet_schema, TabletRangeHelper::range_key_idxes(*tablet_schema));
    f._encoding_type = encoding_type;
    RETURN_IF_ERROR(PrimaryKeyEncoder::create_column(f._pkey_schema, &f._encoded_keys, encoding_type));
    return f;
}

StatusOr<Filter> PrimaryKeyRangeFilter::build(const Chunk& chunk) {
    const size_t num_rows = chunk.num_rows();
    if (num_rows == 0) {
        return Filter{};
    }
    _encoded_keys->resize(0);
    // A wide or long primary key can make this allocation fail, and PrimaryKeyEncoder::encode returns
    // void -- so without the macro a memory-limit breach unwinds out of a compaction worker instead
    // of coming back as a retryable Status. This filter runs over every chunk of an UNSHARE rewrite.
    TRY_CATCH_BAD_ALLOC(
            PrimaryKeyEncoder::encode(_pkey_schema, chunk, 0, num_rows, _encoded_keys.get(), _encoding_type));
    RETURN_IF(!_encoded_keys->is_binary(), Status::InternalError("V2-encoded primary key must be binary"));

    const auto& binary_keys = down_cast<BinaryColumn&>(*_encoded_keys);
    RETURN_IF(binary_keys.size() != num_rows,
              Status::InternalError("encoded primary key count differs from the chunk row count"));
    const Slice seek_key(_seek_range.seek_key);
    const Slice stop_key(_seek_range.stop_key);
    Filter filter;
    TRY_CATCH_BAD_ALLOC(filter.assign(num_rows, 1));
    for (size_t i = 0; i < num_rows; ++i) {
        const Slice key = binary_keys.get_slice(i);
        if (!_seek_range.seek_key.empty() && key.compare(seek_key) < 0) {
            filter[i] = 0;
            continue;
        }
        if (!_seek_range.stop_key.empty() && key.compare(stop_key) >= 0) {
            filter[i] = 0;
        }
    }
    return filter;
}

StatusOr<TabletRangePB> TabletRangeHelper::convert_t_range_to_pb_range(const TTabletRange& t_range) {
    TabletRangePB pb_range;
    int64_t total_bytes = 0;
    auto convert_bound = [&total_bytes](const auto& t_tuple, auto* pb_tuple) -> Status {
        // Preflight arity before copying any values, to bound allocation on a malformed/oversized request.
        if (t_tuple.values.size() > static_cast<size_t>(kMaxRangeSortKeyArity)) {
            return Status::Corruption(
                    fmt::format("range bound arity {} exceeds cap {}", t_tuple.values.size(), kMaxRangeSortKeyArity));
        }
        for (const auto& t_val : t_tuple.values) {
            auto* pb_val = pb_tuple->add_values();
            if (t_val.__isset.type) {
                if (!t_val.type.__isset.types || t_val.type.types.empty()) {
                    return Status::InvalidArgument("TVariant type is set but types list is empty");
                }
                *pb_val->mutable_type() = TypeDescriptor::from_thrift(t_val.type).to_protobuf();
            } else {
                return Status::InvalidArgument("TVariant type is required");
            }

            if (t_val.__isset.value) {
                if (t_val.value.size() > static_cast<size_t>(kMaxRangeValueBytes)) {
                    return Status::Corruption(
                            fmt::format("range value bytes {} exceed cap {}", t_val.value.size(), kMaxRangeValueBytes));
                }
                total_bytes += static_cast<int64_t>(t_val.value.size());
                if (total_bytes > kMaxRangeTotalBytes) {
                    return Status::Corruption(
                            fmt::format("range total value bytes exceed cap {}", kMaxRangeTotalBytes));
                }
                pb_val->set_value(t_val.value);
            } else if (!t_val.__isset.variant_type || t_val.variant_type == TVariantType::NORMAL_VALUE) {
                return Status::InvalidArgument("TVariant value is required for NORMAL_VALUE variant");
            }

            if (!t_val.__isset.variant_type) {
                return Status::InvalidArgument("TVariant variant_type is required");
            }
            if (t_val.variant_type == TVariantType::MINIMUM || t_val.variant_type == TVariantType::MAXIMUM) {
                return Status::InvalidArgument("MINIMUM/MAXIMUM variant is not supported in tablet range");
            }
            // Thrift permits any i32 for an enum field, so map only the values we support instead of
            // blindly casting into VariantTypePB (an out-of-range cast is an invalid proto enum that
            // aborts on assertion-enabled builds).
            switch (t_val.variant_type) {
            case TVariantType::NORMAL_VALUE:
                pb_val->set_variant_type(VariantTypePB::NORMAL_VALUE);
                break;
            case TVariantType::NULL_VALUE:
                pb_val->set_variant_type(VariantTypePB::NULL_VALUE);
                break;
            default:
                return Status::InvalidArgument(
                        fmt::format("unsupported TVariant variant_type: {}", static_cast<int>(t_val.variant_type)));
            }
        }
        return Status::OK();
    };
    if (t_range.__isset.lower_bound) {
        RETURN_IF_ERROR(convert_bound(t_range.lower_bound, pb_range.mutable_lower_bound()));
    }
    if (t_range.__isset.upper_bound) {
        RETURN_IF_ERROR(convert_bound(t_range.upper_bound, pb_range.mutable_upper_bound()));
    }
    // Persist an inclusivity flag only alongside a present bound. TabletRange.toThrift() sets the
    // __isset.*_bound_included flags unconditionally, so an unbounded (Range.all) or one-sided range
    // would otherwise carry a stray *_bound_included with no matching bound, leaving the persisted
    // metadata inconsistent (has_*_bound_included() == true while has_*_bound() == false).
    if (t_range.__isset.lower_bound_included && pb_range.has_lower_bound()) {
        pb_range.set_lower_bound_included(t_range.lower_bound_included);
    }
    if (t_range.__isset.upper_bound_included && pb_range.has_upper_bound()) {
        pb_range.set_upper_bound_included(t_range.upper_bound_included);
    }
    return pb_range;
}

// Whether two TuplePB messages denote the same sort-key value, compared position by
// position with leading_value_preserved — i.e. semantically (variant kind, logical type,
// decoded value), not by raw proto bytes. Used by validate_new_tablet_ranges to detect
// zero-width ranges, adjacency-tile mismatches, and endpoint mismatches against the parent
// tablet's range.
//
// A byte-level comparison here (MessageDifferencer::Equals) rejected every
// external-boundaries split of a tablet that already had an explicit bound, because the two
// sides of that comparison are produced by different serializers: the parent's bound was
// written by BE and the new-tablet bounds arrive from FE. BE's TypeDescriptor::to_protobuf
// always sets PScalarType::len (be/src/types/type_descriptor.cpp) while FE's
// TypeSerializer.scalarTypeToProtobuf sets it only for CHAR/VARCHAR/VARBINARY/HLL, and
// PScalarType::len is `optional`, so for an integer or date sort key the encodings differ
// byte-for-byte while denoting the same type. leading_value_preserved already documents and
// handles exactly this hazard for the trailing-sort-key-ADD check; the endpoint checks need
// the same treatment.
//
// The consequence of rejecting was not a failed split but a wedged table: the split fell
// back to an identical tablet, so the layout never changed, TableAlignmentLatch suppressed
// further alignment, the range-colocate group never re-stabilised, and the size-driven split
// stayed blocked behind the unstable-group guard in SplitTabletJobFactory. Parents with no
// bound were unaffected because tuple_bound_equal short-circuits on absence, which is why
// alignment only ever failed once a tablet had already been split.
namespace {
StatusOr<bool> tuple_pb_equal(const TuplePB& lhs, const TuplePB& rhs) {
    if (lhs.values_size() != rhs.values_size()) {
        return false;
    }
    for (int i = 0; i < lhs.values_size(); ++i) {
        ASSIGN_OR_RETURN(bool equal, leading_value_preserved(lhs.values(i), rhs.values(i)));
        if (!equal) {
            return false;
        }
    }
    return true;
}

// Same as tuple_pb_equal but treats "neither side has the bound" as equal —
// used at the first.lower / last.upper endpoint checks where the parent range
// may be unbounded.
StatusOr<bool> tuple_bound_equal(bool lhs_has, const TuplePB& lhs, bool rhs_has, const TuplePB& rhs) {
    if (lhs_has != rhs_has) return false;
    if (!lhs_has) return true;
    return tuple_pb_equal(lhs, rhs);
}
} // namespace

Status TabletRangeHelper::validate_range_structural(const TabletRangePB& range, const TabletSchema& new_schema) {
    // Half-open flags + bound presence: lower inclusive / upper exclusive when set.
    RETURN_IF_ERROR(validate_tablet_range(range));

    // A fully unbounded range (Range.all) is always well-formed.
    if (!range.has_lower_bound() && !range.has_upper_bound()) {
        return Status::OK();
    }

    const auto range_key_idxes = TabletRangeHelper::range_key_idxes(new_schema);
    const int arity = static_cast<int>(range_key_idxes.size());
    if (arity <= 0) {
        return Status::Corruption("range validation requires non-empty range keys");
    }

    int64_t total_bytes = 0;
    auto check_bound = [&](const TuplePB& tuple, const char* which) -> Status {
        // Size caps are checked before decoding any value.
        if (tuple.values_size() > kMaxRangeSortKeyArity) {
            return Status::Corruption(fmt::format("range {} bound arity {} exceeds cap {}", which, tuple.values_size(),
                                                  kMaxRangeSortKeyArity));
        }
        if (tuple.values_size() != arity) {
            return Status::Corruption(fmt::format("range {} bound arity {} != effective range-key arity {}", which,
                                                  tuple.values_size(), arity));
        }
        for (int i = 0; i < arity; ++i) {
            const auto& v = tuple.values(i);
            if (v.value().size() > static_cast<size_t>(kMaxRangeValueBytes)) {
                return Status::Corruption(fmt::format("range {} value {} size {} exceeds cap {}", which, i,
                                                      v.value().size(), kMaxRangeValueBytes));
            }
            total_bytes += static_cast<int64_t>(v.value().size());
            if (total_bytes > kMaxRangeTotalBytes) {
                return Status::Corruption(fmt::format("range total value bytes exceed cap {}", kMaxRangeTotalBytes));
            }
            if (!v.has_type()) {
                return Status::Corruption(fmt::format("range {} value {} is missing a type", which, i));
            }
            const auto type_desc = TypeDescriptor::from_protobuf(v.type());
            const auto& col = new_schema.column(range_key_idxes[i]);
            if (type_desc.type != col.type()) {
                return Status::Corruption(fmt::format("range {} value {} type {} != range-key column type {}", which, i,
                                                      static_cast<int>(type_desc.type), static_cast<int>(col.type())));
            }
        }
        return Status::OK();
    };

    if (range.has_lower_bound()) {
        RETURN_IF_ERROR(check_bound(range.lower_bound(), "lower"));
    }
    if (range.has_upper_bound()) {
        RETURN_IF_ERROR(check_bound(range.upper_bound(), "upper"));
    }

    // Typed lower < upper when both bounds are present.
    if (range.has_lower_bound() && range.has_upper_bound()) {
        VariantTuple lower;
        VariantTuple upper;
        RETURN_IF_ERROR(lower.from_proto(range.lower_bound()));
        RETURN_IF_ERROR(upper.from_proto(range.upper_bound()));
        if (lower.compare(upper) >= 0) {
            return Status::Corruption("range lower bound must be strictly less than upper bound");
        }
    }
    return Status::OK();
}

Status TabletRangeHelper::validate_range_transition(const TabletMetadataPB& old_meta, const TabletSchema& new_schema,
                                                    const TabletRangePB& new_range) {
    // 1. The schema change must be a trailing sort-key ADD: the existing effective sort key is
    //    preserved by unique id/type/order and one or more new trailing sort keys are appended.
    auto old_schema = TabletSchema::create(old_meta.schema());
    const auto& old_sk = old_schema->sort_key_idxes();
    const auto& new_sk = new_schema.sort_key_idxes();
    if (new_sk.size() <= old_sk.size()) {
        return Status::Corruption(
                fmt::format("trailing sort-key ADD requires at least one new sort key: old sort key size {}, new {}",
                            old_sk.size(), new_sk.size()));
    }
    const int num_added = static_cast<int>(new_sk.size() - old_sk.size());
    for (size_t i = 0; i < old_sk.size(); ++i) {
        const auto& oc = old_schema->column(old_sk[i]);
        const auto& nc = new_schema.column(new_sk[i]);
        if (oc.unique_id() != nc.unique_id() || oc.type() != nc.type()) {
            return Status::Corruption(
                    fmt::format("existing sort key {} changed across the trailing ADD (unique id/type)", i));
        }
    }
    // Each appended sort key must be a BRAND-NEW column (unique id absent from the entire old schema).
    // Promoting an existing (e.g. value) column to a trailing sort key is not a metadata-only trailing
    // ADD -- old rowsets are not physically sorted by it -- so reject it here even though FE already
    // does, to defend against a malformed or stale task at apply/replay time.
    std::unordered_set<ColumnUID> old_unique_ids;
    for (const auto& col : old_schema->columns()) {
        old_unique_ids.insert(col.unique_id());
    }
    for (int j = 0; j < num_added; ++j) {
        const auto& nc = new_schema.column(new_sk[old_sk.size() + j]);
        if (old_unique_ids.count(nc.unique_id()) > 0) {
            return Status::Corruption(
                    fmt::format("appended sort key {} (unique id {}) is not a brand-new column", j, nc.unique_id()));
        }
    }

    // 2. Each present bound of new_range == the corresponding bound of old_meta.range() with exactly
    //    `num_added` trailing typed NULL_VALUEs appended; bound presence and inclusivity are unchanged;
    //    and a fully unbounded range (Range.all) stays fully unbounded.
    const auto& old_range = old_meta.range();
    if (old_range.has_lower_bound() != new_range.has_lower_bound() ||
        old_range.has_upper_bound() != new_range.has_upper_bound()) {
        return Status::Corruption("range bound presence changed across the trailing ADD");
    }
    if (old_range.has_lower_bound() && old_range.lower_bound_included() != new_range.lower_bound_included()) {
        return Status::Corruption("range lower bound inclusivity changed across the trailing ADD");
    }
    if (old_range.has_upper_bound() && old_range.upper_bound_included() != new_range.upper_bound_included()) {
        return Status::Corruption("range upper bound inclusivity changed across the trailing ADD");
    }

    auto check_bound = [&](bool has, const TuplePB& old_tuple, const TuplePB& new_tuple, const char* which) -> Status {
        if (!has) {
            return Status::OK();
        }
        if (new_tuple.values_size() != old_tuple.values_size() + num_added) {
            return Status::Corruption(
                    fmt::format("range {} bound must gain exactly {} trailing value(s)", which, num_added));
        }
        for (int i = 0; i < old_tuple.values_size(); ++i) {
            ASSIGN_OR_RETURN(bool preserved, leading_value_preserved(old_tuple.values(i), new_tuple.values(i)));
            if (!preserved) {
                return Status::Corruption(fmt::format("range {} bound prefix changed across the trailing ADD", which));
            }
        }
        for (int j = 0; j < num_added; ++j) {
            const auto& new_trailing_col = new_schema.column(new_sk[old_sk.size() + j]);
            const auto& trailing = new_tuple.values(old_tuple.values_size() + j);
            if (trailing.variant_type() != VariantTypePB::NULL_VALUE) {
                return Status::Corruption(
                        fmt::format("range {} bound trailing value {} must be the NULL sentinel", which, j));
            }
            if (!trailing.has_type()) {
                return Status::Corruption(fmt::format("range {} bound trailing value {} is missing a type", which, j));
            }
            const auto type_desc = TypeDescriptor::from_protobuf(trailing.type());
            if (type_desc.type != new_trailing_col.type()) {
                return Status::Corruption(
                        fmt::format("range {} bound trailing NULL {} type {} != new sort-key column type {}", which, j,
                                    static_cast<int>(type_desc.type), static_cast<int>(new_trailing_col.type())));
            }
        }
        return Status::OK();
    };
    RETURN_IF_ERROR(
            check_bound(old_range.has_lower_bound(), old_range.lower_bound(), new_range.lower_bound(), "lower"));
    RETURN_IF_ERROR(
            check_bound(old_range.has_upper_bound(), old_range.upper_bound(), new_range.upper_bound(), "upper"));
    return Status::OK();
}

Status TabletRangeHelper::validate_new_tablet_ranges(
        const TabletRangePB& old_tablet_range,
        const google::protobuf::RepeatedPtrField<TabletRangePB>& new_tablet_ranges) {
    if (new_tablet_ranges.empty()) {
        return Status::InvalidArgument("validate_new_tablet_ranges: new_tablet_ranges is empty");
    }

    // 0. The old tablet's own range must be well-formed too — otherwise our
    //    "first.lower matches old.lower" / "last.upper matches old.upper"
    //    checks below could be comparing against a malformed reference.
    RETURN_IF_ERROR(validate_tablet_range(old_tablet_range));

    // 1. Each new-tablet range must be individually well-formed, and the two
    //    bounds (when both set) must not denote the same value (catches zero-width
    //    children). Strict semantic ordering (lower < upper) requires a
    //    schema for type-aware comparison and is the caller's responsibility
    //    (e.g., compute_split_ranges_from_external_boundaries compares via
    //    the tablet schema).
    for (const auto& r : new_tablet_ranges) {
        RETURN_IF_ERROR(validate_tablet_range(r));
        if (r.has_lower_bound() && r.has_upper_bound()) {
            ASSIGN_OR_RETURN(bool zero_width, tuple_pb_equal(r.lower_bound(), r.upper_bound()));
            if (zero_width) {
                return Status::InvalidArgument(
                        "validate_new_tablet_ranges: range with lower_bound == upper_bound (zero-width)");
            }
        }
    }

    // 2. First range's lower bound must match the old tablet's lower bound.
    const auto& first = new_tablet_ranges[0];
    ASSIGN_OR_RETURN(bool first_lower_matches,
                     tuple_bound_equal(first.has_lower_bound(), first.lower_bound(), old_tablet_range.has_lower_bound(),
                                       old_tablet_range.lower_bound()));
    if (!first_lower_matches) {
        return Status::InvalidArgument("validate_new_tablet_ranges: first.lower_bound != old_tablet_range.lower_bound");
    }
    if (first.has_lower_bound() && !first.lower_bound_included()) {
        return Status::InvalidArgument("validate_new_tablet_ranges: first.lower_bound must be inclusive when set");
    }

    // 3. Last range's upper bound must match the old tablet's upper bound.
    const auto& last = new_tablet_ranges[new_tablet_ranges.size() - 1];
    ASSIGN_OR_RETURN(bool last_upper_matches,
                     tuple_bound_equal(last.has_upper_bound(), last.upper_bound(), old_tablet_range.has_upper_bound(),
                                       old_tablet_range.upper_bound()));
    if (!last_upper_matches) {
        return Status::InvalidArgument("validate_new_tablet_ranges: last.upper_bound != old_tablet_range.upper_bound");
    }
    if (last.has_upper_bound() && last.upper_bound_included()) {
        return Status::InvalidArgument("validate_new_tablet_ranges: last.upper_bound must be exclusive when set");
    }

    // 4. Adjacent ranges must tile exactly: ranges[i].upper == ranges[i+1].lower,
    //    upper exclusive on the left, lower inclusive on the right.
    for (int i = 0; i + 1 < new_tablet_ranges.size(); ++i) {
        const auto& current_range = new_tablet_ranges[i];
        const auto& next_range = new_tablet_ranges[i + 1];
        if (!current_range.has_upper_bound() || !next_range.has_lower_bound()) {
            return Status::InvalidArgument(
                    fmt::format("validate_new_tablet_ranges: gap at boundary {} (interior bounds must be set)", i));
        }
        if (current_range.upper_bound_included() || !next_range.lower_bound_included()) {
            return Status::InvalidArgument(
                    fmt::format("validate_new_tablet_ranges: invalid bound flags at boundary {} "
                                "(left must be exclusive, right must be inclusive)",
                                i));
        }
        ASSIGN_OR_RETURN(bool tiles, tuple_pb_equal(current_range.upper_bound(), next_range.lower_bound()));
        if (!tiles) {
            return Status::InvalidArgument(
                    fmt::format("validate_new_tablet_ranges: gap or overlap at boundary {} "
                                "(ranges[i].upper_bound != ranges[i+1].lower_bound)",
                                i));
        }
    }

    return Status::OK();
}

} // namespace starrocks::lake
