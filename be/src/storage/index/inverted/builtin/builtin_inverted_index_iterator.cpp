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

#include "storage/index/inverted/builtin/builtin_inverted_index_iterator.h"

#include <CLucene.h>
#include <CLucene/analysis/LanguageBasedAnalyzer.h>
#include <fmt/format.h>

#include <boost/locale/encoding_errors.hpp>
#include <boost/locale/encoding_utf.hpp>
#include <memory>
#include <vector>

#include "column/chunk_factory.h"
#include "common/runtime_profile.h"
#include "exprs/function_context.h"
#include "exprs/like_predicate.h"
#include "storage/chunk_helper.h"
#include "storage/index/inverted/builtin/builtin_gin_wildcard.h"
#include "storage/index/inverted/inverted_index_option.h"

namespace starrocks {
BuiltinInvertedIndexIterator::BuiltinInvertedIndexIterator(const std::shared_ptr<TabletIndex>& index_meta,
                                                           InvertedReader* reader, OlapReaderStatistics* stats,
                                                           std::unique_ptr<SegmentBitmapIndexIterator>& bitmap_itr,
                                                           const size_t& segment_rows)
        : SegmentInvertedIndexIterator(index_meta, reader, stats),
          _query_tokenizer(_analyser_type, get_lower_case_from_properties(_index_meta->index_properties())),
          _bitmap_itr(std::move(bitmap_itr)),
          _segment_rows(segment_rows) {}

std::string get_next_prefix(const Slice& prefix_s) {
    std::string next_prefix = prefix_s.to_string();

    for (int i = next_prefix.length() - 1; i >= 0; i--) {
        if (static_cast<unsigned char>(next_prefix[i]) != 0xFF) {
            next_prefix[i]++;
            next_prefix.resize(i + 1);
            return next_prefix;
        }
    }
    return "";
}

Status BuiltinInvertedIndexIterator::_equal_query(const Slice* search_query, roaring::Roaring* bitmap) {
    bool exact_match = false;
    Status st = _bitmap_itr->seek_dictionary(search_query, &exact_match);
    if (st.ok() && exact_match) {
        rowid_t ordinal = _bitmap_itr->current_ordinal();
        RETURN_IF_ERROR(_bitmap_itr->read_bitmap(ordinal, bitmap));
    } else if (!st.ok() && !st.is_not_found()) {
        return st;
    }
    return Status::OK();
}

Status BuiltinInvertedIndexIterator::_wildcard_query(const Slice* search_query, roaring::Roaring* bitmap) {
    if (_stats == nullptr) {
        return Status::InternalError("stats is null for builtin inverted index");
    }

    int64_t wildcard_pos = search_query->find('%');
    if (wildcard_pos == -1) {
        return Status::InternalError("invalid wildcard query for builtin inverted index");
    }

    if (wildcard_pos == search_query->get_size() - 1 && search_query->get_size() == 1) {
        // It means all the rows are matched.
        bitmap->addRange(0, _segment_rows);
        roaring::Roaring null_map;
        RETURN_IF_ERROR(_bitmap_itr->read_null_bitmap(&null_map));
        *bitmap -= null_map;
        return Status::OK();
    }

    if (wildcard_pos == search_query->get_size() - 1) {
        SCOPED_RAW_TIMER(&_stats->gin_prefix_filter_ns);
        // optimize for pure prefix query
        Slice prefix_s(search_query->data, wildcard_pos);
        std::string next_prefix = get_next_prefix(prefix_s);

        rowid_t lower_rowid = 0;
        rowid_t upper_rowid =
                _bitmap_itr->has_null_bitmap() ? _bitmap_itr->bitmap_nums() - 1 : _bitmap_itr->bitmap_nums();
        std::pair<rowid_t, std::string> lower = std::make_pair(lower_rowid, Slice::min_value().to_string());
        std::pair<rowid_t, std::string> upper = std::make_pair(upper_rowid, Slice::max_value().to_string());

        auto seek = [&](const Slice& bound) -> StatusOr<std::pair<rowid_t, std::string>> {
            bool exact_match;
            auto st = _bitmap_itr->seek_dictionary(&bound, &exact_match);
            auto cur_ordinal = _bitmap_itr->current_ordinal();
            if (st.is_not_found()) {
                // hit the end of dictionary set
                return std::make_pair(upper_rowid, Slice::max_value().to_string());
            } else if (!st.ok()) {
                return st;
            } else {
                auto column = ChunkFactory::column_from_field_type(TYPE_VARCHAR, false);
                size_t read_num = 1;
                RETURN_IF_ERROR(_bitmap_itr->next_batch_dictionary(&read_num, column.get()));
                Slice s = down_cast<BinaryColumn*>(column.get())->immutable_data()[0];
                return std::make_pair(cur_ordinal, s.to_string());
            }
        };

        ASSIGN_OR_RETURN(lower, seek(prefix_s));
        if (!next_prefix.empty()) {
            Slice next_prefix_s(next_prefix);
            ASSIGN_OR_RETURN(upper, seek(next_prefix_s));
        }

        if (lower.first >= upper.first) {
            // prefix not found
            return Status::OK();
        }

        Buffer<rowid_t> hit_rowids(upper.first - lower.first);
        std::iota(hit_rowids.begin(), hit_rowids.end(), lower.first);
        RETURN_IF_ERROR(_bitmap_itr->read_union_bitmap(hit_rowids, bitmap));
        return Status::OK();
    }

    roaring::Roaring filtered_key_words;
    filtered_key_words.addRange(0, _bitmap_itr->num_dictionaries());

    // Parse a wildcard query like '%%key%word%%' into ['key', 'word'].
    const BuiltinGinWildcardPattern pattern(*search_query);

    _stats->gin_dict_count = _bitmap_itr->num_dictionaries();
    _stats->gin_ngram_dict_count = _bitmap_itr->ngram_bitmap_nums();

    {
        SCOPED_RAW_TIMER(&_stats->gin_ngram_filter_dict_ns);
        // Use the ngram index to keep only the dictionary words that contain every keyword.
        for (size_t i = 0; i < pattern.num_keywords(); ++i) {
            if (_bitmap_itr->ngram_bitmap_nums() == 0) {
                break;
            }
            Slice sub_query = pattern.keyword(i);
            roaring::Roaring tmp;
            if (auto st = _bitmap_itr->seek_dict_by_ngram(&sub_query, &tmp); !st.ok()) {
                if (st.is_not_found()) {
                    // no words match ngram index, just return empty bitmap
                    VLOG(10) << "no words match ngram index for gram query " << sub_query.to_string();
                    return Status::OK();
                }
                return st;
            }

            if (tmp.cardinality() <= 0) {
                // no words match ngram index, just return empty bitmap
                VLOG(10) << "no words match ngram index for gram query " << sub_query.to_string();
                return Status::OK();
            }

            filtered_key_words &= tmp;
            if (filtered_key_words.cardinality() <= 0) {
                // no words match ngram index, just return empty bitmap
                VLOG(10) << "no words match ngram index for query " << search_query->to_string();
                return Status::OK();
            }
        }
        _stats->gin_ngram_dict_filtered = _bitmap_itr->num_dictionaries() - filtered_key_words.cardinality();
    }

    Buffer<rowid_t> hit_rowids;
    {
        SCOPED_RAW_TIMER(&_stats->gin_predicate_filter_dict_ns);
        auto predicate = [&pattern](const Slice* dict) -> bool { return pattern.matches(*dict); };
        ASSIGN_OR_RETURN(hit_rowids, _bitmap_itr->filter_dict_by_predicate(&filtered_key_words, predicate));
        _stats->gin_predicate_dict_filtered = filtered_key_words.cardinality() - hit_rowids.size();
    }
    return _bitmap_itr->read_union_bitmap(hit_rowids, bitmap);
}

Status BuiltinInvertedIndexIterator::read_from_inverted_index(const std::string_view column_name,
                                                              const void* query_value,
                                                              InvertedIndexQueryType query_type,
                                                              roaring::Roaring* bitmap) {
    const auto* search_query = reinterpret_cast<const Slice*>(query_value);
    bitmap->clear();
    switch (query_type) {
    case InvertedIndexQueryType::EQUAL_QUERY: {
        RETURN_IF_ERROR(_equal_query(search_query, bitmap));
        break;
    }
    case InvertedIndexQueryType::MATCH_WILDCARD_QUERY: {
        RETURN_IF_ERROR(_wildcard_query(search_query, bitmap));
        break;
    }
    case InvertedIndexQueryType::MATCH_ALL_QUERY:
    case InvertedIndexQueryType::MATCH_ANY_QUERY: {
        std::vector<std::string> predicates;
        RETURN_IF_ERROR(_query_tokenizer.tokenize(*search_query, &predicates));
        if (predicates.empty()) {
            return Status::OK();
        }
        bool first = true;
        roaring::Roaring roaring;
        for (const auto& predicate : predicates) {
            roaring.clear();
            Slice s(predicate);
            RETURN_IF_ERROR(_equal_query(&s, &roaring));

            if (first) {
                *bitmap = std::move(roaring);
                first = false;
            } else if (query_type == InvertedIndexQueryType::MATCH_ALL_QUERY) {
                *bitmap &= roaring;
            } else if (query_type == InvertedIndexQueryType::MATCH_ANY_QUERY) {
                *bitmap |= roaring;
            } else {
                DCHECK(false) << "do not support query type";
            }
        }
        break;
    }
    default:
        return Status::InvalidArgument("do not support query type");
    }
    return Status::OK();
}

Status BuiltinInvertedIndexIterator::read_null(const std::string_view column_name, roaring::Roaring* bitmap) {
    return _bitmap_itr->read_null_bitmap(bitmap);
}

} // namespace starrocks
