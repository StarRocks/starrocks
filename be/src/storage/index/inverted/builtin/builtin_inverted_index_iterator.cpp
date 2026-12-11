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

#include <algorithm>
#include <boost/locale/encoding_errors.hpp>
#include <boost/locale/encoding_utf.hpp>
#include <limits>
#include <memory>
#include <vector>

#include "column/chunk_factory.h"
#include "common/config.h"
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

StatusOr<rowid_t> BuiltinInvertedIndexIterator::_seek_dict_ordinal(const Slice& bound, rowid_t end) {
    bool exact_match = false;
    auto st = _bitmap_itr->seek_dictionary(&bound, &exact_match);
    if (st.is_not_found()) {
        return end;
    }
    RETURN_IF_ERROR(st);
    return _bitmap_itr->current_ordinal();
}

Status BuiltinInvertedIndexIterator::_single_char_wildcard_query(const Slice* search_query, roaring::Roaring* bitmap) {
    const rowid_t num_dicts = _bitmap_itr->num_dictionaries();
    _stats->gin_dict_count += num_dicts;
    _stats->gin_ngram_dict_count += _bitmap_itr->ngram_bitmap_nums();
    size_t prefix_size = 0;
    while (prefix_size < search_query->size && (*search_query)[prefix_size] != '%' &&
           (*search_query)[prefix_size] != '_') {
        ++prefix_size;
    }
    roaring::Roaring candidates;
    if (prefix_size > 0) {
        // The terms that can match lie in the dictionary range of the literal prefix.
        SCOPED_RAW_TIMER(&_stats->gin_prefix_filter_ns);
        Slice prefix(search_query->data, prefix_size);
        ASSIGN_OR_RETURN(rowid_t lower, _seek_dict_ordinal(prefix, num_dicts));
        rowid_t upper = num_dicts;
        if (std::string next_prefix = get_next_prefix(prefix); !next_prefix.empty()) {
            ASSIGN_OR_RETURN(upper, _seek_dict_ordinal(Slice(next_prefix), num_dicts));
        }
        if (lower < upper) {
            candidates.addRange(lower, upper);
        }
    } else {
        candidates.addRange(0, num_dicts);
    }
    if (!candidates.isEmpty() && _bitmap_itr->ngram_bitmap_nums() > 0) {
        // The ngrams of every literal fragment narrow the terms before each is matched. The fragments of the many
        // patterns of one query repeat (the patterns of an edit-distance ball share most of the word), so the terms
        // of a fragment are looked up once per iterator.
        SCOPED_RAW_TIMER(&_stats->gin_ngram_filter_dict_ns);
        for (size_t i = prefix_size; i < search_query->size && !candidates.isEmpty();) {
            while (i < search_query->size && ((*search_query)[i] == '%' || (*search_query)[i] == '_')) {
                ++i;
            }
            size_t j = i;
            while (j < search_query->size && (*search_query)[j] != '%' && (*search_query)[j] != '_') {
                ++j;
            }
            if (j > i) {
                std::string fragment(search_query->data + i, j - i);
                auto it = _ngram_terms_cache.find(fragment);
                if (it == _ngram_terms_cache.end()) {
                    roaring::Roaring terms;
                    Slice fragment_slice(fragment);
                    auto st = _bitmap_itr->seek_dict_by_ngram(&fragment_slice, &terms);
                    if (st.is_not_found()) {
                        // An ngram past the end of the ngram dictionary: no term holds all of them.
                        terms.clear();
                    } else if (!st.ok()) {
                        return st;
                    }
                    it = _ngram_terms_cache.emplace(std::move(fragment), std::move(terms)).first;
                }
                candidates &= it->second;
            }
            i = j;
        }
    }
    _stats->gin_ngram_dict_filtered += num_dicts - candidates.cardinality();
    if (candidates.isEmpty()) {
        // Also covers a dictionary without terms, which filter_dict_by_predicate may not seek.
        return Status::OK();
    }
    Buffer<rowid_t> hit_rowids;
    {
        SCOPED_RAW_TIMER(&_stats->gin_predicate_filter_dict_ns);
        ASSIGN_OR_RETURN(hit_rowids,
                         _bitmap_itr->filter_dict_by_predicate(&candidates, [search_query](const Slice* term) {
                             return builtin_gin_single_char_match(*term, *search_query);
                         }));
        _stats->gin_predicate_dict_filtered += candidates.cardinality() - hit_rowids.size();
    }
    return _bitmap_itr->read_union_bitmap(hit_rowids, bitmap);
}

Status BuiltinInvertedIndexIterator::_decline_lookup(size_t dict_entries, size_t max_dict_entries) {
    _stats->gin_skipped_lookups++;
    return Status::NotSupported(
            fmt::format("inverted index lookup declined: it would read {} dictionary entries, more than the {} that "
                        "gin_like_max_dict_entries_ratio allows for the rows to scan",
                        dict_entries, max_dict_entries));
}

Status BuiltinInvertedIndexIterator::_wildcard_query(const Slice* search_query, size_t max_dict_entries,
                                                     roaring::Roaring* bitmap) {
    if (_stats == nullptr) {
        return Status::InternalError("stats is null for builtin inverted index");
    }
    if (search_query->find('_') != -1) {
        // An english index keeps only letters and digits in its tokens, so a '_' in a pattern can only mean one
        // character. The other parsers may keep '_' in a token: there it stays itself.
        if (_analyser_type == InvertedIndexParserType::PARSER_ENGLISH) {
            return _single_char_wildcard_query(search_query, bitmap);
        }
        if (search_query->find('%') == -1) {
            return _equal_query(search_query, bitmap);
        }
    }

    int64_t wildcard_pos = search_query->find('%');
    if (wildcard_pos == -1) {
        return Status::InternalError("invalid wildcard query for builtin inverted index");
    }

    if (std::all_of(search_query->data, search_query->data + search_query->get_size(),
                    [](char c) { return c == '%'; }) &&
        (search_query->get_size() == 1 || is_untokenized())) {
        // '%' matches every non-NULL row without reading the dictionary, and so do '%%', '%%%', ... on an untokenized
        // index, where every non-NULL value is a dictionary entry. On a tokenized index they go through the
        // dictionary, whose terms leave out the values that have none ('', '!!!').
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
        // No cost check here: a prefix lookup reads no dictionary entry, only the posting lists of the prefix range,
        // and that costs about as much as scanning the column even when every row has an entry of its own.

        Buffer<rowid_t> hit_rowids(upper.first - lower.first);
        std::iota(hit_rowids.begin(), hit_rowids.end(), lower.first);
        RETURN_IF_ERROR(_bitmap_itr->read_union_bitmap(hit_rowids, bitmap));
        return Status::OK();
    }

    roaring::Roaring filtered_key_words;
    filtered_key_words.addRange(0, _bitmap_itr->num_dictionaries());

    // Parse a wildcard query like '%%key%word%%' into ['key', 'word'].
    const BuiltinGinWildcardPattern pattern(*search_query);

    _stats->gin_dict_count += _bitmap_itr->num_dictionaries();
    _stats->gin_ngram_dict_count += _bitmap_itr->ngram_bitmap_nums();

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
        _stats->gin_ngram_dict_filtered += _bitmap_itr->num_dictionaries() - filtered_key_words.cardinality();
    }

    Buffer<rowid_t> hit_rowids;
    // Every entry left is read from the dictionary pages and tested, and then posting lists are read to build the
    // matching rows.
    // That is the expensive part, so decide here, once the n-gram filter has cut the candidates.
    if (filtered_key_words.cardinality() > max_dict_entries) {
        return _decline_lookup(filtered_key_words.cardinality(), max_dict_entries);
    }
    {
        SCOPED_RAW_TIMER(&_stats->gin_predicate_filter_dict_ns);
        auto predicate = [&pattern](const Slice* dict) -> bool { return pattern.matches(*dict); };
        ASSIGN_OR_RETURN(hit_rowids, _bitmap_itr->filter_dict_by_predicate(&filtered_key_words, predicate));
        _stats->gin_predicate_dict_filtered += filtered_key_words.cardinality() - hit_rowids.size();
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
        RETURN_IF_ERROR(_wildcard_query(search_query, std::numeric_limits<size_t>::max(), bitmap));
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
    case InvertedIndexQueryType::LESS_THAN_QUERY:
    case InvertedIndexQueryType::LESS_EQUAL_QUERY:
    case InvertedIndexQueryType::GREATER_THAN_QUERY:
    case InvertedIndexQueryType::GREATER_EQUAL_QUERY:
    case InvertedIndexQueryType::MATCH_FUZZY_QUERY:
    case InvertedIndexQueryType::MATCH_PHRASE_QUERY:
        // Valid query types this index does not implement: the caller evaluates the predicate without it.
        return Status::NotSupported("builtin inverted index does not support this query type");
    default:
        return Status::InvalidArgument("do not support query type");
    }
    return Status::OK();
}

Status BuiltinInvertedIndexIterator::try_read_from_inverted_index(const std::string_view column_name,
                                                                  const void* query_value,
                                                                  InvertedIndexQueryType query_type,
                                                                  size_t rows_to_scan, roaring::Roaring* bitmap) {
    const double ratio = config::gin_like_max_dict_entries_ratio;
    // a negative (or NaN) ratio turns the check off
    if (query_type != InvertedIndexQueryType::MATCH_WILDCARD_QUERY || !(ratio >= 0)) {
        return read_from_inverted_index(column_name, query_value, query_type, bitmap);
    }
    // A wildcard query reads dictionary entries (one per distinct value of the segment) and the posting lists of
    // the entries that match. With many entries compared with the rows to scan, scanning the column is cheaper.
    const double limit = ratio * static_cast<double>(rows_to_scan);
    const size_t max_dict_entries = limit >= static_cast<double>(std::numeric_limits<size_t>::max())
                                            ? std::numeric_limits<size_t>::max()
                                            : static_cast<size_t>(limit);
    bitmap->clear();
    return _wildcard_query(reinterpret_cast<const Slice*>(query_value), max_dict_entries, bitmap);
}

Status BuiltinInvertedIndexIterator::read_null(const std::string_view column_name, roaring::Roaring* bitmap) {
    return _bitmap_itr->read_null_bitmap(bitmap);
}

} // namespace starrocks
