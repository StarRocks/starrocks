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

#include "base/string/string_searcher.h"
#include "column/chunk_factory.h"
#include "common/runtime_profile.h"
#include "exprs/function_context.h"
#include "exprs/like_predicate.h"
#include "storage/chunk_helper.h"
#include "storage/index/inverted/inverted_index_option.h"

namespace starrocks {
BuiltinInvertedIndexIterator::BuiltinInvertedIndexIterator(const std::shared_ptr<TabletIndex>& index_meta,
                                                           InvertedReader* reader, OlapReaderStatistics* stats,
                                                           std::unique_ptr<SegmentBitmapIndexIterator>& bitmap_itr,
                                                           const size_t& segment_rows)
        : SegmentInvertedIndexIterator(index_meta, reader, stats),
          _bitmap_itr(std::move(bitmap_itr)),
          _segment_rows(segment_rows) {
    if (_analyser_type == InvertedIndexParserType::PARSER_ENGLISH) {
        bool lower_case = get_lower_case_from_properties(_index_meta->index_properties());
        _builtin_query_analyzer = std::make_unique<SimpleAnalyzer>(lower_case);
    } else if (_analyser_type == InvertedIndexParserType::PARSER_STANDARD) {
        _query_analyzer = std::make_unique<lucene::analysis::standard::StandardAnalyzer>();
    } else if (_analyser_type == InvertedIndexParserType::PARSER_CHINESE) {
        auto chinese_analyzer = _CLNEW lucene::analysis::LanguageBasedAnalyzer();
        chinese_analyzer->setLanguage(L"cjk");
        _query_analyzer.reset(chinese_analyzer);
    }

    if (_query_analyzer != nullptr) {
        _query_string_reader = std::make_unique<lucene::util::StringReader>(L"");
    }
}

Status BuiltinInvertedIndexIterator::_tokenize_query_by_parser(const Slice& query, std::vector<std::string>* tokens) {
    tokens->clear();
    std::string query_str = query.to_string();
    if (query_str.empty()) {
        return Status::OK();
    }

    switch (_analyser_type) {
    case InvertedIndexParserType::PARSER_NONE:
        tokens->emplace_back(std::move(query_str));
        return Status::OK();
    case InvertedIndexParserType::PARSER_ENGLISH: {
        std::vector<SliceToken> slice_tokens;
        _builtin_query_analyzer->tokenize(query_str.data(), query_str.size(), slice_tokens);
        tokens->reserve(slice_tokens.size());
        for (const auto& token : slice_tokens) {
            if (!token.empty()) {
                tokens->emplace_back(token.text.to_string());
            }
        }
        return Status::OK();
    }
    case InvertedIndexParserType::PARSER_STANDARD:
    case InvertedIndexParserType::PARSER_CHINESE: {
        try {
            std::wstring wquery = boost::locale::conv::utf_to_utf<TCHAR>(query_str);
            _query_string_reader->init(wquery.c_str(), wquery.size(), false);
            auto stream = _query_analyzer->reusableTokenStream(L"", _query_string_reader.get());
            lucene::analysis::Token token;
            while (stream->next(&token)) {
                if (token.termLength() == 0) {
                    continue;
                }
                tokens->emplace_back(boost::locale::conv::utf_to_utf<char>(token.termBuffer(),
                                                                           token.termBuffer() + token.termLength()));
            }
        } catch (const boost::locale::conv::conversion_error& e) {
            return Status::InvalidArgument(fmt::format("Invalid UTF-8 query for inverted index: {}", e.what()));
        } catch (const std::exception& e) {
            return Status::InternalError(fmt::format("Failed to tokenize inverted index query with parser {}: {}",
                                                     inverted_index_parser_type_to_string(_analyser_type), e.what()));
        }
        return Status::OK();
    }
    default:
        return Status::NotSupported("Unsupported parser type for builtin inverted query tokenization");
    }
}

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
        return _read_rows_of_entries(hit_rowids, bitmap);
    }

    roaring::Roaring filtered_key_words;
    filtered_key_words.addRange(0, _bitmap_itr->num_dictionaries());

    std::vector<Slice> keywords;

    _stats->gin_dict_count = _bitmap_itr->num_dictionaries();
    _stats->gin_ngram_dict_count = _bitmap_itr->ngram_bitmap_nums();

    {
        SCOPED_RAW_TIMER(&_stats->gin_ngram_filter_dict_ns);
        // Parse wildcard query like '%%key%word%%' into ['key', 'word'], then use ngram to filter each word.
        // Start from the beginning to search: the left boundary may consist of several '%' characters. Therefore,
        // if the left boundary is '%', move the left boundary to the right. After finding the first non-'%' character,
        // locate the first '%' that appears after this position, and use it as the right boundary. The segment between
        // these two positions is the keyword. Then, set the right boundary as the new left boundary and continue
        // searching for the next right boundary following the same logic.
        int64_t left = 0, right = 0;
        while (0 <= left && left < search_query->get_size()) {
            while (0 <= left && left < search_query->get_size() && (*search_query)[left] == '%') {
                ++left;
            }
            if (left < 0 || left >= search_query->get_size()) {
                break;
            }
            right = left;
            left = search_query->find('%', right);

            auto sub_query = left != -1 ? Slice(search_query->data + right, left - right)
                                        : Slice(search_query->data + right, search_query->get_size() - right);
            keywords.emplace_back(sub_query);

            if (_bitmap_itr->ngram_bitmap_nums() == 0) {
                continue;
            }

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
        // Check if pattern starts/ends with '%' to enforce SQL LIKE semantics
        bool pattern_starts_with_wildcard = (*search_query)[0] == '%';
        bool pattern_ends_with_wildcard = (*search_query)[search_query->get_size() - 1] == '%';

        // One SSE substring searcher per keyword, built once per query: the dictionary entries can be long, and a
        // byte-by-byte search costs as much as reading them. It compares 16 bytes of a position at once and the rest
        // of a longer keyword byte by byte, which is quadratic on repetitive entries ('aaa...ab' in 'aaaa...'), so a
        // keyword of more than 16 bytes is searched with memmem(), which is linear.
        std::vector<StringSearcher> searchers;
        searchers.reserve(keywords.size());
        for (const auto& keyword : keywords) {
            searchers.emplace_back(keyword.data, keyword.size);
        }

        auto predicate = [&keywords, &searchers, pattern_starts_with_wildcard,
                          pattern_ends_with_wildcard](const Slice* dict) -> bool {
            // Find each keyword in order, checking start/end constraints
            const char* pos = dict->data;
            const char* const end = dict->data + dict->size;
            for (size_t i = 0; i < keywords.size(); ++i) {
                const Slice& keyword = keywords[i];

                if (i == keywords.size() - 1 && !pattern_ends_with_wildcard) {
                    // The last keyword must align to the end. Use the last possible position instead of
                    // the first occurrence to avoid rejecting cases like "a%c" on "acc".
                    return dict->ends_with(keyword) && end - keyword.size >= pos;
                }
                if (i == 0 && !pattern_starts_with_wildcard) {
                    // First keyword must be at start if pattern doesn't start with '%'
                    if (!dict->starts_with(keyword)) {
                        return false;
                    }
                    pos += keyword.size;
                    continue;
                }

                const char* found;
                if (keyword.size <= 16) {
                    // StringSearcher compares bytes as uint8_t (UTF-8 bytes >= 0x80 included)
                    const auto* haystack_end = reinterpret_cast<const uint8_t*>(end);
                    const auto* hit = searchers[i].search(reinterpret_cast<const uint8_t*>(pos), haystack_end);
                    found = hit == haystack_end ? nullptr : reinterpret_cast<const char*>(hit);
                } else {
                    found = static_cast<const char*>(memmem(pos, end - pos, keyword.data, keyword.size));
                }
                if (found == nullptr) {
                    return false;
                }
                pos = found + keyword.size;
            }
            return true;
        };
        ASSIGN_OR_RETURN(hit_rowids, _bitmap_itr->filter_dict_by_predicate(&filtered_key_words, predicate));
        _stats->gin_predicate_dict_filtered = filtered_key_words.cardinality() - hit_rowids.size();
    }
    return _read_rows_of_entries(hit_rowids, bitmap);
}

Status BuiltinInvertedIndexIterator::_read_rows_of_entries(const Buffer<rowid_t>& entries, roaring::Roaring* bitmap) {
    const rowid_t num_entries = _bitmap_itr->num_dictionaries();
    if (_analyser_type != InvertedIndexParserType::PARSER_NONE || entries.size() * 2 <= num_entries) {
        return _bitmap_itr->read_union_bitmap(entries, bitmap);
    }
    // Untokenized: every non-NULL row is in the posting list of exactly one entry. When most entries match, union
    // the posting lists of the others and take the complement among the non-NULL rows: far fewer bitmaps to read.
    DCHECK(std::is_sorted(entries.begin(), entries.end()));
    Buffer<rowid_t> other_entries;
    other_entries.reserve(num_entries - entries.size());
    size_t next = 0;
    for (rowid_t entry = 0; entry < num_entries; ++entry) {
        if (next < entries.size() && entries[next] == entry) {
            ++next;
        } else {
            other_entries.push_back(entry);
        }
    }
    roaring::Roaring other_rows;
    RETURN_IF_ERROR(_bitmap_itr->read_union_bitmap(other_entries, &other_rows));
    roaring::Roaring null_rows; // NULL rows are in no entry
    RETURN_IF_ERROR(_bitmap_itr->read_null_bitmap(&null_rows));
    DCHECK(other_rows.isEmpty() || other_rows.maximum() < _segment_rows);
    DCHECK(null_rows.isEmpty() || null_rows.maximum() < _segment_rows);
    roaring::Roaring rows;
    rows.addRange(0, _segment_rows);
    rows -= other_rows;
    rows -= null_rows;
    *bitmap |= rows;
    return Status::OK();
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
        RETURN_IF_ERROR(_tokenize_query_by_parser(*search_query, &predicates));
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
