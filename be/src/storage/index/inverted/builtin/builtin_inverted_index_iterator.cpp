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

StatusOr<std::optional<rowid_t>> BuiltinInvertedIndexIterator::_seek_term(const Slice& term) {
    bool exact_match = false;
    Status st = _bitmap_itr->seek_dictionary(&term, &exact_match);
    if (st.ok() && exact_match) {
        return std::optional<rowid_t>(_bitmap_itr->current_ordinal());
    } else if (!st.ok() && !st.is_not_found()) {
        return st;
    }
    return std::optional<rowid_t>();
}

void BuiltinInvertedIndexIterator::_prefetch_bitmaps(const Buffer<rowid_t>& ordinals) {
    if (ordinals.size() <= 1 || !_bitmap_itr->prefetch_enabled()) {
        // A single bitmap is read right away: there is nothing to overlap its read with.
        return;
    }
    // The ordinals of the terms of a MATCH come in query order. SparseRange::add() is linear only in ascending order.
    std::vector<rowid_t> sorted(ordinals.begin(), ordinals.end());
    if (!std::is_sorted(sorted.begin(), sorted.end())) {
        std::sort(sorted.begin(), sorted.end());
    }
    // Runs of consecutive ordinals, such as those of a prefix, make one range each; a repeated term adds nothing.
    SparseRange<> ranges;
    rowid_t begin = sorted[0];
    rowid_t end = begin + 1;
    for (size_t i = 1; i < sorted.size(); i++) {
        if (sorted[i] < end) {
            continue;
        }
        if (sorted[i] == end) {
            end++;
        } else {
            ranges.add(Range<>(begin, end));
            begin = sorted[i];
            end = begin + 1;
        }
    }
    ranges.add(Range<>(begin, end));
    _bitmap_itr->prefetch_bitmap_pages(ranges);
}

Status BuiltinInvertedIndexIterator::_term_query(const std::vector<std::string>& terms, bool match_all,
                                                 roaring::Roaring* bitmap) {
    if (terms.size() == 1) {
        // All that a query without a parser has, and only without one a term can be several words of the dictionary.
        const Slice term(terms[0]);
        return _equal_query(&term, bitmap);
    }
    // The dictionary pages of all the terms, then the bitmap pages of all the terms found, are asked for at once (if
    // the iterator prefetches at all), so that a cold lookup waits for two rounds of reads, not two per term.
    if (terms.size() > 1 && _bitmap_itr->prefetch_enabled()) {
        for (const auto& term : terms) {
            Slice s(term);
            _bitmap_itr->prefetch_dictionary_page(&s);
        }
    }
    Buffer<rowid_t> ordinals;
    ordinals.reserve(terms.size());
    for (const auto& term : terms) {
        ASSIGN_OR_RETURN(auto ordinal, _seek_term(Slice(term)));
        if (ordinal.has_value()) {
            ordinals.push_back(*ordinal);
        } else if (match_all) {
            // A term no row has: no row has all of them.
            return Status::OK();
        }
    }
    _prefetch_bitmaps(ordinals);
    bool first = true;
    roaring::Roaring roaring;
    for (rowid_t ordinal : ordinals) {
        roaring.clear();
        RETURN_IF_ERROR(_bitmap_itr->read_bitmap(ordinal, &roaring));
        if (first) {
            *bitmap = std::move(roaring);
            first = false;
        } else if (match_all) {
            *bitmap &= roaring;
        } else {
            *bitmap |= roaring;
        }
    }
    return Status::OK();
}

Status BuiltinInvertedIndexIterator::_equal_query(const Slice* search_query, roaring::Roaring* bitmap) {
    ASSIGN_OR_RETURN(auto words, _bitmap_itr->find_term(*search_query));
    if (words.span_size() == 1) {
        return _bitmap_itr->read_bitmap(words.begin(), bitmap);
    }
    return _bitmap_itr->read_union_bitmap(words.begin(), words.end(), bitmap);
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
    _stats->gin_dict_count = num_dicts;
    _stats->gin_ngram_dict_count = _bitmap_itr->ngram_bitmap_nums();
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
    _stats->gin_ngram_dict_filtered = num_dicts - candidates.cardinality();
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
        _stats->gin_predicate_dict_filtered = candidates.cardinality() - hit_rowids.size();
    }
    return _bitmap_itr->read_union_bitmap(hit_rowids, bitmap);
}

Status BuiltinInvertedIndexIterator::_wildcard_query(const Slice* search_query, roaring::Roaring* bitmap) {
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
        if (_bitmap_itr->dict_type() == TYPE_CHAR && prefix_s.find('\0') != -1) {
            // A CHAR value ends before its first zero byte. The words with this prefix only have it in their padding.
            return Status::OK();
        }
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

    std::vector<std::pair<Slice, std::vector<size_t>>> keywords;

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
            keywords.emplace_back(sub_query, sub_query.build_next());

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

        auto predicate = [&keywords, pattern_starts_with_wildcard,
                          pattern_ends_with_wildcard](const Slice* dict) -> bool {
            if (keywords.empty()) {
                return true;
            }

            // Find each keyword in order, checking start/end constraints
            int64_t last_pos = 0;
            for (size_t i = 0; i < keywords.size(); ++i) {
                const auto& [keyword, next_array] = keywords[i];

                if (i == keywords.size() - 1 && !pattern_ends_with_wildcard) {
                    // The last keyword must align to the end. Use the last possible position instead of
                    // the first occurrence to avoid rejecting cases like "a%c" on "acc".
                    if (!dict->ends_with(keyword)) {
                        return false;
                    }
                    int64_t required_pos = dict->get_size() - keyword.get_size();
                    if (required_pos < last_pos) {
                        return false;
                    }
                    last_pos = required_pos + keyword.get_size();
                    continue;
                }

                last_pos = dict->find(keyword, next_array, last_pos);
                if (last_pos == -1) {
                    return false;
                }

                // First keyword must be at start if pattern doesn't start with '%'
                if (i == 0 && !pattern_starts_with_wildcard && last_pos != 0) {
                    return false;
                }

                last_pos += keyword.get_size();
            }
            return true;
        };
        ASSIGN_OR_RETURN(hit_rowids, _bitmap_itr->filter_dict_by_predicate(&filtered_key_words, predicate));
        _stats->gin_predicate_dict_filtered = filtered_key_words.cardinality() - hit_rowids.size();
    }
    // The bitmaps of a wildcard are not asked for ahead: a pattern can match many terms, and their pages, asked for
    // at once ahead of the scan's own reads, delayed those reads more than they shortened the lookup.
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
        RETURN_IF_ERROR(_tokenize_query_by_parser(*search_query, &predicates));
        if (predicates.empty()) {
            return Status::OK();
        }
        RETURN_IF_ERROR(_term_query(predicates, query_type == InvertedIndexQueryType::MATCH_ALL_QUERY, bitmap));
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
