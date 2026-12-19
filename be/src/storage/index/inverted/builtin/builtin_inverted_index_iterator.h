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

#include <CLucene.h>

#include <memory>
#include <optional>
#include <unordered_map>
#include <vector>

#include "base/string/slice.h"
#include "storage/index/inverted/builtin/builtin_simple_analyzer.h"
#include "storage/index/inverted/inverted_index_iterator.h"
#include "storage/rowset/bitmap_index_reader.h"

namespace starrocks {
class FunctionContext;

std::string get_next_prefix(const Slice& prefix_s);

class BuiltinInvertedIndexIterator final : public SegmentInvertedIndexIterator {
public:
    BuiltinInvertedIndexIterator(const std::shared_ptr<TabletIndex>& index_meta, InvertedReader* reader,
                                 OlapReaderStatistics* stats, std::unique_ptr<SegmentBitmapIndexIterator>& bitmap_itr,
                                 const size_t& segment_rows);

    ~BuiltinInvertedIndexIterator() override = default;

    Status read_from_inverted_index(const std::string_view column_name, const void* query_value,
                                    InvertedIndexQueryType query_type, roaring::Roaring* bit_map) override;

    Status read_null(const std::string_view column_name, roaring::Roaring* bit_map) override;

private:
    Status _tokenize_query_by_parser(const Slice& query, std::vector<std::string>* tokens);

    Status _equal_query(const Slice* search_query, roaring::Roaring* bit_map);

    // The dictionary ordinal of |term|, or none if no row has it.
    StatusOr<std::optional<rowid_t>> _seek_term(const Slice& term);

    // The rows that have all (|match_all|) or any of |terms|.
    Status _term_query(const std::vector<std::string>& terms, bool match_all, roaring::Roaring* bit_map);

    // Asks for the pages of the bitmaps at |ordinals| ahead of reading them, if the iterator prefetches.
    void _prefetch_bitmaps(const Buffer<rowid_t>& ordinals);

    Status _wildcard_query(const Slice* search_query, roaring::Roaring* bit_map);
    // A wildcard query whose '_' matches one character and '%' any run, on an english index.
    Status _single_char_wildcard_query(const Slice* search_query, roaring::Roaring* bit_map);
    // The ordinal of the first dictionary term at or after |bound|, or |end| if there is none.
    StatusOr<rowid_t> _seek_dict_ordinal(const Slice& bound, rowid_t end);

    // Reused CLucene analyzer for parser=standard/chinese query tokenization.
    std::unique_ptr<lucene::analysis::Analyzer> _query_analyzer;
    // Reused input buffer paired with _query_analyzer to avoid per-query allocations.
    std::unique_ptr<lucene::util::StringReader> _query_string_reader;
    // Reused builtin analyzer for parser=english query tokenization.
    std::unique_ptr<SimpleAnalyzer> _builtin_query_analyzer;
    std::unique_ptr<SegmentBitmapIndexIterator> _bitmap_itr;
    size_t _segment_rows;
    // The dictionary terms holding every ngram of a literal fragment of a '_' pattern, by fragment.
    std::unordered_map<std::string, roaring::Roaring> _ngram_terms_cache;
};

} // namespace starrocks
