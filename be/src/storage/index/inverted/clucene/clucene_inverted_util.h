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
#include <CLucene/analysis/LanguageBasedAnalyzer.h>

#include <boost/locale/encoding_utf.hpp>
#include <codecvt>

#include "base/string/slice.h"
#include "common/statusor.h"
#include "storage/index/inverted/inverted_index_common.h"

namespace starrocks {
inline StatusOr<std::unique_ptr<lucene::analysis::Analyzer>> get_analyzer(InvertedIndexParserType parser_type) {
    switch (parser_type) {
    case InvertedIndexParserType::PARSER_NONE:
    case InvertedIndexParserType::PARSER_ENGLISH:
        return std::make_unique<lucene::analysis::SimpleAnalyzer>();
    case InvertedIndexParserType::PARSER_STANDARD:
        return std::make_unique<lucene::analysis::standard::StandardAnalyzer>();
    case InvertedIndexParserType::PARSER_CHINESE: {
        auto chinese_analyzer = std::make_unique<lucene::analysis::LanguageBasedAnalyzer>();
        chinese_analyzer->setLanguage(L"cjk");
        chinese_analyzer->setStem(false);
        return chinese_analyzer;
    }
    default:
        return Status::NotSupported("Not support UNKNOWN parser_type");
    }
}

// Whether the CLucene analyzer of `parser_type` can produce `term` from `text`, checked without converting or
// tokenizing the text: false only when it cannot. On an ASCII text, the english (LowerCaseTokenizer) and chinese
// (CJKTokenizer) analyzers emit runs of contiguous characters of the text, lower-cased, so an ASCII term they emit
// appears in the text ignoring ASCII case. Nothing else is checked: the standard analyzer rewrites acronyms
// ("I.B.M." -> "ibm") and possessives, and a non-ASCII text may hold characters that fold into ASCII (full-width
// forms, U+212A KELVIN SIGN) or invalid UTF-8 that the conversion drops, joining its neighbours.
inline bool clucene_analyzer_may_produce(InvertedIndexParserType parser_type, const Slice& text, const Slice& term) {
    if (parser_type != InvertedIndexParserType::PARSER_ENGLISH &&
        parser_type != InvertedIndexParserType::PARSER_CHINESE) {
        return true;
    }
    auto is_ascii = [](const Slice& s) {
        unsigned char bits = 0;
        for (size_t i = 0; i < s.size; ++i) {
            bits |= static_cast<unsigned char>(s.data[i]);
        }
        return bits < 0x80;
    };
    if (term.empty() || !is_ascii(term) || !is_ascii(text)) {
        return true;
    }
    auto lower = [](char c) { return (c >= 'A' && c <= 'Z') ? static_cast<char>(c - 'A' + 'a') : c; };
    for (size_t start = 0; start + term.size <= text.size; ++start) {
        size_t i = 0;
        while (i < term.size && lower(text.data[start + i]) == lower(term.data[i])) {
            ++i;
        }
        if (i == term.size) {
            return true;
        }
    }
    return false;
}

inline Status tokenize_text(InvertedIndexParserType parser_type, const std::string& search_str,
                            std::vector<std::wstring>& result) {
    ASSIGN_OR_RETURN(auto analyzer, get_analyzer(parser_type));
    std::wstring search_wstr = boost::locale::conv::utf_to_utf<TCHAR>(search_str);
    lucene::util::StringReader reader(search_wstr.c_str(), search_wstr.size(), false);
    auto stream = analyzer->reusableTokenStream(L"", &reader);
    lucene::analysis::Token token;
    while (stream->next(&token)) {
        if (token.termLength() != 0) {
            std::wstring str(token.termBuffer(), token.termLength());
            result.emplace_back(str);
        }
    }
    return Status::OK();
}
} // namespace starrocks