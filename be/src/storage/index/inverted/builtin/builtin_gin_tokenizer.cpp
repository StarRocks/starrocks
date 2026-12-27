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

#include "storage/index/inverted/builtin/builtin_gin_tokenizer.h"

#include <CLucene.h>
#include <CLucene/analysis/LanguageBasedAnalyzer.h>
#include <fmt/format.h>

#include <boost/locale/encoding_errors.hpp>
#include <boost/locale/encoding_utf.hpp>

#include "storage/index/inverted/builtin/builtin_simple_analyzer.h"
#include "storage/index/inverted/clucene/clucene_inverted_util.h"
#include "storage/index/inverted/inverted_index_option.h"

namespace starrocks {

// Tokenizes exactly as the builtin GIN writer does (BuiltinInvertedWriterImpl::add_values): PARSER_NONE
// keeps the whole text as one term, PARSER_ENGLISH uses the builtin SimpleAnalyzer, and PARSER_STANDARD /
// PARSER_CHINESE use the same CLucene analyzers.
struct BuiltinGinTokenizer::Impl {
    InvertedIndexParserType parser_type;
    std::unique_ptr<SimpleAnalyzer> simple_analyzer;
    std::unique_ptr<lucene::analysis::Analyzer> clucene_analyzer;
    std::unique_ptr<lucene::util::StringReader> string_reader;
    std::string scratch;

    Impl(InvertedIndexParserType parser_type, bool lower_case) : parser_type(parser_type) {
        switch (parser_type) {
        case InvertedIndexParserType::PARSER_ENGLISH:
            simple_analyzer = std::make_unique<SimpleAnalyzer>(lower_case);
            break;
        case InvertedIndexParserType::PARSER_STANDARD:
            clucene_analyzer = std::make_unique<lucene::analysis::standard::StandardAnalyzer>();
            string_reader = std::make_unique<lucene::util::StringReader>(L"");
            break;
        case InvertedIndexParserType::PARSER_CHINESE: {
            auto* chinese_analyzer = _CLNEW lucene::analysis::LanguageBasedAnalyzer();
            chinese_analyzer->setLanguage(L"cjk");
            clucene_analyzer.reset(chinese_analyzer);
            string_reader = std::make_unique<lucene::util::StringReader>(L"");
            break;
        }
        default:
            break;
        }
    }

    Status tokenize(const Slice& text, std::vector<std::string>* tokens) {
        tokens->clear();
        if (text.empty()) {
            return Status::OK();
        }

        switch (parser_type) {
        case InvertedIndexParserType::PARSER_NONE:
            tokens->emplace_back(text.data, text.size);
            return Status::OK();
        case InvertedIndexParserType::PARSER_ENGLISH: {
            // SimpleAnalyzer normalizes case in place, so it needs a writable copy.
            scratch.assign(text.data, text.size);
            std::vector<SliceToken> slice_tokens;
            simple_analyzer->tokenize(scratch.data(), scratch.size(), slice_tokens);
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
                std::wstring wtext = boost::locale::conv::utf_to_utf<TCHAR>(text.data, text.data + text.size);
                string_reader->init(wtext.c_str(), wtext.size(), false);
                auto stream = clucene_analyzer->reusableTokenStream(L"", string_reader.get());
                lucene::analysis::Token token;
                while (stream->next(&token)) {
                    if (token.termLength() == 0) {
                        continue;
                    }
                    tokens->emplace_back(boost::locale::conv::utf_to_utf<char>(
                            token.termBuffer(), token.termBuffer() + token.termLength()));
                }
            } catch (const boost::locale::conv::conversion_error& e) {
                return Status::InvalidArgument(fmt::format("Invalid UTF-8 text for inverted index: {}", e.what()));
            } catch (CLuceneError& e) {
                return Status::InternalError(fmt::format("Failed to tokenize text with parser {}: {}",
                                                         inverted_index_parser_type_to_string(parser_type), e.what()));
            } catch (const std::exception& e) {
                return Status::InternalError(fmt::format("Failed to tokenize text with parser {}: {}",
                                                         inverted_index_parser_type_to_string(parser_type), e.what()));
            }
            return Status::OK();
        }
        default:
            return Status::NotSupported("Unsupported parser type for builtin inverted index tokenization");
        }
    }
};

bool BuiltinGinTokenizer::may_produce(const Slice& text, const Slice& term) {
    switch (_impl->parser_type) {
    case InvertedIndexParserType::PARSER_NONE:
        return text == term;
    case InvertedIndexParserType::PARSER_ENGLISH:
        return _impl->simple_analyzer->may_produce(text.data, text.size, std::string_view(term.data, term.size));
    default:
        return clucene_analyzer_may_produce(_impl->parser_type, text, term);
    }
}

BuiltinGinTokenizer::BuiltinGinTokenizer(InvertedIndexParserType parser_type, bool lower_case)
        : _impl(std::make_unique<Impl>(parser_type, lower_case)) {}

BuiltinGinTokenizer::~BuiltinGinTokenizer() = default;

Status BuiltinGinTokenizer::tokenize(const Slice& text, std::vector<std::string>* tokens) {
    return _impl->tokenize(text, tokens);
}

} // namespace starrocks
