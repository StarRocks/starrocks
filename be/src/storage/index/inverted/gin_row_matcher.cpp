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

#include "storage/index/inverted/gin_row_matcher.h"

#include <CLucene.h>
#include <CLucene/analysis/LanguageBasedAnalyzer.h>
#include <fmt/format.h>

#include <algorithm>
#include <boost/algorithm/string/case_conv.hpp>
#include <boost/locale/encoding_errors.hpp>
#include <boost/locale/encoding_utf.hpp>
#include <cstring>
#include <cwchar>
#include <optional>
#include <vector>

#include "storage/index/inverted/builtin/builtin_gin_tokenizer.h"
#include "storage/index/inverted/builtin/builtin_gin_wildcard.h"
#include "storage/index/inverted/clucene/clucene_inverted_util.h"
#include "storage/index/inverted/inverted_index_common.h"
#include "storage/index/inverted/inverted_index_option.h"
#include "storage_primitive/column_expr_predicate.h"

namespace starrocks {

namespace {

std::optional<std::string> find_property(const std::map<std::string, std::string>& properties, const std::string& key) {
    for (const auto& [k, v] : properties) {
        if (boost::to_lower_copy(k) == key) {
            return v;
        }
    }
    return std::nullopt;
}

bool contains(const std::vector<std::string>& terms, const std::string& term) {
    return std::find(terms.begin(), terms.end(), term) != terms.end();
}

// Whether `phrase` occurs in `terms` as consecutive terms; an empty phrase occurs nowhere.
template <typename Term>
bool contains_phrase(const std::vector<Term>& terms, const std::vector<Term>& phrase) {
    return !phrase.empty() && std::search(terms.begin(), terms.end(), phrase.begin(), phrase.end()) != terms.end();
}

// A MATCH of an empty string matches no row (ColumnExprPredicate::seek_inverted_index).
class EmptyQueryMatcher final : public GinRowMatcher {
public:
    StatusOr<bool> matches(const Slice& value) override { return false; }
};

// Mirrors BuiltinInvertedIndexIterator::read_from_inverted_index over the terms of one value. Terms come from
// the same tokenizer the builtin writer and the query path share (BuiltinGinTokenizer).
class BuiltinGinRowMatcher final : public GinRowMatcher {
public:
    BuiltinGinRowMatcher(InvertedIndexParserType parser_type, bool lower_case, InvertedIndexQueryType query_type,
                         std::string query)
            : _tokenizer(parser_type, lower_case),
              _whole_value_is_term(parser_type == InvertedIndexParserType::PARSER_NONE),
              _is_english(parser_type == InvertedIndexParserType::PARSER_ENGLISH),
              _query_type(query_type),
              _query(std::move(query)) {}

    Status init() {
        switch (_query_type) {
        case InvertedIndexQueryType::EQUAL_QUERY:
            return Status::OK();
        case InvertedIndexQueryType::MATCH_WILDCARD_QUERY:
            // A lone '%' is answered with every non-NULL row, even one without any term
            // (BuiltinInvertedIndexIterator::_wildcard_query); any other pattern is tested term by term.
            _match_every_row = _query == "%";
            // On an english index '_' matches one character (BuiltinInvertedIndexIterator::_wildcard_query).
            _single_char = _is_english && _query.find('_') != std::string::npos;
            _pattern = std::make_unique<BuiltinGinWildcardPattern>(Slice(_query));
            return Status::OK();
        case InvertedIndexQueryType::MATCH_ANY_QUERY:
        case InvertedIndexQueryType::MATCH_ALL_QUERY:
        case InvertedIndexQueryType::MATCH_PHRASE_QUERY:
            return _tokenizer.tokenize(Slice(_query), &_query_terms);
        default:
            return Status::NotSupported("unsupported MATCH query type for the builtin GIN index");
        }
    }

    StatusOr<bool> matches(const Slice& value) override {
        if (_match_every_row) {
            return true;
        }
        if (_whole_value_is_term) {
            // The writer indexes a PARSER_NONE value as one term even when it is empty, while the query tokenizer
            // drops an empty text.
            _terms.assign(1, value.to_string());
        } else if (!_may_match(value)) {
            return false;
        } else {
            RETURN_IF_ERROR(_tokenizer.tokenize(value, &_terms));
        }
        switch (_query_type) {
        case InvertedIndexQueryType::EQUAL_QUERY:
            return contains(_terms, _query);
        case InvertedIndexQueryType::MATCH_WILDCARD_QUERY:
            return std::any_of(_terms.begin(), _terms.end(), [this](const std::string& term) {
                return _single_char ? builtin_gin_single_char_match(Slice(term), Slice(_query))
                                    : _pattern->matches(Slice(term));
            });
        case InvertedIndexQueryType::MATCH_ANY_QUERY:
            return std::any_of(_query_terms.begin(), _query_terms.end(),
                               [this](const std::string& term) { return contains(_terms, term); });
        case InvertedIndexQueryType::MATCH_ALL_QUERY:
            // No query term means no posting list to intersect: the index returns no row.
            return !_query_terms.empty() &&
                   std::all_of(_query_terms.begin(), _query_terms.end(),
                               [this](const std::string& term) { return contains(_terms, term); });
        case InvertedIndexQueryType::MATCH_PHRASE_QUERY:
            // No GIN index keeps positions: the phrase is the query's terms as consecutive terms of the value, which
            // the scan checks on the rows the index finds holding them all (MATCH_ALL).
            return contains_phrase(_terms, _query_terms);
        default:
            return Status::NotSupported("unsupported MATCH query type for the builtin GIN index");
        }
    }

private:
    // Whether the value can hold the terms the query needs, checked without tokenizing it: most values a selective
    // MATCH reads do not, and tokenizing is what row-by-row evaluation spends its time on.
    bool _may_match(const Slice& value) {
        auto may_produce = [&](const std::string& term) { return _tokenizer.may_produce(value, Slice(term)); };
        switch (_query_type) {
        case InvertedIndexQueryType::EQUAL_QUERY:
            return may_produce(_query);
        case InvertedIndexQueryType::MATCH_ANY_QUERY:
            return std::any_of(_query_terms.begin(), _query_terms.end(), may_produce);
        case InvertedIndexQueryType::MATCH_ALL_QUERY:
        case InvertedIndexQueryType::MATCH_PHRASE_QUERY:
            return std::all_of(_query_terms.begin(), _query_terms.end(), may_produce);
        default:
            return true;
        }
    }

    BuiltinGinTokenizer _tokenizer;
    const bool _whole_value_is_term;
    const bool _is_english;
    const InvertedIndexQueryType _query_type;
    const std::string _query;
    std::unique_ptr<BuiltinGinWildcardPattern> _pattern;
    bool _match_every_row = false;
    bool _single_char = false;
    std::vector<std::string> _query_terms;
    std::vector<std::string> _terms;
};

// Lucene WildcardQuery semantics on one term (WildcardTermEnum::wildcardEquals): '*' matches any run of
// characters and '?' exactly one, even where the term holds that same character.
bool clucene_wildcard_equals(const std::wstring& pattern, const std::wstring& term) {
    size_t p = 0;
    size_t t = 0;
    size_t star_p = std::wstring::npos;
    size_t star_t = 0;
    while (t < term.size()) {
        if (p < pattern.size() && pattern[p] == L'*') {
            star_p = p++;
            star_t = t;
        } else if (p < pattern.size() && (pattern[p] == L'?' || pattern[p] == term[t])) {
            ++p;
            ++t;
        } else if (star_p != std::wstring::npos) {
            p = star_p + 1;
            t = ++star_t;
        } else {
            return false;
        }
    }
    while (p < pattern.size() && pattern[p] == L'*') {
        ++p;
    }
    return p == pattern.size();
}

// Mirrors FullTextCLuceneInvertedReader::query over the terms of one value. Terms come from the analyzer the
// CLucene writer indexes with (CLuceneInvertedWriterImpl); query tokens from tokenize_text, as the reader does.
class CLuceneGinRowMatcher final : public GinRowMatcher {
public:
    CLuceneGinRowMatcher(InvertedIndexParserType parser_type, InvertedIndexQueryType query_type, std::string query)
            : _parser_type(parser_type), _query_type(query_type), _query(std::move(query)) {}

    Status init() {
        try {
            if (_parser_type != InvertedIndexParserType::PARSER_NONE) {
                if (_parser_type == InvertedIndexParserType::PARSER_STANDARD) {
                    _analyzer = std::make_unique<lucene::analysis::standard::StandardAnalyzer>();
                } else if (_parser_type == InvertedIndexParserType::PARSER_CHINESE) {
                    auto* chinese_analyzer = _CLNEW lucene::analysis::LanguageBasedAnalyzer();
                    chinese_analyzer->setLanguage(L"cjk");
                    _analyzer.reset(chinese_analyzer);
                } else {
                    _analyzer = std::make_unique<lucene::analysis::SimpleAnalyzer>();
                }
                _reader = std::make_unique<lucene::util::StringReader>(L"");
            }

            // The reader stops the query at its first NUL byte.
            std::string query(_query.data(), strnlen(_query.data(), _query.size()));
            _wquery = boost::locale::conv::utf_to_utf<TCHAR>(query);
            switch (_query_type) {
            case InvertedIndexQueryType::EQUAL_QUERY:
                _filter_terms.push_back(std::move(query));
                return Status::OK();
            case InvertedIndexQueryType::MATCH_WILDCARD_QUERY:
                if (query.find('%') == std::string::npos) {
                    // A MATCH holding '_' but no '%' is one exact term (FullTextCLuceneInvertedReader::query).
                    _query_type = InvertedIndexQueryType::EQUAL_QUERY;
                    _filter_terms.push_back(std::move(query));
                    return Status::OK();
                }
                std::replace(_wquery.begin(), _wquery.end(), L'%', L'*');
                return Status::OK();
            case InvertedIndexQueryType::MATCH_ANY_QUERY:
            case InvertedIndexQueryType::MATCH_ALL_QUERY:
                RETURN_IF_ERROR(tokenize_text(_parser_type, query, _query_terms));
                for (const auto& term : _query_terms) {
                    _filter_terms.push_back(boost::locale::conv::utf_to_utf<char>(term));
                }
                return Status::OK();
            case InvertedIndexQueryType::MATCH_PHRASE_QUERY:
                RETURN_IF_ERROR(tokenize_text(_parser_type, query, _query_terms));
                for (const auto& term : _query_terms) {
                    _filter_terms.push_back(boost::locale::conv::utf_to_utf<char>(term));
                }
                return Status::OK();
            default:
                return Status::NotSupported("unsupported MATCH query type for the CLucene GIN index");
            }
        } catch (CLuceneError& e) {
            return Status::InternalError(fmt::format("CLucene error preparing MATCH: {}", e.what()));
        } catch (const std::exception& e) {
            return Status::InvalidArgument(fmt::format("invalid MATCH query: {}", e.what()));
        }
    }

    StatusOr<bool> matches(const Slice& value) override {
        if (!_may_match(value)) {
            return false;
        }
        RETURN_IF_ERROR(_tokenize(value));
        switch (_query_type) {
        case InvertedIndexQueryType::EQUAL_QUERY:
            return std::find(_terms.begin(), _terms.end(), _wquery) != _terms.end();
        case InvertedIndexQueryType::MATCH_WILDCARD_QUERY:
            return std::any_of(_terms.begin(), _terms.end(),
                               [this](const std::wstring& term) { return clucene_wildcard_equals(_wquery, term); });
        case InvertedIndexQueryType::MATCH_ANY_QUERY:
            return std::any_of(_query_terms.begin(), _query_terms.end(), [this](const std::wstring& term) {
                return std::find(_terms.begin(), _terms.end(), term) != _terms.end();
            });
        case InvertedIndexQueryType::MATCH_PHRASE_QUERY:
            // No GIN index keeps positions: the phrase is the query's terms as consecutive terms of the value,
            // which the scan checks on the rows the index finds holding them all (MATCH_ALL).
            return contains_phrase(_terms, _query_terms);
        case InvertedIndexQueryType::MATCH_ALL_QUERY:
            // A BooleanQuery without clauses matches no document.
            return !_query_terms.empty() &&
                   std::all_of(_query_terms.begin(), _query_terms.end(), [this](const std::wstring& term) {
                       return std::find(_terms.begin(), _terms.end(), term) != _terms.end();
                   });
        default:
            return Status::NotSupported("unsupported MATCH query type for the CLucene GIN index");
        }
    }

private:
    // Whether the value can hold the terms the query needs, checked without converting or tokenizing it.
    bool _may_match(const Slice& value) const {
        auto may_produce = [&](const std::string& term) {
            return clucene_analyzer_may_produce(_parser_type, value, Slice(term));
        };
        switch (_query_type) {
        case InvertedIndexQueryType::EQUAL_QUERY:
            return may_produce(_filter_terms.front());
        case InvertedIndexQueryType::MATCH_ANY_QUERY:
            return std::any_of(_filter_terms.begin(), _filter_terms.end(), may_produce);
        case InvertedIndexQueryType::MATCH_ALL_QUERY:
        case InvertedIndexQueryType::MATCH_PHRASE_QUERY:
            return std::all_of(_filter_terms.begin(), _filter_terms.end(), may_produce);
        default:
            return true;
        }
    }

    Status _tokenize(const Slice& value) {
        _terms.clear();
        try {
            std::wstring wvalue = boost::locale::conv::utf_to_utf<TCHAR>(value.data, value.data + value.size);
            if (_parser_type == InvertedIndexParserType::PARSER_NONE) {
                // An untokenized field indexes the whole value as one term, read up to its first NUL
                // (CLuceneInvertedWriterImpl::add_values hands the field a C string).
                wvalue.resize(std::wcslen(wvalue.c_str()));
                _terms.emplace_back(std::move(wvalue));
                return Status::OK();
            }
            _reader->init(wvalue.c_str(), wvalue.size(), false);
            auto stream = _analyzer->reusableTokenStream(L"", _reader.get());
            lucene::analysis::Token token;
            while (stream->next(&token)) {
                if (token.termLength() != 0) {
                    _terms.emplace_back(token.termBuffer(), token.termLength());
                }
            }
        } catch (CLuceneError& e) {
            return Status::InternalError(fmt::format("CLucene error tokenizing a MATCH value: {}", e.what()));
        } catch (const std::exception& e) {
            return Status::InvalidArgument(fmt::format("cannot tokenize a MATCH value: {}", e.what()));
        }
        return Status::OK();
    }

    const InvertedIndexParserType _parser_type;
    InvertedIndexQueryType _query_type;
    const std::string _query;
    std::unique_ptr<lucene::analysis::Analyzer> _analyzer;
    std::unique_ptr<lucene::util::StringReader> _reader;
    std::wstring _wquery;
    std::vector<std::wstring> _query_terms;
    // The query terms _may_match looks for, in UTF-8: the query itself for a plain MATCH, else _query_terms.
    std::vector<std::string> _filter_terms;
    std::vector<std::wstring> _terms;
};

} // namespace

StatusOr<std::unique_ptr<GinRowMatcher>> GinRowMatcher::create(const std::map<std::string, std::string>& gin_properties,
                                                               TExprOpcode::type op, const Slice& query) {
    if (op != TExprOpcode::MATCH && op != TExprOpcode::MATCH_ANY && op != TExprOpcode::MATCH_ALL &&
        op != TExprOpcode::MATCH_PHRASE) {
        return Status::InvalidArgument(fmt::format("not a MATCH operator: {}", static_cast<int>(op)));
    }

    auto imp_lib = find_property(gin_properties, INVERTED_IMP_KEY);
    if (!imp_lib.has_value()) {
        return Status::NotSupported("the GIN index does not name its implementation");
    }
    const std::string imp = boost::to_lower_copy(*imp_lib);
    if (imp != TYPE_BUILTIN && imp != TYPE_CLUCENE) {
        return Status::NotSupported(fmt::format("unknown GIN index implementation: {}", *imp_lib));
    }

    const InvertedIndexParserType parser_type =
            get_inverted_index_parser_type_from_string(get_parser_string_from_properties(gin_properties));
    if (parser_type == InvertedIndexParserType::PARSER_UNKNOWN) {
        return Status::NotSupported("unknown GIN index parser");
    }
    if (op == TExprOpcode::MATCH_PHRASE && parser_type == InvertedIndexParserType::PARSER_NONE) {
        // An untokenized value is a single term: it holds no phrase.
        return Status::NotSupported("MATCH_PHRASE needs a tokenized GIN index");
    }

    if (query.empty()) {
        return std::make_unique<EmptyQueryMatcher>();
    }

    std::string query_str = query.to_string();
    auto query_type = choose_inverted_index_query_type(/*valid_like=*/false, /*valid_match=*/true, op, query_str);
    if (!query_type.has_value()) {
        return Status::NotSupported("MATCH query type not supported");
    }

    if (imp == TYPE_BUILTIN) {
        auto matcher = std::make_unique<BuiltinGinRowMatcher>(
                parser_type, get_lower_case_from_properties(gin_properties), *query_type, std::move(query_str));
        RETURN_IF_ERROR(matcher->init());
        return matcher;
    }
    auto matcher = std::make_unique<CLuceneGinRowMatcher>(parser_type, *query_type, std::move(query_str));
    RETURN_IF_ERROR(matcher->init());
    return matcher;
}

} // namespace starrocks
