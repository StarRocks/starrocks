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

#include <gtest/gtest.h>

#include <cstring>
#include <filesystem>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "base/string/slice.h"
#include "base/testutil/assert.h"
#include "fs/fs_memory.h"
#include "gen_cpp/segment.pb.h"
#include "roaring/roaring.hh"
#include "storage/index/inverted/builtin/builtin_gin_tokenizer.h"
#include "storage/index/inverted/builtin/builtin_gin_wildcard.h"
#include "storage/index/inverted/builtin/builtin_inverted_reader.h"
#include "storage/index/inverted/builtin/builtin_inverted_writer.h"
#include "storage/index/inverted/builtin/builtin_simple_analyzer.h"
#include "storage/index/inverted/clucene/clucene_inverted_reader.h"
#include "storage/index/inverted/clucene/clucene_inverted_util.h"
#include "storage/index/inverted/clucene/clucene_inverted_writer.h"
#include "storage/index/inverted/inverted_index_common.h"
#include "storage/index/inverted/inverted_index_iterator.h"
#include "storage/index/inverted/inverted_index_option.h"
#include "storage/olap_common.h"
#include "storage/rowset/bitmap_index_reader.h"
#include "storage/rowset/options.h"
#include "storage/tablet_index.h"
#include "storage/types.h"
#include "storage_primitive/column_expr_predicate.h"

namespace starrocks {

namespace {

// Values chosen to exercise case, punctuation, the '_' / '?' / '%' characters, repeated and prefix-sharing
// words, an empty value, CJK text and whitespace runs, plus values whose terms are not plain substrings of the
// text (full-width forms, acronyms, possessives, KELVIN SIGN, a word split by a non-ASCII character), which the
// row matchers must not reject before tokenizing, a value starting with a literal '*' and one with an embedded
// NUL, and phrases split by a stop word, punctuation or a CJK run meeting ASCII.
const std::vector<std::string> kCorpus = {
        "the Quick brown fox",
        "quick quick FOX",
        "a slow green turtle",
        "",
        "fox",
        "Fox",
        "foxes and dogs",
        "hello_world foo-bar",
        "数据库 查询 引擎",
        "星辰数据库",
        "abc%def",
        "a?c",
        "abc",
        "C++ & Java",
        "  spaced   out  ",
        "THE END",
        "quick",
        "qu",
        "x",
        "acc",
        "a_c",
        "\xEF\xBC\xA6\xEF\xBD\x8F\xEF\xBD\x98 quick",
        "I.B.M. and Fox's den",
        "\xE2\x84\xAA"
        "ey fox",
        "fo\xC3\xA9x",
        "QUICKFOX",
        "*fox",
        std::string("fox\0suffix", 10),
        "the quick brown fox jumps",
        "brown quick fox",
        "quick the fox",
        "fox, quick brown",
        "数据库查询引擎",
        "大数据库fox 查询",
        "数据库 fox",
};

const std::vector<std::string> kQueries = {
        "fox",
        "Fox",
        "FOX",
        "quick",
        "quick fox",
        "the",
        "%",
        "%%",
        "qu%",
        "%ox",
        "q%k",
        "%o%",
        "f%x",
        "a_c",
        "a?c",
        "a_?",
        "_bc",
        "%_c",
        "abc%",
        "a%c",
        "%c",
        "数据库",
        "数据",
        "数据%",
        "brown turtle",
        "foo-bar",
        "hello_world",
        "hello",
        "the end",
        "%%x",
        "x%%",
        "quick%fox",
        "abc%def",
        "a slow green turtle",
        "ibm",
        "i.b.m.",
        "key",
        "kfox",
        "foxdog fox",
        "QUICK den",
        "*fox",
        "*%",
        "%x",
        "suffix",
        "quick brown",
        "brown quick",
        "quick fox",
        "the quick",
        "brown fox jumps",
        "数据库 查询",
        "数据库查询",
        "据库fox",
        "数据库fox",
        "数据库, fox",
        "!!",
};

const std::vector<TExprOpcode::type> kOps = {TExprOpcode::MATCH, TExprOpcode::MATCH_ANY, TExprOpcode::MATCH_ALL,
                                             TExprOpcode::MATCH_PHRASE};

std::vector<Slice> to_slices(const std::vector<std::string>& values) {
    std::vector<Slice> slices;
    slices.reserve(values.size());
    for (const auto& v : values) {
        slices.emplace_back(v.data(), v.size());
    }
    return slices;
}

const char* op_name(TExprOpcode::type op) {
    switch (op) {
    case TExprOpcode::MATCH:
        return "MATCH";
    case TExprOpcode::MATCH_ANY:
        return "MATCH_ANY";
    case TExprOpcode::MATCH_PHRASE:
        return "MATCH_PHRASE";
    default:
        return "MATCH_ALL";
    }
}

// Whether `phrase` occurs in `terms` as consecutive terms, written independently of the matcher's std::search.
template <typename Term>
bool has_phrase(const std::vector<Term>& terms, const std::vector<Term>& phrase) {
    if (phrase.empty()) {
        return false;
    }
    for (size_t start = 0; start + phrase.size() <= terms.size(); ++start) {
        size_t i = 0;
        while (i < phrase.size() && terms[start + i] == phrase[i]) {
            ++i;
        }
        if (i == phrase.size()) {
            return true;
        }
    }
    return false;
}

// A phrase over an untokenized value is rejected rather than answered.
void expect_phrase_rejected(const std::map<std::string, std::string>& props) {
    EXPECT_TRUE(
            GinRowMatcher::create(props, TExprOpcode::MATCH_PHRASE, Slice("quick fox")).status().is_not_supported());
}

// The rows of kCorpus the row-by-row matcher accepts.
roaring::Roaring rows_by_matcher(const std::map<std::string, std::string>& props, TExprOpcode::type op,
                                 const std::string& query) {
    roaring::Roaring rows;
    auto matcher = GinRowMatcher::create(props, op, Slice(query));
    EXPECT_TRUE(matcher.ok()) << matcher.status();
    if (!matcher.ok()) {
        return rows;
    }
    for (uint32_t row = 0; row < kCorpus.size(); ++row) {
        auto matched = matcher.value()->matches(Slice(kCorpus[row]));
        EXPECT_TRUE(matched.ok()) << matched.status();
        if (matched.ok() && matched.value()) {
            rows.add(row);
        }
    }
    return rows;
}

class GinRowMatcherTest : public testing::Test {
protected:
    void SetUp() override {
        _fs = std::make_shared<MemoryFileSystem>();
        ASSERT_OK(_fs->create_dir("/gin_row_matcher_test"));
        _stats_opts.use_page_cache = false;
        _stats_opts.stats = &_stats;
        _clucene_root = std::filesystem::temp_directory_path() /
                        ("gin_row_matcher_test_" + std::to_string(::getpid()) + "_" +
                         testing::UnitTest::GetInstance()->current_test_info()->name());
        std::filesystem::remove_all(_clucene_root);
        std::filesystem::create_directories(_clucene_root);
    }

    void TearDown() override { std::filesystem::remove_all(_clucene_root); }

    // Asks a builtin GIN index over kCorpus (plus one NULL row) the way the scan does
    // (ColumnExprPredicate::read_inverted_index) and checks the row-by-row matcher returns the same non-NULL rows.
    void check_builtin(const std::string& parser, std::optional<bool> lower_case) {
        TabletIndex tablet_index;
        tablet_index.add_index_properties(INVERTED_INDEX_PARSER_KEY, parser);
        std::map<std::string, std::string> props = {{"imp_lib", "builtin"}, {"parser", parser}};
        if (lower_case.has_value()) {
            std::string v = *lower_case ? "true" : "false";
            tablet_index.add_index_properties(INVERTED_INDEX_LOWER_CASE_KEY, v);
            props["lower_case"] = v;
        }

        std::string file_name = "/gin_row_matcher_test/" + parser + (lower_case.value_or(true) ? "_lc" : "_cs");
        ColumnMetaPB meta;
        auto slices = to_slices(kCorpus);
        {
            ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(file_name));
            std::unique_ptr<InvertedWriter> writer;
            ASSERT_OK(BuiltinInvertedWriter::create(get_type_info(TYPE_VARCHAR), &tablet_index, &writer));
            ASSERT_OK(writer->init());
            writer->add_values(slices.data(), slices.size());
            writer->add_nulls(1);
            ASSERT_OK(writer->finish(wfile.get(), &meta));
            ASSERT_OK(wfile->close());
        }

        ASSIGN_OR_ABORT(auto rfile, _fs->new_random_access_file(file_name));
        IndexReadOptions opts = _stats_opts;
        opts.read_file = rfile.get();
        opts.segment_rows = kCorpus.size() + 1;
        auto tablet_index_sp = std::make_shared<TabletIndex>(tablet_index);
        std::unique_ptr<InvertedReader> reader;
        ASSERT_OK(BuiltinInvertedReader::create(tablet_index_sp, TYPE_VARCHAR, &reader));
        BuiltinInvertedIndexPB builtin_meta = meta.indexes(0).builtin_inverted_index();
        ASSERT_OK(reader->load(opts, &builtin_meta));
        InvertedIndexIterator* raw_iter = nullptr;
        ASSERT_OK(reader->new_iterator(tablet_index_sp, &raw_iter, opts));
        std::unique_ptr<InvertedIndexIterator> iter(raw_iter);

        BuiltinGinTokenizer tokenizer(get_inverted_index_parser_type_from_string(parser), lower_case.value_or(true));
        for (auto op : kOps) {
            if (op == TExprOpcode::MATCH_PHRASE && parser == INVERTED_INDEX_PARSER_NONE) {
                expect_phrase_rejected(props);
                continue;
            }
            for (const auto& query : kQueries) {
                auto type = choose_inverted_index_query_type(false, true, op, query);
                ASSERT_TRUE(type.has_value());
                roaring::Roaring by_index;
                Slice q(query);
                if (op == TExprOpcode::MATCH_PHRASE) {
                    // Without positions the scan reads the rows holding every term (read_inverted_index) and keeps
                    // those with the terms in a row.
                    ASSERT_OK(iter->read_from_inverted_index("c0", &q, InvertedIndexQueryType::MATCH_ALL_QUERY,
                                                             &by_index));
                    by_index.remove(kCorpus.size());
                    std::vector<std::string> phrase;
                    ASSERT_OK(tokenizer.tokenize(q, &phrase));
                    roaring::Roaring expected;
                    for (uint32_t row : by_index) {
                        std::vector<std::string> terms;
                        ASSERT_OK(tokenizer.tokenize(Slice(kCorpus[row]), &terms));
                        if (has_phrase(terms, phrase)) {
                            expected.add(row);
                        }
                    }
                    EXPECT_EQ(expected, rows_by_matcher(props, op, query))
                            << "builtin parser=" << parser << " lower_case=" << lower_case.value_or(true)
                            << " MATCH_PHRASE '" << query << "'";
                    continue;
                }
                ASSERT_OK(iter->read_from_inverted_index("c0", &q, *type, &by_index));
                by_index.remove(kCorpus.size()); // the NULL row; the row-by-row MATCH returns NULL for it
                EXPECT_EQ(by_index, rows_by_matcher(props, op, query))
                        << "builtin parser=" << parser << " lower_case=" << lower_case.value_or(true) << " "
                        << op_name(op) << " '" << query << "'";
            }
        }
    }

    // As check_builtin, for a CLucene GIN index.
    void check_clucene(const std::string& parser) {
        TabletIndex tablet_index;
        tablet_index.add_index_properties(INVERTED_INDEX_PARSER_KEY, parser);
        std::map<std::string, std::string> props = {{"imp_lib", "clucene"}, {"parser", parser}};

        std::string dir = (_clucene_root / parser).string();
        auto slices = to_slices(kCorpus);
        {
            std::unique_ptr<InvertedWriter> writer;
            ASSERT_OK(CLuceneInvertedWriter::create(get_type_info(TYPE_VARCHAR), "c0", dir, &tablet_index, &writer));
            ASSERT_OK(writer->init());
            writer->add_values(slices.data(), slices.size());
            writer->add_nulls(1);
            ASSERT_OK(writer->finish(nullptr, nullptr));
        }

        auto tablet_index_sp = std::make_shared<TabletIndex>(tablet_index);
        std::unique_ptr<InvertedReader> reader;
        ASSERT_OK(CLuceneInvertedReader::create(dir, tablet_index_sp, TYPE_VARCHAR, &reader));

        for (auto op : kOps) {
            if (op == TExprOpcode::MATCH_PHRASE && parser == INVERTED_INDEX_PARSER_NONE) {
                expect_phrase_rejected(props);
                continue;
            }
            for (const auto& query : kQueries) {
                auto type = choose_inverted_index_query_type(false, true, op, query);
                ASSERT_TRUE(type.has_value());
                roaring::Roaring by_index;
                Slice q(query);
                if (op == TExprOpcode::MATCH_PHRASE) {
                    // The CLucene writer keeps no positions either: as for a builtin index, the rows holding every
                    // term, of which those with the terms in a row.
                    ASSERT_OK(reader->query(&_stats, "c0", &q, InvertedIndexQueryType::MATCH_ALL_QUERY, &by_index));
                    by_index.remove(kCorpus.size());
                    std::vector<std::wstring> phrase;
                    ASSERT_OK(tokenize_text(get_inverted_index_parser_type_from_string(parser),
                                            std::string(query.data(), strnlen(query.data(), query.size())), phrase));
                    roaring::Roaring expected;
                    for (uint32_t row : by_index) {
                        std::vector<std::wstring> terms;
                        ASSERT_OK(
                                tokenize_text(get_inverted_index_parser_type_from_string(parser), kCorpus[row], terms));
                        if (has_phrase(terms, phrase)) {
                            expected.add(row);
                        }
                    }
                    EXPECT_EQ(expected, rows_by_matcher(props, op, query))
                            << "clucene parser=" << parser << " MATCH_PHRASE '" << query << "'";
                    continue;
                }
                ASSERT_OK(reader->query(&_stats, "c0", &q, *type, &by_index));
                by_index.remove(kCorpus.size());
                EXPECT_EQ(by_index, rows_by_matcher(props, op, query))
                        << "clucene parser=" << parser << " " << op_name(op) << " '" << query << "'";
            }
        }
    }

    std::shared_ptr<MemoryFileSystem> _fs;
    IndexReadOptions _stats_opts;
    OlapReaderStatistics _stats;
    std::filesystem::path _clucene_root;
};

TEST_F(GinRowMatcherTest, builtin_matches_index_parser_none) {
    check_builtin(INVERTED_INDEX_PARSER_NONE, std::nullopt);
}

TEST_F(GinRowMatcherTest, builtin_matches_index_parser_english) {
    check_builtin(INVERTED_INDEX_PARSER_ENGLISH, std::nullopt);
    check_builtin(INVERTED_INDEX_PARSER_ENGLISH, false);
}

TEST_F(GinRowMatcherTest, builtin_matches_index_parser_standard) {
    check_builtin(INVERTED_INDEX_PARSER_STANDARD, std::nullopt);
}

TEST_F(GinRowMatcherTest, builtin_matches_index_parser_chinese) {
    check_builtin(INVERTED_INDEX_PARSER_CHINESE, std::nullopt);
}

TEST_F(GinRowMatcherTest, clucene_matches_index_parser_none) {
    check_clucene(INVERTED_INDEX_PARSER_NONE);
}

TEST_F(GinRowMatcherTest, clucene_matches_index_parser_english) {
    check_clucene(INVERTED_INDEX_PARSER_ENGLISH);
}

TEST_F(GinRowMatcherTest, clucene_matches_index_parser_standard) {
    check_clucene(INVERTED_INDEX_PARSER_STANDARD);
}

TEST_F(GinRowMatcherTest, clucene_matches_index_parser_chinese) {
    check_clucene(INVERTED_INDEX_PARSER_CHINESE);
}

TEST_F(GinRowMatcherTest, explicit_semantics) {
    std::map<std::string, std::string> english = {{"imp_lib", "builtin"}, {"parser", "english"}};
    auto match = [&](TExprOpcode::type op, const std::string& query, const std::string& value) {
        auto matcher = GinRowMatcher::create(english, op, Slice(query));
        EXPECT_TRUE(matcher.ok()) << matcher.status();
        auto matched = matcher.value()->matches(Slice(value));
        EXPECT_TRUE(matched.ok()) << matched.status();
        return matched.value();
    };
    // A plain MATCH compares the query, untokenized and as written, with the value's terms.
    EXPECT_TRUE(match(TExprOpcode::MATCH, "fox", "The Quick FOX"));
    EXPECT_FALSE(match(TExprOpcode::MATCH, "Fox", "The Quick FOX"));
    EXPECT_FALSE(match(TExprOpcode::MATCH, "quick fox", "The Quick FOX"));
    // MATCH_ANY / MATCH_ALL tokenize the query like the value.
    EXPECT_TRUE(match(TExprOpcode::MATCH_ANY, "Fox dog", "The Quick FOX"));
    EXPECT_FALSE(match(TExprOpcode::MATCH_ALL, "Fox dog", "The Quick FOX"));
    EXPECT_TRUE(match(TExprOpcode::MATCH_ALL, "quick FOX", "The Quick FOX"));
    // A query without any term matches nothing.
    EXPECT_FALSE(match(TExprOpcode::MATCH_ALL, "!!", "The Quick FOX"));
    EXPECT_FALSE(match(TExprOpcode::MATCH_ANY, "!!", "The Quick FOX"));
    // '%' is a wildcard over one term; a lone '%' matches every non-NULL value, even one without a term.
    EXPECT_TRUE(match(TExprOpcode::MATCH, "qu%", "The Quick FOX"));
    EXPECT_FALSE(match(TExprOpcode::MATCH, "quick%fox", "The Quick FOX"));
    EXPECT_TRUE(match(TExprOpcode::MATCH, "%", "!!"));
    EXPECT_FALSE(match(TExprOpcode::MATCH, "%%", "!!"));
    // On an english index '_' is one character, and an english term never holds '_' itself.
    EXPECT_TRUE(match(TExprOpcode::MATCH, "c_che", "cache hit"));
    EXPECT_FALSE(match(TExprOpcode::MATCH, "c_che", "cche"));
    EXPECT_TRUE(match(TExprOpcode::MATCH, "%_ache", "nocache"));
    EXPECT_FALSE(match(TExprOpcode::MATCH, "snake_case", "snake_case"));
    // An empty query matches nothing.
    EXPECT_FALSE(match(TExprOpcode::MATCH, "", "The Quick FOX"));
}

// The pre-check that lets the row matchers skip tokenizing a value: it may answer "maybe" for a value without
// the term, but never "no" for a value with it.
TEST(GinMayProduceTest, analyzers) {
    SimpleAnalyzer lower(true);
    SimpleAnalyzer keep_case(false);
    auto english = [](const SimpleAnalyzer& a, const std::string& text, const std::string& term) {
        return a.may_produce(text.data(), text.size(), term);
    };
    EXPECT_TRUE(english(lower, "The Quick FOX", "fox"));
    EXPECT_TRUE(english(lower, "fox", "fox"));
    EXPECT_TRUE(english(lower, "a-fox!", "fox"));
    EXPECT_FALSE(english(lower, "The Quick FOX", "dog"));
    EXPECT_FALSE(english(lower, "foxes", "fox"));
    EXPECT_FALSE(english(lower, "afox", "fox"));
    EXPECT_FALSE(english(lower, "fo", "fox"));
    EXPECT_FALSE(english(lower, "The Quick FOX", "Fox"));
    EXPECT_FALSE(english(keep_case, "The Quick FOX", "fox"));
    EXPECT_TRUE(english(keep_case, "The Quick FOX", "FOX"));
    EXPECT_TRUE(english(lower, "数据fox库", "fox"));

    auto clucene = [](InvertedIndexParserType parser, const std::string& text, const std::string& term) {
        return clucene_analyzer_may_produce(parser, Slice(text), Slice(term));
    };
    for (auto parser : {InvertedIndexParserType::PARSER_ENGLISH, InvertedIndexParserType::PARSER_CHINESE}) {
        EXPECT_TRUE(clucene(parser, "The Quick FOX", "fox"));
        EXPECT_TRUE(clucene(parser, "The Quick FOX", "Fox"));
        EXPECT_FALSE(clucene(parser, "The Quick FOX", "dog"));
        // A non-ASCII text or term is not checked.
        EXPECT_TRUE(clucene(parser, "\xEF\xBC\xA6\xEF\xBD\x8F\xEF\xBD\x98", "fox"));
        EXPECT_TRUE(clucene(parser,
                            "\xE2\x84\xAA"
                            "ey",
                            "key"));
        EXPECT_TRUE(clucene(parser, "fo\xFFx", "fox"));
        EXPECT_TRUE(clucene(parser, "The Quick FOX", "数据"));
    }
    // The standard analyzer turns "I.B.M." into "ibm": not checked.
    EXPECT_TRUE(clucene(InvertedIndexParserType::PARSER_STANDARD, "I.B.M.", "ibm"));
    EXPECT_TRUE(clucene(InvertedIndexParserType::PARSER_NONE, "abc", "x"));
}

TEST_F(GinRowMatcherTest, phrase_semantics) {
    auto phrase = [](const std::string& imp_lib, const std::string& parser, const std::string& query,
                     const std::string& value) {
        auto matcher = GinRowMatcher::create({{"imp_lib", imp_lib}, {"parser", parser}}, TExprOpcode::MATCH_PHRASE,
                                             Slice(query));
        EXPECT_TRUE(matcher.ok()) << matcher.status();
        auto matched = matcher.value()->matches(Slice(value));
        EXPECT_TRUE(matched.ok()) << matched.status();
        return matched.value();
    };
    for (const std::string imp_lib : {"builtin", "clucene"}) {
        // The query's terms, in order and next to each other; punctuation and case do not matter.
        EXPECT_TRUE(phrase(imp_lib, "english", "quick brown", "The Quick Brown fox"));
        EXPECT_TRUE(phrase(imp_lib, "english", "Brown, FOX!", "The Quick Brown fox"));
        EXPECT_FALSE(phrase(imp_lib, "english", "brown quick", "The Quick Brown fox"));
        EXPECT_FALSE(phrase(imp_lib, "english", "quick fox", "The Quick Brown fox"));
        EXPECT_FALSE(phrase(imp_lib, "english", "!!", "The Quick Brown fox"));
        // A phrase of CJK bigrams, followed by more CJK text or not.
        EXPECT_TRUE(phrase(imp_lib, "chinese", "数据库", "大数据库"));
        EXPECT_TRUE(phrase(imp_lib, "chinese", "数据库", "数据库查询"));
        EXPECT_TRUE(phrase(imp_lib, "chinese", "数据库 查询", "数据库 查询 引擎"));
        EXPECT_FALSE(phrase(imp_lib, "chinese", "查询 数据库", "数据库 查询 引擎"));
    }
    // The standard analyzer drops stop words without leaving a gap.
    EXPECT_TRUE(phrase("clucene", "standard", "quick fox", "quick the fox"));
}

TEST_F(GinRowMatcherTest, create_rejects_unknown_index) {
    EXPECT_TRUE(
            GinRowMatcher::create({{"parser", "english"}}, TExprOpcode::MATCH, Slice("x")).status().is_not_supported());
    EXPECT_TRUE(
            GinRowMatcher::create({{"imp_lib", "foo"}}, TExprOpcode::MATCH, Slice("x")).status().is_not_supported());
    EXPECT_TRUE(GinRowMatcher::create({{"imp_lib", "builtin"}, {"parser", "klingon"}}, TExprOpcode::MATCH, Slice("x"))
                        .status()
                        .is_not_supported());
    EXPECT_FALSE(GinRowMatcher::create({{"IMP_LIB", "Builtin"}}, TExprOpcode::EQ, Slice("x")).ok());
    // Keys are case-insensitive; a missing parser means "none".
    EXPECT_TRUE(GinRowMatcher::create({{"IMP_LIB", "Builtin"}}, TExprOpcode::MATCH, Slice("x")).ok());
}

TEST(BuiltinGinWildcardPatternTest, matches) {
    auto m = [](const char* pattern, const char* term) {
        BuiltinGinWildcardPattern p{Slice(pattern)};
        return p.matches(Slice(term));
    };
    EXPECT_TRUE(m("a%c", "acc"));
    EXPECT_TRUE(m("a%c", "ac"));
    EXPECT_FALSE(m("a%c", "acx"));
    EXPECT_TRUE(m("%b%", "abc"));
    EXPECT_FALSE(m("b%", "abc"));
    EXPECT_TRUE(m("a_c%", "a_cd"));
    EXPECT_FALSE(m("a_c%", "abcd"));
    EXPECT_TRUE(m("%%", "anything"));
    BuiltinGinWildcardPattern p{Slice("%%key%word%%")};
    ASSERT_EQ(2, p.num_keywords());
    EXPECT_EQ("key", p.keyword(0).to_string());
    EXPECT_EQ("word", p.keyword(1).to_string());
}

} // namespace

} // namespace starrocks
