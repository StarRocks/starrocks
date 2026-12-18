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

#include "connector/paimon/paimon_global_index_test_util.h"

namespace starrocks {
using namespace paimon_global_index_test;

TEST(PaimonGlobalIndexEvaluatorTest, NativeBTreeBindsLiteralsToFileDescriptorType) {
    // Factory registries borrow plugin objects for the process lifetime.
    ASSERT_NE(nullptr, dlopen("libpaimon_local_file_system.so", RTLD_NOW | RTLD_LOCAL));
    ASSERT_NE(nullptr, dlopen("libpaimon_global_index.so", RTLD_NOW | RTLD_LOCAL));
    std::string root = std::filesystem::temp_directory_path() / "paimon-literal-btree-XXXXXX";
    ASSERT_NE(nullptr, mkdtemp(root.data()));
    DeferOp cleanup([&] { std::filesystem::remove_all(root); });
    auto fs_result = paimon::FileSystemFactory::Get("local", root, {});
    ASSERT_TRUE(fs_result.ok()) << fs_result.status().ToString();
    std::shared_ptr<paimon::FileSystem> fs = std::move(fs_result).value();
    auto indexer_result = paimon::GlobalIndexerFactory::Get("btree", {});
    ASSERT_TRUE(indexer_result.ok()) << indexer_result.status().ToString();
    auto indexer = std::move(indexer_result).value();
    ASSERT_NE(nullptr, indexer);
    auto files = std::make_shared<NativeIndexFiles>(fs, root);
    auto pool = paimon::GetDefaultPool();
    auto field = arrow::field("k", arrow::int64());
    auto schema = arrow::schema({field});
    ArrowSchema writer_schema{};
    ASSERT_TRUE(arrow::ExportSchema(*schema, &writer_schema).ok());
    DeferOp release_writer_schema([&] {
        if (writer_schema.release != nullptr) writer_schema.release(&writer_schema);
    });
    auto writer_result = indexer->CreateWriter("k", &writer_schema, files, pool);
    ASSERT_TRUE(writer_result.ok()) << writer_result.status().ToString();
    auto writer = std::move(writer_result).value();
    arrow::Int64Builder builder;
    ASSERT_TRUE(builder.AppendValues({INT64_MIN, 1, int64_t{1} << 31, INT64_MAX}).ok());
    auto values = builder.Finish();
    ASSERT_TRUE(values.ok()) << values.status().ToString();
    auto array = arrow::StructArray::Make({values.ValueOrDie()}, {field});
    ASSERT_TRUE(array.ok()) << array.status().ToString();
    ArrowArray batch{};
    ASSERT_TRUE(arrow::ExportArray(*array.ValueOrDie(), &batch).ok());
    DeferOp release_batch([&] {
        if (batch.release != nullptr) batch.release(&batch);
    });
    ASSERT_TRUE(writer->AddBatch(&batch, {0, 1, 2, 3}).ok());
    auto metas = writer->Finish();
    ASSERT_TRUE(metas.ok()) << metas.status().ToString();
    auto reader_result = paimon_global_index::create_segment_reader(*indexer, "k", "bigint", files, metas.value(),
                                                                    values.ValueOrDie()->length(), pool);
    ASSERT_TRUE(reader_result.ok()) << reader_result.status().ToString();
    auto reader = std::move(reader_result).value();
    int reader_calls = 0;
    PaimonGlobalIndexEvaluator evaluator(
            [&](std::string_view) -> StatusOr<std::shared_ptr<paimon::GlobalIndexReader>> {
                ++reader_calls;
                return reader;
            },
            [](std::string_view) -> StatusOr<std::string> { return "bigint"; });
    for (const auto& literal : {"-9223372036854775808", "1", "2147483648", "9223372036854775807"}) {
        auto predicate = parse_json(
                fmt::format(
                        R"({{"o":"b","b":"EQ","c":[{{"o":"cr","t":"bigint","n":"k"}},{{"o":"co","t":"bigint","v":{}}}]}})",
                        literal)
                        .c_str());
        auto result = evaluator.evaluate(predicate);
        ASSERT_TRUE(result.ok()) << result.status();
        auto ranges = result.value()->ToRanges();
        ASSERT_TRUE(ranges.ok()) << ranges.status().ToString();
        ASSERT_EQ(1, ranges.value().size());
        EXPECT_EQ(reader_calls - 1, ranges.value()[0].from);
        EXPECT_EQ(reader_calls - 1, ranges.value()[0].to);
    }
    for (const auto& literal :
         {R"({"o":"co","t":"int","v":1})", R"({"o":"co","t":"varchar","v":"1"})",
          R"({"o":"co","t":"bigint","v":9223372036854775808})", R"({"o":"co","t":"bigint","v":1.5})"}) {
        auto predicate = parse_json(
                fmt::format(R"({{"o":"b","b":"EQ","c":[{{"o":"cr","t":"bigint","n":"k"}},{0}]}})", literal).c_str());
        EXPECT_FALSE(evaluator.evaluate(predicate).ok());
    }
    // Forging both the column and constant must not bypass the schema binding.
    EXPECT_FALSE(evaluator
                         .evaluate(parse_json(
                                 R"({"o":"b","b":"EQ","c":[{"o":"cr","t":"int","n":"k"},{"o":"co","t":"int","v":1}]})"))
                         .ok());
    EXPECT_EQ(4, reader_calls);
}

TEST(PaimonGlobalIndexEvaluatorTest, EvaluatesTypedBinaryPredicate) {
    auto reader = std::make_shared<FakeGlobalIndexReader>(result_from_ranges({paimon::Range(7, 9)}));
    auto evaluator =
            make_evaluator([reader](std::string_view column) -> StatusOr<std::shared_ptr<paimon::GlobalIndexReader>> {
                EXPECT_EQ("k", column);
                return reader;
            });
    rapidjson::Document predicate =
            parse_json(R"({"o":"b","b":"GE","c":[{"o":"cr","t":"int","n":"k"},{"o":"co","t":"int","v":7}]})");

    auto result = evaluator.evaluate(predicate);

    ASSERT_TRUE(result.ok()) << result.status();
    EXPECT_EQ("greater_or_equal", reader->last_operation());
    auto ranges = result.value()->ToRanges();
    ASSERT_TRUE(ranges.ok()) << ranges.status().ToString();
    ASSERT_EQ(1, ranges.value().size());
    EXPECT_EQ(7, ranges.value()[0].from);
    EXPECT_EQ(9, ranges.value()[0].to);
}

TEST(PaimonGlobalIndexEvaluatorTest, EvaluatesAllBinaryOperations) {
    auto reader = std::make_shared<FakeGlobalIndexReader>(result_from_ranges({paimon::Range(1, 2)}));
    auto evaluator = make_evaluator(
            [reader](std::string_view) -> StatusOr<std::shared_ptr<paimon::GlobalIndexReader>> { return reader; });
    const std::vector<std::pair<std::string, std::string>> operations = {
            {"EQ", "equal"},         {"NE", "not_equal"},    {"LT", "less_than"},
            {"LE", "less_or_equal"}, {"GT", "greater_than"}, {"GE", "greater_or_equal"}};

    for (const auto& [binary_type, expected_operation] : operations) {
        rapidjson::Document predicate = parse_json(
                fmt::format(R"({{"o":"b","b":"{}","c":[{{"o":"cr","t":"int","n":"k"}},{{"o":"co","t":"int","v":7}}]}})",
                            binary_type)
                        .c_str());
        ASSERT_TRUE(evaluator.evaluate(predicate).ok()) << binary_type;
        EXPECT_EQ(expected_operation, reader->last_operation());
    }
}

TEST(PaimonGlobalIndexEvaluatorTest, ConvertsSupportedLiteralTypes) {
    auto reader = std::make_shared<FakeGlobalIndexReader>(result_from_ranges({paimon::Range(1, 2)}));
    const std::vector<std::string> constants = {R"({"o":"co","t":"boolean","v":true})",
                                                R"({"o":"co","t":"tinyint","v":1})",
                                                R"({"o":"co","t":"smallint","v":2})",
                                                R"({"o":"co","t":"int","v":3})",
                                                R"({"o":"co","t":"bigint","v":4})",
                                                R"({"o":"co","t":"float","v":1.5})",
                                                R"({"o":"co","t":"double","v":2.5})",
                                                R"({"o":"co","t":"string","v":"s"})",
                                                R"json({"o":"co","t":"varchar(12)","v":"v"})json",
                                                R"json({"o":"co","t":"char(3)","v":"c"})json"};

    for (const std::string& constant : constants) {
        auto literal = parse_json(constant.c_str());
        std::string type = literal["t"].GetString();
        std::string schema_type = type.starts_with("varchar") || type.starts_with("char") ? "string" : type;
        auto evaluator = make_evaluator(
                [reader](std::string_view) -> StatusOr<std::shared_ptr<paimon::GlobalIndexReader>> { return reader; },
                schema_type);
        rapidjson::Document predicate = parse_json(
                fmt::format(R"({{"o":"b","b":"EQ","c":[{{"o":"cr","t":"{}","n":"k"}},{}]}})", type, constant).c_str());
        ASSERT_TRUE(evaluator.evaluate(predicate).ok()) << constant;
        EXPECT_EQ("equal", reader->last_operation());
    }
}

TEST(PaimonGlobalIndexEvaluatorTest, IntersectsCompoundPredicateResults) {
    auto left = std::make_shared<FakeGlobalIndexReader>(result_from_ranges({paimon::Range(1, 3)}));
    auto right = std::make_shared<FakeGlobalIndexReader>(result_from_ranges({paimon::Range(3, 5)}));
    auto evaluator = make_evaluator(
            [left, right](std::string_view column) -> StatusOr<std::shared_ptr<paimon::GlobalIndexReader>> {
                return column == "left" ? left : right;
            });
    rapidjson::Document predicate = parse_json(
            R"({"o":"cp","ct":"AND","c":[{"o":"b","b":"EQ","c":[{"o":"cr","t":"int","n":"left"},{"o":"co","t":"int","v":1}]},{"o":"b","b":"EQ","c":[{"o":"cr","t":"int","n":"right"},{"o":"co","t":"int","v":1}]}]})");

    auto result = evaluator.evaluate(predicate);

    ASSERT_TRUE(result.ok()) << result.status();
    auto ranges = result.value()->ToRanges();
    ASSERT_TRUE(ranges.ok()) << ranges.status().ToString();
    ASSERT_EQ(1, ranges.value().size());
    EXPECT_EQ(3, ranges.value()[0].from);
    EXPECT_EQ(3, ranges.value()[0].to);
}

TEST(PaimonGlobalIndexEvaluatorTest, UnionsCompoundPredicateResults) {
    auto left = std::make_shared<FakeGlobalIndexReader>(result_from_ranges({paimon::Range(1, 2)}));
    auto right = std::make_shared<FakeGlobalIndexReader>(result_from_ranges({paimon::Range(4, 5)}));
    auto evaluator = make_evaluator(
            [left, right](std::string_view column) -> StatusOr<std::shared_ptr<paimon::GlobalIndexReader>> {
                return column == "left" ? left : right;
            });
    rapidjson::Document predicate = parse_json(
            R"({"o":"cp","ct":"OR","c":[{"o":"b","b":"EQ","c":[{"o":"cr","t":"int","n":"left"},{"o":"co","t":"int","v":1}]},{"o":"b","b":"EQ","c":[{"o":"cr","t":"int","n":"right"},{"o":"co","t":"int","v":1}]}]})");

    auto result = evaluator.evaluate(predicate);

    ASSERT_TRUE(result.ok()) << result.status();
    auto ranges = result.value()->ToRanges();
    ASSERT_TRUE(ranges.ok()) << ranges.status().ToString();
    ASSERT_EQ(2, ranges.value().size());
    EXPECT_EQ(1, ranges.value()[0].from);
    EXPECT_EQ(5, ranges.value()[1].to);
}

TEST(PaimonGlobalIndexEvaluatorTest, EvaluatesScalarPredicateFamilies) {
    auto reader = std::make_shared<FakeGlobalIndexReader>(result_from_ranges({paimon::Range(1, 2)}));
    auto evaluator =
            make_evaluator([reader](std::string_view column) -> StatusOr<std::shared_ptr<paimon::GlobalIndexReader>> {
                EXPECT_EQ("k", column);
                return reader;
            });

    rapidjson::Document in = parse_json(
            R"({"o":"ip","ng":true,"c":[{"o":"cr","t":"int","n":"k"},{"o":"co","t":"int","v":1},{"o":"co","t":"int","v":2}]})");
    ASSERT_TRUE(evaluator.evaluate(in).ok());
    EXPECT_EQ("not_in", reader->last_operation());

    rapidjson::Document positive_in =
            parse_json(R"({"o":"ip","ng":false,"c":[{"o":"cr","t":"int","n":"k"},{"o":"co","t":"int","v":1}]})");
    ASSERT_TRUE(evaluator.evaluate(positive_in).ok());
    EXPECT_EQ("in", reader->last_operation());

    rapidjson::Document is_null = parse_json(R"({"o":"isn","ng":true,"c":[{"o":"cr","t":"varchar","n":"k"}]})");
    auto string_evaluator = make_evaluator(
            [reader](std::string_view) -> StatusOr<std::shared_ptr<paimon::GlobalIndexReader>> { return reader; },
            "string");
    ASSERT_TRUE(string_evaluator.evaluate(is_null).ok());
    EXPECT_EQ("is_not_null", reader->last_operation());

    rapidjson::Document is_null_positive =
            parse_json(R"({"o":"isn","ng":false,"c":[{"o":"cr","t":"varchar","n":"k"}]})");
    ASSERT_TRUE(string_evaluator.evaluate(is_null_positive).ok());
    EXPECT_EQ("is_null", reader->last_operation());

    rapidjson::Document starts_with = parse_json(
            R"({"o":"ca","f":"STARTS_WITH","a":[{"o":"cr","t":"varchar","n":"k"},{"o":"co","t":"varchar","v":"prefix"}]})");
    ASSERT_TRUE(string_evaluator.evaluate(starts_with).ok());
    EXPECT_EQ("starts_with", reader->last_operation());
}

TEST(PaimonGlobalIndexEvaluatorTest, RejectsMalformedPredicate) {
    auto evaluator = make_evaluator([](std::string_view) -> StatusOr<std::shared_ptr<paimon::GlobalIndexReader>> {
        return Status::InternalError("reader should not be requested");
    });
    rapidjson::Document predicate = parse_json(R"({"o":"unknown"})");

    auto result = evaluator.evaluate(predicate);

    ASSERT_FALSE(result.ok());
    EXPECT_TRUE(result.status().is_invalid_argument());
}

TEST(PaimonGlobalIndexEvaluatorTest, RejectsMalformedPredicateFamilies) {
    auto evaluator = make_evaluator([](std::string_view) -> StatusOr<std::shared_ptr<paimon::GlobalIndexReader>> {
        return Status::InternalError("reader should not be requested");
    });
    const std::vector<std::string> malformed = {R"({})",
                                                R"({"o":1})",
                                                R"({"o":"b","b":"EQ","c":[]})",
                                                R"({"o":"cp","ct":"AND","c":[]})",
                                                R"({"o":"ip","ng":false,"c":[]})",
                                                R"({"o":"isn","ng":false,"c":[]})",
                                                R"({"o":"ca","f":"starts_with","a":[]})"};

    for (const std::string& json : malformed) {
        rapidjson::Document predicate = parse_json(json.c_str());
        auto result = evaluator.evaluate(predicate);
        ASSERT_FALSE(result.ok()) << json;
        EXPECT_TRUE(result.status().is_invalid_argument()) << result.status();
    }
}

TEST(PaimonGlobalIndexEvaluatorTest, RejectsInvalidColumnsLiteralsAndOperations) {
    auto reader = std::make_shared<FakeGlobalIndexReader>(result_from_ranges({paimon::Range(1, 2)}));
    auto evaluator = make_evaluator(
            [reader](std::string_view) -> StatusOr<std::shared_ptr<paimon::GlobalIndexReader>> { return reader; });
    const std::vector<std::string> invalid = {
            R"({"o":"b","b":"EQ","c":[{"o":"co","t":"int","v":1},{"o":"co","t":"int","v":2}]})",
            R"({"o":"b","b":"EQ","c":[{"o":"cr","n":"k"},{"o":"co","t":"date","v":"2026-01-01"}]})",
            R"({"o":"b","b":"EQ","c":[{"o":"cr","n":"k"},{"o":"co","t":"boolean","v":1}]})",
            R"({"o":"b","b":"BETWEEN","c":[{"o":"cr","n":"k"},{"o":"co","t":"int","v":1}]})",
            R"({"o":"cp","ct":"XOR","c":[{"o":"isn","ng":false,"c":[{"o":"cr","n":"k"}]},{"o":"isn","ng":false,"c":[{"o":"cr","n":"k"}]}]})",
            R"({"o":"ca","f":"ends_with","a":[{"o":"cr","n":"k"},{"o":"co","t":"string","v":"x"}]})"};

    for (const std::string& json : invalid) {
        rapidjson::Document predicate = parse_json(json.c_str());
        auto result = evaluator.evaluate(predicate);
        ASSERT_FALSE(result.ok()) << json;
        EXPECT_TRUE(result.status().is_invalid_argument()) << result.status();
    }
}

TEST(PaimonGlobalIndexEvaluatorTest, PropagatesReaderLookupAndEvaluationFailures) {
    rapidjson::Document predicate =
            parse_json(R"({"o":"b","b":"EQ","c":[{"o":"cr","t":"int","n":"k"},{"o":"co","t":"int","v":1}]})");
    auto missing_reader = make_evaluator([](std::string_view) -> StatusOr<std::shared_ptr<paimon::GlobalIndexReader>> {
        return Status::NotFound("missing reader");
    });
    auto missing = missing_reader.evaluate(predicate);
    ASSERT_FALSE(missing.ok());
    EXPECT_TRUE(missing.status().is_not_found());

    auto reader = std::make_shared<FakeGlobalIndexReader>(result_from_ranges({paimon::Range(1, 2)}));
    auto evaluator = make_evaluator(
            [reader](std::string_view) -> StatusOr<std::shared_ptr<paimon::GlobalIndexReader>> { return reader; });
    reader->fail_with(paimon::Status::IOError("broken index"));
    auto failed = evaluator.evaluate(predicate);
    ASSERT_FALSE(failed.ok());
    EXPECT_TRUE(failed.status().is_internal_error());
    EXPECT_NE(std::string::npos, failed.status().message().find("broken index"));
}

TEST(PaimonGlobalIndexEvaluatorTest, PropagatesNullSkipResultsThroughCompoundPredicates) {
    auto skipped = std::make_shared<FakeGlobalIndexReader>(result_from_ranges({paimon::Range(0, 0)}));
    skipped->set_return_null(true);
    auto matched = std::make_shared<FakeGlobalIndexReader>(result_from_ranges({paimon::Range(1, 2)}));

    int right_calls = 0;
    auto make_two_col_evaluator = [&](const std::shared_ptr<paimon::GlobalIndexReader>& left_reader,
                                      const std::shared_ptr<paimon::GlobalIndexReader>& right_reader) {
        return PaimonGlobalIndexEvaluator(
                [&, left_reader,
                 right_reader](std::string_view column) -> StatusOr<std::shared_ptr<paimon::GlobalIndexReader>> {
                    if (column == "left") {
                        return left_reader;
                    }
                    ++right_calls;
                    return right_reader;
                },
                [](std::string_view) -> StatusOr<std::string> { return "int"; });
    };

    // Single leaf OK + nullptr -> OK with nullptr.
    auto leaf_pred =
            parse_json(R"({"o":"b","b":"GT","c":[{"o":"cr","t":"int","n":"left"},{"o":"co","t":"int","v":1}]})");
    auto leaf_res = make_two_col_evaluator(skipped, matched).evaluate(leaf_pred);
    ASSERT_TRUE(leaf_res.ok()) << leaf_res.status();
    EXPECT_EQ(nullptr, leaf_res.value());

    // AND(null, {1, 2}) and AND({1, 2}, null) -> {1, 2}; AND(null, null) -> nullptr.
    auto and_pred = parse_json(
            R"({"o":"cp","ct":"AND","c":[{"o":"b","b":"GT","c":[{"o":"cr","t":"int","n":"left"},{"o":"co","t":"int","v":1}]},{"o":"b","b":"EQ","c":[{"o":"cr","t":"int","n":"right"},{"o":"co","t":"int","v":1}]}]})");
    for (const auto& [lhs, rhs] : {std::pair{skipped, matched}, std::pair{matched, skipped}}) {
        auto res = make_two_col_evaluator(lhs, rhs).evaluate(and_pred);
        ASSERT_TRUE(res.ok()) << res.status();
        ASSERT_NE(nullptr, res.value());
        auto ranges = res.value()->ToRanges();
        ASSERT_TRUE(ranges.ok()) << ranges.status().ToString();
        ASSERT_EQ(1, ranges.value().size());
        EXPECT_EQ(1, ranges.value()[0].from);
        EXPECT_EQ(2, ranges.value()[0].to);
    }
    auto both_null = make_two_col_evaluator(skipped, skipped).evaluate(and_pred);
    ASSERT_TRUE(both_null.ok()) << both_null.status();
    EXPECT_EQ(nullptr, both_null.value());

    // OR(null, {1, 2}) -> short-circuits and never evaluates right-hand reader.
    auto or_pred = parse_json(
            R"({"o":"cp","ct":"OR","c":[{"o":"b","b":"GT","c":[{"o":"cr","t":"int","n":"left"},{"o":"co","t":"int","v":1}]},{"o":"b","b":"EQ","c":[{"o":"cr","t":"int","n":"right"},{"o":"co","t":"int","v":1}]}]})");
    right_calls = 0;
    auto or_left_null = make_two_col_evaluator(skipped, matched).evaluate(or_pred);
    ASSERT_TRUE(or_left_null.ok()) << or_left_null.status();
    EXPECT_EQ(nullptr, or_left_null.value());
    EXPECT_EQ(0, right_calls);

    // OR({1, 2}, null) -> nullptr.
    auto or_right_null = make_two_col_evaluator(matched, skipped).evaluate(or_pred);
    ASSERT_TRUE(or_right_null.ok()) << or_right_null.status();
    EXPECT_EQ(nullptr, or_right_null.value());
    EXPECT_EQ(1, right_calls);
}

TEST(PaimonGlobalIndexEvaluatorTest, ExactModeRejectsUnprunedLeafBeforeCompoundMerge) {
    auto skipped = std::make_shared<FakeGlobalIndexReader>(result_from_ranges({paimon::Range(0, 0)}));
    skipped->set_return_null(true);
    auto matched = std::make_shared<FakeGlobalIndexReader>(result_from_ranges({paimon::Range(1, 2)}));

    int right_calls = 0;
    auto make_exact_evaluator = [&](const std::shared_ptr<paimon::GlobalIndexReader>& left_reader,
                                    const std::shared_ptr<paimon::GlobalIndexReader>& right_reader) {
        return PaimonGlobalIndexEvaluator(
                [&, left_reader,
                 right_reader](std::string_view column) -> StatusOr<std::shared_ptr<paimon::GlobalIndexReader>> {
                    if (column == "left") {
                        return left_reader;
                    }
                    ++right_calls;
                    return right_reader;
                },
                [](std::string_view) -> StatusOr<std::string> { return "int"; }, /*require_exact=*/true);
    };

    auto leaf_pred =
            parse_json(R"({"o":"b","b":"GT","c":[{"o":"cr","t":"int","n":"left"},{"o":"co","t":"int","v":1}]})");
    EXPECT_TRUE(make_exact_evaluator(skipped, matched).evaluate(leaf_pred).status().is_not_supported());

    auto and_pred = parse_json(
            R"({"o":"cp","ct":"AND","c":[{"o":"b","b":"GT","c":[{"o":"cr","t":"int","n":"left"},{"o":"co","t":"int","v":1}]},{"o":"b","b":"EQ","c":[{"o":"cr","t":"int","n":"right"},{"o":"co","t":"int","v":1}]}]})");
    right_calls = 0;
    EXPECT_TRUE(make_exact_evaluator(skipped, matched).evaluate(and_pred).status().is_not_supported());
    EXPECT_EQ(0, right_calls);
    EXPECT_TRUE(make_exact_evaluator(matched, skipped).evaluate(and_pred).status().is_not_supported());
    EXPECT_EQ(1, right_calls);

    auto or_pred = parse_json(
            R"({"o":"cp","ct":"OR","c":[{"o":"b","b":"GT","c":[{"o":"cr","t":"int","n":"left"},{"o":"co","t":"int","v":1}]},{"o":"b","b":"EQ","c":[{"o":"cr","t":"int","n":"right"},{"o":"co","t":"int","v":1}]}]})");
    EXPECT_TRUE(make_exact_evaluator(skipped, matched).evaluate(or_pred).status().is_not_supported());
    EXPECT_TRUE(make_exact_evaluator(matched, skipped).evaluate(or_pred).status().is_not_supported());

    auto exact_ok = make_exact_evaluator(matched, matched).evaluate(and_pred);
    ASSERT_TRUE(exact_ok.ok()) << exact_ok.status();
    ASSERT_NE(nullptr, exact_ok.value());
}

TEST(PaimonGlobalIndexEvaluatorTest, RejectsSchemaMismatchesAndOutOfRangeBeforeReaderAccess) {
    int lookups = 0;
    auto getter = [&](std::string_view) -> StatusOr<std::shared_ptr<paimon::GlobalIndexReader>> {
        ++lookups;
        return Status::InternalError("invalid predicates must not access the SDK reader");
    };
    const std::vector<std::pair<std::string, std::string>> invalid = {{"tinyint", "128"},
                                                                      {"tinyint", "-129"},
                                                                      {"smallint", "32768"},
                                                                      {"smallint", "-32769"},
                                                                      {"int", "2147483648"},
                                                                      {"int", "-2147483649"},
                                                                      {"bigint", "9223372036854775808"},
                                                                      {"int", "1.5"},
                                                                      {"float", "1e39"},
                                                                      {"float", "1e-100"},
                                                                      {"boolean", "1"},
                                                                      {"string", "1"}};
    for (const auto& [type, value] : invalid) {
        auto evaluator = make_evaluator(getter, type);
        auto predicate = parse_json(
                fmt::format(R"({{"o":"b","b":"EQ","c":[{{"o":"cr","t":"{}","n":"k"}},{{"o":"co","t":"{}","v":{}}}]}})",
                            type, type, value)
                        .c_str());
        auto result = evaluator.evaluate(predicate);
        ASSERT_FALSE(result.ok()) << type << " " << value;
        EXPECT_TRUE(result.status().is_invalid_argument()) << result.status();
    }
    auto evaluator = make_evaluator(getter, "bigint");
    std::string long_type = "varchar(" + std::string(100000, '9') + ")";
    auto long_type_predicate = parse_json(
            fmt::format(R"({{"o":"b","b":"EQ","c":[{{"o":"cr","t":"bigint","n":"k"}},{{"o":"co","t":"{}","v":1}}]}})",
                        long_type)
                    .c_str());
    EXPECT_TRUE(evaluator.evaluate(long_type_predicate).status().is_invalid_argument());
    for (const auto* json :
         {R"({"o":"b","b":"EQ","c":[{"o":"cr","t":"bigint","n":"k"},{"o":"co","t":"int","v":1}]})",
          R"({"o":"b","b":"EQ","c":[{"o":"cr","t":"int","n":"k"},{"o":"co","t":"int","v":1}]})",
          R"({"o":"ip","ng":false,"c":[{"o":"cr","t":"bigint","n":"k"},{"o":"co","t":"int","v":1}]})",
          R"({"o":"ca","f":"starts_with","a":[{"o":"cr","t":"bigint","n":"k"},{"o":"co","t":"bigint","v":1}]})"}) {
        EXPECT_TRUE(evaluator.evaluate(parse_json(json)).status().is_invalid_argument()) << json;
    }
    EXPECT_EQ(0, lookups);
}

TEST(PaimonGlobalIndexEvaluatorTest, AcceptsSignedIntegerBoundaries) {
    auto reader = std::make_shared<FakeGlobalIndexReader>(result_from_ranges({paimon::Range(1, 1)}));
    for (const auto& [type, value] :
         std::vector<std::pair<std::string, std::string>>{{"tinyint", "-128"},
                                                          {"tinyint", "127"},
                                                          {"smallint", "-32768"},
                                                          {"smallint", "32767"},
                                                          {"int", "-2147483648"},
                                                          {"int", "2147483647"},
                                                          {"bigint", "-9223372036854775808"},
                                                          {"bigint", "9223372036854775807"}}) {
        auto evaluator = make_evaluator(
                [reader](std::string_view) -> StatusOr<std::shared_ptr<paimon::GlobalIndexReader>> { return reader; },
                type);
        auto predicate = parse_json(
                fmt::format(R"({{"o":"b","b":"EQ","c":[{{"o":"cr","t":"{}","n":"k"}},{{"o":"co","t":"{}","v":{}}}]}})",
                            type, type, value)
                        .c_str());
        EXPECT_TRUE(evaluator.evaluate(predicate).ok()) << type << " " << value;
    }
}

} // namespace starrocks
