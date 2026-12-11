// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

// clang-format off
#include "common/configbase_impl.h"
// clang-format on

#include <gmock/gmock.h> // EXPECT_THAT, ElementsAre
#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <future>
#include <iostream>
#include <map>
#include <sstream>
#include <streambuf>
#include <thread>

#include "base/auth/credential_mask.h"
#include "common/config_update_registry.h"
#include "common/glog_init.h"
#include "common/status.h"
#include "gutil/strings/join.h"

namespace starrocks {
using namespace config;

using namespace ::testing;

namespace {

class ostream_redirect {
public:
    ostream_redirect(std::ostream& os, std::streambuf* buf) : _os(os), _buf(os.rdbuf(buf)) {}
    ~ostream_redirect() { _os.rdbuf(_buf); }

private:
    std::ostream& _os;
    std::streambuf* _buf;
};

} // namespace

class ConfigTest : public testing::Test {
    void SetUp() override { config::TEST_clear_configs(); }

protected:
    void find_conf_and_check_value(const std::string& name, int64_t count, const std::string& value);
};

TEST_F(ConfigTest, test_init) {
    CONF_Bool(cfg_bool, "false");
    CONF_mBool(cfg_mbool, "true");
    CONF_Double(cfg_double, "123.456");
    CONF_mDouble(cfg_mdouble, "-123.456");
    CONF_Int16(cfg_int16, "2561");
    CONF_mInt16(cfg_mint16, "-2561");
    CONF_Int32(cfg_int32, "65536123");
    CONF_mInt32(cfg_mint32, "-65536123");
    CONF_Int64(cfg_int64, "4294967296123");
    CONF_mInt64(cfg_mint64, "-4294967296123");
    CONF_String(cfg_string, "test_string");
    CONF_mString(cfg_mstring, "test_mstring");
    CONF_Bools(cfg_bools, "true,false,true");
    CONF_Doubles(cfg_doubles, "0.1,0.2,0.3");
    CONF_Int16s(cfg_int16s, "1,2,3");
    CONF_Int32s(cfg_int32s, "10,20,30");
    CONF_Int64s(cfg_int64s, "100,200,300");
    CONF_Strings(cfg_strings, "s1,s2,s3");
    CONF_Bool(cfg_bool_env, "false");
    CONF_String_enum(cfg_string_enum, "true", "true,false");
    // Invalid config file name
    { EXPECT_FALSE(config::init("/path/to/nonexist/file")); }
    // Invalid bool value
    {
        std::stringstream ss;
        ss << R"DEL(
           cfg_bool = t
           )DEL";

        EXPECT_FALSE(config::init(ss));
    }
    // Invalid numeric value
    {
        std::stringstream ss;
        ss << R"DEL(
           cfg_int32 = 0xAB
           )DEL";

        EXPECT_FALSE(config::init(ss));
    }

    // Invalid env
    {
        std::stringstream ss;
        ss << R"DEL(
           cfg_string = ${xxxx}
           )DEL";

        EXPECT_FALSE(config::init(ss));
    }
    // Invalid enum value
    {
        std::stringstream ss;
        ss << R"DEL(
           cfg_string_enum = unknown
           )DEL";
        EXPECT_FALSE(config::init(ss));
    }

    // ignore env var config
    {
        std::stringstream ss;
        ss << R"DEL(
           JAVA_OPTS = -Xmx4g
           )DEL";
        std::stringstream stringbuf;
        ostream_redirect cerrbuf(std::cerr, stringbuf.rdbuf());
        EXPECT_TRUE(config::init(ss));
        std::string err_text = stringbuf.str();
        // no error message prompted
        EXPECT_TRUE(err_text.empty()) << "ErrorText: " << err_text;
    }

    // contains the eror message about the unknown configvar `java_opts`
    {
        std::stringstream ss;
        ss << R"DEL(
           java_opts = -Xmx4g
           )DEL";
        std::stringstream stringbuf;
        ostream_redirect cerrbuf(std::cerr, stringbuf.rdbuf());
        EXPECT_TRUE(config::init(ss));
        std::string err_text = stringbuf.str();
        // error prompted for Unknown config `java_opts`
        EXPECT_NE(std::string::npos, err_text.find("java_opts"));
    }

    // Move the definition here so that it won't fail other tests due to non-existence of ${ConfigTestEnv1}
    CONF_String(cfg_string_env, "prefix/${ConfigTestEnv1}/suffix");
    // Valid input
    {
        std::stringstream ss;
        ss << R"DEL(
           #comment
           cfg_bool = true
           cfg_mbool = false
           
           cfg_double = 10.0

           # cfg_int16 = 12
           cfg_mint16 = 12

           cfg_string = test string
           
           cfg_mstring = key =value 
           
           cfg_int32s = 123, 456, 789 
      
           cfg_strings = text1, hello world , StarRocks
           
           cfg_bool_env = ${ConfigTestEnv2}

           cfg_string_enum = false
           )DEL";

        ASSERT_EQ(0, ::setenv("ConfigTestEnv1", "env1_value", 1));
        ASSERT_EQ(0, ::setenv("ConfigTestEnv2", " true", 1));

        EXPECT_TRUE(config::init(ss));
    }

    EXPECT_EQ(true, cfg_bool);
    EXPECT_EQ(false, cfg_mbool);
    EXPECT_EQ(10, cfg_double);
    EXPECT_EQ(-123.456, cfg_mdouble);
    EXPECT_EQ(2561, cfg_int16);
    EXPECT_EQ(12, cfg_mint16);
    EXPECT_EQ(4294967296123, cfg_int64);
    EXPECT_EQ(-4294967296123, cfg_mint64);
    EXPECT_EQ("test string", cfg_string);
    EXPECT_EQ("key =value", cfg_mstring.value());
    EXPECT_THAT(cfg_bools, ElementsAre(true, false, true));
    EXPECT_THAT(cfg_doubles, ElementsAre(0.1, 0.2, 0.3));
    EXPECT_THAT(cfg_int16s, ElementsAre(1, 2, 3));
    EXPECT_THAT(cfg_int32s, ElementsAre(123, 456, 789));
    EXPECT_THAT(cfg_int64s, ElementsAre(100, 200, 300));
    EXPECT_THAT(cfg_strings, ElementsAre("text1", "hello world", "StarRocks"));
    EXPECT_EQ("prefix/env1_value/suffix", cfg_string_env);
    EXPECT_EQ(true, cfg_bool_env);
    EXPECT_EQ("false", cfg_string_enum);
}

TEST_F(ConfigTest, test_string_enum_case_insensitive) {
    CONF_String_enum(cfg_log_level, "INFO", "INFO,WARNING,ERROR,FATAL");
    CONF_String_enum(cfg_connection_type, "single", " single, pooled ,short");

    // A value that matches an enum in a different case is accepted, and the declared spelling is
    // what lands in the config variable.
    {
        std::stringstream ss;
        ss << R"DEL(
           cfg_log_level = warning
           cfg_connection_type = Pooled
           )DEL";
        EXPECT_TRUE(config::init(ss));
        EXPECT_EQ("WARNING", cfg_log_level);
        EXPECT_EQ("pooled", cfg_connection_type);
    }
    // Default values go through the same matching.
    {
        std::stringstream ss;
        EXPECT_TRUE(config::init(ss));
        EXPECT_EQ("INFO", cfg_log_level);
        EXPECT_EQ("single", cfg_connection_type);
    }
    // A value that matches no enum is still rejected, and must not overwrite the current value.
    {
        std::stringstream ss;
        ss << R"DEL(
           cfg_log_level = WARN
           )DEL";
        EXPECT_FALSE(config::init(ss));
        EXPECT_EQ("INFO", cfg_log_level);
    }
}

TEST_F(ConfigTest, test_string_enum_empty_value) {
    // An empty entry in the declaration declares the empty string as an accepted value.
    CONF_String_enum(cfg_optional_mode, "", ",enabled");
    // Repeating a value verbatim is tolerated.
    CONF_String_enum(cfg_repeated, "on", "on,on,off");

    // The empty default is accepted.
    {
        std::stringstream ss;
        EXPECT_TRUE(config::init(ss));
        EXPECT_EQ("", cfg_optional_mode);
        EXPECT_EQ("on", cfg_repeated);
    }
    // So is an explicitly empty assignment.
    {
        std::stringstream ss;
        ss << R"DEL(
           cfg_optional_mode =
           cfg_repeated = OFF
           )DEL";
        EXPECT_TRUE(config::init(ss));
        EXPECT_EQ("", cfg_optional_mode);
        EXPECT_EQ("off", cfg_repeated);
    }
    // A non-empty value still has to match an enum.
    {
        std::stringstream ss;
        ss << R"DEL(
           cfg_optional_mode = Enabled
           )DEL";
        EXPECT_TRUE(config::init(ss));
        EXPECT_EQ("enabled", cfg_optional_mode);
    }
    {
        std::stringstream ss;
        ss << R"DEL(
           cfg_optional_mode = disabled
           )DEL";
        EXPECT_FALSE(config::init(ss));
        EXPECT_EQ("", cfg_optional_mode);
    }
}

TEST_F(ConfigTest, test_mutable_string_enum) {
    CONF_mString_enum(cfg_level, "INFO", "INFO,WARNING,ERROR,FATAL");

    {
        std::stringstream ss;
        ss << R"DEL(
           cfg_level = warning
           )DEL";
        EXPECT_TRUE(config::init(ss));
        EXPECT_EQ("WARNING", cfg_level.value());
    }
    // A mutable enum can be set at runtime, and the declared spelling is what it ends up holding.
    ASSERT_TRUE(config::set_config("cfg_level", "Error").ok());
    EXPECT_EQ("ERROR", cfg_level.value());
    ASSERT_TRUE(config::rollback_config("cfg_level").ok());
    EXPECT_EQ("WARNING", cfg_level.value());

    // A value matching no enum is rejected and leaves the config alone. It is a caller error, not
    // something to paper over with the default, because the caller is told about it.
    Status st = config::set_config("cfg_level", "WARN");
    EXPECT_TRUE(st.is_invalid_argument()) << st;
    EXPECT_EQ("WARNING", cfg_level.value());
    EXPECT_TRUE(config::take_config_fallbacks().empty());
}

TEST_F(ConfigTest, test_string_enum_or_default) {
    CONF_mString_enum_or_default(cfg_level, "INFO", "INFO,WARNING,ERROR,FATAL");

    // A value from the config file that matches no enum falls back to the declared default, and the
    // rejection is recorded for whoever can report it once logging exists.
    {
        std::stringstream ss;
        ss << R"DEL(
           cfg_level = WARN
           )DEL";
        EXPECT_TRUE(config::init(ss));
        EXPECT_EQ("INFO", cfg_level.value());

        std::vector<ConfigFallback> fallbacks = config::take_config_fallbacks();
        ASSERT_EQ(1, fallbacks.size());
        EXPECT_EQ("cfg_level", fallbacks[0].name);
        EXPECT_EQ("WARN", fallbacks[0].rejected_value);
        EXPECT_EQ("INFO", fallbacks[0].effective_value);
        EXPECT_THAT(fallbacks[0].allowed_values, HasSubstr("WARNING"));
        // Taking them clears them, so the same fallback is never reported twice.
        EXPECT_TRUE(config::take_config_fallbacks().empty());
    }
    // A value that does match is still used as-is.
    {
        std::stringstream ss;
        ss << R"DEL(
           cfg_level = fatal
           )DEL";
        EXPECT_TRUE(config::init(ss));
        EXPECT_EQ("FATAL", cfg_level.value());
        EXPECT_TRUE(config::take_config_fallbacks().empty());
    }
    // Falling back is only for the config file. At runtime the caller gets the error instead.
    Status st = config::set_config("cfg_level", "WARN");
    EXPECT_TRUE(st.is_invalid_argument()) << st;
    EXPECT_EQ("FATAL", cfg_level.value());
    EXPECT_TRUE(config::take_config_fallbacks().empty());
}

TEST_F(ConfigTest, test_string_enum_or_default_duplicate_assignment) {
    CONF_mString_enum_or_default(cfg_level, "INFO", "INFO,WARNING,ERROR,FATAL");

    // Assigning a config twice is last-wins, so a later valid assignment leaves nothing to report:
    // the fallback the first assignment took never reached the running config.
    {
        std::stringstream ss;
        ss << R"DEL(
           cfg_level = WARN
           cfg_level = FATAL
           )DEL";
        EXPECT_TRUE(config::init(ss));
        EXPECT_EQ("FATAL", cfg_level.value());
        EXPECT_TRUE(config::take_config_fallbacks().empty());
    }
    // Two assignments that both fall back are reported once, naming the one that took effect.
    {
        std::stringstream ss;
        ss << R"DEL(
           cfg_level = WARN
           cfg_level = TRACE
           )DEL";
        EXPECT_TRUE(config::init(ss));
        EXPECT_EQ("INFO", cfg_level.value());

        std::vector<ConfigFallback> fallbacks = config::take_config_fallbacks();
        ASSERT_EQ(1, fallbacks.size());
        EXPECT_EQ("TRACE", fallbacks[0].rejected_value);
        EXPECT_EQ("INFO", fallbacks[0].effective_value);
    }
}

TEST_F(ConfigTest, test_fall_back_to_default) {
    CONF_String(cfg_roll_mode, "SIZE-MB-1024");

    std::stringstream ss;
    ss << R"DEL(
       cfg_roll_mode = SIZE-MB-abc
       )DEL";
    // Nothing validates this config while it is parsed; whoever applies it decides it is unusable.
    EXPECT_TRUE(config::init(ss));
    EXPECT_EQ("SIZE-MB-abc", cfg_roll_mode);

    // Deliberately passing the config variable itself, which fall_back_to_default overwrites.
    ASSERT_TRUE(config::fall_back_to_default("cfg_roll_mode", cfg_roll_mode, "SIZE-MB-nnn"));
    // The config variable now holds what is actually in use, because list_configs() publishes it.
    EXPECT_EQ("SIZE-MB-1024", cfg_roll_mode);

    std::vector<ConfigFallback> fallbacks = config::take_config_fallbacks();
    ASSERT_EQ(1, fallbacks.size());
    EXPECT_EQ("cfg_roll_mode", fallbacks[0].name);
    EXPECT_EQ("SIZE-MB-abc", fallbacks[0].rejected_value);
    EXPECT_EQ("SIZE-MB-1024", fallbacks[0].effective_value);

    EXPECT_FALSE(config::fall_back_to_default("cfg_not_exist", "x", "y"));
}

TEST_F(ConfigTest, test_fallback_is_reported_on_stderr) {
    CONF_mString_enum_or_default(cfg_level, "INFO", "INFO,WARNING,ERROR,FATAL");

    std::stringstream ss;
    ss << R"DEL(
       cfg_level = WARN
       )DEL";
    ASSERT_TRUE(config::init(ss));

    // Reported on stderr as well as through glog, because the glog message is dropped when
    // sys_log_level itself is FATAL.
    std::stringstream stringbuf;
    {
        ostream_redirect cerrbuf(std::cerr, stringbuf.rdbuf());
        report_config_fallbacks();
    }
    std::string reported = stringbuf.str();
    EXPECT_THAT(reported, HasSubstr("cfg_level"));
    EXPECT_THAT(reported, HasSubstr("WARN"));
    EXPECT_THAT(reported, HasSubstr("INFO"));

    // Reporting consumes the records, so nothing is reported twice.
    EXPECT_TRUE(config::take_config_fallbacks().empty());
    stringbuf.str("");
    {
        ostream_redirect cerrbuf(std::cerr, stringbuf.rdbuf());
        report_config_fallbacks();
    }
    EXPECT_TRUE(stringbuf.str().empty()) << stringbuf.str();
}

TEST_F(ConfigTest, test_invalid_default_value) {
    CONF_Int32(cfg_int32, "false");
    ASSERT_FALSE(config::init(nullptr));
}

TEST_F(ConfigTest, test_unknown_config) {
    CONF_Int32(cfg_int32, "10");
    std::stringstream ss;
    ss << "x = y\n";
    ASSERT_TRUE(config::init(ss));
    EXPECT_EQ(10, cfg_int32);
}

TEST_F(ConfigTest, test_empty_string_value) {
    CONF_String(cfg_string, "10");
    std::stringstream ss;
    ss << "cfg_string=\n";
    ASSERT_TRUE(config::init(ss));
    EXPECT_EQ("", cfg_string);
}

TEST_F(ConfigTest, test_no_string_value) {
    CONF_String(cfg_string, "10");
    std::stringstream ss;
    ss << "cfg_string\n";
    ASSERT_TRUE(config::init(ss));
    EXPECT_EQ("", cfg_string);
}

TEST_F(ConfigTest, test_duplicate_assignment) {
    CONF_Int32(cfg_int32, "10");
    std::stringstream ss;
    ss << R"(cfg_int32 = 1
             cfg_int32 = 2
            )";
    ASSERT_TRUE(config::init(ss));
    EXPECT_EQ(2, cfg_int32);
}

TEST_F(ConfigTest, test_duplicate_alias_assignment) {
    CONF_Int32(cfg_int32, "10");
    CONF_Alias(cfg_int32, cfg_int32_alias);
    std::stringstream ss;
    ss << R"(cfg_int32 = 1
             cfg_int32_alias = 2
            )";
    ASSERT_TRUE(config::init(ss));
    EXPECT_EQ(2, cfg_int32);
}

TEST_F(ConfigTest, test_list_configs) {
    CONF_Bool(cfg_bool, "false");
    CONF_mBool(cfg_mbool, "true");
    CONF_Double(cfg_double, "123.456");
    CONF_mDouble(cfg_mdouble, "-123.456");
    CONF_Int16(cfg_int16, "2561");
    CONF_mInt16(cfg_mint16, "-2561");
    CONF_Int32(cfg_int32, "65536123");
    CONF_mInt32(cfg_mint32, "-65536123");
    CONF_Int64(cfg_int64, "4294967296123");
    CONF_mInt64(cfg_mint64, "-4294967296123");
    CONF_String(cfg_string, "test_string");
    CONF_mString(cfg_mstring, "test_mstring");
    CONF_Bools(cfg_bools, "true,false,true");
    CONF_Doubles(cfg_doubles, "0.1,0.2,0.3");
    CONF_Int16s(cfg_int16s, "1,2,3");
    CONF_Int32s(cfg_int32s, "10,20,30");
    CONF_Int64s(cfg_int64s, "100,200,300");
    CONF_Strings(cfg_strings, "s1,s2,s3");

    ASSERT_TRUE(config::init(nullptr));

    std::vector<ConfigInfo> exp_configs = {
            // name,value,type,default,mutable
            {"cfg_bool", "false", "bool", "false", false},
            {"cfg_mbool", "true", "bool", "true", true},
            {"cfg_double", "123.456", "double", "123.456", false},
            {"cfg_mdouble", "-123.456", "double", "-123.456", true},
            {"cfg_int16", "2561", "int16", "2561", false},
            {"cfg_mint16", "-2561", "int16", "-2561", true},
            {"cfg_int32", "65536123", "int32", "65536123", false},
            {"cfg_mint32", "-65536123", "int32", "-65536123", true},
            {"cfg_int64", "4294967296123", "int64", "4294967296123", false},
            {"cfg_mint64", "-4294967296123", "int64", "-4294967296123", true},
            {"cfg_string", "test_string", "string", "test_string", false},
            {"cfg_mstring", "test_mstring", "string", "test_mstring", true},
            {"cfg_bools", "true,false,true", "list<bool>", "true,false,true", false},
            {"cfg_doubles", "0.1,0.2,0.3", "list<double>", "0.1,0.2,0.3", false},
            {"cfg_int16s", "1,2,3", "list<int16>", "1,2,3", false},
            {"cfg_int32s", "10,20,30", "list<int32>", "10,20,30", false},
            {"cfg_int64s", "100,200,300", "list<int64>", "100,200,300", false},
            {"cfg_strings", "s1,s2,s3", "list<string>", "s1,s2,s3", false},
    };

    std::vector<ConfigInfo> configs = config::list_configs();

    std::sort(exp_configs.begin(), exp_configs.end());
    std::sort(configs.begin(), configs.end());

    auto as_string = [](const ConfigInfo& info) {
        std::ostringstream ss;
        ss << info;
        return ss.str();
    };

    LOG(INFO) << "Expected configs: " << JoinMapped(exp_configs, as_string, ",")
              << " Real configs: " << JoinMapped(configs, as_string, ",");

    ASSERT_EQ(exp_configs.size(), configs.size());
    for (int i = 0, sz = configs.size(); i < sz; ++i) {
        EXPECT_EQ(exp_configs[i], configs[i]);
    }
}

TEST_F(ConfigTest, test_list_configs_masks_credentials) {
    CONF_String(object_storage_access_key_id, "");
    CONF_String(object_storage_secret_access_key, "default-secret");
    CONF_Alias(object_storage_secret_access_key, object_storage_secret_access_key_alias);
    CONF_String(object_storage_endpoint, "");

    std::stringstream ss;
    ss << "object_storage_secret_access_key=wJalrXUtnFEMI/K7MDENG\n"
       << "object_storage_endpoint=http://127.0.0.1:9000\n";
    ASSERT_TRUE(config::init(ss));
    // The config variable still holds the real value; only what list_configs() reports is masked.
    ASSERT_EQ("wJalrXUtnFEMI/K7MDENG", object_storage_secret_access_key);

    EXPECT_TRUE(config::is_sensitive_config("object_storage_access_key_id"));
    EXPECT_TRUE(config::is_sensitive_config("object_storage_secret_access_key"));
    EXPECT_FALSE(config::is_sensitive_config("object_storage_endpoint"));

    std::map<std::string, ConfigInfo> by_name;
    for (auto& info : config::list_configs()) {
        by_name[info.name] = info;
    }
    // Set credential: value and non-empty default are masked, alias included.
    EXPECT_EQ(kCredentialMask, by_name["object_storage_secret_access_key"].value);
    EXPECT_EQ(kCredentialMask, by_name["object_storage_secret_access_key"].defval);
    EXPECT_EQ(kCredentialMask, by_name["object_storage_secret_access_key_alias"].value);
    // Unset credential stays empty, so it is still visible that none is configured.
    EXPECT_EQ("", by_name["object_storage_access_key_id"].value);
    EXPECT_EQ("", by_name["object_storage_access_key_id"].defval);
    // Other configs are reported as is.
    EXPECT_EQ("http://127.0.0.1:9000", by_name["object_storage_endpoint"].value);
}

TEST_F(ConfigTest, test_empty_list) {
    CONF_Strings(cfg_strings, "");
    CONF_Int32s(cfg_int32s, "");
    ASSERT_TRUE(config::init(nullptr));
    EXPECT_EQ(0, cfg_strings.size());
    EXPECT_EQ(0, cfg_int32s.size());
}

TEST_F(ConfigTest, test_list_with_spaces) {
    CONF_Strings(cfg_strings, "");
    CONF_Int32s(cfg_int32s, "");
    std::stringstream ss;
    ss << R"(cfg_strings=,s1,,s2, s3,s4 
             cfg_int32s=,10,, 12, 14 
          )";
    ASSERT_TRUE(config::init(ss));
    EXPECT_THAT(cfg_strings, ElementsAre("s1", "s2", "s3", "s4"));
    EXPECT_THAT(cfg_int32s, ElementsAre(10, 12, 14));
}

TEST_F(ConfigTest, test_set_config) {
    CONF_Bool(cfg_bool_immutable, "true");
    CONF_mBool(cfg_bool, "false");
    CONF_mDouble(cfg_double, "123.456");
    CONF_mInt16(cfg_int16_t, "2561");
    CONF_mInt32(cfg_int32_t, "65536123");
    CONF_mInt64(cfg_int64_t, "4294967296123");
    CONF_String(cfg_std_string, "starrocks_config_test_string");
    CONF_mString(cfg_std_string_mutable, "starrocks_config_test_string_mutable");

    config::init(nullptr);

    // bool
    ASSERT_FALSE(cfg_bool);
    ASSERT_TRUE(config::set_config("cfg_bool", "true").ok());
    ASSERT_TRUE(cfg_bool);
    ASSERT_TRUE(config::rollback_config("cfg_bool").ok());
    ASSERT_FALSE(cfg_bool);
    ASSERT_TRUE(config::set_config("cfg_bool", "true").ok());
    ASSERT_TRUE(cfg_bool);

    // double
    ASSERT_EQ(cfg_double, 123.456);
    ASSERT_TRUE(config::set_config("cfg_double", "654.321").ok());
    ASSERT_EQ(cfg_double, 654.321);
    ASSERT_TRUE(config::rollback_config("cfg_double").ok());
    ASSERT_EQ(cfg_double, 123.456);
    ASSERT_TRUE(config::set_config("cfg_double", "654.321").ok());
    ASSERT_EQ(cfg_double, 654.321);

    // int16
    ASSERT_EQ(cfg_int16_t, 2561);
    ASSERT_TRUE(config::set_config("cfg_int16_t", "2562").ok());
    ASSERT_EQ(cfg_int16_t, 2562);
    ASSERT_TRUE(config::rollback_config("cfg_int16_t").ok());
    ASSERT_EQ(cfg_int16_t, 2561);

    // int32
    ASSERT_EQ(cfg_int32_t, 65536123);
    ASSERT_TRUE(config::set_config("cfg_int32_t", "65536124").ok());
    ASSERT_EQ(cfg_int32_t, 65536124);
    ASSERT_TRUE(config::rollback_config("cfg_int32_t").ok());
    ASSERT_EQ(cfg_int32_t, 65536123);
    ASSERT_TRUE(config::set_config("cfg_int32_t", "65536124").ok());
    ASSERT_EQ(cfg_int32_t, 65536124);

    // int64
    ASSERT_EQ(cfg_int64_t, 4294967296123);
    ASSERT_TRUE(config::set_config("cfg_int64_t", "4294967296124").ok());
    ASSERT_EQ(cfg_int64_t, 4294967296124);
    ASSERT_TRUE(config::rollback_config("cfg_int64_t").ok());
    ASSERT_EQ(cfg_int64_t, 4294967296123);

    // string
    ASSERT_EQ(cfg_std_string_mutable.value(), "starrocks_config_test_string_mutable");
    ASSERT_TRUE(config::set_config("cfg_std_string_mutable", "hello SR").ok());
    ASSERT_EQ(cfg_std_string_mutable.value(), "hello SR");
    ASSERT_TRUE(config::rollback_config("cfg_std_string_mutable").ok());
    ASSERT_EQ(cfg_std_string_mutable.value(), "starrocks_config_test_string_mutable");

    // not exist
    Status s = config::set_config("cfg_not_exist", "123");
    ASSERT_TRUE(s.is_not_found()) << s;

    // immutable
    ASSERT_TRUE(cfg_bool_immutable);
    s = config::set_config("cfg_bool_immutable", "false");
    ASSERT_TRUE(s.is_not_supported()) << s;
    ASSERT_TRUE(cfg_bool_immutable);

    // convert error
    s = config::set_config("cfg_bool", "falseeee");
    ASSERT_TRUE(s.is_invalid_argument()) << s;
    ASSERT_TRUE(cfg_bool);

    s = config::set_config("cfg_double", "");
    ASSERT_TRUE(s.is_invalid_argument()) << s;
    ASSERT_EQ(cfg_double, 654.321);

    // convert error
    s = config::set_config("cfg_int32_t", "4294967296124");
    ASSERT_TRUE(s.is_invalid_argument()) << s;
    ASSERT_EQ(cfg_int32_t, 65536124);

    // not support
    s = config::set_config("cfg_std_string", "test");
    ASSERT_TRUE(s.is_not_supported()) << s;
    ASSERT_EQ(cfg_std_string, "starrocks_config_test_string");
}

TEST_F(ConfigTest, test_config_update_registry_not_ready) {
    CONF_mInt32(config_update_registry_not_ready, "10");
    ASSERT_TRUE(config::init(nullptr));

    auto* registry = ConfigUpdateRegistry::instance();
    registry->TEST_reset();
    ASSERT_TRUE(registry->update_config("config_update_registry_not_ready", "20").ok());
    ASSERT_EQ(10, config_update_registry_not_ready);
}

TEST_F(ConfigTest, test_config_update_registry_set_config) {
    CONF_mInt32(config_update_registry_set_config, "10");
    ASSERT_TRUE(config::init(nullptr));

    auto* registry = ConfigUpdateRegistry::instance();
    registry->TEST_reset();
    registry->set_ready();
    ASSERT_TRUE(registry->update_config("config_update_registry_set_config", "20").ok());
    ASSERT_EQ(20, config_update_registry_set_config);
}

TEST_F(ConfigTest, test_config_update_registry_callback) {
    CONF_mInt32(config_update_registry_callback, "10");
    ASSERT_TRUE(config::init(nullptr));

    auto* registry = ConfigUpdateRegistry::instance();
    registry->TEST_reset();
    bool called = false;
    registry->register_callback("config_update_registry_callback", [&]() {
        called = true;
        return Status::OK();
    });
    registry->set_ready();

    ASSERT_TRUE(registry->update_config("config_update_registry_callback", "20").ok());
    ASSERT_TRUE(called);
    ASSERT_EQ(20, config_update_registry_callback);
}

TEST_F(ConfigTest, test_config_update_registry_callback_failure_rolls_back) {
    CONF_mInt32(config_update_registry_rollback, "10");
    ASSERT_TRUE(config::init(nullptr));

    auto* registry = ConfigUpdateRegistry::instance();
    registry->TEST_reset();
    registry->register_callback("config_update_registry_rollback",
                                [&]() { return Status::InternalError("callback failed"); });
    registry->set_ready();

    auto st = registry->update_config("config_update_registry_rollback", "20");
    ASSERT_TRUE(st.is_internal_error()) << st;
    ASSERT_EQ(10, config_update_registry_rollback);
}

TEST_F(ConfigTest, test_config_update_registry_duplicate_callback_first_wins) {
    CONF_mInt32(config_update_registry_duplicate, "10");
    ASSERT_TRUE(config::init(nullptr));

    auto* registry = ConfigUpdateRegistry::instance();
    registry->TEST_reset();
    int called = 0;
    registry->register_callback("config_update_registry_duplicate", [&]() {
        called = 1;
        return Status::OK();
    });
    registry->register_callback("config_update_registry_duplicate", [&]() {
        called = 2;
        return Status::OK();
    });
    registry->set_ready();

    ASSERT_TRUE(registry->update_config("config_update_registry_duplicate", "20").ok());
    ASSERT_EQ(1, called);
    ASSERT_EQ(20, config_update_registry_duplicate);
}

// Updates are serialized from setting the value to the end of the callback: a second update of the same config waits,
// so a callback sees the value it was called for and a rollback restores the value before it.
TEST_F(ConfigTest, test_config_update_registry_serializes_updates) {
    CONF_mInt32(config_update_registry_serial, "10");
    ASSERT_TRUE(config::init(nullptr));

    auto* registry = ConfigUpdateRegistry::instance();
    registry->TEST_reset();
    std::promise<void> entered;
    std::promise<void> release;
    auto released = release.get_future().share();
    std::atomic<int> calls{0};
    std::atomic<int> seen_by_first{0};
    registry->register_callback("config_update_registry_serial", [&]() {
        if (calls++ == 0) {
            entered.set_value();
            released.wait();
            seen_by_first = config_update_registry_serial;
            return Status::InternalError("first update refused");
        }
        return Status::OK();
    });
    registry->set_ready();

    std::thread first(
            [&] { EXPECT_TRUE(registry->update_config("config_update_registry_serial", "20").is_internal_error()); });
    entered.get_future().wait();
    std::thread second([&] { EXPECT_TRUE(registry->update_config("config_update_registry_serial", "30").ok()); });
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    // The second update has not set its value while the first one's callback runs.
    EXPECT_EQ(20, config_update_registry_serial);
    release.set_value();
    first.join();
    second.join();
    EXPECT_EQ(20, seen_by_first.load());
    // The first update was rolled back to 10 before the second one set 30.
    EXPECT_EQ(30, config_update_registry_serial);
    EXPECT_EQ(2, calls.load());
    registry->TEST_reset();
}

TEST_F(ConfigTest, test_read_write_mutable_string_concurrently) {
    CONF_mString(config_test_mstring, "default");

    ASSERT_TRUE(config::init(nullptr));

    EXPECT_EQ("default", config_test_mstring.value());

    std::vector<std::thread> threads;
    threads.reserve(5);
    for (int i = 0; i < 5; i++) {
        threads.emplace_back([&, id = i]() {
            if (id < 2) { // writer
                for (int j = 0; j < 200; j++) {
                    auto st = set_config("config_test_mstring", std::to_string(id));
                    ASSERT_TRUE(st.ok()) << st;
                }
            } else { // reader
                auto prev_val = config_test_mstring.value();
                for (int j = 0; j < 1000; j++) {
                    std::string val = config_test_mstring.value();
                    if (val != "default" && val != "0" && val != "1") {
                        GTEST_FAIL() << val;
                    } else if (val != prev_val) {
                        LOG(INFO) << "config value changed to " << val;
                        prev_val = std::move(val);
                    }
                }
            }
        });
    }
    for (auto& t : threads) {
        t.join();
    }
}

TEST_F(ConfigTest, test_alias01) {
    CONF_mInt16(cfg_int32, "8000");
    CONF_Alias(cfg_int32, cfg_int32_alias);

    std::stringstream ss;
    ss << R"DEL(
        cfg_int32_alias = 8080
       )DEL";

    EXPECT_TRUE(config::init(ss));
    EXPECT_EQ(8080, cfg_int32);
}

TEST_F(ConfigTest, test_alias02) {
    CONF_mInt16(cfg_int32, "8000");
    CONF_Alias(cfg_int32, cfg_int32_alias);

    std::stringstream ss;
    ss << R"DEL(
        cfg_int32_alias = 8080
        cfg_int32 = 8001
       )DEL";

    EXPECT_TRUE(config::init(ss));
    EXPECT_EQ(8001, cfg_int32);
}

TEST_F(ConfigTest, test_alias03) {
    CONF_mInt16(cfg_int32, "8000");
    CONF_Alias(cfg_int32, cfg_int32_alias1);
    CONF_Alias(cfg_int32, cfg_int32_alias2);

    std::stringstream ss;
    ss << R"DEL(
        cfg_int32_alias1 = 8080
        cfg_int32_alias2 = 8090
       )DEL";

    EXPECT_TRUE(config::init(ss));
    EXPECT_EQ(8090, cfg_int32);

    find_conf_and_check_value("cfg_int32", 1, "8090");
    find_conf_and_check_value("cfg_int32_alias1", 1, "8090");
    find_conf_and_check_value("cfg_int32_alias2", 1, "8090");
}

void ConfigTest::find_conf_and_check_value(const std::string& name, int64_t count, const std::string& value) {
    auto configs = config::list_configs();
    int64_t find_count = 0;
    for (const auto& config : configs) {
        if (config.name == name) {
            ASSERT_EQ(config.value, value);
            find_count++;
        }
    }
    ASSERT_EQ(count, find_count);
}

TEST_F(ConfigTest, test_alias04) {
    CONF_mInt16(cfg_int32, "8000");
    CONF_Alias(cfg_int32, cfg_int32_alias1);
    CONF_Alias(cfg_int32, cfg_int32_alias2);

    // Different assgnment order from test_alias03
    std::stringstream ss;
    ss << R"DEL(
        cfg_int32_alias2 = 8090
        cfg_int32_alias1 = 8080
       )DEL";

    EXPECT_TRUE(config::init(ss));
    EXPECT_EQ(8080, cfg_int32);
}

} // namespace starrocks
