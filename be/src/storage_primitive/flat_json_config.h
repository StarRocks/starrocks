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

#include <gen_cpp/olap_file.pb.h>

#include <sstream>

#include "gen_cpp/Descriptors_types.h"

namespace starrocks {
class FlatJsonConfig {
public:
    // Constructor
    FlatJsonConfig();

    // Constructor with parameters
    FlatJsonConfig(bool enable, double nullFactor, double sparsityFactor, int maxColumnMax)
            : _flat_json_enable(enable),
              _flat_json_null_factor(nullFactor),
              _flat_json_sparsity_factor(sparsityFactor),
              _flat_json_max_column_max(maxColumnMax) {}

    // Getters and Setters
    bool is_flat_json_enabled() const { return _flat_json_enable; }
    void set_flat_json_enabled(bool enable) { _flat_json_enable = enable; }

    double get_flat_json_null_factor() const { return _flat_json_null_factor; }
    void set_flat_json_null_factor(double factor) { _flat_json_null_factor = factor; }

    double get_flat_json_sparsity_factor() const { return _flat_json_sparsity_factor; }
    void set_flat_json_sparsity_factor(double factor) { _flat_json_sparsity_factor = factor; }

    int get_flat_json_max_column_max() const { return _flat_json_max_column_max; }
    void set_flat_json_max_column_max(int max) { _flat_json_max_column_max = max; }

    int64_t get_flat_json_config_version() const { return _flat_json_config_version; }
    void set_flat_json_config_version(int64_t version) { _flat_json_config_version = version; }

    // flat_json.zero.null.slots: whether the value slots of the NULL rows of flat JSON sub-columns are written as zero
    // wherever they hold anything else. Off unless the table turns it on.
    bool zero_null_slots() const { return _zero_null_slots; }
    void set_zero_null_slots(bool zero_null_slots) { _zero_null_slots = zero_null_slots; }

    void to_pb(FlatJsonConfigPB* flat_json_config_pb) {
        flat_json_config_pb->set_flat_json_enable(_flat_json_enable);
        flat_json_config_pb->set_flat_json_null_factor(_flat_json_null_factor);
        flat_json_config_pb->set_flat_json_sparsity_factor(_flat_json_sparsity_factor);
        flat_json_config_pb->set_flat_json_max_column_max(_flat_json_max_column_max);
        flat_json_config_pb->set_version(_flat_json_config_version);
        // Written only when on: a config left at the default then serializes exactly as one written before the
        // field existed, and tablet merge, which compares the bytes, sees the two as the same config. Cleared when
        // off, so a message that held true does not keep it.
        if (_zero_null_slots) {
            flat_json_config_pb->set_zero_null_slots(true);
        } else {
            flat_json_config_pb->clear_zero_null_slots();
        }
    }

    // Update function using another FlatJsonConfig
    void update(const FlatJsonConfig& config) {
        update(config.is_flat_json_enabled(), config.get_flat_json_null_factor(),
               config.get_flat_json_sparsity_factor(), config.get_flat_json_max_column_max());
        _flat_json_config_version = config.get_flat_json_config_version();
        _zero_null_slots = config.zero_null_slots();
    }

    void update(const TFlatJsonConfig& config) {
        update(config.flat_json_enable, config.flat_json_null_factor, config.flat_json_sparsity_factor,
               config.flat_json_column_max);
        _flat_json_config_version = config.__isset.version ? config.version : 0;
        _zero_null_slots = config.__isset.zero_null_slots && config.zero_null_slots;
    }

    void update(const FlatJsonConfigPB& flat_json_config_pb) {
        update(flat_json_config_pb.flat_json_enable(), flat_json_config_pb.flat_json_null_factor(),
               flat_json_config_pb.flat_json_sparsity_factor(), flat_json_config_pb.flat_json_max_column_max());
        _flat_json_config_version = flat_json_config_pb.has_version() ? flat_json_config_pb.version() : 0;
        _zero_null_slots = flat_json_config_pb.has_zero_null_slots() && flat_json_config_pb.zero_null_slots();
    }

    // Copy Assignment
    FlatJsonConfig& operator=(const FlatJsonConfig& other) {
        if (this != &other) {
            _flat_json_enable = other._flat_json_enable;
            _flat_json_null_factor = other._flat_json_null_factor;
            _flat_json_sparsity_factor = other._flat_json_sparsity_factor;
            _flat_json_max_column_max = other._flat_json_max_column_max;
            _flat_json_config_version = other._flat_json_config_version;
            _zero_null_slots = other._zero_null_slots;
        }
        return *this;
    }

    // Update function using four parameters
    void update(bool enable, double nullFactor, double sparsityFactor, int maxColumnMax) {
        _flat_json_enable = enable;
        _flat_json_null_factor = nullFactor;
        _flat_json_sparsity_factor = sparsityFactor;
        _flat_json_max_column_max = maxColumnMax;
    }

    std::string to_string() const {
        std::ostringstream oss;
        oss << "FlatJsonConfig{";
        oss << "flat_json_enable=" << (_flat_json_enable ? "true" : "false") << ", ";
        oss << "flat_json_null_factor=" << _flat_json_null_factor << ", ";
        oss << "flat_json_sparsity_factor=" << _flat_json_sparsity_factor << ", ";
        oss << "flat_json_max_column_max=" << _flat_json_max_column_max << ", ";
        oss << "version=" << _flat_json_config_version << ", ";
        oss << "zero_null_slots=" << (_zero_null_slots ? "true" : "false");
        oss << "}";
        return oss.str();
    }

private:
    bool _flat_json_enable = false;
    double _flat_json_null_factor = 0;
    double _flat_json_sparsity_factor = 0;
    int _flat_json_max_column_max = 0;
    int64_t _flat_json_config_version = 0;
    bool _zero_null_slots = false;
};
} // namespace starrocks
