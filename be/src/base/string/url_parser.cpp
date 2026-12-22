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

// This file is based on code available under the Apache license here:
//   https://github.com/apache/incubator-doris/blob/master/be/src/util/url_parser.cpp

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

#include "base/string/url_parser.h"

#include <string_view>

#include "base/string/string_search.hpp"
#include "base/string/trim.h"

namespace starrocks {

const Slice UrlParser::_s_url_authority(const_cast<char*>("AUTHORITY"), 9);
const Slice UrlParser::_s_url_file(const_cast<char*>("FILE"), 4);
const Slice UrlParser::_s_url_host(const_cast<char*>("HOST"), 4);
const Slice UrlParser::_s_url_path(const_cast<char*>("PATH"), 4);
const Slice UrlParser::_s_url_protocol(const_cast<char*>("PROTOCOL"), 8);
const Slice UrlParser::_s_url_query(const_cast<char*>("QUERY"), 5);
const Slice UrlParser::_s_url_ref(const_cast<char*>("REF"), 3);
const Slice UrlParser::_s_url_userinfo(const_cast<char*>("USERINFO"), 8);
const Slice UrlParser::_s_protocol(const_cast<char*>("://"), 3);
const Slice UrlParser::_s_at(const_cast<char*>("@"), 1);
const Slice UrlParser::_s_slash(const_cast<char*>("/"), 1);
const Slice UrlParser::_s_colon(const_cast<char*>(":"), 1);
const Slice UrlParser::_s_question(const_cast<char*>("?"), 1);
const Slice UrlParser::_s_hash(const_cast<char*>("#"), 1);
const StringSearch UrlParser::_s_protocol_search(&_s_protocol);
const StringSearch UrlParser::_s_at_search(&_s_at);
const StringSearch UrlParser::_s_slash_search(&_s_slash);
const StringSearch UrlParser::_s_colon_search(&_s_colon);
const StringSearch UrlParser::_s_question_search(&_s_question);
const StringSearch UrlParser::_s_hash_search(&_s_hash);

UrlParser::ParseStatus UrlParser::parse_url(const Slice& url, UrlPart part, Slice* result) {
    result->data = nullptr;
    result->size = 0;
    // Remove leading and trailing spaces.
    std::string_view url_view = url;
    Slice trimmed_url = trim_spaces(url_view);

    std::string_view protocol_end;

    // All parts require checking for the _s_protocol.
    bool is_relative = false;
    int32_t protocol_pos = _s_protocol_search.search(trimmed_url);
    if (protocol_pos < 0) {
        protocol_pos = 0;
        protocol_end = trimmed_url;
        is_relative = true;
    } else {
        // Positioned to first char after '://'.
        protocol_end = std::string_view(trimmed_url).substr(protocol_pos + _s_protocol.size);
    }

    // Split off the fragment first and then the query, so that a delimiter is never matched inside a component
    // it does not belong to. The fragment starts at the first '#' and may contain '?', '/', '@' and ':'. The query
    // starts at the first '?' before the fragment and may contain '/', '@' and ':'.
    int32_t hash_pos = _s_hash_search.search(protocol_end);
    auto without_ref = protocol_end.substr(0, hash_pos);
    int32_t question_pos = _s_question_search.search(without_ref);
    // [authority][path]
    auto authority_and_path = without_ref.substr(0, question_pos);
    int32_t path_pos = is_relative ? 0 : _s_slash_search.search(authority_and_path);
    // Meaningless if is_relative is true.
    auto authority = authority_and_path.substr(0, path_pos);

    switch (part) {
    case AUTHORITY: {
        if (is_relative) return ParseStatus::NOT_FOUND;
        *result = authority;
        return ParseStatus::OK;
    }

    case FILE: {
        // The path followed by the query. The path is empty in URLs like http://example.com?dir=/etc.
        *result = without_ref.substr(path_pos < 0 ? authority_and_path.size() : path_pos);
        return ParseStatus::OK;
    }

    case PATH: {
        // Return empty string if there is no path. This is what Hive does.
        *result = path_pos < 0 ? Slice() : Slice(authority_and_path.substr(path_pos));
        return ParseStatus::OK;
    }

    case HOST: {
        if (is_relative) return ParseStatus::NOT_FOUND;
        // Find '@'.
        int32_t start_pos = _s_at_search.search(authority);

        if (start_pos < 0) {
            // No '@' was found, i.e., no user:pass info was given, start after _s_protocol.
            start_pos = 0;
        } else {
            // Skip '@'.
            start_pos += _s_at.size;
        }
        auto host_start = authority.substr(start_pos);
        // Find ':' to strip out port.
        int32_t end_pos = _s_colon_search.search(host_start);

        *result = host_start.substr(0, end_pos);
        return ParseStatus::OK;
    }

    case PROTOCOL: {
        if (is_relative) return ParseStatus::NOT_FOUND;
        *result = std::string_view(trimmed_url).substr(0, protocol_pos);
        return ParseStatus::OK;
    }

    case QUERY: {
        if (question_pos < 0) {
            // Indicate no query was found.
            return ParseStatus::NOT_FOUND;
        }

        *result = without_ref.substr(question_pos + _s_question.size);
        return ParseStatus::OK;
    }

    case REF: {
        if (hash_pos < 0) {
            // Indicate no ref was given.
            return ParseStatus::NOT_FOUND;
        }

        *result = protocol_end.substr(hash_pos + _s_hash.size);
        return ParseStatus::OK;
    }

    case USERINFO: {
        if (is_relative) return ParseStatus::NOT_FOUND;
        // Find '@'.
        int32_t end_pos = _s_at_search.search(authority);

        if (end_pos < 0) {
            // Indicate no user and pass were given.
            return ParseStatus::NOT_FOUND;
        }

        *result = authority.substr(0, end_pos);
        return ParseStatus::OK;
    }

    case INVALID:
        return ParseStatus::INVALID;
    }

    return ParseStatus::INVALID;
}

UrlParser::UrlPart UrlParser::get_url_part(const Slice& part) {
    // Quick filter on requested URL part, based on first character.
    // Hive requires the requested URL part to be all upper case.
    if (part.size <= 0) {
        return INVALID;
    }

    switch (part.data[0]) {
    case 'A': {
        if (part != (_s_url_authority)) {
            return INVALID;
        }

        return AUTHORITY;
    }

    case 'F': {
        if (part != _s_url_file) {
            return INVALID;
        }

        return FILE;
    }

    case 'H': {
        if (part != _s_url_host) {
            return INVALID;
        }

        return HOST;
    }

    case 'P': {
        if (part == _s_url_path) {
            return PATH;
        } else if (part == _s_url_protocol) {
            return PROTOCOL;
        } else {
            return INVALID;
        }
    }

    case 'Q': {
        if (part != _s_url_query) {
            return INVALID;
        }

        return QUERY;
    }

    case 'R': {
        if (part != _s_url_ref) {
            return INVALID;
        }

        return REF;
    }

    case 'U': {
        if (part != _s_url_userinfo) {
            return INVALID;
        }

        return USERINFO;
    }

    default:
        return INVALID;
    }
}

} // namespace starrocks
