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

#pragma once

#include <curl/curl.h>

#include <cstdio>
#include <functional>
#include <string>
#include <unordered_map>

#include "common/status.h"
#include "common/statusor.h"
#include "platform/http/http_headers.h"
#include "platform/http/http_method.h"

namespace starrocks {

// Helper class to access HTTP resource
class HttpClient {
public:
    HttpClient();
    ~HttpClient();
    // you can call this function to execute HTTP request with retry,
    // if callback return OK, this function will end and return OK.
    // This function will return FAIL if three are more than retry_times
    // that callback return FAIL.
    static Status execute_with_retry(int retry_times, int sleep_time,
                                     const std::function<Status(HttpClient*)>& callback);

    // this function must call before other function,
    // you can call this multiple times to reuse this object
    Status init(const std::string& url);

    void set_method(HttpMethod method);

    void set_basic_auth(const std::string& user, const std::string& passwd) {
        curl_easy_setopt(_curl, CURLOPT_HTTPAUTH, CURLAUTH_BASIC);
        curl_easy_setopt(_curl, CURLOPT_USERNAME, user.c_str());
        curl_easy_setopt(_curl, CURLOPT_PASSWORD, passwd.c_str());
    }

    // content_type such as "application/json"
    void set_content_type(const std::string& content_type) { set_header("Content-Type", content_type); }

    void set_payload(const std::string& post_body) {
        curl_easy_setopt(_curl, CURLOPT_POSTFIELDSIZE, (long)post_body.length());
        curl_easy_setopt(_curl, CURLOPT_COPYPOSTFIELDS, post_body.c_str());
    }

    // Set HTTP header
    void set_header(const std::string& key, const std::string& value);

    // Set multiple headers at once
    void set_headers(const std::unordered_map<std::string, std::string>& headers);

    // Clear all headers
    void clear_headers();

    std::string get_response_content_type() {
        char* ct = nullptr;
        auto code = curl_easy_getinfo(_curl, CURLINFO_CONTENT_TYPE, &ct);
        if (code == CURLE_OK && ct != nullptr) {
            return ct;
        }
        return {};
    }

    // Set the long gohead parameter to 1L to continue send authentication (user+password)
    // credentials when following locations, even when hostname changed.
    void set_unrestricted_auth(int gohead) { curl_easy_setopt(_curl, CURLOPT_UNRESTRICTED_AUTH, gohead); }

    void set_timeout_ms(int64_t timeout_ms) { curl_easy_setopt(_curl, CURLOPT_TIMEOUT_MS, timeout_ms); }

    void trust_all_ssl() {
        curl_easy_setopt(_curl, CURLOPT_SSL_VERIFYPEER, 0L);
        curl_easy_setopt(_curl, CURLOPT_SSL_VERIFYHOST, 0L);
    }

    // Pin DNS resolution to a specific IP address to prevent DNS rebinding attacks
    // Format: "hostname:port:ip_address" (e.g., "example.com:443:93.184.216.34")
    // This forces curl to use the specified IP for the given hostname, bypassing DNS resolution
    void set_resolve_host(const std::string& resolve_entry);

    // Control whether HTTP error status codes (4xx, 5xx) should cause curl to fail
    // When set to false, the response body will be returned even for HTTP errors
    void set_fail_on_error(bool fail) { curl_easy_setopt(_curl, CURLOPT_FAILONERROR, fail ? 1L : 0L); }

    // Override the HTTP method string without changing curl's transfer
    // semantics. Use this when you need PUT with an inline body via
    // set_payload() -- set_method(PUT) sets CURLOPT_UPLOAD which
    // conflicts with CURLOPT_POSTFIELDS used by set_payload().
    void set_custom_method(const char* method) { curl_easy_setopt(_curl, CURLOPT_CUSTOMREQUEST, method); }

    // Control whether to follow HTTP redirects (3xx responses)
    // Default is true (follow redirects). Set to false to disable redirect following,
    // which is important for SSRF protection in http_request() function.
    void set_follow_redirects(bool follow) { curl_easy_setopt(_curl, CURLOPT_FOLLOWLOCATION, follow ? 1L : 0L); }
    // Optional. When set, |checker| is polled while the request is in flight (libcurl calls it about
    // once per second while the transfer is idle and more often while data flows). If it returns
    // true the transfer is aborted and execute() returns Status::Cancelled. Call it after init();
    // the checker is dropped by the next init(). Requests that do not set a checker are unaffected.
    void set_cancel_checker(std::function<bool()> checker);

    // used to get content length
    int64_t get_content_length() const {
        // CURLINFO_CONTENT_LENGTH_DOWNLOAD is deprecated since v7.55.0
        // https://curl.se/libcurl/c/CURLINFO_CONTENT_LENGTH_DOWNLOAD.html
        curl_off_t cl = 0;
        curl_easy_getinfo(_curl, CURLINFO_CONTENT_LENGTH_DOWNLOAD_T, &cl);
        return cl;
    }

    long get_http_status() const {
        long code;
        curl_easy_getinfo(_curl, CURLINFO_RESPONSE_CODE, &code);
        return code;
    }

    // execute a head method
    Status head() {
        set_method(HEAD);
        return execute();
    }

    Status download(const std::function<Status(const void* data, size_t length)>& callback,
                    int32_t min_speed_limit_kbps, int32_t min_speed_time_sec, int32_t max_speed_limit_kbps);

    Status execute_post_request(const std::string& payload, std::string* response);

    Status execute_delete_request(const std::string& payload, std::string* response);

    // execute a simple method, and its response is saved in response argument
    Status execute(std::string* response);

    // execute remote call action
    Status execute(const std::function<bool(const void* data, size_t length)>& callback = {});

    size_t on_response_data(const void* data, size_t length);

private:
    const char* _to_errmsg(CURLcode code);

    // Apply all headers to curl
    void _apply_headers();

    static int _on_progress(void* context, curl_off_t dltotal, curl_off_t dlnow, curl_off_t ultotal, curl_off_t ulnow);

private:
    CURL* _curl = nullptr;
    using HttpCallback = std::function<bool(const void* data, size_t length)>;
    const HttpCallback* _callback = nullptr;
    char _error_buf[CURL_ERROR_SIZE];
    curl_slist* _header_list = nullptr;
    curl_slist* _resolve_list = nullptr; // For CURLOPT_RESOLVE (DNS pinning to prevent rebinding)
    std::function<bool()> _cancel_checker;
    bool _cancelled_by_checker = false;

    // Store headers for easy management
    std::unordered_map<std::string, std::string> _headers;
};

} // namespace starrocks
