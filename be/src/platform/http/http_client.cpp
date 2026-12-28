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

#include "platform/http/http_client.h"

#include <utility>

namespace starrocks {

HttpClient::HttpClient() = default;

HttpClient::~HttpClient() {
    if (_curl != nullptr) {
        curl_easy_cleanup(_curl);
        _curl = nullptr;
    }
    if (_header_list != nullptr) {
        curl_slist_free_all(_header_list);
        _header_list = nullptr;
    }
    if (_resolve_list != nullptr) {
        curl_slist_free_all(_resolve_list);
        _resolve_list = nullptr;
    }
}

Status HttpClient::init(const std::string& url) {
    if (_curl == nullptr) {
        _curl = curl_easy_init();
        if (_curl == nullptr) {
            return Status::InternalError("fail to initialize curl");
        }
    } else {
        curl_easy_reset(_curl);
    }

    // curl_easy_reset() above already removed the progress callback from the handle
    _cancel_checker = nullptr;
    _cancelled_by_checker = false;

    _headers.clear();
    if (_header_list != nullptr) {
        curl_slist_free_all(_header_list);
        _header_list = nullptr;
    }
    if (_resolve_list != nullptr) {
        curl_slist_free_all(_resolve_list);
        _resolve_list = nullptr;
    }
    // set error_buf
    _error_buf[0] = 0;
    auto code = curl_easy_setopt(_curl, CURLOPT_ERRORBUFFER, _error_buf);
    if (code != CURLE_OK) {
        LOG(WARNING) << "fail to set CURLOPT_ERRORBUFFER, msg=" << _to_errmsg(code);
        return Status::InternalError("fail to set error buffer");
    }
    // forbid signals
    code = curl_easy_setopt(_curl, CURLOPT_NOSIGNAL, 1L);
    if (code != CURLE_OK) {
        LOG(WARNING) << "fail to set CURLOPT_NOSIGNAL, msg=" << _to_errmsg(code);
        return Status::InternalError("fail to set CURLOPT_NOSIGNAL");
    }
    // set fail on error
    code = curl_easy_setopt(_curl, CURLOPT_FAILONERROR, 1L);
    if (code != CURLE_OK) {
        LOG(WARNING) << "fail to set CURLOPT_FAILONERROR, msg=" << _to_errmsg(code);
        return Status::InternalError("fail to set CURLOPT_FAILONERROR");
    }
    // Enable automatic redirect following by default
    // Note: For SSRF-sensitive use cases (like http_request() function),
    // call set_follow_redirects(false) after init() to disable this
    code = curl_easy_setopt(_curl, CURLOPT_FOLLOWLOCATION, 1L);
    if (code != CURLE_OK) {
        LOG(WARNING) << "fail to set CURLOPT_FOLLOWLOCATION, msg=" << _to_errmsg(code);
        return Status::InternalError("fail to set CURLOPT_FOLLOWLOCATION");
    }
    // Limit maximum number of redirects to prevent infinite loops
    code = curl_easy_setopt(_curl, CURLOPT_MAXREDIRS, 20);
    if (code != CURLE_OK) {
        LOG(WARNING) << "fail to set CURLOPT_MAXREDIRS, msg=" << _to_errmsg(code);
        return Status::InternalError("fail to set CURLOPT_MAXREDIRS");
    }

    curl_write_callback callback = [](char* buffer, size_t size, size_t nmemb, void* param) {
        auto* client = (HttpClient*)param;
        return client->on_response_data(buffer, size * nmemb);
    };

    // set callback function
    code = curl_easy_setopt(_curl, CURLOPT_WRITEFUNCTION, callback);
    if (code != CURLE_OK) {
        LOG(WARNING) << "fail to set CURLOPT_WRITEFUNCTION, msg=" << _to_errmsg(code);
        return Status::InternalError("fail to set CURLOPT_WRITEFUNCTION");
    }
    code = curl_easy_setopt(_curl, CURLOPT_WRITEDATA, (void*)this);
    if (code != CURLE_OK) {
        LOG(WARNING) << "fail to set CURLOPT_WRITEDATA, msg=" << _to_errmsg(code);
        return Status::InternalError("fail to set CURLOPT_WRITEDATA");
    }
    // set url
    code = curl_easy_setopt(_curl, CURLOPT_URL, url.c_str());
    if (code != CURLE_OK) {
        LOG(WARNING) << "failed to set CURLOPT_URL, errmsg=" << _to_errmsg(code);
        return Status::InternalError("fail to set CURLOPT_URL");
    }

    // set NoProxy, otherwise elasticsearch may hang when the host enables HTTP_PROXY/HTTPS_PROXY
    code = curl_easy_setopt(_curl, CURLOPT_NOPROXY, "*");
    if (code != CURLE_OK) {
        LOG(WARNING) << "failed to set CURLOPT_NOPROXY, errmsg=" << _to_errmsg(code);
        return Status::InternalError("fail to set CURLOPT_NOPROXY");
    }

    return Status::OK();
}

void HttpClient::set_method(HttpMethod method) {
    switch (method) {
    case GET:
        curl_easy_setopt(_curl, CURLOPT_HTTPGET, 1L);
        return;
    case PUT:
        // Only override the method string. CURLOPT_UPLOAD must not be used here: it makes libcurl read
        // the body from a read callback, which this client never installs (the default reads stdin), and
        // it is overridden by CURLOPT_POSTFIELDS, so set_method(PUT) followed by set_payload() was sent
        // as POST. With CURLOPT_CUSTOMREQUEST the body set by set_payload() is sent with a PUT request,
        // regardless of the order of the two calls.
        curl_easy_setopt(_curl, CURLOPT_CUSTOMREQUEST, "PUT");
        return;
    case POST:
        curl_easy_setopt(_curl, CURLOPT_POST, 1L);
        return;
    case DELETE:
        curl_easy_setopt(_curl, CURLOPT_CUSTOMREQUEST, "DELETE");
        return;
    case HEAD:
        curl_easy_setopt(_curl, CURLOPT_NOBODY, 1L);
        return;
    case OPTIONS:
        curl_easy_setopt(_curl, CURLOPT_CUSTOMREQUEST, "OPTIONS");
        return;
    default:
        return;
    }
}

void HttpClient::set_header(const std::string& key, const std::string& value) {
    _headers.insert_or_assign(key, value);
    _apply_headers();
}

void HttpClient::set_headers(const std::unordered_map<std::string, std::string>& headers) {
    for (const auto& header : headers) {
        _headers[header.first] = header.second;
    }
    _apply_headers();
}

void HttpClient::clear_headers() {
    _headers.clear();
    if (_header_list != nullptr) {
        curl_slist_free_all(_header_list);
        _header_list = nullptr;
    }
    curl_easy_setopt(_curl, CURLOPT_HTTPHEADER, _header_list);
}

void HttpClient::_apply_headers() {
    // Clear the existing header list
    if (_header_list) {
        curl_slist_free_all(_header_list);
        _header_list = nullptr;
    }

    // Append each header from the map
    for (const auto& header : _headers) {
        std::string header_entry = header.first + ": " + header.second;
        _header_list = curl_slist_append(_header_list, header_entry.c_str());
    }

    // Apply the new header list
    curl_easy_setopt(_curl, CURLOPT_HTTPHEADER, _header_list);
}

size_t HttpClient::on_response_data(const void* data, size_t length) {
    if (*_callback != nullptr) {
        bool is_continue = (*_callback)(data, length);
        if (!is_continue) {
            return -1;
        }
    }
    return length;
}

// Status HttpClient::execute_post_request(const std::string& post_data, const std::function<bool(const void* data, size_t length)>& callback = {}) {
//     _callback = &callback;
//     set_post_body(post_data);
//     return execute(callback);
// }

Status HttpClient::execute_post_request(const std::string& payload, std::string* response) {
    set_method(POST);
    set_payload(payload);
    return execute(response);
}

Status HttpClient::execute_delete_request(const std::string& payload, std::string* response) {
    set_method(DELETE);
    set_payload(payload);
    return execute(response);
}

void HttpClient::set_cancel_checker(std::function<bool()> checker) {
    _cancel_checker = std::move(checker);
    _cancelled_by_checker = false;
    if (_cancel_checker) {
        curl_easy_setopt(_curl, CURLOPT_XFERINFOFUNCTION, &HttpClient::_on_progress);
        curl_easy_setopt(_curl, CURLOPT_XFERINFODATA, this);
        curl_easy_setopt(_curl, CURLOPT_NOPROGRESS, 0L);
    } else {
        curl_easy_setopt(_curl, CURLOPT_NOPROGRESS, 1L);
    }
}

int HttpClient::_on_progress(void* context, curl_off_t, curl_off_t, curl_off_t, curl_off_t) {
    auto* client = static_cast<HttpClient*>(context);
    if (client->_cancel_checker && client->_cancel_checker()) {
        client->_cancelled_by_checker = true;
        return 1; // abort the transfer: curl_easy_perform() returns CURLE_ABORTED_BY_CALLBACK
    }
    return 0;
}

Status HttpClient::execute(const std::function<bool(const void* data, size_t length)>& callback) {
    _callback = &callback;
    _cancelled_by_checker = false;
    auto code = curl_easy_perform(_curl);
    if (_cancelled_by_checker) {
        return Status::Cancelled("HTTP request cancelled");
    }
    if (code != CURLE_OK) {
        LOG(WARNING) << "fail to execute HTTP client, errmsg=" << _to_errmsg(code);
        return Status::InternalError(_to_errmsg(code));
    }
    return Status::OK();
}

Status HttpClient::download(const std::function<Status(const void* data, size_t length)>& callback,
                            int32_t min_speed_limit_kbps, int32_t min_speed_time_sec, int32_t max_speed_limit_kbps) {
    // set method to GET
    set_method(GET);

    curl_easy_setopt(_curl, CURLOPT_LOW_SPEED_LIMIT, min_speed_limit_kbps * 1024);
    curl_easy_setopt(_curl, CURLOPT_LOW_SPEED_TIME, min_speed_time_sec);
    curl_easy_setopt(_curl, CURLOPT_MAX_RECV_SPEED_LARGE, max_speed_limit_kbps * 1024);

    Status status;
    auto download_cb = [&callback, &status](const void* data, size_t length) {
        status = callback(data, length);
        if (!status.ok()) {
            LOG(WARNING) << "fail to download file, status: " << status;
            return false;
        }
        return true;
    };
    RETURN_IF_ERROR(execute(download_cb));
    return status;
}

Status HttpClient::execute(std::string* response) {
    auto callback = [response](const void* data, size_t length) {
        response->append((char*)data, length);
        return true;
    };
    return execute(callback);
}

const char* HttpClient::_to_errmsg(CURLcode code) {
    if (_error_buf[0] == 0) {
        return curl_easy_strerror(code);
    }
    return _error_buf;
}

void HttpClient::set_resolve_host(const std::string& resolve_entry) {
    // Pin DNS resolution to prevent DNS rebinding attacks
    // Format: "hostname:port:ip_address" (e.g., "example.com:443:93.184.216.34")
    // See: https://curl.se/libcurl/c/CURLOPT_RESOLVE.html

    // Free existing resolve list if any
    if (_resolve_list != nullptr) {
        curl_slist_free_all(_resolve_list);
        _resolve_list = nullptr;
    }

    // Add the resolve entry
    _resolve_list = curl_slist_append(_resolve_list, resolve_entry.c_str());

    // Apply to curl handle
    if (_curl != nullptr && _resolve_list != nullptr) {
        curl_easy_setopt(_curl, CURLOPT_RESOLVE, _resolve_list);
    }
}

Status HttpClient::execute_with_retry(int retry_times, int sleep_time,
                                      const std::function<Status(HttpClient*)>& callback) {
    Status status;
    for (int i = 0; i < retry_times; ++i) {
        HttpClient client;
        status = callback(&client);
        if (status.ok()) {
            return status;
        }
        sleep(sleep_time);
    }
    return status;
}

} // namespace starrocks
