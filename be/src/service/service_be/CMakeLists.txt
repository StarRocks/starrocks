# Copyright 2021-present StarRocks, Inc. All rights reserved.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

set(LIBRARY_OUTPUT_PATH "${BUILD_DIR}/src/service_be")

# where to put generated binaries
set(EXECUTABLE_OUTPUT_PATH "${BUILD_DIR}/src/service_be")

set(SERVICE_BE_FILES
    backend_service.cpp
    config_update_hooks.cpp
    http_auth_response.cpp
    http_service.cpp
    internal_service.cpp
    node_workload_sources.cpp
    starrocks_be.cpp
    arrow_flight_sql_service.cpp
    arrow_flight_auth_server_middleware.cpp
    arrow_flight_call_header_utils.cpp
)

if (NOT APPLE)
    list(APPEND SERVICE_BE_FILES lake_service.cpp)
endif()

ADD_BE_LIB(ServiceBE
    ${SERVICE_BE_FILES}
)
