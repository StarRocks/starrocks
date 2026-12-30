#!/bin/bash
# Copyright 2021-present StarRocks, Inc. All rights reserved.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     https:#www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

#####################################################
# Download url, filename and unpacked filename
# of CentOS 7 (glibc 2.17..2.33) prebuilt thirdparties
# for x86_64.
#####################################################

# Lance native SDK (CentOS 7 prebuilt, glibc >= 2.17).
LANCE_DOWNLOAD="https://github.com/StarRocks/starrocks-thirdparties/releases/download/lance-ffi-0.1.2/lance-ffi-0.1.2-centos7-x86_64.tar.gz"
LANCE_NAME="lance-ffi-0.1.2-centos7-x86_64.tar.gz"
LANCE_SOURCE="lance-ffi-0.1.2-centos7-x86_64"
LANCE_MD5SUM="1a5a5123cefd0730378481c5e57d7cc1"
LANCE_SHA256="381a217c5252a15ab47bef503e6a709618f4e2ce2340bfa1f23ebed5084d1692"

# Apache Paimon C++ SDK (CentOS 7 prebuilt, glibc >= 2.17, without Lumina).
PAIMON_CPP_DOWNLOAD="https://github.com/StarRocks/starrocks-thirdparties/releases/download/paimon-cpp-0.4.0/paimon-cpp-0.4.0-centos7-x86_64.tar.gz"
PAIMON_CPP_NAME="paimon-cpp-0.4.0-centos7-x86_64.tar.gz"
PAIMON_CPP_SOURCE="paimon-cpp-0.4.0-centos7-x86_64"
PAIMON_CPP_MD5SUM="d287d8f8b7a9da8f7a268ae43e536f80"
PAIMON_CPP_SHA256="cd35c4b8da46c3eef2567f4e79d34780e7549040997112547772af210e828be9"
