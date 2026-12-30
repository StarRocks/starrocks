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
# for aarch64.
#####################################################

# Lance native SDK (CentOS 7 prebuilt, glibc >= 2.17).
LANCE_DOWNLOAD="https://github.com/StarRocks/starrocks-thirdparties/releases/download/lance-ffi-0.1.2/lance-ffi-0.1.2-centos7-aarch64.tar.gz"
LANCE_NAME="lance-ffi-0.1.2-centos7-aarch64.tar.gz"
LANCE_SOURCE="lance-ffi-0.1.2-centos7-aarch64"
LANCE_MD5SUM="73ba30f96353c04be46d3114336a3d44"
LANCE_SHA256="a8cb6ba72d6db5f24cb61a21cabc2b70bc85e72b7736a5a59d977a2d96f86e14"

# Apache Paimon C++ SDK (CentOS 7 prebuilt, glibc >= 2.17, without Lumina).
PAIMON_CPP_DOWNLOAD="https://github.com/StarRocks/starrocks-thirdparties/releases/download/paimon-cpp-0.4.0/paimon-cpp-0.4.0-centos7-aarch64.tar.gz"
PAIMON_CPP_NAME="paimon-cpp-0.4.0-centos7-aarch64.tar.gz"
PAIMON_CPP_SOURCE="paimon-cpp-0.4.0-centos7-aarch64"
PAIMON_CPP_MD5SUM="d46d10aa6d1089e7af7878b23da15606"
PAIMON_CPP_SHA256="c3925cb266ae6e6c6222801f76a4b5a99838318731727aa515c1642623212fea"
