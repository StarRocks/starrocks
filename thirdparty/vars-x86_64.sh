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
# Download url, filename and unpaced filename
# of all thirdparties
# 
# vars-${arch}.sh defines the thirdparties that are
# architecure-related.
#####################################################

# OPEN JDK
JDK_DOWNLOAD="https://github.com/adoptium/temurin17-binaries/releases/download/jdk-17.0.13%2B11/OpenJDK17U-jdk_x64_linux_hotspot_17.0.13_11.tar.gz"
JDK_NAME="OpenJDK17U-jdk_x64_linux_hotspot_17.0.13_11.tar.gz"
JDK_SOURCE="jdk-17.0.13+11"
JDK_MD5SUM="6876bb460fbcf6234778a62e1f3c4ae9"

# HYPERSCAN
HYPERSCAN_DOWNLOAD="https://github.com/intel/hyperscan/archive/v5.4.0.tar.gz"
HYPERSCAN_NAME="hyperscan-5.4.0.tar.gz"
HYPERSCAN_SOURCE="hyperscan-5.4.0"
HYPERSCAN_MD5SUM="65e08385038c24470a248f6ff2fa379b"

# jindosdk for Aliyun OSS
JINDOSDK_DOWNLOAD="https://cdn-thirdparty.starrocks.com/jindosdk-4.6.8-linux.tar.gz"
JINDOSDK_NAME="jindosdk-4.6.8-linux.tar.gz"
JINDOSDK_SOURCE="jindosdk-4.6.8-linux"
JINDOSDK_MD5SUM="5436e4fe39c4dfdc942e41821f1dd8a9"

# tenann
TENANN_DOWNLOAD="https://github.com/StarRocks/tenann/releases/download/v0.5.0-RELEASE/tenann-v0.5.0-RELEASE-x86_64.tar.gz"
TENANN_NAME="tenann-v0.5.0-RELEASE-x86_64.tar.gz"
TENANN_SOURCE="tenann-v0.5.0-RELEASE"
TENANN_MD5SUM="b4ac5be487dd136c4903fe5db1bbd11f"

# starcache
STARCACHE_DOWNLOAD="https://cdn-thirdparty.starrocks.com/starcache/v4.1.7/starcache-centos7_amd64.tar.gz"
STARCACHE_NAME="starcache.tar.gz"
STARCACHE_SOURCE="starcache"
STARCACHE_MD5SUM="c871742b1aa4e0d0fe3c8a06a3f20632"

# pprof
PPROF_DOWNLOAD="https://github.com/StarRocks/pprof/releases/download/release%2F20261217/pprof-linux-amd64"
PPROF_NAME="pprof"
PPROF_SOURCE="pprof"
<<<<<<< HEAD
PPROF_MD5SUM="3a5d99f3efe82a2a1e83824701888ed4"
=======
PPROF_MD5SUM="35064a4d48c2b248a542e0cb860df0ae"

# Lance native SDK (independently built and tested).
LANCE_DOWNLOAD="https://github.com/StarRocks/starrocks-thirdparties/releases/download/lance-ffi-0.1.2/lance-ffi-0.1.2-centos7-x86_64.tar.gz"
LANCE_NAME="lance-ffi-0.1.2-centos7-x86_64.tar.gz"
LANCE_SOURCE="lance-ffi-0.1.2-centos7-x86_64"
LANCE_MD5SUM="1a5a5123cefd0730378481c5e57d7cc1"
LANCE_SHA256="381a217c5252a15ab47bef503e6a709618f4e2ce2340bfa1f23ebed5084d1692"
>>>>>>> 12fc9e5 ([Tool] Update pprof to release/20261217 (#87266))
