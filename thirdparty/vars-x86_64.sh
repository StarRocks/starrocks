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

# jindosdk for Aliyun OSS
JINDOSDK_DOWNLOAD="https://cdn-thirdparty.starrocks.com/jindosdk-4.6.8-linux.tar.gz"
JINDOSDK_NAME="jindosdk-4.6.8-linux.tar.gz"
JINDOSDK_SOURCE="jindosdk-4.6.8-linux"
JINDOSDK_MD5SUM="5436e4fe39c4dfdc942e41821f1dd8a9"

# tenann
TENANN_DOWNLOAD="https://github.com/StarRocks/tenann/releases/download/v0.5.1-rc2/tenann-v0.5.1-rc2-x86_64.tar.gz"
TENANN_NAME="tenann-v0.5.1-rc2-x86_64.tar.gz"
TENANN_SOURCE="tenann-v0.5.1-rc2"
TENANN_MD5SUM="d3ee63132e0d3633fb417789feb9cb03"

# starcache
STARCACHE_DOWNLOAD="https://cdn-thirdparty.starrocks.com/starcache/v4.3-rc3/starcache-centos7_amd64.tar.gz"
STARCACHE_NAME="starcache.tar.gz"
STARCACHE_SOURCE="starcache"
STARCACHE_MD5SUM="33feda524ae1c47f2828f09da77e98e6"

# pprof
PPROF_DOWNLOAD="https://github.com/StarRocks/pprof/releases/download/release%2F20261217/pprof-linux-amd64"
PPROF_NAME="pprof"
PPROF_SOURCE="pprof"
PPROF_MD5SUM="35064a4d48c2b248a542e0cb860df0ae"

<<<<<<< HEAD
# Lance native SDK (independently built and tested).
LANCE_DOWNLOAD="https://github.com/StarRocks/starrocks-thirdparties/releases/download/lance-ffi-0.1.2/lance-ffi-0.1.2-centos7-x86_64.tar.gz"
LANCE_NAME="lance-ffi-0.1.2-centos7-x86_64.tar.gz"
LANCE_SOURCE="lance-ffi-0.1.2-centos7-x86_64"
LANCE_MD5SUM="1a5a5123cefd0730378481c5e57d7cc1"
LANCE_SHA256="381a217c5252a15ab47bef503e6a709618f4e2ce2340bfa1f23ebed5084d1692"
=======
# Apache Paimon C++ SDK (independently built and tested; rocky9 glibc 2.34 floor with Lumina).
PAIMON_CPP_DOWNLOAD="https://github.com/StarRocks/starrocks-thirdparties/releases/download/paimon-cpp-0.4.0/paimon-cpp-0.4.0-rocky9-x86_64.tar.gz"
PAIMON_CPP_NAME="paimon-cpp-0.4.0-rocky9-x86_64.tar.gz"
PAIMON_CPP_SOURCE="paimon-cpp-0.4.0-rocky9-x86_64"
PAIMON_CPP_MD5SUM="f92612acc063b27e7a7d73a8fffc6f8f"
PAIMON_CPP_SHA256="019e8aea3819621f95fa421c63cb290358c5384ae6910a71e9096fc3f162bfc5"

# Lance native SDK (independently built and tested; rocky9 glibc 2.34 floor for Rocky9/Ubuntu22/Ubuntu24).
LANCE_DOWNLOAD="https://github.com/StarRocks/starrocks-thirdparties/releases/download/lance-ffi-0.1.2/lance-ffi-0.1.2-rocky9-x86_64.tar.gz"
LANCE_NAME="lance-ffi-0.1.2-rocky9-x86_64.tar.gz"
LANCE_SOURCE="lance-ffi-0.1.2-rocky9-x86_64"
LANCE_MD5SUM="ae90af765f8db5d306d959923ee8509d"
LANCE_SHA256="1432e128389203ddb8f487f2235630dbc064e1d12fdf31a95873145cd22e844d"

# Wasmtime C API (official prebuilt static library), for WebAssembly UDFs.
WASMTIME_DOWNLOAD="https://github.com/bytecodealliance/wasmtime/releases/download/v52.0.0/wasmtime-v52.0.0-x86_64-linux-c-api.tar.xz"
WASMTIME_NAME="wasmtime-v52.0.0-x86_64-linux-c-api.tar.xz"
WASMTIME_SOURCE="wasmtime-v52.0.0-x86_64-linux-c-api"
WASMTIME_MD5SUM="06af6504385ccea55fe74d6d13157eb3"
WASMTIME_SHA256="74a2b6c8291dc09c832c168bf32361a132ce69311cef3f3fcad23bca689d8d88"
>>>>>>> deb086d ([BugFix] Use prebuilt Paimon C++ packages in thirdparty and handle CentOS 7 without Lumina (#88684))
