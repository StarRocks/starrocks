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

# OPEN JDK FOR aarch64
JDK_DOWNLOAD="https://github.com/adoptium/temurin17-binaries/releases/download/jdk-17.0.13%2B11/OpenJDK17U-jdk_aarch64_linux_hotspot_17.0.13_11.tar.gz"
JDK_NAME="OpenJDK17U-jdk_aarch64_linux_hotspot_17.0.13_11.tar.gz"
JDK_SOURCE="jdk-17.0.13+11"
JDK_MD5SUM="2e942562e2ffa7378c4948041911c3bb"

# jindosdk for Aliyun OSS
JINDOSDK_DOWNLOAD="https://cdn-thirdparty.starrocks.com/jindosdk-4.6.8-linux-el7-aarch64.tar.gz"
JINDOSDK_NAME="jindosdk-4.6.8-linux-el7-aarch64.tar.gz"
JINDOSDK_SOURCE="jindosdk-4.6.8-linux-el7-aarch64"
JINDOSDK_MD5SUM="27a4e2cd9a403c6e21079a866287d88b"

# tenann
TENANN_DOWNLOAD="https://github.com/StarRocks/tenann/releases/download/v0.5.1-rc2/tenann-v0.5.1-rc2-nosve-arm64.tar.gz"
TENANN_NAME="tenann-v0.5.1-rc2-nosve-arm64.tar.gz"
TENANN_SOURCE="tenann-v0.5.1-rc2-nosve"
TENANN_MD5SUM="6f3b7f3c8144f855edfd8a9abf04f82e"
# uncomment this for SVE version for better performance on ARM servers with SVE support
#TENANN_DOWNLOAD="https://github.com/StarRocks/tenann/releases/download/v0.5.1-rc2/tenann-v0.5.1-rc2-arm64.tar.gz"
#TENANN_NAME="tenann-v0.5.1-rc2-arm64.tar.gz"
#TENANN_SOURCE="tenann-v0.5.1-rc2"
#TENANN_MD5SUM="8b056305af24dab45ad21f6a037163b8"

# starcache
STARCACHE_DOWNLOAD="https://cdn-thirdparty.starrocks.com/starcache/v4.3-rc3/starcache-centos7_arm64.tar.gz"
STARCACHE_NAME="starcache.tar.gz"
STARCACHE_SOURCE="starcache"
STARCACHE_MD5SUM="b8e2eb3c3dbb557bfafc1133ed5fdfbf"

# pprof
PPROF_DOWNLOAD="https://github.com/StarRocks/pprof/releases/download/release%2F20261217/pprof-linux-arm64"
PPROF_NAME="pprof"
PPROF_SOURCE="pprof"
PPROF_MD5SUM="c2275e5707c459da2531debf183284d1"

<<<<<<< HEAD
# Lance native SDK (independently built and tested).
LANCE_DOWNLOAD="https://github.com/StarRocks/starrocks-thirdparties/releases/download/lance-ffi-0.1.2/lance-ffi-0.1.2-centos7-aarch64.tar.gz"
LANCE_NAME="lance-ffi-0.1.2-centos7-aarch64.tar.gz"
LANCE_SOURCE="lance-ffi-0.1.2-centos7-aarch64"
LANCE_MD5SUM="73ba30f96353c04be46d3114336a3d44"
LANCE_SHA256="a8cb6ba72d6db5f24cb61a21cabc2b70bc85e72b7736a5a59d977a2d96f86e14"
=======
# Apache Paimon C++ SDK (independently built and tested; rocky9 glibc 2.34 floor with Lumina).
PAIMON_CPP_DOWNLOAD="https://github.com/StarRocks/starrocks-thirdparties/releases/download/paimon-cpp-0.4.0/paimon-cpp-0.4.0-rocky9-aarch64.tar.gz"
PAIMON_CPP_NAME="paimon-cpp-0.4.0-rocky9-aarch64.tar.gz"
PAIMON_CPP_SOURCE="paimon-cpp-0.4.0-rocky9-aarch64"
PAIMON_CPP_MD5SUM="004dc52e70f72a13d7dcec605996dc1c"
PAIMON_CPP_SHA256="faf1857be610b2021bbb01120c385f47db21c012f285eda6874eaccba3b43367"

# Lance native SDK (independently built and tested; rocky9 glibc 2.34 floor for Rocky9/Ubuntu22/Ubuntu24).
LANCE_DOWNLOAD="https://github.com/StarRocks/starrocks-thirdparties/releases/download/lance-ffi-0.1.2/lance-ffi-0.1.2-rocky9-aarch64.tar.gz"
LANCE_NAME="lance-ffi-0.1.2-rocky9-aarch64.tar.gz"
LANCE_SOURCE="lance-ffi-0.1.2-rocky9-aarch64"
LANCE_MD5SUM="268ce748e24a9ec0c2b7e8114eaf7b28"
LANCE_SHA256="bef5a36662ed55e9bf2a1bd3c1dc81f263f95ad1c4cf38fd29450d99910e1f29"

# Wasmtime C API (official prebuilt static library), for WebAssembly UDFs.
WASMTIME_DOWNLOAD="https://github.com/bytecodealliance/wasmtime/releases/download/v52.0.0/wasmtime-v52.0.0-aarch64-linux-c-api.tar.xz"
WASMTIME_NAME="wasmtime-v52.0.0-aarch64-linux-c-api.tar.xz"
WASMTIME_SOURCE="wasmtime-v52.0.0-aarch64-linux-c-api"
WASMTIME_MD5SUM="3337418eac76362342a0e4beb16c8ab4"
WASMTIME_SHA256="ca821f5b1e1c371c711cc61f9bde0ec365851a19733e08d6341eb4c82c1e288f"
>>>>>>> deb086d ([BugFix] Use prebuilt Paimon C++ packages in thirdparty and handle CentOS 7 without Lumina (#88684))
