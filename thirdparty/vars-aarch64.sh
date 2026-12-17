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

# HYPERSCAN for aarch64, provided by vectorscan.
HYPERSCAN_DOWNLOAD="https://github.com/VectorCamp/vectorscan/archive/refs/tags/vectorscan/5.4.12.tar.gz"
HYPERSCAN_NAME="vectorscan-5.4.12.tar.gz"
HYPERSCAN_SOURCE="vectorscan-vectorscan-5.4.12"
HYPERSCAN_MD5SUM="384eab5b23831993df96e5fa55f9951e"

# jindosdk for Aliyun OSS
JINDOSDK_DOWNLOAD="https://cdn-thirdparty.starrocks.com/jindosdk-4.6.8-linux-el7-aarch64.tar.gz"
JINDOSDK_NAME="jindosdk-4.6.8-linux-el7-aarch64.tar.gz"
JINDOSDK_SOURCE="jindosdk-4.6.8-linux-el7-aarch64"
JINDOSDK_MD5SUM="27a4e2cd9a403c6e21079a866287d88b"

# tenann
TENANN_DOWNLOAD="https://github.com/StarRocks/tenann/releases/download/v0.5.0-RELEASE/tenann-v0.5.0-RELEASE-arm64-nosve.tar.gz"
TENANN_NAME="tenann-v0.5.0-RELEASE-arm64-nosve.tar.gz"
TENANN_SOURCE="tenann-v0.5.0-RELEASE"
TENANN_MD5SUM="18c61b80e3e4039bd3c6ca95231cb645"
# uncomment this for SVE version for better performance on ARM servers with SVE support
#TENANN_DOWNLOAD="https://github.com/StarRocks/tenann/releases/download/v0.5.0-RELEASE/tenann-v0.5.0-RELEASE-arm64.tar.gz"
#TENANN_NAME="tenann-v0.5.0-RELEASE-arm64.tar.gz"
#TENANN_SOURCE="tenann-v0.5.0-RELEASE"
#TENANN_MD5SUM="b8683b3df546944b60bc8fe3db8db3af"

# starcache
STARCACHE_DOWNLOAD="https://cdn-thirdparty.starrocks.com/starcache/v4.1.7/starcache-centos7_arm64.tar.gz"
STARCACHE_NAME="starcache.tar.gz"
STARCACHE_SOURCE="starcache"
STARCACHE_MD5SUM="cb06768bfd86928c4d70510f46dd3d64"

# pprof
PPROF_DOWNLOAD="https://github.com/StarRocks/pprof/releases/download/release%2F20261217/pprof-linux-arm64"
PPROF_NAME="pprof"
PPROF_SOURCE="pprof"
<<<<<<< HEAD
PPROF_MD5SUM="53b9f01bfb02348d501590331e052643"
=======
PPROF_MD5SUM="c2275e5707c459da2531debf183284d1"

# Lance native SDK (independently built and tested).
LANCE_DOWNLOAD="https://github.com/StarRocks/starrocks-thirdparties/releases/download/lance-ffi-0.1.2/lance-ffi-0.1.2-centos7-aarch64.tar.gz"
LANCE_NAME="lance-ffi-0.1.2-centos7-aarch64.tar.gz"
LANCE_SOURCE="lance-ffi-0.1.2-centos7-aarch64"
LANCE_MD5SUM="73ba30f96353c04be46d3114336a3d44"
LANCE_SHA256="a8cb6ba72d6db5f24cb61a21cabc2b70bc85e72b7736a5a59d977a2d96f86e14"
>>>>>>> 12fc9e5 ([Tool] Update pprof to release/20261217 (#87266))
