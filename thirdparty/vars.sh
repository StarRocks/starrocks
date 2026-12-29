#!/bin/bash
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

############################################################
# You may have to set variables bellow,
# which are used for compiling thirdparties and starrocks itself.
############################################################

# --job param for *make*
# support macos
if [[ $(uname) == "Darwin" ]]; then
    default_parallel=$[$(sysctl -n hw.physicalcpu)/4+1]
else
    default_parallel=$[$(nproc)/4+1]
fi

# use the value if $PARALEL is already set, otherwise use $default_parallel
PARALLEL=${PARALLEL:-$default_parallel}

###################################################
# DO NOT change variables bellow unless you known
# what you are doing.
###################################################

# thirdparties will be downloaded and unpacked here
export TP_SOURCE_DIR=$TP_DIR/src

# thirdparties will be installed to here
export TP_INSTALL_DIR=$TP_DIR/installed

# patches for all thirdparties
export TP_PATCH_DIR=$TP_DIR/patches

# header files of all thirdparties will be intalled to here
export TP_INCLUDE_DIR=$TP_INSTALL_DIR/include

# libraries of all thirdparties will be intalled to here
export TP_LIB_DIR=$TP_INSTALL_DIR/lib

# all java libraries will be unpacked to here
export TP_JAR_DIR=$TP_INSTALL_DIR/lib/jar

#####################################################
# Download url, filename and unpacked filename
# of all thirdparties
#####################################################

# Definitions for architecture-related thirdparty
MACHINE_TYPE=$(uname -m)
# handle mac m1 platform, change arm64 to aarch64
if [[ "${MACHINE_TYPE}" == "arm64" ]]; then
    MACHINE_TYPE="aarch64"
fi

VARS_TARGET=vars-${MACHINE_TYPE}.sh

if [ ! -f ${TP_DIR}/${VARS_TARGET} ]; then
    echo "${VARS_TARGET} is missing".
    exit 1
fi
. ${TP_DIR}/${VARS_TARGET}

if [ -f /etc/lsb-release ]; then
    source /etc/lsb-release
    # Ubuntu 22.04 and 24.04 share the same prebuilt thirdparty artifacts (vars-ubuntu22-*).
    # The ubuntu22 artifacts (glibc 2.35) run on both 22.04 and 24.04 (glibc 2.39) by forward
    # compatibility, so there is no separate vars-ubuntu24-* set.
    if [[ $DISTRIB_ID = "Ubuntu" && ( $DISTRIB_RELEASE =~ ^22\. || $DISTRIB_RELEASE =~ ^24\. ) && -f ${TP_DIR}/vars-ubuntu22-${MACHINE_TYPE}.sh ]]; then
        . ${TP_DIR}/vars-ubuntu22-${MACHINE_TYPE}.sh
    fi
fi

# On Linux hosts with glibc < 2.34 (e.g., CentOS 7), override prebuilt packages
# whose rocky9 builds require glibc >= 2.34 with their CentOS 7 builds.
if [[ "$(uname -s)" == "Linux" ]]; then
    tp_host_glibc_version="$(getconf GNU_LIBC_VERSION 2>/dev/null || true)"
    if [[ "${tp_host_glibc_version}" =~ ^glibc\ ([0-9]+)\.([0-9]+) ]]; then
        if (( BASH_REMATCH[1] == 2 && BASH_REMATCH[2] >= 17 && BASH_REMATCH[2] < 34 )) && \
                [[ -f "${TP_DIR}/vars-centos7-${MACHINE_TYPE}.sh" ]]; then
            . "${TP_DIR}/vars-centos7-${MACHINE_TYPE}.sh"
        fi
    fi
fi

# libevent
# the last release version of libevent is 2.1.8, which was released on 26 Jan 2017, that is too old.
# so we use the master version of libevent, which is downloaded on 22 Jun 2018, with commit 24236aed01798303745470e6c498bf606e88724a
LIBEVENT_DOWNLOAD="https://github.com/libevent/libevent/archive/24236ae.zip"
LIBEVENT_NAME=libevent-24236aed01798303745470e6c498bf606e88724a.zip
LIBEVENT_SOURCE=libevent-24236aed01798303745470e6c498bf606e88724a
LIBEVENT_MD5SUM="c6c4e7614f03754b8c67a17f68177649"

# openssl
OPENSSL_DOWNLOAD="https://github.com/openssl/openssl/releases/download/openssl-3.5.7/openssl-3.5.7.tar.gz"
OPENSSL_NAME=openssl-3.5.7.tar.gz
OPENSSL_SOURCE=openssl-3.5.7
OPENSSL_MD5SUM="36608cd5445f708d0c2200aea9682c35"

# thrift
THRIFT_DOWNLOAD="https://archive.apache.org/dist/thrift/0.24.0/thrift-0.24.0.tar.gz"
THRIFT_NAME=thrift-0.24.0.tar.gz
THRIFT_SOURCE=thrift-0.24.0
THRIFT_MD5SUM="232e035ff80c5fb4b7243f0be3a76b02"

# protobuf
PROTOBUF_DOWNLOAD="https://github.com/google/protobuf/archive/v3.16.1.tar.gz"
PROTOBUF_NAME=protobuf-3.16.1.tar.gz
PROTOBUF_SOURCE=protobuf-3.16.1
PROTOBUF_MD5SUM="6294f01dedea72a76b9e113369f55097"

# gflags
GFLAGS_DOWNLOAD="https://github.com/gflags/gflags/archive/v2.2.2.tar.gz"
GFLAGS_NAME=gflags-2.2.2.tar.gz
GFLAGS_SOURCE=gflags-2.2.2
GFLAGS_MD5SUM="1a865b93bacfa963201af3f75b7bd64c"

# glog
GLOG_DOWNLOAD="https://github.com/google/glog/archive/v0.7.1.tar.gz"
GLOG_NAME=glog-0.7.1.tar.gz
GLOG_SOURCE=glog-0.7.1
GLOG_MD5SUM="128e2995cc33d794ff24f785a3060346"

# gtest
GTEST_DOWNLOAD="https://github.com/google/googletest/archive/release-1.10.0.tar.gz"
GTEST_NAME=googletest-release-1.10.0.tar.gz
GTEST_SOURCE=googletest-release-1.10.0
GTEST_MD5SUM="ecd1fa65e7de707cd5c00bdac56022cd"

# snappy
SNAPPY_DOWNLOAD="https://github.com/google/snappy/archive/1.2.1.tar.gz"
SNAPPY_NAME=snappy-1.2.1.tar.gz
SNAPPY_SOURCE=snappy-1.2.1
SNAPPY_MD5SUM="dd6f9b667e69491e1dbf7419bdf68823"

# gperftools
GPERFTOOLS_DOWNLOAD="https://github.com/gperftools/gperftools/archive/gperftools-2.7.tar.gz"
GPERFTOOLS_NAME=gperftools-2.7.tar.gz
GPERFTOOLS_SOURCE=gperftools-gperftools-2.7
GPERFTOOLS_MD5SUM="797e7b7f6663288e2b90ab664861c61a"

# zlib-ng (compat mode: same API/ABI as zlib, faster inflate via SSE/AVX2/NEON)
ZLIB_DOWNLOAD="https://github.com/zlib-ng/zlib-ng/archive/refs/tags/2.3.3.tar.gz"
ZLIB_NAME=zlib-ng-2.3.3.tar.gz
ZLIB_SOURCE=zlib-ng-2.3.3
ZLIB_MD5SUM="72337e6a7d2662af50a4ed0274c61b7e"

# lz4
LZ4_DOWNLOAD="https://github.com/lz4/lz4/archive/v1.10.0.tar.gz"
LZ4_NAME=lz4-1.10.0.tar.gz
LZ4_SOURCE=lz4-1.10.0
LZ4_MD5SUM="dead9f5f1966d9ae56e1e32761e4e675"

# bzip
BZIP_DOWNLOAD="https://fossies.org/linux/misc/bzip2-1.0.8.tar.gz"
BZIP_NAME=bzip2-1.0.8.tar.gz
BZIP_SOURCE=bzip2-1.0.8
BZIP_MD5SUM="67e051268d0c475ea773822f7500d0e5"

# rapidjson
RAPIDJSON_DOWNLOAD="https://github.com/miloyip/rapidjson/archive/v1.1.0.tar.gz"
RAPIDJSON_NAME=rapidjson-1.1.0.tar.gz
RAPIDJSON_SOURCE=rapidjson-1.1.0
RAPIDJSON_MD5SUM="badd12c511e081fec6c89c43a7027bce"

# simdjson
SIMDJSON_DOWNLOAD="https://github.com/simdjson/simdjson/archive/refs/tags/v3.9.4.tar.gz"
SIMDJSON_NAME=simdjson-v3.9.4.tar.gz
SIMDJSON_SOURCE=simdjson-3.9.4
SIMDJSON_MD5SUM="bdc1dfcb2a89dc0c09e8370808a946f5"

# curl
CURL_DOWNLOAD="https://curl.se/download/curl-8.4.0.tar.gz"
CURL_NAME=curl-8.4.0.tar.gz
CURL_SOURCE=curl-8.4.0
CURL_MD5SUM="533e8a3b1228d5945a6a512537bea4c7"

# RE2
RE2_DOWNLOAD="https://github.com/google/re2/archive/refs/tags/2022-12-01.tar.gz"
RE2_NAME=re2-2022-12-01.tar.gz
RE2_SOURCE=re2-2022-12-01
RE2_MD5SUM="f25d7b06a3e7747ecbb2f12d48be61cd"

# boost
BOOST_DOWNLOAD="https://archives.boost.io/release/1.80.0/source/boost_1_80_0.tar.gz"
BOOST_NAME=boost_1_80_0.tar.gz
BOOST_SOURCE=boost_1_80_0
BOOST_MD5SUM="077f074743ea7b0cb49c6ed43953ae95"

# leveldb
LEVELDB_DOWNLOAD="https://github.com/google/leveldb/archive/v1.20.tar.gz"
LEVELDB_NAME=leveldb-1.20.tar.gz
LEVELDB_SOURCE=leveldb-1.20
LEVELDB_MD5SUM="298b5bddf12c675d6345784261302252"

# brpc
BRPC_DOWNLOAD="https://github.com/apache/brpc/archive/refs/tags/1.18.0.tar.gz"
BRPC_NAME=brpc-1.18.0.tar.gz
BRPC_SOURCE=brpc-1.18.0
BRPC_MD5SUM="7ccfa535f97a5216a422ca1333802e7d"

# rocksdb
ROCKSDB_DOWNLOAD="https://github.com/facebook/rocksdb/archive/refs/tags/v6.22.1.zip"
ROCKSDB_NAME=rocksdb-6.22.1.zip
ROCKSDB_SOURCE=rocksdb-6.22.1
ROCKSDB_MD5SUM="02727e52cdb94fa6a9dbbd68d157e619"

# libsasl
SASL_DOWNLOAD="https://github.com/cyrusimap/cyrus-sasl/archive/refs/tags/cyrus-sasl-2.1.28.tar.gz"
SASL_NAME=cyrus-sasl-2.1.28.tar.gz
SASL_SOURCE=cyrus-sasl-2.1.28
SASL_MD5SUM="7dcf3919b3085a1d09576438171bda91"

# MIT Kerberos publishes release archives from web.mit.edu/kerberos/dist.
KRB5_DOWNLOAD="https://web.mit.edu/kerberos/dist/krb5/1.21/krb5-1.21.3.tar.gz"
KRB5_NAME=krb5-1.21.3.tar.gz
KRB5_SOURCE=krb5-1.21.3
KRB5_MD5SUM="beb34d1dfc72ba0571ce72bed03e06eb"

# librdkafka
LIBRDKAFKA_DOWNLOAD="https://github.com/confluentinc/librdkafka/archive/refs/tags/v2.11.0.tar.gz"
LIBRDKAFKA_NAME=librdkafka-2.11.0.tar.gz
LIBRDKAFKA_SOURCE=librdkafka-2.11.0
LIBRDKAFKA_MD5SUM="bc611d0340e269abaa8886d42ff9c558"

# pulsar
PULSAR_DOWNLOAD="https://github.com/apache/pulsar-client-cpp/archive/refs/tags/v3.3.0.tar.gz"
PULSAR_NAME=pulsar-client-3.3.0.tar.gz
PULSAR_SOURCE=pulsar-client-cpp-3.3.0
PULSAR_MD5SUM="348b7e5ec39e50547668520d13a417a1"

# zstd
ZSTD_DOWNLOAD="https://github.com/facebook/zstd/releases/download/v1.6.0/zstd-1.6.0.tar.gz"
ZSTD_NAME=zstd-1.6.0.tar.gz
ZSTD_SOURCE=zstd-1.6.0
ZSTD_MD5SUM="b9ed8b476cd65a9c0122d630684237fc"

# brotli
BROTLI_DOWNLOAD="https://github.com/google/brotli/archive/v1.2.1.tar.gz"
BROTLI_NAME="brotli-1.2.1.tar.gz"
BROTLI_SOURCE="brotli-1.2.1"
BROTLI_MD5SUM="960bffba8ce7a63451cd700b8f0aaa10"

# flatbuffers
FLATBUFFERS_DOWNLOAD="https://github.com/google/flatbuffers/archive/v1.10.0.tar.gz"
FLATBUFFERS_NAME=flatbuffers-v1.10.0.tar.gz
FLATBUFFERS_SOURCE=flatbuffers-1.10.0
FLATBUFFERS_MD5SUM="f7d19a3f021d93422b0bc287d7148cd2"

# arrow
ARROW_DOWNLOAD="https://github.com/apache/arrow/archive/refs/tags/apache-arrow-24.0.0.tar.gz"
ARROW_NAME="arrow-apache-arrow-24.0.0.tar.gz"
ARROW_SOURCE="arrow-apache-arrow-24.0.0"
ARROW_MD5SUM="66c53bd00baa79034bd2ca167beea436"

# S2
S2_DOWNLOAD="https://github.com/google/s2geometry/archive/v0.9.0.tar.gz"
S2_NAME=s2geometry-0.9.0.tar.gz
S2_SOURCE=s2geometry-0.9.0
S2_MD5SUM="293552c7646193b8b4a01556808fe155"

# H3
H3_DOWNLOAD="https://codeload.github.com/uber/h3/tar.gz/1b536c34225191ba24a75a840f634d4a48c3b206"
H3_NAME=h3-4.5.0-1b536c34225191ba24a75a840f634d4a48c3b206.tar.gz
H3_SOURCE=h3-1b536c34225191ba24a75a840f634d4a48c3b206
H3_MD5SUM="f30096c74df021de1ee15f0e03d083fe"

# BITSHUFFLE
BITSHUFFLE_DOWNLOAD="https://github.com/kiyo-masui/bitshuffle/archive/0.5.1.tar.gz"
BITSHUFFLE_NAME=bitshuffle-0.5.1.tar.gz
BITSHUFFLE_SOURCE=bitshuffle-0.5.1
BITSHUFFLE_MD5SUM="b3bf6a9838927f7eb62214981c138e2f"

# CROARINGBITMAP
CROARINGBITMAP_DOWNLOAD="https://github.com/RoaringBitmap/CRoaring/archive/refs/tags/v5.7.1.tar.gz"
CROARINGBITMAP_NAME=CRoaring-5.7.1.tar.gz
CROARINGBITMAP_SOURCE=CRoaring-5.7.1
CROARINGBITMAP_MD5SUM="ec38bb3b854a915a85194e4b2937816b"

# jemalloc
JEMALLOC_DOWNLOAD="https://github.com/jemalloc/jemalloc/releases/download/5.3.0/jemalloc-5.3.0.tar.bz2"
JEMALLOC_NAME="jemalloc-5.3.0.tar.bz2"
JEMALLOC_SOURCE="jemalloc-5.3.0"
JEMALLOC_MD5SUM="09a8328574dab22a7df848eae6dbbf53"

# CCTZ
CCTZ_DOWNLOAD="https://github.com/google/cctz/archive/v2.3.tar.gz"
CCTZ_NAME="cctz-2.3.tar.gz"
CCTZ_SOURCE="cctz-2.3"
CCTZ_MD5SUM="209348e50b24dbbdec6d961059c2fc92"

# FMT
FMT_DOWNLOAD="https://github.com/fmtlib/fmt/releases/download/10.2.1/fmt-10.2.1.zip"
FMT_NAME="fmt-10.2.1.zip"
FMT_SOURCE="fmt-10.2.1"
FMT_MD5SUM="04e266ad52659480d593486a17eed804"

# RYU
RYU_DOWNLOAD="https://github.com/ulfjack/ryu/archive/aa31ca9361d21b1a00ee054aac49c87d07e74abc.zip"
RYU_NAME="ryu-aa31ca9361d21b1a00ee054aac49c87d07e74abc.zip"
RYU_SOURCE="ryu-aa31ca9361d21b1a00ee054aac49c87d07e74abc"
RYU_MD5SUM="cb82b6da904d919470fe3f5a01ca30ff"

# breakpad
BREAK_PAD_DOWNLOAD="https://github.com/google/breakpad/archive/refs/tags/v2024.02.16.tar.gz"
BREAK_PAD_NAME="breakpad-2024.02.16.tar.gz"
BREAK_PAD_SOURCE="breakpad-2024.02.16"
BREAK_PAD_MD5SUM="ae8c55b23c157771922b5ddca3803055"

# RAGEL
# ragel-6.9+ is used by hyperscan, so we build it first
RAGEL_DOWNLOAD="https://www.colm.net/files/ragel/ragel-6.10.tar.gz"
RAGEL_NAME="ragel-6.10.tar.gz"
RAGEL_SOURCE="ragel-6.10"
RAGEL_MD5SUM="748cae8b50cffe9efcaa5acebc6abf0d"

# HYPERSCAN provided by vectorscan
HYPERSCAN_DOWNLOAD="https://github.com/VectorCamp/vectorscan/archive/refs/tags/vectorscan/5.4.14.tar.gz"
HYPERSCAN_NAME="vectorscan-5.4.14.tar.gz"
HYPERSCAN_SOURCE="vectorscan-vectorscan-5.4.14"
HYPERSCAN_MD5SUM="f924ffb3c18697f8fba44cdf5e42e455"

# mariadb-connector-c
MARIADB_DOWNLOAD="https://github.com/mariadb-corporation/mariadb-connector-c/archive/refs/tags/v3.1.14.tar.gz"
MARIADB_NAME="mariadb-connector-c-3.1.14.tar.gz"
MARIADB_SOURCE="mariadb-connector-c-3.1.14"
MARIADB_MD5SUM="86c4052adeb8447900bf33b4e2ddd1f9"

# Google Cloud Storage, gcs-connector
GCS_CONNECTOR_DOWNLOAD="https://cdn-thirdparty.starrocks.com/gcs-connector-hadoop3-2.2.11-shaded.zip"
GCS_CONNECTOR_NAME="gcs-connector-hadoop3-2.2.11-shaded.zip"
GCS_CONNECTOR_SOURCE="gcs-connector-hadoop3-2.2.11-shaded"
GCS_CONNECTOR_MD5SUM="51fd0eb5cb913a84e4ad8a5ed2069e21"

# aws-sdk-cpp
AWS_SDK_CPP_DOWNLOAD="https://github.com/aws/aws-sdk-cpp/archive/refs/tags/1.11.267.tar.gz"
AWS_SDK_CPP_NAME="aws-sdk-cpp-1.11.267.tar.gz"
AWS_SDK_CPP_SOURCE="aws-sdk-cpp-1.11.267"
AWS_SDK_CPP_MD5SUM="fdf43e7262f9d08968eb34f9ad18b8e7"

# poco
POCO_DOWNLOAD="https://github.com/pocoproject/poco/archive/refs/tags/poco-1.12.5-release.tar.gz"
POCO_NAME="poco-1.12.5-release.tar.gz"
POCO_SOURCE="poco-1.12.5-release"
POCO_MD5SUM="282e54a68911f516b15d07136c78592b"

# velocypack: A fast and compact format for serialization and storage
VPACK_DOWNLOAD="https://github.com/arangodb/velocypack/archive/refs/tags/XYZ1.0.tar.gz"
VPACK_NAME="velocypack-XYZ1.0.tar.gz"
VPACK_SOURCE="velocypack-XYZ1.0"
VPACK_MD5SUM="161cbf4c347f6daadacfb749c31842f8"

# open-telemetry
OPENTELEMETRY_DOWNLOAD="https://github.com/open-telemetry/opentelemetry-cpp/archive/refs/tags/v1.9.1.tar.gz"
OPENTELEMETRY_NAME=opentelemetry-cpp-v1.9.1.tar.gz
OPENTELEMETRY_SOURCE=opentelemetry-cpp-1.9.1
OPENTELEMETRY_MD5SUM="fd353f085f3f3bfbc2c28197287335a0"

# benchmark
BENCHMARK_DOWNLOAD="https://github.com/google/benchmark/archive/refs/tags/v1.9.5.tar.gz"
BENCHMARK_NAME=google_benchmark-1.9.5.tar.gz
BENCHMARK_SOURCE=benchmark-1.9.5
BENCHMARK_MD5SUM="12c6c0c228fc07106c62634222bd2541"

# fast-float
FAST_FLOAT_DOWNLOAD="https://github.com/fastfloat/fast_float/archive/refs/tags/v8.2.10.tar.gz"
FAST_FLOAT_NAME="fast-float-8.2.10.tar.gz"
FAST_FLOAT_SOURCE="fast-float-8.2.10"
FAST_FLOAT_MD5SUM="ddcf64ffe15f1e1ed964a355db7a04f3"

# streamvbyte
STREAMVBYTE_VERSION=3.3.2
STREAMVBYTE_DOWNLOAD="https://github.com/lemire/streamvbyte/archive/refs/tags/v${STREAMVBYTE_VERSION}.tar.gz"
STREAMVBYTE_NAME=streamvbyte-${STREAMVBYTE_VERSION}.tar.gz
STREAMVBYTE_SOURCE=streamvbyte-${STREAMVBYTE_VERSION}
STREAMVBYTE_MD5SUM="ee872ff05014144921d4c0832cc584c5"

# jansson
JANSSON_DOWNLOAD="https://github.com/akheron/jansson/releases/download/v2.14/jansson-2.14.tar.gz"
JANSSON_NAME="jansson-2.14.tar.gz"
JANSSON_SOURCE="jansson-2.14"
JANSSON_MD5SUM="6cbfc54c2ab3b4d7284e188e185c2b0b"

# avro
AVRO_DOWNLOAD="https://github.com/apache/avro/archive/refs/tags/release-1.12.0.tar.gz"
AVRO_NAME="avro-release-1.12.0.tar.gz"
AVRO_SOURCE="avro-release-1.12.0"
AVRO_MD5SUM="0657ab3ab89d264ccccbca317dbfa54b"

# serdes
SERDES_DOWNLOAD="https://github.com/confluentinc/libserdes/archive/refs/tags/v7.3.1.tar.gz"
SERDES_NAME="libserdes-7.3.1.tar.gz"
SERDES_SOURCE="libserdes-7.3.1"
SERDES_MD5SUM="61012487a8845f37540710ac4ac2f7ab"

# lzo
LZO2_DOWNLOAD="https://www.oberhumer.com/opensource/lzo/download/lzo-2.10.tar.gz"
LZO2_NAME=lzo-2.10.tar.gz
LZO2_SOURCE=lzo-2.10
LZO2_MD5SUM="39d3f3f9c55c87b1e5d6888e1420f4b5"

# datasketches-cpp
DATASKETCHES_DOWNLOAD="https://github.com/apache/datasketches-cpp/archive/refs/tags/4.0.0.tar.gz"
DATASKETCHES_NAME="datasketches-cpp-4.0.0.tar.gz"
DATASKETCHES_SOURCE="datasketches-cpp-4.0.0"
DATASKETCHES_MD5SUM="724cd1df9735de2b8939d298f0d95ea2"

# libfiu
FIU_DOWNLOAD="https://blitiri.com.ar/p/libfiu/files/1.1/libfiu-1.1.tar.gz"
FIU_NAME="libfiu-1.1.tar.gz"
FIU_SOURCE="libfiu-1.1"
FIU_MD5SUM="51092dcb7801efb511b7b962388d9ff4"

# libdeflate
LIBDEFLATE_DOWNLOAD="https://github.com/ebiggers/libdeflate/archive/refs/tags/v1.26.zip"
LIBDEFLATE_NAME="libdeflate-1.26.zip"
LIBDEFLATE_SOURCE="libdeflate-1.26"
LIBDEFLATE_MD5SUM="15fde5dcbc584d1adee99c0ed13212db"

# llvm
LLVM_DOWNLOAD="https://github.com/llvm/llvm-project/releases/download/llvmorg-18.1.8/llvm-project-18.1.8.src.tar.xz"
LLVM_NAME="llvm-project-18.1.8.src.tar.xz"
LLVM_SOURCE="llvm-project-18.1.8.src"
LLVM_MD5SUM="81cd0be5ae6f1ad8961746116d426a96"

#clucene
CLUCENE_DOWNLOAD="https://github.com/StarRocks/clucene/archive/refs/tags/starrocks-2026.06.23.tar.gz"
CLUCENE_NAME="starrocks-clucene-2026.06.23.tar.gz"
CLUCENE_SOURCE="starrocks-clucene-2026.06.23"
CLUCENE_MD5SUM="774561443bc372ec6e8e56f46f3e9f4a"


#absl
ABSL_DOWNLOAD="https://github.com/abseil/abseil-cpp/archive/refs/tags/20220623.0.tar.gz"
ABSL_NAME="abseil-cpp-20220623.0.tar.gz"
ABSL_SOURCE="abseil-cpp-20220623.0"
ABSL_MD5SUM="955b6faedf32ec2ce1b7725561d15618"

# cares - grpc dependency
CARES_DOWNLOAD="https://github.com/c-ares/c-ares/archive/tags/cares-1_19_1.tar.gz"
CARES_NAME=cares-1_19_1.tar.gz
CARES_SOURCE=cares-1_19_1
CARES_MD5SUM="ae2177836c9dbbacb8f303d167fe700f"

# grpc
GRPC_DOWNLOAD="https://github.com/grpc/grpc/archive/refs/tags/v1.43.0.tar.gz"
GRPC_NAME="grpc-1.43.0.tar.gz"
GRPC_SOURCE="grpc-1.43.0"
GRPC_MD5SUM="92559743e7b5d3f67486c4c0de2f5cbe"

# simdutf
SIMDUTF_DOWNLOAD="https://github.com/simdutf/simdutf/archive/refs/tags/v9.4.0.tar.gz"
SIMDUTF_NAME="simdutf-9.4.0.tar.gz"
SIMDUTF_SOURCE="simdutf-9.4.0"
SIMDUTF_MD5SUM="d10e794f96eb7522b87aeb0a36521454"

# icu
ICU_DOWNLOAD="https://github.com/unicode-org/icu/releases/download/release-76-1/icu4c-76_1-src.zip"
ICU_NAME="icu4c-76_1-src.zip"
ICU_SOURCE="icu"
ICU_MD5SUM="f5f5c827d94af8445766c7023aca7f6b"

# xsimd
XSIMD_DOWNLOAD="https://github.com/xtensor-stack/xsimd/archive/refs/tags/14.0.0.tar.gz"
XSIMD_NAME="xsimd-14.0.0.tar.gz"
XSIMD_SOURCE="xsimd-14.0.0"
XSIMD_MD5SUM="75c0d34cf7011924ba19978076c76dc1"

# libxml2
LIBXML2_DOWNLOAD="https://github.com/GNOME/libxml2/archive/refs/tags/v2.11.7.tar.gz"
LIBXML2_NAME="libxml2-2.11.7.tar.gz"
LIBXML2_SOURCE="libxml2-2.11.7"
LIBXML2_MD5SUM="929dade129bbe7072e65c3121fbf12c2"

# azure
AZURE_DOWNLOAD="https://github.com/Azure/azure-sdk-for-cpp/archive/refs/tags/azure-storage-files-shares_12.12.0.tar.gz"
AZURE_NAME="azure-storage-files-shares_12.12.0.tar.gz"
AZURE_SOURCE="azure-storage-files-shares_12.12.0"
AZURE_MD5SUM="cb38786198aa103295d4d670604a9a60"

# libdivide
LIBDIVIDE_DOWNLOAD="https://github.com/ridiculousfish/libdivide/archive/refs/tags/v5.2.0.tar.gz"
LIBDIVIDE_NAME="libdivide-v5.2.0.tar.gz"
LIBDIVIDE_SOURCE="libdivide-v5.2.0"
LIBDIVIDE_MD5SUM="4ba77777192c295d6de2b86d88f3239a"

# flamegraph
FLAMEGRAPH_DOWNLOAD="https://github.com/murphyatwork/FlameGraph/archive/refs/tags/20251015.tar.gz"
FLAMEGRAPH_NAME="FlameGraph-20251015.tar.gz"
FLAMEGRAPH_SOURCE="FlameGraph"
FLAMEGRAPH_MD5SUM="bddefda5f1271a3dd5324b02ad61d4a5"

HADOOPSRC_DOWNLOAD="https://archive.apache.org/dist/hadoop/common/hadoop-3.4.3/hadoop-3.4.3-src.tar.gz"
HADOOPSRC_NAME="hadoop-3.4.3-src.tar.gz"
HADOOPSRC_SOURCE="hadoop-3.4.3-src"
HADOOPSRC_MD5SUM="c5ac53ca70cc667189ec824c6048914a"

BLAKE3_DOWNLOAD="https://github.com/BLAKE3-team/BLAKE3/archive/refs/tags/1.8.5.tar.gz"
BLAKE3_NAME="BLAKE3-1.8.5.tar.gz"
BLAKE3_SOURCE="BLAKE3-1.8.5"
BLAKE3_MD5SUM="3731247eb9086571ba7128a794c1d2d3"

# xxhash
XXHASH_DOWNLOAD="https://github.com/Cyan4973/xxHash/archive/refs/tags/v0.8.4.tar.gz"
XXHASH_NAME=xxHash-0.8.4.tar.gz
XXHASH_SOURCE=xxHash-0.8.4
XXHASH_MD5SUM="918fa44277d81b1ac1d02ac075df4ec1"

# benchgen
BENCHGEN_DOWNLOAD="https://github.com/StarRocks/benchgen/archive/refs/tags/v26.03.11.tar.gz"
BENCHGEN_NAME=benchgen-26.03.11.tar.gz
BENCHGEN_SOURCE=benchgen-26.03.11
BENCHGEN_MD5SUM="fd97eb82eb4c629d7916b6d012c7e81d"

# nsjail, the sandbox a deployment can launch Python UDF workers under (see the
# PyWorkerManager launch hook in be/src/exprs/udf/python/env.h)
NSJAIL_DOWNLOAD="https://github.com/google/nsjail/archive/refs/tags/3.6.tar.gz"
NSJAIL_NAME=nsjail-3.6.tar.gz
NSJAIL_SOURCE=nsjail-3.6
NSJAIL_MD5SUM="9abc3a5567dd3cd2fc1c79c41ea0e5eb"

# kafel, the seccomp policy compiler nsjail builds into itself. nsjail keeps it as a
# git submodule, which its release archive does not carry, so it is downloaded on its
# own and moved into the nsjail source tree (see download-thirdparty.sh). The revision
# is the one nsjail 3.6 pins.
KAFEL_DOWNLOAD="https://github.com/google/kafel/archive/76d0f41bf3eb5c4008713d64b9767b461a9129a3.tar.gz"
KAFEL_NAME=kafel-76d0f41bf3eb5c4008713d64b9767b461a9129a3.tar.gz
KAFEL_SOURCE=kafel-76d0f41bf3eb5c4008713d64b9767b461a9129a3
KAFEL_MD5SUM="ebc4f191e6ed09a1f1b271dc3f0679a5"

# libnl, which nsjail includes unconditionally for its macvlan support
LIBNL_DOWNLOAD="https://github.com/thom311/libnl/releases/download/libnl3_12_0/libnl-3.12.0.tar.gz"
LIBNL_NAME=libnl-3.12.0.tar.gz
LIBNL_SOURCE=libnl-3.12.0
LIBNL_MD5SUM="f9112ca215807fe65eecd583d8f180cc"

# Dependencies of starlet (USE_STAROS) that BE links from here instead of the starlet
# artifacts. The versions must match the starlet release in starlet-artifacts-version.sh:
# libstarlet references google::cloud::v2_36 and the prometheus-cpp 0.13 API.
# prometheus-cpp
PROMETHEUS_CPP_DOWNLOAD="https://github.com/jupp0r/prometheus-cpp/archive/v0.13.0.tar.gz"
PROMETHEUS_CPP_NAME=prometheus-cpp-0.13.0.tar.gz
PROMETHEUS_CPP_SOURCE=prometheus-cpp-0.13.0
PROMETHEUS_CPP_MD5SUM="5441cc3dc5277e9ede392f565f6fe4c1"

# crc32c
CRC32C_DOWNLOAD="https://github.com/google/crc32c/archive/1.1.2.tar.gz"
CRC32C_NAME=crc32c-1.1.2.tar.gz
CRC32C_SOURCE=crc32c-1.1.2
CRC32C_MD5SUM="cc0338e6a60c38cab04a70a2c36cd9f2"

# nlohmann_json
NLOHMANN_JSON_DOWNLOAD="https://github.com/nlohmann/json/archive/v3.11.3.tar.gz"
NLOHMANN_JSON_NAME=nlohmann-json-3.11.3.tar.gz
NLOHMANN_JSON_SOURCE=json-3.11.3
NLOHMANN_JSON_MD5SUM="d603041cbc6051edbaa02ebb82cf0aa9"

# google-cloud-cpp
GOOGLE_CLOUD_CPP_DOWNLOAD="https://github.com/googleapis/google-cloud-cpp/archive/refs/tags/v2.36.0.tar.gz"
GOOGLE_CLOUD_CPP_NAME=google-cloud-cpp-2.36.0.tar.gz
GOOGLE_CLOUD_CPP_SOURCE=google-cloud-cpp-2.36.0
GOOGLE_CLOUD_CPP_MD5SUM="875563e29fed339fc56f6d6c7d3c72ca"

# all thirdparties which need to be downloaded is set in array TP_ARCHIVES
TP_ARCHIVES="CLUCENE LIBEVENT OPENSSL THRIFT PROTOBUF GFLAGS GLOG GTEST RAPIDJSON SIMDJSON SNAPPY GPERFTOOLS ZLIB LZ4 BZIP CURL \
            RE2 BOOST LEVELDB BRPC ROCKSDB KRB5 SASL LIBRDKAFKA PULSAR FLATBUFFERS ARROW BROTLI ZSTD S2 H3 BITSHUFFLE CROARINGBITMAP \
            JEMALLOC CCTZ FMT RYU BREAK_PAD HADOOPSRC JDK RAGEL HYPERSCAN MARIADB JINDOSDK AWS_SDK_CPP VPACK OPENTELEMETRY \
            BENCHMARK FAST_FLOAT STARCACHE STREAMVBYTE JANSSON AVRO SERDES GCS_CONNECTOR LZO2 DATASKETCHES \
            FIU LIBDEFLATE LLVM ABSL CARES GRPC SIMDUTF TENANN POCO ICU XSIMD LIBXML2 AZURE LIBDIVIDE PPROF FLAMEGRAPH XXHASH \
            BLAKE3 BENCHGEN LIBNL KAFEL NSJAIL PROMETHEUS_CPP CRC32C NLOHMANN_JSON GOOGLE_CLOUD_CPP"

# Prebuilt Paimon C++ packages use rocky9 (with Lumina) on glibc >= 2.34 and centos7 (without Lumina) on glibc 2.17..2.33.
PAIMON_CPP_SUPPORTED=0
if [[ "$(uname -s)" == "Linux" && -n "${PAIMON_CPP_NAME:-}" ]]; then
    paimon_cpp_glibc_version="$(getconf GNU_LIBC_VERSION 2>/dev/null || true)"
    if [[ "${paimon_cpp_glibc_version}" =~ ^glibc\ ([0-9]+)\.([0-9]+) ]] && \
            (( BASH_REMATCH[1] > 2 || (BASH_REMATCH[1] == 2 && BASH_REMATCH[2] >= 17) )); then
        PAIMON_CPP_SUPPORTED=1
        TP_ARCHIVES="${TP_ARCHIVES} PAIMON_CPP"
    fi
fi

# Prebuilt Lance packages use rocky9 (glibc 2.34 floor) on glibc >= 2.34 and centos7 (glibc 2.17 floor) on glibc 2.17..2.33.
LANCE_SUPPORTED=0
if [[ "$(uname -s)" == "Linux" ]]; then
    lance_glibc_version="$(getconf GNU_LIBC_VERSION 2>/dev/null || true)"
    if [[ "${lance_glibc_version}" =~ ^glibc\ ([0-9]+)\.([0-9]+) ]] && \
            (( BASH_REMATCH[1] > 2 || (BASH_REMATCH[1] == 2 && BASH_REMATCH[2] >= 17) )); then
        LANCE_SUPPORTED=1
        TP_ARCHIVES="${TP_ARCHIVES} LANCE"
    fi
fi

# The official wasmtime C API packages (x86_64 and aarch64) need only the CentOS7 glibc floor:
# the symbols newer than glibc 2.17 that they use (statx, getrandom) are weak, with fallbacks.
WASMTIME_SUPPORTED=0
if [[ "$(uname -s)" == "Linux" ]]; then
    wasmtime_glibc_version="$(getconf GNU_LIBC_VERSION 2>/dev/null || true)"
    if [[ "${wasmtime_glibc_version}" =~ ^glibc\ ([0-9]+)\.([0-9]+) ]] && \
            (( BASH_REMATCH[1] > 2 || (BASH_REMATCH[1] == 2 && BASH_REMATCH[2] >= 17) )); then
        WASMTIME_SUPPORTED=1
        TP_ARCHIVES="${TP_ARCHIVES} WASMTIME"
    fi
fi

if [[ -n "${STARROCKS_TP_VARS_OVERRIDE:-}" ]]; then
    . "${STARROCKS_TP_VARS_OVERRIDE}"
fi
