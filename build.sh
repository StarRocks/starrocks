#!/usr/bin/env bash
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

##############################################################
# This script is used to compile StarRocks
# Usage: 
#    sh build.sh --help
# Eg:
#    sh build.sh                                      build all
#    sh build.sh  --be                                build Backend without clean
#    sh build.sh  --fe --clean                        clean and build Frontend and Spark Dpp application
#    sh build.sh  --fe --be --clean                   clean and build Frontend, Spark Dpp application and Backend
#    sh build.sh  --spark-dpp                         build Spark DPP application alone
#    sh build.sh  --hive-udf                          build Hive UDF alone
#    BUILD_TYPE=build_type ./build.sh --be            build Backend is different mode (build_type could be Release, Debug, or Asan. Default value is Release. To build Backend in Debug mode, you can execute: BUILD_TYPE=Debug ./build.sh --be)
#
# You need to make sure all thirdparty libraries have been
# compiled and installed correctly.
##############################################################
startTime=$(date +%s)
ROOT=`dirname "$0"`
ROOT=`cd "$ROOT"; pwd`
export STARROCKS_HOME=${ROOT}

. "${STARROCKS_HOME}/build-support/build_helpers.sh"

format_time() {
    local epoch="$1"
    if [[ "$OSTYPE" == darwin* ]]; then
        date -r "${epoch}" '+%Y-%m-%d %H:%M:%S'
    else
        date -d "@${epoch}" '+%Y-%m-%d %H:%M:%S'
    fi
}
MACHINE_TYPE=$(uname -m)

is_aarch64_host() {
    [[ "${MACHINE_TYPE}" == "aarch64" || "${MACHINE_TYPE}" == "arm64" ]]
}

if [ -z $BUILD_TYPE ]; then
    export BUILD_TYPE=Release
fi

if [ -z $CMAKE_BUILD_PREFIX ]; then
    CMAKE_BUILD_PREFIX=${STARROCKS_HOME}/be
fi

cd $STARROCKS_HOME
if [ -z $STARROCKS_VERSION ]; then
    tag_name=$(git describe --tags --exact-match 2>/dev/null)
    branch_name=$(git symbolic-ref -q --short HEAD)
    if [ ! -z $tag_name ]; then
        export STARROCKS_VERSION=$tag_name
    elif [ ! -z $branch_name ]; then
        export STARROCKS_VERSION=$branch_name
    else
        export STARROCKS_VERSION=$(git rev-parse --short=7 HEAD)
    fi
fi

if [ -z $STARROCKS_COMMIT_HASH ] ; then
    export STARROCKS_COMMIT_HASH=$(git rev-parse --short=7 HEAD)
fi

set -eo pipefail
if starrocks_is_darwin; then
    starrocks_setup_darwin_build_env
else
    . ${STARROCKS_HOME}/env.sh
fi

if starrocks_is_darwin ; then
    PARALLEL=$(starrocks_detect_parallelism)
    # Darwin thirdparty is prepared separately and validated before BE configure.
else
    # Resolve ARM CRC32 configuration before third-party build
    # 1. Start with environment variable if provided, otherwise default ON
    if [[ -z "${USE_ARM_CRC32}" ]]; then
        RESOLVED_ARM_CRC32=ON
    else
        RESOLVED_ARM_CRC32="${USE_ARM_CRC32}"
    fi

    # 2. Hardware auto-detection overrides default (must have CRC on all cores)
    if [[ -z "${USE_ARM_CRC32}" && -e /proc/cpuinfo && ("${MACHINE_TYPE}" == "aarch64" || "${MACHINE_TYPE}" == "arm64") ]]; then
        features_count=$(grep -c '^Features' /proc/cpuinfo 2>/dev/null || true)
        features_count=${features_count:-0}
        crc_count=$(grep '^Features' /proc/cpuinfo 2>/dev/null | grep -E -c '\bcrc32\b' || true)
        crc_count=${crc_count:-0}
        if [[ ${features_count} -eq 0 || ${crc_count} -lt ${features_count} ]]; then
            RESOLVED_ARM_CRC32=OFF
        fi
    fi

    # 3. CLI arguments override everything
    for arg in "$@"; do
        if [[ "$arg" == "--without-arm-crc32" ]]; then
            RESOLVED_ARM_CRC32=OFF
        elif [[ "$arg" == "--with-arm-crc32" ]]; then
            RESOLVED_ARM_CRC32=ON
        fi
    done

    export THIRD_PARTY_BUILD_WITH_ARM_CRC="${RESOLVED_ARM_CRC32}"
    export USE_ARM_CRC32="${RESOLVED_ARM_CRC32}"

    if [[ ! -f ${STARROCKS_THIRDPARTY}/installed/llvm/lib/libLLVMInstCombine.a ]]; then
        echo "Thirdparty libraries need to be build ..."
        ${STARROCKS_THIRDPARTY}/build-thirdparty.sh
    fi
    host_parallelism=$(starrocks_detect_parallelism)
    PARALLEL=$[$host_parallelism/4+1]
fi

# Check args
usage() {
  echo "
Usage: $0 <options>
  Optional options:
     --be               build Backend
     --format-lib       build StarRocks format library, only with shared-data mode cluster
     --fe               build Frontend and Spark Dpp application
     --spark-dpp        build Spark DPP application
     --hive-udf         build Hive UDF
     --clean            clean and build target
     --enable-shared-data
                        build Backend with shared-data feature support
     --use-staros       DEPRECATED, an alias of --enable-shared-data option
     --with-gcov        build Backend with gcov, has an impact on performance
     --without-gcov     build Backend without gcov(default)
     --with-bench       build Backend with bench(default without bench)
     --without-connector-benchmark
                        build Backend without the benchgen-backed benchmark connector
     --without-connector-elasticsearch
                        build Backend without the Elasticsearch connector
     --without-connector-jdbc
                        build Backend without the JDBC connector
     --with-connector-kudu
                        build Frontend and Backend with Kudu support (default)
     --without-connector-kudu
                        build Frontend and Backend without Kudu support
     --without-connector-mysql
                        build Backend without the MySQL connector
     --with-connector-lance
                        enable the Lance connector (requires the Lance thirdparty package)
     --without-connector-lance
                        build Backend without the Lance connector
     --with-dynamic     build Backend with dynamic linking of individual StarRocks modules (developer option)
     --with-clang-tidy  build Backend with clang-tidy(default without clang-tidy)
     --with-glibc-compat
                        build Backend with the glibc compatibility shim, so the binary also
                        runs on hosts whose glibc is older than the build image's, and check
                        the produced artifacts against that floor (default without).
                        Floors: GLIBC_ABI_MAX (default 2.35), GLIBCXX_ABI_MAX (default 3.4.30)
     --without-java-ext build Backend without java-extensions(default with java-extensions)
     --with-thin-archive
                        build Backend with thin static archives to avoid large-archive ranlib failures
     --without-pch      build Backend without precompiled headers(default with pch)
     --without-starcache
                        build Backend without starcache library
     --without-paimon-cpp
                        build Backend without the paimon-cpp native reader and its
                        shared libraries (default with paimon-cpp; forced off on macOS,
                        where thirdparty does not build paimon-cpp)
     -j                 build Backend parallel
     --output-compile-time 
                        save a list of the compile time for every C++ file in ${ROOT}/compile_times.txt.
                        Turning this option on automatically disables ccache.
     --without-tenann
                        build without vector index tenann library
     --configure-only   run CMake configure only for Backend/Format Lib and skip compilation
                        (used by ci-tool changed-file clang-tidy mode)
     --with-compress-debug-symbol {ON|OFF}
                        build with compressing debug symbol. (default: $WITH_COMPRESS)
     --with-source-file-relative-path {ON|OFF}
                        build source file with relative path. (default: $WITH_RELATIVE_SRC_PATH)
     --without-avx2     build Backend without avx2(instruction)
     --without-arm-crc32
                        build ARM64 Backend without CRC32 instructions
     --with-arm-crc32
                        build ARM64 Backend with CRC32 instructions
     --without-arm-pmull
                        build ARM64 Backend without PMULL instructions
     --with-arm-pmull
                        build ARM64 Backend with PMULL instructions
     --with-maven-batch-mode {ON|OFF}
                        build maven project in batch mode (default: $WITH_MAVEN_BATCH_MODE)
     --output           specify the output directory (default: $STARROCKS_HOME/output)
     --disable-java-check-style
                        disable Java checkstyle checks during build (default: $DISABLE_JAVA_CHECK_STYLE)
     -h,--help          Show this help message
  Eg.
    $0                                           build all
    $0 --be                                      build Backend without clean
    $0 --format-lib                              build StarRocks format library without clean
    $0 --fe --clean                              clean and build Frontend and Spark Dpp application
    $0 --fe --be --clean                         clean and build Frontend, Spark Dpp application and Backend
    $0 --spark-dpp                               build Spark DPP application alone
    $0 --hive-udf                                build Hive UDF
    $0 --be --output PATH                        build Backend that outputs results to a specified path (relative paths are supported).
    BUILD_TYPE=build_type ./build.sh --be        build Backend is different mode (build_type could be Release, Debug, or Asan. Default value is Release. To build Backend in Debug mode, you can execute: BUILD_TYPE=Debug ./build.sh --be)
    DISABLE_JAVA_CHECK_STYLE=ON ./build.sh       build with Java checkstyle disabled
  "
  exit 1
}

GETOPT_BIN="$(starrocks_resolve_getopt_bin)" || exit 1

OPTS=$(${GETOPT_BIN} \
  -n $0 \
  -o 'hj:' \
  -l 'be' \
  -l 'format-lib' \
  -l 'fe' \
  -l 'spark-dpp' \
  -l 'hive-udf' \
  -l 'clean' \
  -l 'with-gcov' \
  -l 'with-bench' \
  -l 'without-connector-benchmark' \
  -l 'without-connector-elasticsearch' \
  -l 'without-connector-jdbc' \
  -l 'with-connector-kudu' \
  -l 'without-connector-kudu' \
  -l 'without-connector-mysql' \
  -l 'with-connector-lance' \
  -l 'without-connector-lance' \
  -l 'with-dynamic' \
  -l 'module' \
  -l 'with-clang-tidy' \
  -l 'with-glibc-compat' \
  -l 'without-gcov' \
  -l 'without-java-ext' \
  -l 'with-thin-archive' \
  -l 'without-pch' \
  -l 'without-starcache' \
  -l 'without-paimon-cpp' \
  -l 'with-brpc-keepalive' \
  -l 'use-staros' \
  -l 'enable-shared-data' \
  -l 'output-compile-time' \
  -l 'without-tenann' \
  -l 'configure-only' \
  -l 'with-compress-debug-symbol:' \
  -l 'with-source-file-relative-path:' \
  -l 'without-avx2' \
  -l 'without-arm-crc32' \
  -l 'with-arm-crc32' \
  -l 'without-arm-pmull' \
  -l 'with-arm-pmull' \
  -l 'with-maven-batch-mode:' \
  -l 'output:' \
  -l 'help' \
  -l 'disable-java-check-style' \
  -- "$@")

if [ $? != 0 ] ; then
    usage
fi

eval set -- "$OPTS"

BUILD_BE=
BUILD_FORMAT_LIB=
BUILD_FE=
BUILD_SPARK_DPP=
BUILD_HIVE_UDF=
CLEAN=
WITH_GCOV=OFF
WITH_BENCH=OFF
WITH_CONNECTOR_BENCHMARK=ON
WITH_CONNECTOR_ELASTICSEARCH=ON
WITH_CONNECTOR_JDBC=ON
WITH_CONNECTOR_KUDU=ON
WITH_CONNECTOR_MYSQL=ON
WITH_CONNECTOR_LANCE=${WITH_CONNECTOR_LANCE:-OFF}
WITH_CLANG_TIDY=OFF
WITH_GLIBC_COMPAT=OFF
WITH_COMPRESS=ON
THIN_ARCHIVE=OFF
if starrocks_is_darwin; then
    WITH_STARCACHE=OFF
else
    WITH_STARCACHE=ON
fi
WITH_PCH=ON
WITH_PAIMON_CPP=ON
USE_STAROS=OFF
BUILD_JAVA_EXT=ON
OUTPUT_COMPILE_TIME=OFF
if starrocks_is_darwin; then
    WITH_TENANN=OFF
else
    WITH_TENANN=ON
fi
CONFIGURE_ONLY=OFF
WITH_RELATIVE_SRC_PATH=ON
ENABLE_MULTI_DYNAMIC_LIBS=OFF
BUILD_BE_MODULE=all

# Default to OFF, turn it ON if current shell is non-interactive
WITH_MAVEN_BATCH_MODE=OFF
if [ -x "$(command -v tty)" ] ; then
    # has `tty` and `tty` cmd indicates a non-interactive shell.
    if ! tty -s >/dev/null 2>&1; then
        WITH_MAVEN_BATCH_MODE=ON
    fi
fi

MSG=""
MSG_FE="Frontend"
MSG_DPP="Spark Dpp application"
MSG_BE="Backend"
MSG_FORMAT_LIB="Format Lib"
if [[ -z ${USE_AVX2} ]]; then
    USE_AVX2=ON
fi
if [[ -z ${USE_AVX512} ]]; then
    ## Disable it by default
    USE_AVX512=OFF
fi
if [[ -z ${USE_SSE4_2} ]]; then
    USE_SSE4_2=ON
fi
if [[ -z ${USE_BMI_2} ]]; then
    USE_BMI_2=ON
fi
if [[ -z ${USE_ARM_CRC32} ]]; then
    USE_ARM_CRC32=ON
fi
if [[ -z ${USE_ARM_PMULL} ]]; then
    USE_ARM_PMULL=ON
fi
if [[ -z ${ENABLE_JIT} ]]; then
    if starrocks_is_darwin; then
        ENABLE_JIT=OFF
    else
        ENABLE_JIT=ON
    fi
fi
if [[ -z ${DISABLE_JAVA_CHECK_STYLE} ]]; then
    DISABLE_JAVA_CHECK_STYLE=OFF
fi

if [[ -z ${CCACHE} ]] && [[ -x "$(command -v ccache)" ]]; then
    CCACHE=ccache
    export CCACHE_SLOPPINESS="pch_defines,include_file_mtime,time_macros,include_file_ctime"
fi

if [ -e /proc/cpuinfo ] ; then
    # detect cpuinfo
    if [[ -z $(grep -o 'avx[^ ]\+' /proc/cpuinfo) ]]; then
        USE_AVX2=OFF
    fi
    if [[ -z $(grep -o 'avx512' /proc/cpuinfo) ]]; then
        USE_AVX512=OFF
    fi
    if [[ -z $(grep -o 'sse4[^ ]*' /proc/cpuinfo) ]]; then
        USE_SSE4_2=OFF
    fi
    if [[ -z $(grep -o 'bmi2' /proc/cpuinfo) ]]; then
        USE_BMI_2=OFF
    fi
fi

if [[ -z ${ENABLE_FAULT_INJECTION} ]]; then
    ENABLE_FAULT_INJECTION=OFF
fi

HELP=0
if [ $# == 1 ] ; then
    # default. `sh build.sh``
    BUILD_BE=1
    BUILD_FE=1
    BUILD_SPARK_DPP=1
    BUILD_HIVE_UDF=1
    BUILD_FORMAT_LIB=0
    CLEAN=0
elif [[ $OPTS =~ "-j " ]] && [ $# == 3 ]; then
    # default. `sh build.sh -j 32`
    BUILD_BE=1
    BUILD_FE=1
    BUILD_SPARK_DPP=1
    BUILD_HIVE_UDF=1
    BUILD_FORMAT_LIB=0
    CLEAN=0
    PARALLEL=$2
else
    BUILD_BE=0
    BUILD_FORMAT_LIB=0
    BUILD_FE=0
    BUILD_SPARK_DPP=0
    BUILD_HIVE_UDF=0
    CLEAN=0
    while true; do
        case "$1" in
            --be) BUILD_BE=1 ; shift ;;
            --format-lib) BUILD_FORMAT_LIB=1 ; shift ;;
            --fe) BUILD_FE=1 ; shift ;;
            --spark-dpp) BUILD_SPARK_DPP=1 ; shift ;;
            --hive-udf) BUILD_HIVE_UDF=1 ; shift ;;
            --clean) CLEAN=1 ; shift ;;
            --with-gcov) WITH_GCOV=ON; shift ;;
            --without-gcov) WITH_GCOV=OFF; shift ;;
            --enable-shared-data|--use-staros) USE_STAROS=ON; shift ;;
            --with-bench) WITH_BENCH=ON; shift ;;
            --without-connector-benchmark) WITH_CONNECTOR_BENCHMARK=OFF; shift ;;
            --without-connector-elasticsearch) WITH_CONNECTOR_ELASTICSEARCH=OFF; shift ;;
            --without-connector-jdbc) WITH_CONNECTOR_JDBC=OFF; shift ;;
            --with-connector-kudu) WITH_CONNECTOR_KUDU=ON; shift ;;
            --without-connector-kudu) WITH_CONNECTOR_KUDU=OFF; shift ;;
            --without-connector-mysql) WITH_CONNECTOR_MYSQL=OFF; shift ;;
            --with-connector-lance) WITH_CONNECTOR_LANCE=ON; shift ;;
            --without-connector-lance) WITH_CONNECTOR_LANCE=OFF; shift ;;
            --with-dynamic) ENABLE_MULTI_DYNAMIC_LIBS=ON; shift ;;
            --module) BUILD_BE_MODULE=$2; shift 2 ;;
            --with-clang-tidy) WITH_CLANG_TIDY=ON; shift ;;
            --with-glibc-compat) WITH_GLIBC_COMPAT=ON; shift ;;
            --without-java-ext) BUILD_JAVA_EXT=OFF; shift ;;
            --with-thin-archive) THIN_ARCHIVE=ON; shift ;;
            --without-pch) WITH_PCH=OFF; shift ;;
            --without-starcache) WITH_STARCACHE=OFF; shift ;;
            --without-paimon-cpp) WITH_PAIMON_CPP=OFF; shift ;;
            --output-compile-time) OUTPUT_COMPILE_TIME=ON; shift ;;
            --without-tenann) WITH_TENANN=OFF; shift ;;
            --configure-only) CONFIGURE_ONLY=ON; shift ;;
            --without-avx2) USE_AVX2=OFF; shift ;;
            --without-arm-crc32) USE_ARM_CRC32=OFF; shift ;;
            --with-arm-crc32) USE_ARM_CRC32=ON; shift ;;
            --without-arm-pmull) USE_ARM_PMULL=OFF; shift ;;
            --with-arm-pmull) USE_ARM_PMULL=ON; shift ;;
            --with-compress-debug-symbol) WITH_COMPRESS=$2 ; shift 2 ;;
            --with-source-file-relative-path) WITH_RELATIVE_SRC_PATH=$2 ; shift 2 ;;
            --with-maven-batch-mode) WITH_MAVEN_BATCH_MODE=$2 ; shift 2 ;;
            --output) STARROCKS_OUTPUT=$2 ; shift 2 ;;
            -h) HELP=1; shift ;;
            --help) HELP=1; shift ;;
            -j) PARALLEL=$2; shift 2 ;;
            --disable-java-check-style) DISABLE_JAVA_CHECK_STYLE=ON; shift ;;
            --) shift ;  break ;;
            *) echo "Internal error" ; exit 1 ;;
        esac
    done
fi

if [[ "${BUILD_TYPE}" == "ASAN" && "${WITH_GCOV}" == "ON" ]]; then
    echo "Error: ASAN and gcov cannot be enabled at the same time. Please disable one of them."
    exit 1
fi

# paimon-cpp and Lance are not supported on macOS
if starrocks_is_darwin; then
    WITH_PAIMON_CPP=OFF
    WITH_CONNECTOR_LANCE=OFF
fi

if [[ ${HELP} -eq 1 ]]; then
    usage
    exit
fi

if [ ${CLEAN} -eq 1 ] && [ ${BUILD_BE} -eq 0 ] && [ ${BUILD_FORMAT_LIB} -eq 0 ] && [ ${BUILD_FE} -eq 0 ] && [ ${BUILD_SPARK_DPP} -eq 0 ] && [ ${BUILD_HIVE_UDF} -eq 0 ]; then
    echo "--clean can not be specified without --fe or --be or --format-lib or --spark-dpp or --hive-udf"
    exit 1
fi
if [ ${BUILD_BE} -eq 1 ] && [ ${BUILD_FORMAT_LIB} -eq 1 ]; then
    echo "--format-lib can not be specified with --be"
    exit 1
fi
if [ ${BUILD_FORMAT_LIB} -eq 1 ]; then
    echo "do not build java extensions when build format-lib."
    BUILD_JAVA_EXT=OFF
fi

if starrocks_is_darwin && { [ ${BUILD_BE} -eq 1 ] || [ ${BUILD_FORMAT_LIB} -eq 1 ]; }; then
    starrocks_validate_darwin_thirdparty
fi

echo "Get params:
    BUILD_BE                    -- $BUILD_BE
    BUILD_FORMAT_LIB            -- $BUILD_FORMAT_LIB
    BE_CMAKE_TYPE               -- $BUILD_TYPE
    BUILD_FE                    -- $BUILD_FE
    BUILD_SPARK_DPP             -- $BUILD_SPARK_DPP
    BUILD_HIVE_UDF              -- $BUILD_HIVE_UDF
    CCACHE                      -- ${CCACHE}
    CLEAN                       -- $CLEAN
    WITH_GCOV                   -- $WITH_GCOV
    WITH_BENCH                  -- $WITH_BENCH
    WITH_CONNECTOR_BENCHMARK    -- $WITH_CONNECTOR_BENCHMARK
    WITH_CONNECTOR_ELASTICSEARCH -- $WITH_CONNECTOR_ELASTICSEARCH
    WITH_CONNECTOR_JDBC         -- $WITH_CONNECTOR_JDBC
    WITH_CONNECTOR_KUDU         -- $WITH_CONNECTOR_KUDU
    WITH_CONNECTOR_MYSQL        -- $WITH_CONNECTOR_MYSQL
    WITH_CONNECTOR_LANCE        -- $WITH_CONNECTOR_LANCE
    WITH_CLANG_TIDY             -- $WITH_CLANG_TIDY
    WITH_GLIBC_COMPAT           -- $WITH_GLIBC_COMPAT
    WITH_COMPRESS_DEBUG_SYMBOL  -- $WITH_COMPRESS
    THIN_ARCHIVE                -- $THIN_ARCHIVE
    WITH_STARCACHE              -- $WITH_STARCACHE
    WITH_PAIMON_CPP             -- $WITH_PAIMON_CPP
    WITH_PCH                    -- $WITH_PCH
    ENABLE_SHARED_DATA          -- $USE_STAROS
    USE_AVX2                    -- $USE_AVX2
    USE_AVX512                  -- $USE_AVX512
    USE_SSE4_2                  -- $USE_SSE4_2
    USE_BMI_2                   -- $USE_BMI_2
    USE_ARM_CRC32               -- $USE_ARM_CRC32
    USE_ARM_PMULL               -- $USE_ARM_PMULL
    PARALLEL                    -- $PARALLEL
    ENABLE_FAULT_INJECTION      -- $ENABLE_FAULT_INJECTION
    BUILD_JAVA_EXT              -- $BUILD_JAVA_EXT
    OUTPUT_COMPILE_TIME         -- $OUTPUT_COMPILE_TIME
    WITH_TENANN                 -- $WITH_TENANN
    WITH_RELATIVE_SRC_PATH      -- $WITH_RELATIVE_SRC_PATH
    WITH_MAVEN_BATCH_MODE       -- $WITH_MAVEN_BATCH_MODE
    DISABLE_JAVA_CHECK_STYLE    -- $DISABLE_JAVA_CHECK_STYLE
    ENABLE_MULTI_DYNAMIC_LIBS   -- $ENABLE_MULTI_DYNAMIC_LIBS
    BUILD_BE_MODULE             -- $BUILD_BE_MODULE
"

check_tool()
{
    local toolname=$1
    if [ -e $STARROCKS_THIRDPARTY/installed/bin/$toolname ] ; then
        return 0
    fi
    if which $toolname &>/dev/null ; then
        return 0
    fi
    return 1
}

# check protoc and thrift
for tool in protoc thrift
do
    if ! check_tool $tool ; then
        echo "Can't find command tool '$tool'!"
        exit 1
    fi
done

# Clean and build generated code
if [ ${BUILD_BE} -eq 1 ] || [ ${BUILD_FORMAT_LIB} -eq 1 ] ; then
    echo "Build script-generated code"
    cd ${STARROCKS_HOME}/gensrc
    if [ ${CLEAN} -eq 1 ]; then
       make clean
    fi
    make script
fi
cd ${STARROCKS_HOME}

JAVA_LIBRARY_PATH=""
if starrocks_is_darwin; then
    if [[ -d "${JAVA_HOME}/lib/server" ]]; then
        JAVA_LIBRARY_PATH="${JAVA_HOME}/lib/server:${JAVA_HOME}/lib"
    fi
elif is_aarch64_host; then
    JAVA_LIBRARY_PATH=${JAVA_HOME}/jre/lib/aarch64/server/
else
    JAVA_LIBRARY_PATH=${JAVA_HOME}/jre/lib/amd64/server/
fi
if [[ -n "${JAVA_LIBRARY_PATH}" ]]; then
    export LIBRARY_PATH="${JAVA_LIBRARY_PATH}${LIBRARY_PATH:+:${LIBRARY_PATH}}"
fi

addon_mvn_opts=""
if [ "x$WITH_MAVEN_BATCH_MODE" = "xON" ] ; then
    # this option is only available with mvn >= 3.6
    addon_mvn_opts="--batch-mode"
fi

if [ "x$DISABLE_JAVA_CHECK_STYLE" = "xON" ] ; then
    # Add checkstyle.skip parameter to disable Java checkstyle
    addon_mvn_opts="${addon_mvn_opts} -Dcheckstyle.skip=true"
fi

java_ext_mvn_opts=()
if [ "${WITH_CONNECTOR_KUDU}" = "OFF" ]; then
    addon_mvn_opts="${addon_mvn_opts} -Dkudu.dependency.scope=provided"
    java_ext_mvn_opts=(-pl '!kudu-reader')
fi

# Clean and build Backend
if [ ${BUILD_BE} -eq 1 ] || [ ${BUILD_FORMAT_LIB} -eq 1 ] ; then
    if ! ${CMAKE_CMD} --version; then
        echo "Error: cmake is not found"
        exit 1
    fi

    # When build starrocks format lib, USE_STAROS must be ON
    if [ ${BUILD_FORMAT_LIB} -eq 1 ] ; then
        USE_STAROS=ON
        WITH_TENANN=OFF
    fi

    CMAKE_BUILD_TYPE=$BUILD_TYPE
    echo "Build Backend: ${CMAKE_BUILD_TYPE}"
    CMAKE_BUILD_DIR=${CMAKE_BUILD_PREFIX}/build_${CMAKE_BUILD_TYPE}
    if [ "${WITH_GCOV}" = "ON" ]; then
        CMAKE_BUILD_DIR=${CMAKE_BUILD_PREFIX}/build_${CMAKE_BUILD_TYPE}_gcov
    fi
    if [ ${BUILD_FORMAT_LIB} -eq 1 ] ; then
        CMAKE_BUILD_DIR=${CMAKE_BUILD_PREFIX}/build_${CMAKE_BUILD_TYPE}_format-lib
    fi

    if [ ${CLEAN} -eq 1 ]; then
        rm -rf $CMAKE_BUILD_DIR
        rm -rf ${STARROCKS_HOME}/be/output/
    fi
    mkdir -p ${CMAKE_BUILD_DIR}
    starrocks_reset_stale_darwin_cmake_cache "${CMAKE_BUILD_DIR}"

    source ${STARROCKS_HOME}/bin/common.sh

    cd ${CMAKE_BUILD_DIR}
    if [ "${USE_STAROS}" == "ON"  ]; then
      if [ -z "$STARLET_INSTALL_DIR" ] ; then
        # assume starlet_thirdparty is installed to ${STARROCKS_THIRDPARTY}/installed/starlet/
        STARLET_INSTALL_DIR=${STARROCKS_THIRDPARTY}/installed/starlet
      fi
      export STARLET_INSTALL_DIR
    fi
    
    if [ "${OUTPUT_COMPILE_TIME}" == "ON" ]; then
        rm -f ${ROOT}/compile_times.txt
        CXX_COMPILER_LAUNCHER=${ROOT}/build-support/compile_time.sh
    else
        CXX_COMPILER_LAUNCHER=${CCACHE}
    fi
    if [ "${WITH_CLANG_TIDY}" == "ON" ];then
        # this option cannot work with clang-14
        WITH_COMPRESS=OFF
    fi
    if [ "${CONFIGURE_ONLY}" == "ON" ]; then
        # Configure-only mode does not build targets, so no .pch artifacts are generated.
        # Disable PCH to avoid compile_commands.json referencing missing cmake_pch.hxx.pch files.
        WITH_PCH=OFF
    fi


    ${CMAKE_CMD} -G "${CMAKE_GENERATOR}"                                \
                  -DSTARROCKS_PRECONFIG_MODE=OFF                       \
                  -DSTARROCKS_THIRDPARTY=${STARROCKS_THIRDPARTY}        \
                  -DSTARROCKS_HOME=${STARROCKS_HOME}                    \
                  -DSTARLET_INSTALL_DIR=${STARLET_INSTALL_DIR}          \
                  -DCMAKE_CXX_COMPILER_LAUNCHER=${CXX_COMPILER_LAUNCHER} \
                  -DCMAKE_BUILD_TYPE=${CMAKE_BUILD_TYPE}                \
                  -DMAKE_TEST=OFF -DWITH_GCOV=${WITH_GCOV}              \
                  -DUSE_AVX2=$USE_AVX2 -DUSE_AVX512=$USE_AVX512         \
                  -DUSE_SSE4_2=$USE_SSE4_2 -DUSE_BMI_2=$USE_BMI_2       \
                  -DUSE_ARM_CRC32=$USE_ARM_CRC32                       \
                  -DUSE_ARM_PMULL=$USE_ARM_PMULL                       \
                  -DWITH_BENCH=${WITH_BENCH}                            \
                  -DWITH_CONNECTOR_BENCHMARK=${WITH_CONNECTOR_BENCHMARK} \
                  -DWITH_CONNECTOR_ELASTICSEARCH=${WITH_CONNECTOR_ELASTICSEARCH} \
                  -DWITH_CONNECTOR_JDBC=${WITH_CONNECTOR_JDBC}            \
                  -DWITH_CONNECTOR_KUDU=${WITH_CONNECTOR_KUDU}            \
                  -DWITH_CONNECTOR_MYSQL=${WITH_CONNECTOR_MYSQL}          \
                  -DWITH_CONNECTOR_LANCE=${WITH_CONNECTOR_LANCE}          \
                  -DENABLE_MULTI_DYNAMIC_LIBS=${ENABLE_MULTI_DYNAMIC_LIBS}\
                  -DWITH_CLANG_TIDY=${WITH_CLANG_TIDY}                  \
                  -DWITH_GLIBC_COMPAT=${WITH_GLIBC_COMPAT}              \
                  -DWITH_COMPRESS=${WITH_COMPRESS}                      \
                  -DTHIN_ARCHIVE=${THIN_ARCHIVE}                        \
                  -DWITH_STARCACHE=${WITH_STARCACHE}                    \
                  -DWITH_PAIMON_CPP=${WITH_PAIMON_CPP}                  \
                  -DWITH_PCH=${WITH_PCH}                                \
                  -DUSE_STAROS=${USE_STAROS}                            \
                  -DENABLE_FAULT_INJECTION=${ENABLE_FAULT_INJECTION}    \
                  -DBUILD_BE=${BUILD_BE}                                \
                  -DWITH_TENANN=${WITH_TENANN}                          \
                  -DSTARROCKS_JIT_ENABLE=${ENABLE_JIT}                  \
                  -DCMAKE_EXPORT_COMPILE_COMMANDS=ON                    \
                  -DBUILD_FORMAT_LIB=${BUILD_FORMAT_LIB}                \
                  -DWITH_RELATIVE_SRC_PATH=${WITH_RELATIVE_SRC_PATH}    \
                  ${STARROCKS_HOME}/be

    if [ "${CONFIGURE_ONLY}" == "ON" ]; then
        echo "Configure only mode: skip Backend build."
        exit 0
    fi

    if [ "${BUILD_BE_MODULE}" != "all" ] ; then
        echo "build Backend module: ${BUILD_BE_MODULE}"
        time ${BUILD_SYSTEM} -j${PARALLEL} $BUILD_BE_MODULE
    else
        echo "Build all Backend modules"
        time ${BUILD_SYSTEM} -j${PARALLEL}
    fi

    if [ "${WITH_CLANG_TIDY}" == "ON" ];then
        exit 0
    fi

    # install target
    if [ "${BUILD_BE_MODULE}" != "all" ] ; then
        echo "install Backend module: ${BUILD_BE_MODULE}"
        ${CMAKE_CMD} -DCOMPONENT=$BUILD_BE_MODULE -P cmake_install.cmake
    else 
        ${BUILD_SYSTEM} install
    fi


    # Build Java Extensions
    if [ ${BUILD_JAVA_EXT} = "ON" ]; then
        echo "Build Java Extensions"
        cd ${STARROCKS_HOME}/java-extensions
        if [ ${CLEAN} -eq 1 ]; then
            ${MVN_CMD} clean
        fi
        ${MVN_CMD} $addon_mvn_opts "${java_ext_mvn_opts[@]}" package -DskipTests -T ${PARALLEL}
        cd ${STARROCKS_HOME}
    else
        echo "Skip Building Java Extensions"
    fi
fi

cd ${STARROCKS_HOME}

# Assesmble FE modules
FE_MODULES=
if [ ${BUILD_FE} -eq 1 ] || [ ${BUILD_SPARK_DPP} -eq 1 ] || [ ${BUILD_HIVE_UDF} -eq 1 ]; then
    if [ ${BUILD_SPARK_DPP} -eq 1 ]; then
        FE_MODULES="fe-testing,plugin/spark-dpp"
    fi
    if [ ${BUILD_HIVE_UDF} -eq 1 ]; then
        FE_MODULES="fe-testing,plugin/hive-udf"
    fi
    if [ ${BUILD_FE} -eq 1 ]; then
        FE_MODULES="plugin/hive-udf,fe-testing,plugin/spark-dpp,fe-server"
    fi
fi

# Clean and build Frontend
if [ ${FE_MODULES}x != ""x ]; then
    echo "Build Frontend Modules: $FE_MODULES"
    cd ${STARROCKS_HOME}/fe
    if [ ${CLEAN} -eq 1 ]; then
        ${MVN_CMD} clean
    fi
    # clean phase is explicited by `--clean` option, don't bother doing clean again.
    ${MVN_CMD} $addon_mvn_opts package -am -pl ${FE_MODULES} -DskipTests -Dmaven.clean.skip=true -T ${PARALLEL}
    cd ${STARROCKS_HOME}/java-extensions
    ${MVN_CMD} $addon_mvn_opts package -am -pl hadoop-ext -DskipTests -T ${PARALLEL}
    if [ "${WITH_CONNECTOR_LANCE}" = "ON" ] && [ ${BUILD_FE} -eq 1 ]; then
        ${MVN_CMD} $addon_mvn_opts -f lance-metadata/pom.xml clean package -DskipTests
    fi
    cd ${STARROCKS_HOME}
fi


# Clean and prepare output dir
STARROCKS_OUTPUT=${STARROCKS_OUTPUT:="${STARROCKS_HOME}/output/"}
echo "OUTPUT DIR=${STARROCKS_OUTPUT}"
mkdir -p ${STARROCKS_OUTPUT}

# Copy Frontend and Backend
if [ ${BUILD_FE} -eq 1 -o ${BUILD_SPARK_DPP} -eq 1 ]; then
    if [ ${BUILD_FE} -eq 1 ]; then
        install -d ${STARROCKS_OUTPUT}/fe/bin ${STARROCKS_OUTPUT}/fe/conf/ \
                   ${STARROCKS_OUTPUT}/fe/webroot/ ${STARROCKS_OUTPUT}/fe/lib/ \
                   ${STARROCKS_OUTPUT}/fe/spark-dpp/ ${STARROCKS_OUTPUT}/fe/hive-udf

        cp -r -p ${STARROCKS_HOME}/bin/*_fe.sh ${STARROCKS_OUTPUT}/fe/bin/
        cp -r -p ${STARROCKS_HOME}/bin/show_fe_version.sh ${STARROCKS_OUTPUT}/fe/bin/
        cp -r -p ${STARROCKS_HOME}/bin/common.sh ${STARROCKS_OUTPUT}/fe/bin/
        cp -r -p ${STARROCKS_HOME}/conf/fe.conf ${STARROCKS_OUTPUT}/fe/conf/
        cp -r -p ${STARROCKS_HOME}/conf/udf_security.policy ${STARROCKS_OUTPUT}/fe/conf/
        cp -r -p ${STARROCKS_HOME}/conf/hadoop_env.sh ${STARROCKS_OUTPUT}/fe/conf/
        cp -r -p ${STARROCKS_HOME}/conf/core-site.xml ${STARROCKS_OUTPUT}/fe/conf/
        cp -r -p ${STARROCKS_HOME}/conf/cluster_snapshot.yaml ${STARROCKS_OUTPUT}/fe/conf/
        cp -r -p ${STARROCKS_HOME}/conf/failpoint.btm ${STARROCKS_OUTPUT}/fe/conf/

        rm -rf ${STARROCKS_OUTPUT}/fe/lib/*
        cp -r -p ${STARROCKS_HOME}/fe/fe-server/target/lib/* ${STARROCKS_OUTPUT}/fe/lib/
        cp -r -p ${STARROCKS_HOME}/fe/fe-server/target/starrocks-fe.jar ${STARROCKS_OUTPUT}/fe/lib/
        cp -r -p ${STARROCKS_HOME}/java-extensions/hadoop-ext/target/starrocks-hadoop-ext.jar ${STARROCKS_OUTPUT}/fe/lib/
        if [ "${WITH_CONNECTOR_LANCE}" = "ON" ]; then
            install -d "${STARROCKS_OUTPUT}/fe/lib/lance-metadata-lib"
            cp -p ${STARROCKS_HOME}/java-extensions/lance-metadata/target/lib/*.jar \
                  ${STARROCKS_HOME}/java-extensions/lance-metadata/target/starrocks-lance-metadata.jar \
                  "${STARROCKS_OUTPUT}/fe/lib/lance-metadata-lib/"
        fi
        cp -r -p ${STARROCKS_HOME}/webroot/* ${STARROCKS_OUTPUT}/fe/webroot/
        cp -r -p ${STARROCKS_HOME}/fe/plugin/spark-dpp/target/spark-dpp-*-jar-with-dependencies.jar ${STARROCKS_OUTPUT}/fe/spark-dpp/
        cp -r -p ${STARROCKS_HOME}/fe/plugin/hive-udf/target/hive-udf-*.jar ${STARROCKS_OUTPUT}/fe/hive-udf/
        MSG="${MSG} √ ${MSG_FE}"
    elif [ ${BUILD_SPARK_DPP} -eq 1 ]; then
        install -d ${STARROCKS_OUTPUT}/fe/spark-dpp/
        rm -rf ${STARROCKS_OUTPUT}/fe/spark-dpp/*
        cp -r -p ${STARROCKS_HOME}/fe/plugin/spark-dpp/target/spark-dpp-*-jar-with-dependencies.jar ${STARROCKS_OUTPUT}/fe/spark-dpp/
        cp -r -p ${STARROCKS_HOME}/fe/plugin/hive-udf/target/hive-udf-*.jar ${STARROCKS_OUTPUT}/fe/hive-udf/
        MSG="${MSG} √ ${MSG_DPP}"
    fi
fi

if [ ${BUILD_FORMAT_LIB} -eq 1 ]; then
    rm -rf ${STARROCKS_OUTPUT}/format-lib/*
    mkdir -p ${STARROCKS_OUTPUT}/format-lib
    cp -r ${STARROCKS_HOME}/be/output/format-lib/* ${STARROCKS_OUTPUT}/format-lib/
    # format $BUILD_TYPE to lower case
    ibuildtype=`echo ${BUILD_TYPE} | tr 'A-Z' 'a-z'`
    if [ "${ibuildtype}" == "release" ] && ! starrocks_is_darwin ; then
        pushd ${STARROCKS_OUTPUT}/format-lib/ &>/dev/null
        FORMAT_LIB=libstarrocks_format.so
        FORMAT_LIB_DEBUGINFO=libstarrocks_format.debuginfo
        echo "Split $FORMAT_LIB debug symbol to $FORMAT_LIB_DEBUGINFO ..."
        # strip be binary
        # if eu-strip is available, can replace following three lines into `eu-strip -g -f starrocks_be.debuginfo starrocks_be`
        objcopy --only-keep-debug $FORMAT_LIB $FORMAT_LIB_DEBUGINFO
        strip --strip-debug $FORMAT_LIB
        objcopy --add-gnu-debuglink=$FORMAT_LIB_DEBUGINFO $FORMAT_LIB
        popd &>/dev/null
    fi
    MSG="${MSG} √ ${MSG_FORMAT_LIB}"
fi

if [ ${BUILD_BE} -eq 1 ]; then
    rm -rf ${STARROCKS_OUTPUT}/be/lib/*
    mkdir -p ${STARROCKS_OUTPUT}/be/lib/jni-packages
    mkdir -p ${STARROCKS_OUTPUT}/be/lib/py-packages

    install -d ${STARROCKS_OUTPUT}/be/bin  \
               ${STARROCKS_OUTPUT}/be/conf \
               ${STARROCKS_OUTPUT}/be/lib/hadoop \
               ${STARROCKS_OUTPUT}/be/www

    cp -r -p ${STARROCKS_HOME}/be/output/bin/* ${STARROCKS_OUTPUT}/be/bin/
    cp -r -p ${STARROCKS_HOME}/be/output/conf/be.conf ${STARROCKS_OUTPUT}/be/conf/
    cp -r -p ${STARROCKS_HOME}/be/output/conf/udf_security.policy ${STARROCKS_OUTPUT}/be/conf/
    cp -r -p ${STARROCKS_HOME}/be/output/conf/be_test.conf ${STARROCKS_OUTPUT}/be/conf/
    cp -r -p ${STARROCKS_HOME}/be/output/conf/cn.conf ${STARROCKS_OUTPUT}/be/conf/
    cp -r -p ${STARROCKS_HOME}/be/output/conf/hadoop_env.sh ${STARROCKS_OUTPUT}/be/conf/
    cp -r -p ${STARROCKS_HOME}/be/output/conf/log4j2.properties ${STARROCKS_OUTPUT}/be/conf/
    cp -r -p ${STARROCKS_HOME}/be/output/conf/core-site.xml ${STARROCKS_OUTPUT}/be/conf/
    cp -r -p ${STARROCKS_HOME}/be/output/lib/type_checker_config.xml ${STARROCKS_OUTPUT}/be/lib/

    if [ "${BUILD_TYPE}" == "ASAN" ]; then
        cp -r -p ${STARROCKS_HOME}/be/output/conf/asan_suppressions.conf ${STARROCKS_OUTPUT}/be/conf/
    fi
    cp -r -p ${STARROCKS_HOME}/be/output/lib/starrocks_be ${STARROCKS_OUTPUT}/be/lib/
    shopt -s nullglob
    be_shared_libs=(${STARROCKS_HOME}/be/output/lib/*.so ${STARROCKS_HOME}/be/output/lib/*.so.*)
    if starrocks_is_darwin; then
        be_shared_libs+=(${STARROCKS_HOME}/be/output/lib/*.dylib ${STARROCKS_HOME}/be/output/lib/*.dylib.*)
    fi
    if (( ${#be_shared_libs[@]} > 0 )); then
        cp -r -p "${be_shared_libs[@]}" ${STARROCKS_OUTPUT}/be/lib/
    fi
    if starrocks_is_darwin; then
        if [[ -f ${STARROCKS_OUTPUT}/be/lib/libmockjvm.dylib && ! -e ${STARROCKS_OUTPUT}/be/lib/libjvm.dylib ]]; then
            cp -p ${STARROCKS_OUTPUT}/be/lib/libmockjvm.dylib ${STARROCKS_OUTPUT}/be/lib/libjvm.dylib
        fi
    elif [[ -f ${STARROCKS_OUTPUT}/be/lib/libmockjvm.so ]]; then
        mv ${STARROCKS_OUTPUT}/be/lib/libmockjvm.so ${STARROCKS_OUTPUT}/be/lib/libjvm.so
    fi
    if [ "${WITH_PAIMON_CPP}" == "ON" ]; then
        # All paimon-cpp libraries live in be/lib/paimon-cpp-lib
        paimon_cpp_dir="${STARROCKS_THIRDPARTY}/installed/paimon-cpp"
        for library in libpaimon.so libpaimon_lumina_index.so liblumina.so; do
            if [[ ! -f "${paimon_cpp_dir}/lib/${library}" ]]; then
                echo "Error: WITH_PAIMON_CPP=ON but ${library} is missing under ${paimon_cpp_dir}/lib, run thirdparty/build-thirdparty.sh paimon_cpp first" >&2
                exit 1
            fi
        done
        paimon_cpp_libs=("${paimon_cpp_dir}"/lib/libpaimon*.so* "${paimon_cpp_dir}"/lib/liblumina.so*)
        mkdir -p "${STARROCKS_OUTPUT}/be/lib/paimon-cpp-lib"
        cp -r -p ${STARROCKS_HOME}/be/output/lib/paimon-cpp-lib/. ${STARROCKS_OUTPUT}/be/lib/paimon-cpp-lib/
        cp -r -p "${paimon_cpp_libs[@]}" ${STARROCKS_OUTPUT}/be/lib/paimon-cpp-lib/
        # The dlopen-loaded reader needs a dynamic C++ runtime even when
        # starrocks_be links its own runtime statically. Bundle the build
        # toolchain's runtime on Linux so hosts with an older system libstdc++
        # (such as CentOS 7, Rocky 9, or Ubuntu 22.04) can load paimon-cpp-lib.
        if ! starrocks_is_darwin; then
            mkdir -p "${STARROCKS_OUTPUT}/be/lib/cxx-runtime"
            for runtime in libstdc++.so.6 libgcc_s.so.1; do
                runtime_path=$("${STARROCKS_GCC_HOME}/bin/g++" "-print-file-name=${runtime}")
                if [[ "${runtime_path}" == "${runtime}" || ! -f "${runtime_path}" ]]; then
                    echo "Error: ${STARROCKS_GCC_HOME}/bin/g++ cannot locate ${runtime}: ${runtime_path}" >&2
                    exit 1
                fi
                # Copy symlink targets so the package is independent of the build host.
                cp -L -p "${runtime_path}" "${STARROCKS_OUTPUT}/be/lib/cxx-runtime/${runtime}"
            done
        fi
    fi
    if [[ -f ${STARROCKS_THIRDPARTY}/installed/jemalloc/bin/jeprof ]]; then
        cp -r -p ${STARROCKS_THIRDPARTY}/installed/jemalloc/bin/jeprof ${STARROCKS_OUTPUT}/be/bin
    fi
    mkdir -p ${STARROCKS_OUTPUT}/be/lib/jemalloc
    if starrocks_is_darwin; then
        jemalloc_release_libs=(${STARROCKS_THIRDPARTY}/installed/jemalloc/lib-shared/libjemalloc*.dylib ${STARROCKS_THIRDPARTY}/installed/jemalloc/lib-shared/libjemalloc*.dylib.*)
        if (( ${#jemalloc_release_libs[@]} > 0 )); then
            cp -r -p "${jemalloc_release_libs[@]}" ${STARROCKS_OUTPUT}/be/lib/jemalloc/
        fi
        jemalloc_debug_libs=(${STARROCKS_THIRDPARTY}/installed/jemalloc-debug/lib/libjemalloc*.dylib ${STARROCKS_THIRDPARTY}/installed/jemalloc-debug/lib/libjemalloc*.dylib.*)
        if (( ${#jemalloc_debug_libs[@]} > 0 )); then
            mkdir -p ${STARROCKS_OUTPUT}/be/lib/jemalloc-dbg
            cp -r -p "${jemalloc_debug_libs[@]}" ${STARROCKS_OUTPUT}/be/lib/jemalloc-dbg/
        fi
    else
        cp -r -p ${STARROCKS_THIRDPARTY}/installed/jemalloc/lib-shared/libjemalloc.so.2 ${STARROCKS_OUTPUT}/be/lib/jemalloc/libjemalloc.so.2
        mkdir -p ${STARROCKS_OUTPUT}/be/lib/jemalloc-dbg
        cp -r -p ${STARROCKS_THIRDPARTY}/installed/jemalloc-debug/lib/libjemalloc.so.2 ${STARROCKS_OUTPUT}/be/lib/jemalloc-dbg/libjemalloc.so.2
    fi
    if starrocks_is_darwin; then
        starrocks_write_output_be_host_dylib_manifest "${STARROCKS_OUTPUT}/be"
        echo "Warning: macOS output/be depends on host dylibs not bundled in output/be."
        echo "See ${STARROCKS_OUTPUT}/be/HOST_DYLIB_DEPENDENCIES.txt for the required host library paths."
    fi
    shopt -u nullglob

    # Copy pprof and FlameGraph tools
    if [ -d "${STARROCKS_THIRDPARTY}/installed/flamegraph" ]; then
        mkdir -p ${STARROCKS_OUTPUT}/be/bin/flamegraph/
        cp -r -p ${STARROCKS_THIRDPARTY}/installed/flamegraph/* ${STARROCKS_OUTPUT}/be/bin/flamegraph/
    fi

    # format $BUILD_TYPE to lower case
    ibuildtype=`echo ${BUILD_TYPE} | tr 'A-Z' 'a-z'`
    if [ "${ibuildtype}" == "release" ] && ! starrocks_is_darwin ; then
        pushd ${STARROCKS_OUTPUT}/be/lib/ &>/dev/null
        BE_BIN=starrocks_be
        BE_BIN_DEBUGINFO=starrocks_be.debuginfo
        echo "Split $BE_BIN debug symbol to $BE_BIN_DEBUGINFO ..."
        # strip be binary
        # if eu-strip is available, can replace following three lines into `eu-strip -g -f starrocks_be.debuginfo starrocks_be`
        objcopy --only-keep-debug $BE_BIN $BE_BIN_DEBUGINFO
        strip --strip-debug $BE_BIN
        objcopy --add-gnu-debuglink=$BE_BIN_DEBUGINFO $BE_BIN
        # The thirdparty libpaimon*.so and liblumina.so ship with debug info (>1 GB unstripped); strip them in place.
        for so in paimon-cpp-lib/libpaimon*.so paimon-cpp-lib/liblumina.so; do
            [[ -f ${so} ]] || continue
            echo "Strip $so debug symbol ..."
            strip --strip-debug $so
        done
        popd &>/dev/null
    fi

    # The dev-env image's glibc decides which symbol versions the linker stamps onto our
    # references, so building in a newer image silently yields binaries that cannot even
    # load on an older host. be/src/common/glibc_compat.c removes those references; this
    # verifies it actually did, on the stripped artifacts that ship.
    if [ "${WITH_GLIBC_COMPAT}" == "ON" ]; then
        echo "Checking the ABI floor of the Backend artifacts"
        ${STARROCKS_HOME}/build-support/check_glibc_abi.sh ${STARROCKS_OUTPUT}/be
    fi
    cp -r -p ${STARROCKS_HOME}/be/output/www/* ${STARROCKS_OUTPUT}/be/www/

    if [ "${BUILD_JAVA_EXT}" == "ON" ]; then
        # note that conf files will not be overwritten when doing upgrade.
        # so we have to preserve directory structure to avoid upgrade incompatibility.
        cp -r -p ${STARROCKS_HOME}/java-extensions/hadoop-lib/target/hadoop-lib ${STARROCKS_OUTPUT}/be/lib/hadoop/common
        # https://github.com/StarRocks/starrocks/issues/71898
        # FIXME: remove the wildfly-openssl jar, ensure it is absent before openssl library in BE thirdparty upgraded to 3.x
        rm -rf ${STARROCKS_OUTPUT}/be/lib/hadoop/common/wildfly-openssl-2.2.5.Final.jar
        cp -r -p ${STARROCKS_HOME}/java-extensions/jdbc-bridge/target/starrocks-jdbc-bridge-jar-with-dependencies.jar ${STARROCKS_OUTPUT}/be/lib/jni-packages
        cp -r -p ${STARROCKS_HOME}/java-extensions/udf-extensions/target/udf-extensions-jar-with-dependencies.jar ${STARROCKS_OUTPUT}/be/lib/jni-packages
        cp -r -p ${STARROCKS_HOME}/java-extensions/java-utils/target/starrocks-java-utils.jar ${STARROCKS_OUTPUT}/be/lib/jni-packages
        cp -r -p ${STARROCKS_HOME}/java-extensions/jni-connector/target/starrocks-jni-connector.jar ${STARROCKS_OUTPUT}/be/lib/jni-packages
        cp -r -p ${STARROCKS_HOME}/java-extensions/hudi-reader/target/hudi-reader-lib ${STARROCKS_OUTPUT}/be/lib/
        cp -r -p ${STARROCKS_HOME}/java-extensions/hudi-reader/target/starrocks-hudi-reader.jar ${STARROCKS_OUTPUT}/be/lib/jni-packages
        cp -r -p ${STARROCKS_HOME}/java-extensions/hudi-reader/target/starrocks-hudi-reader.jar ${STARROCKS_OUTPUT}/be/lib/hudi-reader-lib
        cp -r -p ${STARROCKS_HOME}/java-extensions/odps-reader/target/odps-reader-lib ${STARROCKS_OUTPUT}/be/lib/
        cp -r -p ${STARROCKS_HOME}/java-extensions/odps-reader/target/starrocks-odps-reader.jar ${STARROCKS_OUTPUT}/be/lib/jni-packages
        cp -r -p ${STARROCKS_HOME}/java-extensions/odps-reader/target/starrocks-odps-reader.jar ${STARROCKS_OUTPUT}/be/lib/odps-reader-lib
        cp -r -p ${STARROCKS_HOME}/java-extensions/iceberg-metadata-reader/target/iceberg-reader-lib ${STARROCKS_OUTPUT}/be/lib/
        cp -r -p ${STARROCKS_HOME}/java-extensions/iceberg-metadata-reader/target/starrocks-iceberg-metadata-reader.jar ${STARROCKS_OUTPUT}/be/lib/jni-packages
        cp -r -p ${STARROCKS_HOME}/java-extensions/iceberg-metadata-reader/target/starrocks-iceberg-metadata-reader.jar ${STARROCKS_OUTPUT}/be/lib/iceberg-reader-lib
        cp -r -p ${STARROCKS_HOME}/java-extensions/common-runtime/target/common-runtime-lib ${STARROCKS_OUTPUT}/be/lib/
        cp -r -p ${STARROCKS_HOME}/java-extensions/paimon-reader/target/paimon-reader-lib ${STARROCKS_OUTPUT}/be/lib/
        cp -r -p ${STARROCKS_HOME}/java-extensions/paimon-reader/target/starrocks-paimon-reader.jar ${STARROCKS_OUTPUT}/be/lib/jni-packages
        cp -r -p ${STARROCKS_HOME}/java-extensions/paimon-reader/target/starrocks-paimon-reader.jar ${STARROCKS_OUTPUT}/be/lib/paimon-reader-lib
        cp -r -p ${STARROCKS_HOME}/java-extensions/fluss-reader/target/fluss-reader-lib ${STARROCKS_OUTPUT}/be/lib/
        cp -r -p ${STARROCKS_HOME}/java-extensions/fluss-reader/target/starrocks-fluss-reader.jar ${STARROCKS_OUTPUT}/be/lib/jni-packages
        cp -r -p ${STARROCKS_HOME}/java-extensions/fluss-reader/target/starrocks-fluss-reader.jar ${STARROCKS_OUTPUT}/be/lib/fluss-reader-lib
        if [ "${WITH_CONNECTOR_KUDU}" = "ON" ]; then
            cp -r -p ${STARROCKS_HOME}/java-extensions/kudu-reader/target/kudu-reader-lib ${STARROCKS_OUTPUT}/be/lib/
            cp -r -p ${STARROCKS_HOME}/java-extensions/kudu-reader/target/starrocks-kudu-reader.jar ${STARROCKS_OUTPUT}/be/lib/jni-packages
            cp -r -p ${STARROCKS_HOME}/java-extensions/kudu-reader/target/starrocks-kudu-reader.jar ${STARROCKS_OUTPUT}/be/lib/kudu-reader-lib
        fi
        cp -r -p ${STARROCKS_HOME}/java-extensions/hadoop-ext/target/starrocks-hadoop-ext.jar ${STARROCKS_OUTPUT}/be/lib/jni-packages
        cp -r -p ${STARROCKS_HOME}/java-extensions/hive-reader/target/hive-reader-lib ${STARROCKS_OUTPUT}/be/lib/
        cp -r -p ${STARROCKS_HOME}/java-extensions/hive-reader/target/starrocks-hive-reader.jar ${STARROCKS_OUTPUT}/be/lib/jni-packages
        cp -r -p ${STARROCKS_HOME}/java-extensions/hive-reader/target/starrocks-hive-reader.jar ${STARROCKS_OUTPUT}/be/lib/hive-reader-lib
    fi

    cp -r -p ${STARROCKS_HOME}/be/extension/python-udf/src/flight_server.py ${STARROCKS_OUTPUT}/be/lib/py-packages

    MSG="${MSG} √ ${MSG_BE}"
fi



cp -r -p "${STARROCKS_HOME}/LICENSE.txt" "${STARROCKS_OUTPUT}/LICENSE.txt"
build-support/gen_notice.py "${STARROCKS_HOME}/licenses,${STARROCKS_HOME}/licenses-binary" "${STARROCKS_OUTPUT}/NOTICE.txt" all

endTime=$(date +%s)
totalTime=$((endTime - startTime))

echo "***************************************"
echo "Successfully build StarRocks ${MSG} ; StartTime:$(format_time "${startTime}"), EndTime:$(format_time "${endTime}"), TotalTime:${totalTime}s"
echo "***************************************"

if [[ ! -z ${STARROCKS_POST_BUILD_HOOK} ]]; then
    eval ${STARROCKS_POST_BUILD_HOOK}
fi

exit 0
