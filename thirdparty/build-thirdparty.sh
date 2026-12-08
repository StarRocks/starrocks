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

#################################################################################
# This script will
# 1. Check prerequisite libraries. Including:
#    cmake byacc flex automake libtool binutils-dev libiberty-dev bison
# 2. Compile and install all thirdparties which are downloaded
#    using *download-thirdparty.sh*.
#
# This script will run *download-thirdparty.sh* once again
# to check if all thirdparties have been downloaded, unpacked and patched.
#################################################################################
set -eo pipefail

curdir=`dirname "$0"`
curdir=`cd "$curdir"; pwd`

export STARROCKS_HOME=${STARROCKS_HOME:-$curdir/..}
export TP_DIR=$curdir

if [[ "$(uname -s)" == "Darwin" ]]; then
    exec "${TP_DIR}/build-thirdparty-darwin.sh" "$@"
fi

# include custom environment variables
if [[ -f ${STARROCKS_HOME}/env.sh ]]; then
    . ${STARROCKS_HOME}/env.sh
fi

if [[ ! -f ${TP_DIR}/download-thirdparty.sh ]]; then
    echo "Download thirdparty script is missing".
    exit 1
fi

if [ ! -f ${TP_DIR}/vars.sh ]; then
    echo "vars.sh is missing".
    exit 1
fi
. ${TP_DIR}/vars.sh

if [[ ! -f "${TP_DIR}/package-manifest.sh" ]]; then
    echo "package-manifest.sh is missing".
    exit 1
fi
. "${TP_DIR}/package-manifest.sh"
starrocks_set_default_packages "${MACHINE_TYPE}"

# Check args
usage() {
    echo "
Usage: $0 [options...] [packages...]

  Description:
    Build thirdparty dependencies for StarRocks. If no packages are specified,
    all packages will be built in the default order.

  Optional options:
    -j<num>                Build with <num> parallel jobs (can also use -j <num>)
    --clean                Clean extracted source before building
    --continue <package>   Continue building from specified package
    -h, --help             Show this help message

  Notes:
    When packages are given (also with --continue), only the archives those
    packages are built from are downloaded, unpacked and patched. A full build
    still processes every archive.

  Examples:
    # Build all packages with default parallelism
    $0

    # Build all packages with 8 parallel jobs
    $0 -j8

    # Clean and rebuild everything with 16 parallel jobs
    $0 --clean -j16

    # Continue building from rocksdb (useful after build failure)
    $0 --continue rocksdb

    # Build only specific packages (in dependency order)
    # Note: packages are built in the same order as full build to respect dependencies
    $0 openssl curl protobuf

    # Clean and build only specific packages
    $0 --clean boost thrift

    # Install the optional, prebuilt Lance shared library
    $0 -j2 lance

    # Install the optional, prebuilt wasmtime static library (WebAssembly UDFs)
    $0 wasmtime
  "
    exit 1
}

get_all_package_sources() {
    local archive
    for archive in $TP_ARCHIVES
    do
        local source_var="${archive}_SOURCE"
        if [[ -n "${!source_var}" ]]; then
            echo ${!source_var}
        fi
    done
}

# clean function
clean_sources() {
    if [[ ! -d "${TP_SOURCE_DIR}" ]]; then
        echo "Source directory ${TP_SOURCE_DIR} does not exist, nothing to clean."
        return
    fi

    echo "Cleaning extracted source directories..."

    # no packages specified, clean all sources
    if [[ ${#packages[@]} -eq 0 ]]; then
        local sources_to_clean
        sources_to_clean=$(get_all_package_sources)

        echo "$sources_to_clean" | while IFS= read -r source; do
            if [[ -n "$source" ]] && [[ -d "${TP_SOURCE_DIR}/${source}" ]]; then
                echo "Removing ${TP_SOURCE_DIR}/${source}"
                rm -rf "${TP_SOURCE_DIR}/${source}"
            fi
        done
    else
        # clean only specified sources
        for package in "${packages[@]}"; do
            # this converts package name to uppercase for matching
            local source_var_name="${package^^}_SOURCE"
            local source_dir="${!source_var_name}"

            if [[ -n "$source_dir" ]] && [[ -d "${TP_SOURCE_DIR}/${source_dir}" ]]; then
                echo "Removing ${TP_SOURCE_DIR}/${source_dir}"
                rm -rf "${TP_SOURCE_DIR}/${source_dir}"
            else
                echo "Warning: Cannot find source directory for package '${package}'"
            fi
        done
    fi

    echo "Clean completed!"
}

if ! OPTS="$(getopt \
    -n "$0" \
    -o 'hj:' \
    -l 'help,clean,continue:' \
    -- "$@")"; then
    usage
fi

eval set -- "${OPTS}"

# PARALLEL precedence: -j arg (set later in the case loop) > env var > auto-detect.
# vars.sh (sourced above) already resolves env var > auto-detect via
# `PARALLEL=${PARALLEL:-$default_parallel}`, so do not overwrite it here.

HELP=0
CLEAN=0
CONTINUE=0
start_package=""

while true; do
    case "$1" in
    -j)
        PARALLEL="$2"
        shift 2
        ;;
    -h)
        HELP=1
        shift
        ;;
    --help)
        HELP=1
        shift
        ;;
    --clean)
        CLEAN=1
        shift
        ;;
    --continue)
        CONTINUE=1
        start_package="${2}"
        shift 2
        ;;
    --)
        shift
        break
        ;;
    *)
        echo "Internal error"
        exit 1
        ;;
    esac
done

# checking for help first, before processing other arguments
if [[ "${HELP}" -eq 1 ]]; then
    usage
fi

packages=("$@")

if [[ "${CONTINUE}" -eq 1 ]]; then
    if [[ -z "${start_package}" ]] || [[ "${#}" -ne 0 ]]; then
        usage
    fi
fi

echo "Get params:
    PARALLEL            -- ${PARALLEL}
    CLEAN               -- ${CLEAN}
    PACKAGES            -- ${packages[*]}
    CONTINUE            -- ${start_package}
"

cd $TP_DIR

if [[ "${CLEAN}" -eq 1 ]]; then
    clean_sources
fi

# Download thirdparties. A partial build only needs its own archives, so limit
# the download/unpack/patch pass accordingly.
if [[ "${#packages[@]}" -ne 0 ]]; then
    starrocks_restrict_archives "${packages[@]}"
elif [[ "${CONTINUE}" -eq 1 ]]; then
    starrocks_restrict_archives_from "${start_package}"
fi
${TP_DIR}/download-thirdparty.sh

# set COMPILER
if [[ ! -z ${STARROCKS_GCC_HOME} ]]; then
    export CC=${STARROCKS_GCC_HOME}/bin/gcc
    export CPP=${STARROCKS_GCC_HOME}/bin/cpp
    export CXX=${STARROCKS_GCC_HOME}/bin/g++
    export PATH=${STARROCKS_GCC_HOME}/bin:$PATH
else
    echo "STARROCKS_GCC_HOME environment variable is not set"
    exit 1
fi

# prepare installed prefix
mkdir -p ${TP_DIR}/installed

check_prerequest() {
    local CMD=$1
    local NAME=$2
    if ! $CMD; then
        echo $NAME is missing
        exit 1
    else
        echo $NAME is found
    fi
}

# sudo apt-get install cmake
# sudo yum install cmake
check_prerequest "${CMAKE_CMD} --version" "cmake"

# sudo apt-get install byacc
# sudo yum install byacc
check_prerequest "byacc -V" "byacc"

# sudo apt-get install flex
# sudo yum install flex
check_prerequest "flex -V" "flex"

# sudo apt-get install automake
# sudo yum install automake
check_prerequest "automake --version" "automake"

# sudo apt-get install libtool
# sudo yum install libtool
check_prerequest "libtoolize --version" "libtool"

BUILD_SYSTEM=${BUILD_SYSTEM:-make}
export CMAKE_POLICY_VERSION_MINIMUM="${CMAKE_POLICY_VERSION_MINIMUM:-3.5}"

# sudo apt-get install binutils-dev
# sudo yum install binutils-devel
#check_prerequest "locate libbfd.a" "binutils-dev"

# sudo apt-get install libiberty-dev
# no need in centos 7.1
#check_prerequest "locate libiberty.a" "libiberty-dev"

# sudo apt-get install bison
# sudo yum install bison
#check_prerequest "bison --version" "bison"

#########################
# build all thirdparties
#########################


# Name of cmake build directory in each thirdpary project.
# Do not use `build`, because many projects contained a file named `BUILD`
# and if the filesystem is not case sensitive, `mkdir` will fail.
BUILD_DIR=starrocks_build
MACHINE_TYPE=$(uname -m)

# handle mac m1 platform, change arm64 to aarch64
if [[ "${MACHINE_TYPE}" == "arm64" ]]; then
    MACHINE_TYPE="aarch64"
fi

echo "machine type : $MACHINE_TYPE"

if [[ -z ${THIRD_PARTY_BUILD_WITH_AVX2} ]]; then
    THIRD_PARTY_BUILD_WITH_AVX2=ON
fi

if [[ -z ${THIRD_PARTY_BUILD_WITH_SSE4_2} ]]; then
    THIRD_PARTY_BUILD_WITH_SSE4_2=${USE_SSE4_2:-ON}
fi

if [ -e /proc/cpuinfo ] ; then
    # detect cpuinfo
    if [[ -z $(grep -o 'avx[^ ]\+' /proc/cpuinfo) ]]; then
        THIRD_PARTY_BUILD_WITH_AVX2=OFF
    fi
    if [[ -z $(grep -o 'sse4_2' /proc/cpuinfo) || -z $(grep -o 'pclmulqdq' /proc/cpuinfo) ]]; then
        THIRD_PARTY_BUILD_WITH_SSE4_2=OFF
    fi
fi

# Helper function to append compiler/linker flags cleanly
append_flags() {
    local base="$1"
    local extra="$2"

    if [[ -z "${base}" ]]; then
        echo "${extra}"
    elif [[ -z "${extra}" ]]; then
        echo "${base}"
    else
        echo "${base} ${extra}"
    fi
}

# Detect ARMv8 CRC32 support for AArch64
if [[ "${MACHINE_TYPE}" == "aarch64" && -z "${THIRD_PARTY_BUILD_WITH_ARM_CRC}" ]]; then
    THIRD_PARTY_BUILD_WITH_ARM_CRC=ON
    if [[ -e /proc/cpuinfo ]]; then
        if [[ -z $(grep -E '^Features' /proc/cpuinfo | grep -o '\<crc32\>') ]]; then
            THIRD_PARTY_BUILD_WITH_ARM_CRC=OFF
        fi
    fi
fi

# Target architecture compiler flags for thirdparty libraries
TP_TARGET_ARCH_FLAGS=""
if [[ "${MACHINE_TYPE}" == "aarch64" && "${THIRD_PARTY_BUILD_WITH_ARM_CRC}" == "ON" ]]; then
    TP_TARGET_ARCH_FLAGS="-march=armv8-a+crc"
fi

check_if_source_exist() {
    if [ -z $1 ]; then
        echo "dir should specified to check if exist."
        exit 1
    fi

    if [ ! -d $TP_SOURCE_DIR/$1 ];then
        echo "$TP_SOURCE_DIR/$1 does not exist."
        exit 1
    fi
    echo "===== begin build $1"
}

check_if_archieve_exist() {
    if [ -z $1 ]; then
        echo "archieve should specified to check if exist."
        exit 1
    fi

    if [ ! -f $TP_SOURCE_DIR/$1 ];then
        echo "$TP_SOURCE_DIR/$1 does not exist."
        exit 1
    fi
}

# libevent
build_libevent() {
    check_if_source_exist $LIBEVENT_SOURCE
    cd $TP_SOURCE_DIR/$LIBEVENT_SOURCE
    if [ ! -f configure ]; then
        ./autogen.sh
    fi

    LDFLAGS="-L${TP_LIB_DIR}" \
    ./configure --prefix=$TP_INSTALL_DIR --enable-shared=no --disable-samples --disable-libevent-regress
    make -j$PARALLEL
    make install
}

build_openssl() {
    OPENSSL_PLATFORM="linux-x86_64"
    if [[ "${MACHINE_TYPE}" == "aarch64" ]]; then
        OPENSSL_PLATFORM="linux-aarch64"
    fi

    check_if_source_exist $OPENSSL_SOURCE
    cd $TP_SOURCE_DIR/$OPENSSL_SOURCE

    # use customized CFLAGS/CPPFLAGS/CXXFLAGS/LDFLAGS
    unset CXXFLAGS
    unset CPPFLAGS
    export CFLAGS="$(append_flags "-O3 -fno-omit-frame-pointer -fPIC" "${TP_TARGET_ARCH_FLAGS}")"

    # no-tests: install_sw installs none of the test and fuzz programs, so do not build them.
    LDFLAGS="-L${TP_LIB_DIR}" \
    LIBDIR="lib" \
    ./Configure --prefix=$TP_INSTALL_DIR -lz -no-shared no-tests ${OPENSSL_PLATFORM} --libdir=lib
    make -j$PARALLEL
    make install_sw

    restore_compile_flags
}

# thrift
build_thrift() {
    check_if_source_exist $THRIFT_SOURCE
    cd $TP_SOURCE_DIR/$THRIFT_SOURCE

    if [ ! -f configure ]; then
        ./bootstrap.sh
    fi

    echo ${TP_LIB_DIR}
    ./configure LDFLAGS="-L${TP_LIB_DIR} -static-libstdc++ -static-libgcc" LIBS="-lssl -lcrypto -ldl" \
    --prefix=$TP_INSTALL_DIR --docdir=$TP_INSTALL_DIR/doc --enable-static --disable-shared --disable-tests \
    --disable-tutorial --without-qt4 --without-qt5 --without-csharp --without-erlang --without-nodejs \
    --without-lua --without-perl --without-php --without-php_extension --without-dart --without-ruby \
    --without-haskell --without-go --without-haxe --without-d --without-python -without-java -without-rs --without-cl --with-cpp \
    --with-libevent=$TP_INSTALL_DIR --with-boost=$TP_INSTALL_DIR --with-openssl=$TP_INSTALL_DIR

    if [ -f compiler/cpp/thrifty.hh ];then
        mv compiler/cpp/thrifty.hh compiler/cpp/thrifty.h
    fi

    make -j$PARALLEL
    make install
}

# llvm
build_llvm() {
    export CFLAGS="$(append_flags "-O3 -fno-omit-frame-pointer -std=c99 -D_POSIX_C_SOURCE=200112L ${FILE_PREFIX_MAP_OPTION}" "${TP_TARGET_ARCH_FLAGS}")"
    export CXXFLAGS="$(append_flags "-O3 -fno-omit-frame-pointer -Wno-class-memaccess ${FILE_PREFIX_MAP_OPTION}" "${TP_TARGET_ARCH_FLAGS}")"

    LLVM_TARGET="X86"
    if [[ "${MACHINE_TYPE}" == "aarch64" ]]; then
        LLVM_TARGET="AArch64"
    fi

    LLVM_TARGETS_TO_BUILD=(
        "LLVMBitstreamReader"
        "LLVMRuntimeDyld"
        "LLVMOption"
        "LLVMAsmPrinter"
        "LLVMProfileData"
        "LLVMAsmParser"
        "LLVMOrcTargetProcess"
        "LLVMExecutionEngine"
        "LLVMBinaryFormat"
        "LLVMDebugInfoDWARF"
        "LLVMObjCARCOpts"
        "LLVMPasses"
        "LLVMCodeGen"
        "LLVMFrontendOpenMP"
        "LLVMMCDisassembler"
        "LLVMSupport"
        "LLVMJITLink"
        "LLVMCFGuard"
        "LLVMInstrumentation"
        "LLVMInstCombine"
        "LLVMipo"
        "LLVMVectorize"
        "LLVMIRReader"
        "LLVMCore"
        "LLVMTarget"
        "LLVMMC"
        "LLVMAnalysis"
        "LLVMGlobalISel"
        "LLVMScalarOpts"
        "LLVMLinker"
        "LLVMCoroutines"
        "LLVMTargetParser"
        "LLVMDemangle"
        "LLVMRemarks"
        "LLVMDebugInfoCodeView"
        "LLVMAggressiveInstCombine"
        "LLVMIRPrinter"
        "LLVMOrcShared"
        "LLVMOrcJIT"
        "LLVMTextAPI"
        "LLVMBitWriter"
        "LLVMBitReader"
        "LLVMObject"
        "LLVMTransformUtils"
        "LLVMSelectionDAG"
        "LLVMMCParser"
        "LLVMSupport"
        # LLVM 18 OrcJIT references llvm::findVCToolChain* defined in
        # WindowsDriver (via COFFVCRuntimeBootstrapper). Required to link
        # libstarrocks_be even on Linux.
        "LLVMWindowsDriver"
        # LLVM 18 split these out of LLVMCodeGen / LLVMipo / pass plugins.
        "LLVMCodeGenTypes"
        "LLVMFrontendOffloading"
        "LLVMHipStdPar"
    )
    if [ "${LLVM_TARGET}" == "X86" ]; then
        LLVM_TARGETS_TO_BUILD+=("LLVMX86Info" "LLVMX86Desc" "LLVMX86CodeGen" "LLVMX86AsmParser" "LLVMX86Disassembler")
    elif [ "${LLVM_TARGET}" == "AArch64" ]; then
        LLVM_TARGETS_TO_BUILD+=("LLVMAArch64Info" "LLVMAArch64Desc" "LLVMAArch64CodeGen" "LLVMAArch64Utils" "LLVMAArch64AsmParser" "LLVMAArch64Disassembler")
    fi

    LLVM_TARGETS_TO_INSTALL=()
    for target in ${LLVM_TARGETS_TO_BUILD[@]}; do
        LLVM_TARGETS_TO_INSTALL+=("install-${target}")
    done

    check_if_source_exist $LLVM_SOURCE

    cd ${TP_SOURCE_DIR}/${LLVM_SOURCE}
    mkdir -p llvm-build
    cd llvm-build
    rm -rf CMakeCache.txt CMakeFiles/

    BASE_DY_LIB_BASE=$LD_LIBRARY_PATH
    export LD_LIBRARY_PATH=$(dirname $($STARROCKS_GCC_HOME/bin/g++ -print-file-name=libstdc++.so)):$LD_LIBRARY_PATH

    LDFLAGS="-L${TP_LIB_DIR}" \
    $CMAKE_CMD -S ../llvm -G "${CMAKE_GENERATOR}" \
    -DLLVM_ENABLE_EH:Bool=True \
    -DLLVM_ENABLE_RTTI:Bool=True \
    -DLLVM_ENABLE_PIC:Bool=True \
    -DLLVM_ENABLE_TERMINFO:Bool=False \
    -DLLVM_TARGETS_TO_BUILD=${LLVM_TARGET} \
    -DLLVM_BUILD_LLVM_DYLIB:BOOL=ON \
    -DLLVM_INCLUDE_TOOLS:BOOL=ON \
    -DLLVM_BUILD_TOOLS:BOOL=ON \
    -DLLVM_INCLUDE_EXAMPLES:BOOL=False \
    -DLLVM_INCLUDE_TESTS:BOOL=False \
    -DLLVM_INCLUDE_BENCHMARKS:BOOL=False \
    -DBUILD_SHARED_LIBS:BOOL=False \
    -DCMAKE_BUILD_TYPE=Release \
    -DCMAKE_INSTALL_PREFIX=${TP_INSTALL_DIR}/llvm ../llvm-build

    REQUIRES_RTTI=1 ${BUILD_SYSTEM} -j$PARALLEL ${LLVM_TARGETS_TO_BUILD[@]}
    ${BUILD_SYSTEM} -j$PARALLEL install-llvm-headers
    ${BUILD_SYSTEM} -j$PARALLEL ${LLVM_TARGETS_TO_INSTALL[@]}
    # install-LLVM still compiles every component library that libLLVM.so
    # needs beyond the targets above, so it must run in parallel too.
    ${BUILD_SYSTEM} -j$PARALLEL install-LLVM

    export LD_LIBRARY_PATH="${BASE_DY_LIB_BASE}"
    restore_compile_flags
}
# protobuf
build_protobuf() {
    check_if_source_exist $PROTOBUF_SOURCE
    cd $TP_SOURCE_DIR/$PROTOBUF_SOURCE
    rm -fr gmock
    mkdir gmock
    cd gmock
    tar xf ${TP_SOURCE_DIR}/$GTEST_NAME
    mv $GTEST_SOURCE gtest
    cd $TP_SOURCE_DIR/$PROTOBUF_SOURCE
    ./autogen.sh
    LDFLAGS="-L${TP_LIB_DIR} -static-libstdc++ -static-libgcc -pthread -Wl,--whole-archive -lpthread -Wl,--no-whole-archive" \
    ./configure --prefix=${TP_INSTALL_DIR} --disable-shared --enable-static --with-zlib --with-zlib-include=${TP_INSTALL_DIR}/include
    make -j$PARALLEL
    make install
}

# gflags
build_gflags() {
    check_if_source_exist $GFLAGS_SOURCE

    cd $TP_SOURCE_DIR/$GFLAGS_SOURCE
    mkdir -p $BUILD_DIR
    cd $BUILD_DIR
    rm -rf CMakeCache.txt CMakeFiles/
    $CMAKE_CMD -G "${CMAKE_GENERATOR}" -DCMAKE_INSTALL_PREFIX=$TP_INSTALL_DIR \
    -DCMAKE_POSITION_INDEPENDENT_CODE=ON ../
    ${BUILD_SYSTEM} -j$PARALLEL
    ${BUILD_SYSTEM} install
}

# glog
build_glog() {
    check_if_source_exist $GLOG_SOURCE
    cd $TP_SOURCE_DIR/$GLOG_SOURCE

    $CMAKE_CMD -G "${CMAKE_GENERATOR}" \
        -DCMAKE_INSTALL_PREFIX=$TP_INSTALL_DIR \
        -DBUILD_SHARED_LIBS=OFF \
        -DCMAKE_POSITION_INDEPENDENT_CODE=ON \
        -DCMAKE_INSTALL_LIBDIR=lib \
        -DBUILD_TESTING=OFF

    ${BUILD_SYSTEM} -j$PARALLEL
    ${BUILD_SYSTEM} install
}

# gtest
build_gtest() {
    check_if_source_exist $GTEST_SOURCE

    cd $TP_SOURCE_DIR/$GTEST_SOURCE
    mkdir -p $BUILD_DIR
    cd $BUILD_DIR
    rm -rf CMakeCache.txt CMakeFiles/
    $CMAKE_CMD -G "${CMAKE_GENERATOR}" -DCMAKE_INSTALL_PREFIX=$TP_INSTALL_DIR -DCMAKE_INSTALL_LIBDIR=lib \
    -DCMAKE_POSITION_INDEPENDENT_CODE=ON ../
    ${BUILD_SYSTEM} -j$PARALLEL
    ${BUILD_SYSTEM} install
}

# xxhash
build_xxhash() {
    check_if_source_exist $XXHASH_SOURCE
    mkdir -p $TP_INCLUDE_DIR
    # xxhash.h is in the root directory of xxHash source
    mkdir -p $TP_INCLUDE_DIR/xxhash && cp $TP_SOURCE_DIR/$XXHASH_SOURCE/xxhash.h $TP_INCLUDE_DIR/xxhash/
}

# blake3
build_blake3() {
    check_if_source_exist $BLAKE3_SOURCE
    cd $TP_SOURCE_DIR/$BLAKE3_SOURCE/c
    ${CMAKE_CMD} -G "${CMAKE_GENERATOR}" \
        -DCMAKE_BUILD_TYPE=Release \
        -DCMAKE_INSTALL_PREFIX=$TP_INSTALL_DIR \
        -DCMAKE_INSTALL_LIBDIR=lib \
        -DCMAKE_POSITION_INDEPENDENT_CODE=ON \
        -DBUILD_SHARED_LIBS=OFF \
        -S . -B build
    ${CMAKE_CMD} --build build -j "${PARALLEL}"
    ${CMAKE_CMD} --install build
}

# rapidjson
build_rapidjson() {
    check_if_source_exist $RAPIDJSON_SOURCE

    rm -rf $TP_INSTALL_DIR/rapidjson
    cp -r $TP_SOURCE_DIR/$RAPIDJSON_SOURCE/include/rapidjson $TP_INCLUDE_DIR/
}

# simdjson
build_simdjson() {
    check_if_source_exist $SIMDJSON_SOURCE
    cd $TP_SOURCE_DIR/$SIMDJSON_SOURCE

    #ref: https://github.com/simdjson/simdjson/blob/master/HACKING.md
    mkdir -p $BUILD_DIR
    cd $BUILD_DIR
    $CMAKE_CMD -G "${CMAKE_GENERATOR}" \
        -DCMAKE_CXX_FLAGS="$(append_flags "${CXXFLAGS}" "-O3 -fPIC")" \
        -DCMAKE_C_FLAGS="$(append_flags "${CFLAGS}" "-O3 -fPIC")" \
        -DCMAKE_POSITION_INDEPENDENT_CODE=True \
        -DSIMDJSON_AVX512_ALLOWED=OFF \
        -DSIMDJSON_SKIPUTF8VALIDATION=ON ..
    $CMAKE_CMD --build .
    mkdir -p $TP_INSTALL_DIR/lib

    cp $TP_SOURCE_DIR/$SIMDJSON_SOURCE/$BUILD_DIR/libsimdjson.a $TP_INSTALL_DIR/lib
    cp -r $TP_SOURCE_DIR/$SIMDJSON_SOURCE/include/* $TP_INCLUDE_DIR/
}

# poco
build_poco() {
  check_if_source_exist $POCO_SOURCE
  cd $TP_SOURCE_DIR/$POCO_SOURCE

  mkdir -p $BUILD_DIR
  cd $BUILD_DIR
  rm -rf CMakeCache.txt CMakeFiles/
  # poco defaults to RelWithDebInfo.
  $CMAKE_CMD .. -DBUILD_SHARED_LIBS=NO -DOPENSSL_ROOT_DIR=$TP_INSTALL_DIR -DCMAKE_INSTALL_PREFIX=$TP_INSTALL_DIR \
   "${CMAKE_RELWITHDEBINFO_NO_G[@]}" \
   -DENABLE_XML=OFF -DENABLE_JSON=OFF -DENABLE_NET=ON -DENABLE_NETSSL=ON -DENABLE_CRYPTO=OFF -DENABLE_JWT=OFF -DENABLE_DATA=OFF -DENABLE_DATA_SQLITE=OFF -DENABLE_DATA_MYSQL=OFF -DENABLE_DATA_POSTGRESQL=OFF -DENABLE_DATA_ODBC=OFF \
   -DENABLE_MONGODB=OFF -DENABLE_REDIS=OFF -DENABLE_UTIL=OFF -DENABLE_ZIP=OFF -DENABLE_APACHECONNECTOR=OFF -DENABLE_ENCODINGS=OFF \
   -DENABLE_PAGECOMPILER=OFF -DENABLE_PAGECOMPILER_FILE2PAGE=OFF -DENABLE_ACTIVERECORD=OFF -DENABLE_ACTIVERECORD_COMPILER=OFF -DENABLE_PROMETHEUS=OFF
  $CMAKE_CMD --build . --config Release --target install -j "${PARALLEL}"
}

# snappy
build_snappy() {
    check_if_source_exist $SNAPPY_SOURCE
    cd $TP_SOURCE_DIR/$SNAPPY_SOURCE

    mkdir -p $BUILD_DIR
    cd $BUILD_DIR
    rm -rf CMakeCache.txt CMakeFiles/
    $CMAKE_CMD -DCMAKE_INSTALL_PREFIX=$TP_INSTALL_DIR \
    -G "${CMAKE_GENERATOR}" \
    -DCMAKE_INSTALL_LIBDIR=lib64 \
    -DCMAKE_POSITION_INDEPENDENT_CODE=ON \
    -DCMAKE_INSTALL_INCLUDEDIR=$TP_INCLUDE_DIR/snappy \
    -DCMAKE_CXX_FLAGS="${CXXFLAGS}" \
    -DSNAPPY_BUILD_TESTS=OFF \
    -DSNAPPY_BUILD_BENCHMARKS=OFF ../
    ${BUILD_SYSTEM} -j$PARALLEL
    ${BUILD_SYSTEM} install
    if [ -f $TP_INSTALL_DIR/lib64/libsnappy.a ]; then
        mkdir -p $TP_INSTALL_DIR/lib
        cp $TP_INSTALL_DIR/lib64/libsnappy.a $TP_INSTALL_DIR/lib/libsnappy.a
    fi

    #build for libarrow.a
    cp $TP_INCLUDE_DIR/snappy/snappy-c.h  $TP_INCLUDE_DIR/snappy-c.h
    cp $TP_INCLUDE_DIR/snappy/snappy-sinksource.h  $TP_INCLUDE_DIR/snappy-sinksource.h
    cp $TP_INCLUDE_DIR/snappy/snappy-stubs-public.h  $TP_INCLUDE_DIR/snappy-stubs-public.h
    cp $TP_INCLUDE_DIR/snappy/snappy.h  $TP_INCLUDE_DIR/snappy.h
    cp $TP_INSTALL_DIR/lib/libsnappy.a $TP_INSTALL_DIR/libsnappy.a
}

# gperftools
build_gperftools() {
    check_if_source_exist $GPERFTOOLS_SOURCE
    cd $TP_SOURCE_DIR/$GPERFTOOLS_SOURCE

    if [ ! -f configure ]; then
        ./autogen.sh
    fi

    LDFLAGS="-L${TP_LIB_DIR}" \
    CFLAGS="$(append_flags "-O3 -fno-omit-frame-pointer -fPIC ${TP_DEBUG_FLAGS}" "${TP_TARGET_ARCH_FLAGS}")" \
    ./configure --prefix=$TP_INSTALL_DIR/gperftools --disable-shared --enable-static --disable-libunwind --with-pic --enable-frame-pointers
    make -j$PARALLEL
    make install
}

# zlib-ng (compat mode: drop-in replacement for zlib with SSE/AVX2/NEON optimizations)
build_zlib() {
    check_if_source_exist $ZLIB_SOURCE
    cd $TP_SOURCE_DIR/$ZLIB_SOURCE

    mkdir -p build
    cd build
    $CMAKE_CMD .. \
        -G "${CMAKE_GENERATOR}" \
        -DCMAKE_INSTALL_PREFIX=$TP_INSTALL_DIR \
        -DCMAKE_INSTALL_LIBDIR=lib \
        -DZLIB_COMPAT=ON \
        -DBUILD_SHARED_LIBS=OFF \
        -DBUILD_TESTING=OFF \
        -DWITH_GTEST=OFF \
        -DWITH_FUZZERS=OFF \
        -DWITH_BENCHMARKS=OFF \
        -DWITH_BENCHMARK_APPS=OFF \
        -DCMAKE_BUILD_TYPE=Release
    ${BUILD_SYSTEM} -j$PARALLEL
    ${BUILD_SYSTEM} install
}

# lz4
build_lz4() {
    check_if_source_exist $LZ4_SOURCE
    cd $TP_SOURCE_DIR/$LZ4_SOURCE

    make -C lib -j$PARALLEL install PREFIX=$TP_INSTALL_DIR \
    INCLUDEDIR=$TP_INCLUDE_DIR/lz4/ BUILD_SHARED=no
}

# lzo
build_lzo2() {
    check_if_source_exist $LZO2_SOURCE
    cd $TP_SOURCE_DIR/$LZO2_SOURCE

    CPPFLAGS="-I${TP_INCLUDE_DIR}" \
        LDFLAGS="-L${TP_LIB_DIR}" \
        ./configure --prefix="${TP_INSTALL_DIR}" --disable-shared --enable-static

    make -j "${PARALLEL}"
    make install
}

# bzip
build_bzip() {
    check_if_source_exist $BZIP_SOURCE
    cd $TP_SOURCE_DIR/$BZIP_SOURCE
    # Same as the CFLAGS of the (patched) Makefile, with TP_DEBUG_FLAGS instead of -g.
    make -j$PARALLEL install PREFIX=$TP_INSTALL_DIR \
        CFLAGS="-Wall -Winline -O2 ${TP_DEBUG_FLAGS} -D_FILE_OFFSET_BITS=64 -fPIC"
}

# curl
build_curl() {
    check_if_source_exist $CURL_SOURCE
    cd $TP_SOURCE_DIR/$CURL_SOURCE

    PKG_CONFIG_PATH="" \
    PKG_CONFIG_LIBDIR="${TP_INSTALL_DIR}/lib/pkgconfig:${TP_INSTALL_DIR}/lib64/pkgconfig" \
    CPPFLAGS="-I${TP_INCLUDE_DIR}" \
    LDFLAGS="-L${TP_LIB_DIR}" LIBS="-lssl -lcrypto -ldl" \
    ./configure --prefix=$TP_INSTALL_DIR --disable-shared --enable-static  \
                --without-librtmp --with-ssl=${TP_INSTALL_DIR} --without-libidn2 \
                --without-libgsasl --disable-ldap --enable-ipv6 --without-brotli \
                --disable-symbol-hiding
    make -j$PARALLEL
    make install
}

# re2
build_re2() {
    check_if_source_exist $RE2_SOURCE
    cd $TP_SOURCE_DIR/$RE2_SOURCE

    $CMAKE_CMD -G "${CMAKE_GENERATOR}" -DCMAKE_BUILD_TYPE=Release \
	    -DBUILD_SHARED_LIBS=0 -DCMAKE_INSTALL_PREFIX=$TP_INSTALL_DIR -DCMAKE_INSTALL_LIBDIR=lib \
	    -DRE2_BUILD_TESTING=OFF
    ${BUILD_SYSTEM} -j$PARALLEL install
}

# boost
build_boost() {
    check_if_source_exist $BOOST_SOURCE
    cd $TP_SOURCE_DIR/$BOOST_SOURCE

    # It is difficult to generate static linked b2, so we use LD_LIBRARY_PATH instead
    ./bootstrap.sh --prefix=$TP_INSTALL_DIR
    local boost_cxxflags="$(append_flags "-std=c++11 ${TP_DEBUG_FLAGS} -fPIC -I$TP_INCLUDE_DIR -L$TP_LIB_DIR ${FILE_PREFIX_MAP_OPTION}" "${TP_TARGET_ARCH_FLAGS}")"
    # Build only the compiled libraries something links; the headers are installed in full.
    #   BE (be/cmake_modules/ThirdParty.cmake): thread regex program_options filesystem
    #     context iostreams, plus chrono and atomic that FindBoost adds for thread/filesystem.
    #   avro-cpp: filesystem iostreams program_options regex system.
    #   date_time: BE uses it header-only today; kept so FindBoost callers can still ask for it.
    # Everything else (pulsar, thrift, clucene, hyperscan, opentelemetry) uses headers only.
    local boost_libraries=(atomic chrono context date_time filesystem iostreams program_options regex system thread)
    local boost_with_args=()
    local boost_library
    for boost_library in "${boost_libraries[@]}"; do
        boost_with_args+=("--with-${boost_library}")
    done
    LD_LIBRARY_PATH=${STARROCKS_GCC_HOME}/lib:${STARROCKS_GCC_HOME}/lib64:${LD_LIBRARY_PATH} \
    ./b2 link=static runtime-link=static -j $PARALLEL "${boost_with_args[@]}" cxxflags="${boost_cxxflags}" install
}

#leveldb
build_leveldb() {
    check_if_source_exist $LEVELDB_SOURCE
    cd $TP_SOURCE_DIR/$LEVELDB_SOURCE
    LDFLAGS="-L ${TP_LIB_DIR} -static-libstdc++ -static-libgcc" \
    make -j$PARALLEL
    cp out-static/libleveldb.a $TP_LIB_DIR/libleveldb.a
    cp -r include/leveldb $TP_INCLUDE_DIR
}

# brpc
build_brpc() {
    check_if_source_exist $BRPC_SOURCE

    cd $TP_SOURCE_DIR/$BRPC_SOURCE
    # Match Starlet's CMake build and keep C++17 for glog 0.7.1 compatibility.
    rm -rf build
    # WITH_DEBUG_SYMBOLS=OFF drops brpc's own -g, so that the debug level comes from TP_DEBUG_FLAGS.
    PATH="$TP_INSTALL_DIR/bin:$PATH" $CMAKE_CMD -S . -B build -G "${CMAKE_GENERATOR}" \
        -DCMAKE_BUILD_TYPE=RelWithDebInfo \
        "${CMAKE_RELWITHDEBINFO_NO_G[@]}" \
        -DWITH_DEBUG_SYMBOLS=OFF \
        -DCMAKE_INSTALL_PREFIX="$TP_INSTALL_DIR" \
        -DCMAKE_INSTALL_LIBDIR=lib \
        -DCMAKE_PREFIX_PATH="$TP_INSTALL_DIR" \
        -DCMAKE_POSITION_INDEPENDENT_CODE=ON \
        -DCMAKE_CXX_STANDARD=17 \
        -DBUILD_SHARED_LIBS=OFF \
        -DBUILD_BRPC_TOOLS=OFF \
        -DDOWNLOAD_GTEST=OFF \
        -DOPENSSL_ROOT_DIR="$TP_INSTALL_DIR" \
        -DOPENSSL_USE_STATIC_LIBS=TRUE \
        -DProtobuf_USE_STATIC_LIBS=ON \
        -DProtobuf_INCLUDE_DIR="$TP_INSTALL_DIR/include" \
        -DProtobuf_LIBRARY="$TP_INSTALL_DIR/lib/libprotobuf.a" \
        -DProtobuf_PROTOC_EXECUTABLE="$TP_INSTALL_DIR/bin/protoc" \
        -DProtobuf_PROTOC_LIBRARY="$TP_INSTALL_DIR/lib/libprotoc.a" \
        -DGFLAGS_INCLUDE_PATH="$TP_INSTALL_DIR/include" \
        -DGFLAGS_LIBRARY="$TP_INSTALL_DIR/lib/libgflags.a" \
        -DGLOG_LIB="$TP_INSTALL_DIR/lib/libglog.a" \
        -DWITH_GLOG=ON \
        -DWITH_THRIFT=ON
    $CMAKE_CMD --build build -j "$PARALLEL"
    $CMAKE_CMD --install build
    mkdir -p "$TP_INSTALL_DIR/lib64"
    cp "$TP_INSTALL_DIR/lib/libbrpc.a" "$TP_INSTALL_DIR/lib64/"
}

# rocksdb
build_rocksdb() {
    check_if_source_exist $ROCKSDB_SOURCE

    cd $TP_SOURCE_DIR/$ROCKSDB_SOURCE
    make clean

    # The Makefile adds its own -g to CFLAGS/CXXFLAGS. OPT is appended after it, so the
    # debug level is passed there.
    OPT="${TP_DEBUG_FLAGS}" \
    CFLAGS= \
    EXTRA_CFLAGS="$(append_flags "-I ${TP_INCLUDE_DIR} -I ${TP_INCLUDE_DIR}/snappy -I ${TP_INCLUDE_DIR}/lz4 -L${TP_LIB_DIR} ${FILE_PREFIX_MAP_OPTION}" "${TP_TARGET_ARCH_FLAGS}")" \
    EXTRA_CXXFLAGS="$(append_flags "-fPIC -Wno-redundant-move -Wno-deprecated-copy -Wno-stringop-truncation -Wno-pessimizing-move -I ${TP_INCLUDE_DIR} -I ${TP_INCLUDE_DIR}/snappy ${FILE_PREFIX_MAP_OPTION}" "${TP_TARGET_ARCH_FLAGS}")" \
    EXTRA_LDFLAGS="-static-libstdc++ -static-libgcc" \
    PORTABLE=1 make USE_RTTI=1 -j$PARALLEL static_lib

    cp librocksdb.a $TP_LIB_DIR/librocksdb.a
    cp -r include/rocksdb $TP_INCLUDE_DIR
}

# kerberos
build_kerberos() {
    check_if_source_exist $KRB5_SOURCE
    cd $TP_SOURCE_DIR/$KRB5_SOURCE/src
    CFLAGS="$(append_flags "-std=gnu17 -fcommon -fPIC ${FILE_PREFIX_MAP_OPTION}" "${TP_TARGET_ARCH_FLAGS}")" LDFLAGS="-L$TP_INSTALL_DIR/lib -pthread -ldl" \
    ./configure --prefix=$TP_INSTALL_DIR --enable-static --disable-shared --with-spake-openssl=$TP_INSTALL_DIR
    make -j$PARALLEL
    make install
}

# sasl
build_sasl() {
    check_if_source_exist $SASL_SOURCE
    cd $TP_SOURCE_DIR/$SASL_SOURCE
    CFLAGS="$(append_flags "-fPIC" "${TP_TARGET_ARCH_FLAGS}")" LDFLAGS="-L$TP_INSTALL_DIR/lib -lresolv -pthread -ldl" ./autogen.sh --prefix=$TP_INSTALL_DIR --enable-gssapi=yes --enable-static --disable-shared --with-openssl=$TP_INSTALL_DIR --with-gss_impl=mit --with-dblib=none
    make -j$PARALLEL
    make install
}

# librdkafka
build_librdkafka() {
    check_if_source_exist $LIBRDKAFKA_SOURCE

    cd $TP_SOURCE_DIR/$LIBRDKAFKA_SOURCE

    mkdir -p sr_build && cd sr_build
    $CMAKE_CMD -DCMAKE_LIBRARY_PATH="$TP_INSTALL_DIR/lib;$TP_INSTALL_DIR/lib64" \
        -DCMAKE_INCLUDE_PATH="$TP_INSTALL_DIR/include;$TP_INSTALL_DIR/include/zstd;$TP_INSTALL_DIR/include/lz4" \
        -DBUILD_SHARED_LIBS=0 -DCMAKE_INSTALL_PREFIX=$TP_INSTALL_DIR -DRDKAFKA_BUILD_STATIC=ON -DWITH_SASL=ON -DWITH_SASL_SCRAM=ON \
        -DRDKAFKA_BUILD_EXAMPLES=OFF -DRDKAFKA_BUILD_TESTS=OFF -DWITH_SSL=ON -DWITH_ZSTD=ON -DCMAKE_INSTALL_LIBDIR=lib ..

    ${BUILD_SYSTEM} -j$PARALLEL
    ${BUILD_SYSTEM} install
}

# pulsar
build_pulsar() {
    check_if_source_exist $PULSAR_SOURCE

    cd $TP_SOURCE_DIR/$PULSAR_SOURCE

    # pulsar defaults to RelWithDebInfo.
    $CMAKE_CMD -DCMAKE_LIBRARY_PATH=$TP_INSTALL_DIR/lib -DCMAKE_INCLUDE_PATH=$TP_INSTALL_DIR/include \
        "${CMAKE_RELWITHDEBINFO_NO_G[@]}" \
        -DPROTOC_PATH=$TP_INSTALL_DIR/bin/protoc -DOPENSSL_ROOT_DIR=$TP_INSTALL_DIR -DBUILD_TESTS=OFF -DBUILD_PYTHON_WRAPPER=OFF -DBUILD_DYNAMIC_LIB=OFF .
    ${BUILD_SYSTEM} -j$PARALLEL

    cp lib/libpulsar.a $TP_INSTALL_DIR/lib/
    cp -r include/pulsar $TP_INSTALL_DIR/include/
}

# flatbuffers
build_flatbuffers() {
  check_if_source_exist $FLATBUFFERS_SOURCE
  cd $TP_SOURCE_DIR/$FLATBUFFERS_SOURCE
  mkdir -p $BUILD_DIR
  cd $BUILD_DIR
  rm -rf CMakeCache.txt CMakeFiles/

  LDFLAGS="-static-libstdc++ -static-libgcc" \
  ${CMAKE_CMD} .. -G "${CMAKE_GENERATOR}" -DFLATBUFFERS_BUILD_TESTS=OFF
  ${BUILD_SYSTEM} -j$PARALLEL
  cp flatc  $TP_INSTALL_DIR/bin/flatc
  cp -r ../include/flatbuffers  $TP_INCLUDE_DIR/flatbuffers
  cp libflatbuffers.a $TP_LIB_DIR/libflatbuffers.a
}

build_brotli() {
    check_if_source_exist $BROTLI_SOURCE
    cd $TP_SOURCE_DIR/$BROTLI_SOURCE
    rm -rf $BUILD_DIR
    mkdir -p $BUILD_DIR
    cd $BUILD_DIR
    ${CMAKE_CMD} .. -G "${CMAKE_GENERATOR}" \
        -DCMAKE_BUILD_TYPE=Release \
        -DCMAKE_INSTALL_PREFIX=$TP_INSTALL_DIR \
        -DCMAKE_INSTALL_LIBDIR=lib64 \
        -DCMAKE_POSITION_INDEPENDENT_CODE=ON \
        -DBUILD_SHARED_LIBS=OFF \
        -DBROTLI_DISABLE_TESTS=ON \
        -DBROTLI_BUNDLED_MODE=OFF
    ${BUILD_SYSTEM} -j$PARALLEL
    ${BUILD_SYSTEM} install
    rm -f $TP_INSTALL_DIR/lib64/libbrotli*.so $TP_INSTALL_DIR/lib64/libbrotli*.so.*
}

# arrow
build_arrow() {
    export CXXFLAGS="$(append_flags "-O3 -fno-omit-frame-pointer -fPIC ${TP_DEBUG_FLAGS} -fno-sized-deallocation ${FILE_PREFIX_MAP_OPTION}" "${TP_TARGET_ARCH_FLAGS}")"
    export CFLAGS="$(append_flags "-O3 -fno-omit-frame-pointer -fPIC ${TP_DEBUG_FLAGS} ${FILE_PREFIX_MAP_OPTION}" "${TP_TARGET_ARCH_FLAGS}")"
    export CPPFLAGS=$CXXFLAGS

    check_if_source_exist $ARROW_SOURCE
    cd $TP_SOURCE_DIR/$ARROW_SOURCE/cpp
    mkdir -p release
    cd release
    rm -rf CMakeCache.txt CMakeFiles/
    export ARROW_BROTLI_URL=${TP_SOURCE_DIR}/${BROTLI_NAME}
    export ARROW_GLOG_URL=${TP_SOURCE_DIR}/${GLOG_NAME}
    export ARROW_LZ4_URL=${TP_SOURCE_DIR}/${LZ4_NAME}
    export ARROW_SNAPPY_URL=${TP_SOURCE_DIR}/${SNAPPY_NAME}
    export ARROW_ZLIB_URL=${TP_SOURCE_DIR}/${ZLIB_NAME}
    export ARROW_FLATBUFFERS_URL=${TP_SOURCE_DIR}/${FLATBUFFERS_NAME}
    export ARROW_ZSTD_URL=${TP_SOURCE_DIR}/${ZSTD_NAME}
    export ARROW_THRIFT_URL=${TP_SOURCE_DIR}/${THRIFT_NAME}
    export LDFLAGS="-L${TP_LIB_DIR} -static-libstdc++ -static-libgcc"
    if [[ "${MACHINE_TYPE}" == "aarch64" ]]; then
        # ARROW_RUNTIME_SIMD_LEVEL only accepts MAX|NONE|SSE4_2|AVX2|AVX512, and arrow
        # consumes it exclusively in its x86 branch, so NEON is rejected by the option
        # validator. Disable runtime dispatch here; NEON is selected at compile time.
        arrow_simd_level=NEON
        arrow_runtime_simd_level=NONE
    elif [[ "$THIRD_PARTY_BUILD_WITH_AVX2" == "OFF" ]] ; then
        # https://github.com/apache/arrow/blob/main/cpp/cmake_modules/DefineOptions.cmake#L179
        # default to SSE4_2 on x86 and NEON on Arm
        arrow_simd_level=DEFAULT
        arrow_runtime_simd_level=SSE4_2
    else
        arrow_simd_level=AVX2
        arrow_runtime_simd_level=AVX2
    fi

    # https://github.com/apache/arrow/blob/apache-arrow-5.0.0/cpp/src/arrow/memory_pool.cc#L286
    #
    # JemallocAllocator use mallocx and rallocx to allocate new memory, but mallocx and rallocx are Non-standard APIs,
    # and can not be hooked in BE, the memory used by arrow can not be counted by BE,
    # so disable jemalloc here and use SystemAllocator.
    #
    # Currently, the standard APIs are hooked in BE, so the jemalloc standard APIs will actually be used.
    ${CMAKE_CMD} -DARROW_TESTING=ON -DGTest_SOURCE=SYSTEM -DGTest_ROOT=$TP_INSTALL_DIR -DARROW_PARQUET=ON -DPARQUET_REQUIRE_ENCRYPTION=ON -DARROW_JSON=ON -DARROW_IPC=ON -DARROW_USE_GLOG=OFF -DARROW_BUILD_STATIC=ON -DARROW_BUILD_SHARED=OFF \
    -DARROW_WITH_BROTLI=ON -DARROW_WITH_LZ4=ON -DARROW_WITH_SNAPPY=ON -DARROW_WITH_ZLIB=ON -DARROW_WITH_ZSTD=ON \
    -DARROW_WITH_UTF8PROC=OFF -DARROW_WITH_RE2=OFF \
    -DARROW_JEMALLOC=OFF -DARROW_MIMALLOC=OFF \
    -DARROW_SIMD_LEVEL=$arrow_simd_level \
    -DARROW_RUNTIME_SIMD_LEVEL=$arrow_runtime_simd_level \
    -DCMAKE_INSTALL_PREFIX=$TP_INSTALL_DIR \
    -DCMAKE_INSTALL_LIBDIR=lib64 \
    -DARROW_GFLAGS_USE_SHARED=OFF \
    -DJEMALLOC_HOME=$TP_INSTALL_DIR/jemalloc \
    -Dzstd_SOURCE=BUNDLED \
    -DRapidJSON_ROOT=$TP_INSTALL_DIR \
    -DARROW_SNAPPY_USE_SHARED=OFF \
    -DZLIB_ROOT=$TP_INSTALL_DIR \
    -DLZ4_INCLUDE_DIR=$TP_INSTALL_DIR/include/lz4 \
    -DARROW_LZ4_USE_SHARED=OFF \
    -DBROTLI_ROOT=$TP_INSTALL_DIR \
    -DBrotli_SOURCE=SYSTEM \
    -DARROW_BROTLI_USE_SHARED=OFF \
    -Dgflags_ROOT=$TP_INSTALL_DIR/ \
    -DSnappy_ROOT=$TP_INSTALL_DIR/ \
    -DGLOG_ROOT=$TP_INSTALL_DIR/ \
    -DLZ4_ROOT=$TP_INSTALL_DIR/ \
    -Dlz4_SOURCE=SYSTEM \
    -DBoost_DIR=$TP_INSTALL_DIR \
    -DBoost_ROOT=$TP_INSTALL_DIR \
    -DARROW_BOOST_USE_SHARED=OFF \
    -DBoost_NO_BOOST_CMAKE=ON \
    -DARROW_FLIGHT=ON \
    -DARROW_FLIGHT_SQL=ON \
    -DCMAKE_PREFIX_PATH=${TP_INSTALL_DIR} \
    -G "${CMAKE_GENERATOR}" \
    -DThrift_ROOT=$TP_INSTALL_DIR/ \
    -DARROW_THRIFT_USE_SHARED=OFF \
    -DThrift_SOURCE=SYSTEM \
    -Dxsimd_SOURCE=SYSTEM \
    -Dxsimd_DIR=$TP_INSTALL_DIR/share/cmake/xsimd ..

    ${BUILD_SYSTEM} -j$PARALLEL
    ${BUILD_SYSTEM} install

    if [ -f ./zstd_ep-install/lib64/libzstd.a ]; then
        cp -rf ./zstd_ep-install/lib64/libzstd.a $TP_INSTALL_DIR/lib64/libzstd.a
    else
        cp -rf ./zstd_ep-install/lib/libzstd.a $TP_INSTALL_DIR/lib64/libzstd.a
    fi
    # copy zstd headers
    mkdir -p ${TP_INSTALL_DIR}/include/zstd
    cp ./zstd_ep-install/include/* ${TP_INSTALL_DIR}/include/zstd

    # Expose two of parquet-cpp's internal encryption headers. They are private to Arrow:
    # ARROW_INSTALL_ALL_HEADERS skips any header whose name matches "internal", and only the
    # high-level FileEncryption/DecryptionProperties are public. BE needs the module-level
    # InternalFileDecryptor, Decryptor, AesDecryptor and CreateModuleAad to decrypt Parquet Modular
    # Encryption footers, page headers, pages, page index and bloom filters inside StarRocks' own
    # reader, which keeps its pruning optimizations. Arrow's public reader would mean giving that
    # reader up. The write path uses only the public API and needs neither header.
    #
    # Being internal, these can change in any Arrow release: GetFooterDecryptorForColumn{Meta,Data}
    # exist in 19.0.1 and are gone by 24.0.0. Arrow is pinned by version and checksum in vars.sh, the
    # BE use is confined to formats/parquet/{metadata,page_reader}.cpp, and an API change is a compile
    # error at the Arrow bump rather than a silent behaviour change. The symbols are already in
    # libparquet.a; only the headers are missing.
    mkdir -p ${TP_INSTALL_DIR}/include/parquet/encryption
    for h in internal_file_decryptor.h encryption_internal.h; do
        cp -f "$TP_SOURCE_DIR/$ARROW_SOURCE/cpp/src/parquet/encryption/$h" ${TP_INSTALL_DIR}/include/parquet/encryption/
    done

    restore_compile_flags
}

# s2
build_s2() {
    check_if_source_exist $S2_SOURCE
    cd $TP_SOURCE_DIR/$S2_SOURCE
    mkdir -p $BUILD_DIR
    cd $BUILD_DIR
    rm -rf CMakeCache.txt CMakeFiles/
    LDFLAGS="-L${TP_LIB_DIR} -static-libstdc++ -static-libgcc" \
    $CMAKE_CMD -G "${CMAKE_GENERATOR}" -DBUILD_SHARED_LIBS=0 -DCMAKE_INSTALL_PREFIX=$TP_INSTALL_DIR \
    -DCMAKE_INCLUDE_PATH="$TP_INSTALL_DIR/include" \
    -DBUILD_SHARED_LIBS=OFF \
    -DCMAKE_CXX_STANDARD="17" \
    -DGFLAGS_ROOT_DIR="$TP_INSTALL_DIR/include" \
    -DWITH_GFLAGS=ON \
    -DGLOG_ROOT_DIR="$TP_INSTALL_DIR/include" \
    -DWITH_GLOG=ON \
    -DCMAKE_LIBRARY_PATH="$TP_INSTALL_DIR/lib;$TP_INSTALL_DIR/lib64" ..
    ${BUILD_SYSTEM} -j$PARALLEL
    ${BUILD_SYSTEM} install
}

# H3
build_h3() {
    check_if_source_exist $H3_SOURCE
    cd $TP_SOURCE_DIR/$H3_SOURCE
    mkdir -p $BUILD_DIR
    cd $BUILD_DIR
    rm -rf CMakeCache.txt CMakeFiles/
    $CMAKE_CMD -G "${CMAKE_GENERATOR}" \
        -DCMAKE_BUILD_TYPE=Release \
        -DBUILD_SHARED_LIBS=OFF \
        -DBUILD_TESTING=OFF \
        -DBUILD_BENCHMARKS=OFF \
        -DBUILD_FUZZERS=OFF \
        -DBUILD_FILTERS=OFF \
        -DBUILD_GENERATORS=OFF \
        -DENABLE_DOCS=OFF \
        -DCMAKE_INSTALL_PREFIX=$TP_INSTALL_DIR \
        -DCMAKE_INSTALL_LIBDIR=lib ..
    ${BUILD_SYSTEM} -j$PARALLEL
    ${BUILD_SYSTEM} install
}

# bitshuffle
build_bitshuffle() {
    check_if_source_exist $BITSHUFFLE_SOURCE
    cd $TP_SOURCE_DIR/$BITSHUFFLE_SOURCE
    PREFIX=$TP_INSTALL_DIR

    # This library has significant optimizations when built with -mavx2. However,
    # we still need to support non-AVX2-capable hardware. So, we build it twice,
    # once with the flag and once without, and use some linker tricks to
    # suffix the AVX2 symbols with '_avx2'.
    arches="default avx2 avx512"
    # Becuase aarch64 don't support avx2, disable it.
    if [[ "${MACHINE_TYPE}" == "aarch64" ]]; then
        arches="default neon"
    fi

    to_link=""
    for arch in $arches ; do
        arch_flag=""
        if [ "$arch" == "avx2" ]; then
            arch_flag="-mavx2"
        elif [ "$arch" == "avx512" ]; then
            arch_flag="-march=icelake-server"
        elif [ "$arch" == "neon" ]; then
            arch_flag="-march=armv8-a+crc"
        fi
        tmp_obj=bitshuffle_${arch}_tmp.o
        dst_obj=bitshuffle_${arch}.o
        ${CC:-gcc} $EXTRA_CFLAGS $arch_flag -std=c99 -I$PREFIX/include/lz4/ -O3 -DNDEBUG -fPIC -c \
            "src/bitshuffle_core.c" \
            "src/bitshuffle.c" \
            "src/iochain.c"
        # Merge the object files together to produce a combined .o file.
        ld -r -o $tmp_obj bitshuffle_core.o bitshuffle.o iochain.o
        # For the AVX2 symbols, suffix them.
        if [[ "$arch" == "avx2" || "$arch" == "avx512" || "$arch" == "neon" ]]; then
            # Create a mapping file with '<old_sym> <suffixed_sym>' on each line.
            nm --defined-only --extern-only $tmp_obj | while read addr type sym ; do
              echo ${sym} ${sym}_${arch}
            done > renames.txt
            objcopy --redefine-syms=renames.txt $tmp_obj $dst_obj
        else
            mv $tmp_obj $dst_obj
        fi
        to_link="$to_link $dst_obj"
    done
    rm -f libbitshuffle.a
    ar rs libbitshuffle.a $to_link
    mkdir -p $PREFIX/include/bitshuffle
    cp libbitshuffle.a $PREFIX/lib/
    cp $TP_SOURCE_DIR/$BITSHUFFLE_SOURCE/src/bitshuffle.h $PREFIX/include/bitshuffle/bitshuffle.h
    cp $TP_SOURCE_DIR/$BITSHUFFLE_SOURCE/src/bitshuffle_core.h $PREFIX/include/bitshuffle/bitshuffle_core.h
}

# croaring bitmap
# CRoaring compiles AVX2 kernels using function-scoped target pragmas (CROARING_TARGET_AVX2)
# and dispatches at runtime via cpuid + xgetbv (croaring_hardware_support()). Keep FORCE_AVX=OFF
# so FindOptions.cmake does not inject global -mavx2 -mbmi2 into baseline code, while appending
# -msse4.2 -mpclmul on x86_64 so scalar roaring_hamming() (__builtin_popcountll) emits hardware
# popcnt instead of __popcountdi2. Keep AVX-512 disabled by default (overridable via
# ROARING_DISABLE_AVX512=OFF) pending broader AVX-512 benchmark evaluation.
build_croaringbitmap() {
    check_if_source_exist $CROARINGBITMAP_SOURCE
    cd $TP_SOURCE_DIR/$CROARINGBITMAP_SOURCE
    mkdir -p $BUILD_DIR
    cd $BUILD_DIR
    rm -rf CMakeCache.txt CMakeFiles/

    local croaring_c_flags="${CFLAGS}"
    local croaring_cxx_flags="${CXXFLAGS}"
    if [[ "${MACHINE_TYPE}" == "x86_64" && "${THIRD_PARTY_BUILD_WITH_SSE4_2}" == "ON" ]]; then
        # -msse4.2 implicitly enables -mpopcnt (__POPCNT__) in GCC and Clang, matching be/CMakeLists.txt
        croaring_c_flags="$(append_flags "${croaring_c_flags}" "-msse4.2 -mpclmul")"
        croaring_cxx_flags="$(append_flags "${croaring_cxx_flags}" "-msse4.2 -mpclmul")"
    fi

    LDFLAGS="-L${TP_LIB_DIR} -static-libstdc++ -static-libgcc" \
    $CMAKE_CMD -G "${CMAKE_GENERATOR}" -DROARING_BUILD_STATIC=ON -DCMAKE_INSTALL_PREFIX=$TP_INSTALL_DIR \
    -DCMAKE_INCLUDE_PATH="$TP_INSTALL_DIR/include" \
    -DCMAKE_C_FLAGS="${croaring_c_flags}" \
    -DCMAKE_CXX_FLAGS="${croaring_cxx_flags}" \
    -DENABLE_ROARING_TESTS=OFF \
    -DENABLE_ROARING_BENCHMARKS=OFF \
    -DROARING_DISABLE_NATIVE=ON \
    -DFORCE_AVX=${FORCE_AVX:-OFF} \
    -DROARING_DISABLE_AVX512=${ROARING_DISABLE_AVX512:-ON} \
    -DROARING_USE_CPM=OFF \
    -DCMAKE_INSTALL_LIBDIR=lib \
    -DCMAKE_LIBRARY_PATH="$TP_INSTALL_DIR/lib;$TP_INSTALL_DIR/lib64" ..
    ${BUILD_SYSTEM} -j$PARALLEL
    ${BUILD_SYSTEM} install
}
#cctz
build_cctz() {
    check_if_source_exist $CCTZ_SOURCE
    cd $TP_SOURCE_DIR/$CCTZ_SOURCE

    # The Makefile adds its own -g to CXXFLAGS. TEST_FLAGS is appended after it, so the
    # debug level is passed there.
    make -j$PARALLEL TEST_FLAGS="${TP_DEBUG_FLAGS}"
    PREFIX=${TP_INSTALL_DIR} make install
}

#fmt
build_fmt() {
    check_if_source_exist $FMT_SOURCE
    cd $TP_SOURCE_DIR/$FMT_SOURCE
    rm -rf build-static
    mkdir -p build-static
    cd build-static
    $CMAKE_CMD -DCMAKE_BUILD_TYPE=Release -DCMAKE_INSTALL_PREFIX=${TP_INSTALL_DIR} ../ \
            -DCMAKE_INSTALL_LIBDIR=lib64 -G "${CMAKE_GENERATOR}" -DFMT_TEST=OFF \
            -DBUILD_SHARED_LIBS=OFF
    ${BUILD_SYSTEM} -j$PARALLEL
    ${BUILD_SYSTEM} install
    test -f "${TP_INSTALL_DIR}/lib64/libfmt.a"
}

build_fmt_shared() {
    check_if_source_exist $FMT_SOURCE
    cd $TP_SOURCE_DIR/$FMT_SOURCE
    rm -rf build-shared
    mkdir -p build-shared
    cd build-shared
    $CMAKE_CMD -DCMAKE_BUILD_TYPE=Release -DCMAKE_INSTALL_PREFIX=${TP_INSTALL_DIR} ../ \
            -DCMAKE_INSTALL_LIBDIR=lib64 -G "${CMAKE_GENERATOR}" -DFMT_TEST=OFF \
            -DBUILD_SHARED_LIBS=ON
    ${BUILD_SYSTEM} -j$PARALLEL
    ${BUILD_SYSTEM} install
    test -f "${TP_INSTALL_DIR}/lib64/libfmt.so.10"
}

#ryu
build_ryu() {
    check_if_source_exist $RYU_SOURCE
    cd $TP_SOURCE_DIR/$RYU_SOURCE/ryu
    make -j$PARALLEL
    make install DESTDIR=${TP_INSTALL_DIR}
    mkdir -p $TP_INSTALL_DIR/include/ryu
    mv $TP_INSTALL_DIR/include/ryu.h $TP_INSTALL_DIR/include/ryu
    # copy to 64 to compatable with current CMake
    cp -f ${TP_INSTALL_DIR}/lib/libryu.a ${TP_INSTALL_DIR}/lib64/libryu.a
}

#break_pad
build_breakpad() {
    check_if_source_exist $BREAK_PAD_SOURCE
    cd $TP_SOURCE_DIR/$BREAK_PAD_SOURCE
    mkdir -p src/third_party/lss
    cp $TP_PATCH_DIR/linux_syscall_support.h src/third_party/lss
    LDFLAGS="-L${TP_LIB_DIR}" \
    CFLAGS= ./configure --prefix=$TP_INSTALL_DIR --enable-shared=no --disable-samples --disable-libevent-regress
    make -j$PARALLEL
    make install
}

#hadoop
build_hadoop_src() {
    check_if_source_exist $HADOOPSRC_SOURCE
    cd $TP_SOURCE_DIR/$HADOOPSRC_SOURCE
    cd hadoop-hdfs-project/hadoop-hdfs-native-client/src/main/native/libhdfs
    make
    mkdir -p $TP_INSTALL_DIR/include/hdfs
    cp $TP_SOURCE_DIR/$HADOOPSRC_SOURCE/hadoop-hdfs-project/hadoop-hdfs-native-client/src/main/native/libhdfs/include/hdfs/hdfs.h $TP_INSTALL_DIR/include/hdfs
    cp $TP_SOURCE_DIR/$HADOOPSRC_SOURCE/hadoop-hdfs-project/hadoop-hdfs-native-client/src/main/native/libhdfs/libhdfs.a $TP_INSTALL_DIR/lib
}

#jdk
build_jdk() {
    check_if_source_exist $JDK_SOURCE
    rm -rf $TP_INSTALL_DIR/open_jdk && cp -r $TP_SOURCE_DIR/$JDK_SOURCE $TP_INSTALL_DIR/open_jdk
}

# ragel
# ragel-6.9+ is used by hypercan, so we build it first.
build_ragel() {
    check_if_source_exist $RAGEL_SOURCE
    cd $TP_SOURCE_DIR/$RAGEL_SOURCE
    # generage a static linked ragel, hyperscan will depend on it
    LDFLAGS=" -static-libstdc++ -static-libgcc" \
    ./configure --prefix=$TP_INSTALL_DIR --disable-shared --enable-static
    make -j$PARALLEL
    make install
}

#hyperscan
build_hyperscan() {
    check_if_source_exist $HYPERSCAN_SOURCE
    cd $TP_SOURCE_DIR/$HYPERSCAN_SOURCE
    export PATH=$TP_INSTALL_DIR/bin:$PATH

    # FAT_RUNTIME bundles multiple ISA-specific code paths (SSE4.2, AVX2, AVX-512)
    # with IFUNC-based runtime dispatch.  It defaults to ON for x86_64 Linux and
    # must stay enabled there so that a single artifact runs correctly across
    # different x86_64 micro-architectures.  Vectorscan on AArch64 does not
    # benefit from this (ARM NEON is the baseline), and the option can cause
    # build issues, so disable it only for aarch64.
    local FAT_RUNTIME_FLAG="-DNO_SIMDE_IN_FAT=ON"
    if [[ "${MACHINE_TYPE}" == "aarch64" ]]; then
        FAT_RUNTIME_FLAG="-DFAT_RUNTIME=OFF"
    fi

    $CMAKE_CMD -DCMAKE_BUILD_TYPE=Release -DCMAKE_INSTALL_PREFIX=${TP_INSTALL_DIR} -DBOOST_ROOT=$STARROCKS_THIRDPARTY/installed/include \
          -DCMAKE_CXX_COMPILER=$STARROCKS_GCC_HOME/bin/g++ -DCMAKE_C_COMPILER=$STARROCKS_GCC_HOME/bin/gcc  -DCMAKE_INSTALL_LIBDIR=lib \
          -DBUILD_EXAMPLES=OFF -DBUILD_UNIT=OFF -DBUILD_BENCHMARKS=OFF ${FAT_RUNTIME_FLAG}
    ${BUILD_SYSTEM} -j$PARALLEL
    ${BUILD_SYSTEM} install
}

#mariadb-connector-c
build_mariadb() {
    OLD_CMAKE_GENERATOR=${CMAKE_GENERATOR}
    OLD_BUILD_SYSTEM=${BUILD_SYSTEM}

    unset CXXFLAGS
    unset CPPFLAGS
    export CFLAGS="$(append_flags "-O3 -fno-omit-frame-pointer -fPIC ${FILE_PREFIX_MAP_OPTION}" "${TP_TARGET_ARCH_FLAGS}")"

    # force use make build system, since ninja doesn't support install only headers
    CMAKE_GENERATOR="Unix Makefiles"
    BUILD_SYSTEM='make'

    check_if_source_exist $MARIADB_SOURCE
    cd $TP_SOURCE_DIR/$MARIADB_SOURCE
    mkdir -p build && cd build

    $CMAKE_CMD .. -G "${CMAKE_GENERATOR}" -DCMAKE_BUILD_TYPE=Release    \
                  -DWITH_UNIT_TESTS=OFF                                 \
                  -DBUILD_SHARED_LIBS=OFF                               \
                  -DOPENSSL_ROOT_DIR=${TP_INSTALL_DIR}                  \
                  -DOPENSSL_USE_STATIC_LIBS=TRUE                        \
                  -DCMAKE_INSTALL_PREFIX=${TP_INSTALL_DIR}
    # we only need build libmariadbclient and headers
    ${BUILD_SYSTEM} -j$PARALLEL mariadbclient
    cd $TP_SOURCE_DIR/$MARIADB_SOURCE/build/libmariadb
    mkdir -p $TP_INSTALL_DIR/lib/mariadb/
    cp libmariadbclient.a $TP_INSTALL_DIR/lib/mariadb/
    # install mariadb headers
    cd $TP_SOURCE_DIR/$MARIADB_SOURCE/build/include
    ${BUILD_SYSTEM} install

    restore_compile_flags
    export CMAKE_GENERATOR=$OLD_CMAKE_GENERATOR
    export BUILD_SYSTEM=$OLD_BUILD_SYSTEM
}

# jindosdk for Aliyun OSS
build_aliyun_jindosdk() {
    check_if_source_exist $JINDOSDK_SOURCE
    mkdir -p $TP_INSTALL_DIR/jindosdk
    cp -r $TP_SOURCE_DIR/$JINDOSDK_SOURCE/lib/*.jar $TP_INSTALL_DIR/jindosdk
}

build_gcs_connector() {
    check_if_source_exist $GCS_CONNECTOR_SOURCE
    mkdir -p $TP_INSTALL_DIR/gcs_connector
    cp -r $TP_SOURCE_DIR/$GCS_CONNECTOR_SOURCE/*.jar $TP_INSTALL_DIR/gcs_connector
}

build_aws_cpp_sdk() {
    check_if_source_exist $AWS_SDK_CPP_SOURCE
    cd $TP_SOURCE_DIR/$AWS_SDK_CPP_SOURCE
    # only build s3, s3-crt, transfer manager, identity-management and sts, you can add more components if you want.
    $CMAKE_CMD -Bbuild -DBUILD_ONLY="core;s3;s3-crt;transfer;identity-management;sts;kms" -DCMAKE_BUILD_TYPE=RelWithDebInfo \
               "${CMAKE_RELWITHDEBINFO_NO_G[@]}" \
               -DBUILD_SHARED_LIBS=OFF -DCMAKE_INSTALL_PREFIX=${TP_INSTALL_DIR} -DENABLE_TESTING=OFF \
               -DENABLE_CURL_LOGGING=OFF \
               -G "${CMAKE_GENERATOR}" \
               -DCURL_LIBRARY_RELEASE=${TP_INSTALL_DIR}/lib/libcurl.a   \
               -DZLIB_LIBRARY_RELEASE=${TP_INSTALL_DIR}/lib/libz.a      \
               -DOPENSSL_ROOT_DIR=${TP_INSTALL_DIR}                     \
               -DOPENSSL_USE_STATIC_LIBS=TRUE                           \
               -Dcrypto_LIBRARY=${TP_INSTALL_DIR}/lib/libcrypto.a

    cd build
    ${BUILD_SYSTEM} -j$PARALLEL
    ${BUILD_SYSTEM} install

    restore_compile_flags
}

# velocypack
build_vpack() {
    check_if_source_exist $VPACK_SOURCE
    cd $TP_SOURCE_DIR/$VPACK_SOURCE
    rm -rf build
    mkdir -p build
    cd build
    $CMAKE_CMD .. \
        -DCMAKE_CXX_STANDARD="17" \
        -DCMAKE_CXX_STANDARD_REQUIRED=ON \
        -G "${CMAKE_GENERATOR}" \
        -DCMAKE_BUILD_TYPE=Release -DCMAKE_INSTALL_PREFIX=${TP_INSTALL_DIR} \
        -DCMAKE_CXX_COMPILER=$STARROCKS_GCC_HOME/bin/g++ -DCMAKE_C_COMPILER=$STARROCKS_GCC_HOME/bin/gcc

    ${BUILD_SYSTEM} -j$PARALLEL
    ${BUILD_SYSTEM} install
}

# opentelemetry
build_opentelemetry() {
    check_if_source_exist $OPENTELEMETRY_SOURCE

    cd $TP_SOURCE_DIR/$OPENTELEMETRY_SOURCE
    mkdir -p $BUILD_DIR
    cd $BUILD_DIR
    rm -rf CMakeCache.txt CMakeFiles/
    $CMAKE_CMD .. \
        -DCMAKE_CXX_STANDARD="17" \
        -G "${CMAKE_GENERATOR}" \
        -DCMAKE_INSTALL_PREFIX=${TP_INSTALL_DIR} \
        -DBUILD_TESTING=OFF -DWITH_EXAMPLES=OFF \
        -DCMAKE_INSTALL_LIBDIR=lib64 \
        -DWITH_STL=OFF -DWITH_JAEGER=ON
    ${BUILD_SYSTEM} -j$PARALLEL
    ${BUILD_SYSTEM} install
}

# jemalloc
build_jemalloc() {
    check_if_source_exist $JEMALLOC_SOURCE

    cd $TP_SOURCE_DIR/$JEMALLOC_SOURCE
    # jemalloc supports a runtime page size that's smaller or equal to the build
    # time one, but aborts on a larger one. If not defined, it falls back to the
    # the build system's _SC_PAGESIZE, which in many architectures can vary. Set
    # this to 64K (2^16) for arm architecture, and default 4K on x86 for performance.
    local addition_opts
    if [[ $MACHINE_TYPE == "aarch64" ]] ; then
        # 64K for arm architecture
        addition_opts=" --with-lg-page=16"
    else
        addition_opts=" --with-lg-page=12"
    fi
    local jemalloc_cflags="$(append_flags "-O3 -fno-omit-frame-pointer -fPIC ${TP_DEBUG_FLAGS}" "${TP_TARGET_ARCH_FLAGS}")"

    # build jemalloc with release
    CFLAGS="${jemalloc_cflags}" \
    ./configure --prefix=${TP_INSTALL_DIR}/jemalloc --with-jemalloc-prefix=je --enable-prof --disable-cxx --disable-libdl $addition_opts
    make -j$PARALLEL
    make install
    mkdir -p ${TP_INSTALL_DIR}/jemalloc/lib-shared/
    mkdir -p ${TP_INSTALL_DIR}/jemalloc/lib-static/
    mv ${TP_INSTALL_DIR}/jemalloc/lib/*.so* ${TP_INSTALL_DIR}/jemalloc/lib-shared/
    mv ${TP_INSTALL_DIR}/jemalloc/lib/*.a ${TP_INSTALL_DIR}/jemalloc/lib-static/
    # build jemalloc with debug options. Each subsequent ./configure below
    # reuses this same source tree with different flags (page size,
    # --disable-static, --enable-debug); autotools' generated Makefile
    # doesn't reliably detect a configure-option change and rebuild the
    # affected objects, so force a clean rebuild before every configure
    # pass after the first.
    make distclean
    CFLAGS="${jemalloc_cflags}" \
    ./configure --prefix=${TP_INSTALL_DIR}/jemalloc-debug --with-jemalloc-prefix=je --enable-prof --disable-static --enable-debug --enable-fill --enable-prof --disable-cxx --disable-libdl $addition_opts
    make -j$PARALLEL
    make install

    if [[ $MACHINE_TYPE == "aarch64" ]] ; then
        # arm64 kernels vary between 4K and 64K pages depending on distro/kernel
        # config. The 64K release/debug builds above are the safe default
        # (work on any runtime page size <= 64K), but waste memory via larger
        # chunk granularity on the common 4K-page case. Build matching 4K
        # release and debug variants so downstream consumers can pick the
        # pair matching the host via getconf PAGESIZE.
        local page4k_opts=" --with-lg-page=12"

        make distclean
        CFLAGS="${jemalloc_cflags}" \
        ./configure --prefix=${TP_INSTALL_DIR}/jemalloc-pg4k --with-jemalloc-prefix=je --enable-prof --disable-static --disable-cxx --disable-libdl $page4k_opts
        make -j$PARALLEL
        make install

        make distclean
        CFLAGS="${jemalloc_cflags}" \
        ./configure --prefix=${TP_INSTALL_DIR}/jemalloc-debug-pg4k --with-jemalloc-prefix=je --enable-prof --disable-static --enable-debug --enable-fill --disable-cxx --disable-libdl $page4k_opts
        make -j$PARALLEL
        make install
    fi
}

# google benchmark
build_benchmark() {
    check_if_source_exist $BENCHMARK_SOURCE
    cd $TP_SOURCE_DIR/$BENCHMARK_SOURCE
    mkdir -p $BUILD_DIR
    cd $BUILD_DIR
    rm -rf CMakeCache.txt CMakeFiles/
    # benchmark 1.9.5 switched CXX feature checks to HAVE_* cache variables.
    # Force the POSIX regex backend to avoid CentOS7 try_run failures when the
    # probe binaries pick up the system libstdc++ instead of the toolchain one.
    cmake -DBENCHMARK_DOWNLOAD_DEPENDENCIES=OFF \
          -DBENCHMARK_ENABLE_TESTING=OFF \
          -DBENCHMARK_ENABLE_GTEST_TESTS=OFF \
          -DBENCHMARK_INSTALL_DOCS=OFF \
          -DBENCHMARK_INSTALL_TOOLS=OFF \
          -DCMAKE_INSTALL_PREFIX=$TP_INSTALL_DIR \
          -DCMAKE_INSTALL_LIBDIR=lib64 \
          -DHAVE_STD_REGEX=0 \
          -DHAVE_GNU_POSIX_REGEX=0 \
          -DHAVE_POSIX_REGEX=1 \
          -DCMAKE_BUILD_TYPE=Release ../
    ${BUILD_SYSTEM} -j$PARALLEL
    ${BUILD_SYSTEM} install
}

# fast float
build_fast_float() {
    check_if_source_exist $FAST_FLOAT_SOURCE
    cd $TP_SOURCE_DIR/$FAST_FLOAT_SOURCE
    cp -r $TP_SOURCE_DIR/$FAST_FLOAT_SOURCE/include $TP_INSTALL_DIR
}

build_starcache() {
    check_if_source_exist $STARCACHE_SOURCE
    rm -rf $TP_INSTALL_DIR/$STARCACHE_SOURCE && mv $TP_SOURCE_DIR/$STARCACHE_SOURCE $TP_INSTALL_DIR/
}

# streamvbyte
build_streamvbyte() {
    check_if_source_exist $STREAMVBYTE_SOURCE

    cd $TP_SOURCE_DIR/$STREAMVBYTE_SOURCE/
    # v3.2.1 unconditionally includes cmake/CPM.cmake (which downloads CPM from GitHub)
    # even when STREAMVBYTE_ENABLE_TESTS=OFF; truncate it for offline builds.
    : > cmake/CPM.cmake
    # Upstream CMakeLists.txt forces C99, which disables C11 <stdatomic.h> in
    # streamvbyte_detect_supported_architectures() and causes a data race on x86_64.
    sed -i 's/set(CMAKE_C_STANDARD 99)/set(CMAKE_C_STANDARD 11)/' CMakeLists.txt
    grep -q 'set(CMAKE_C_STANDARD 11)' CMakeLists.txt

    mkdir -p $BUILD_DIR
    cd $BUILD_DIR
    rm -rf CMakeCache.txt CMakeFiles/

    # Pick the generator on the command line: assigning CMAKE_GENERATOR and
    # BUILD_SYSTEM here would leak make to every package built after this one.
    $CMAKE_CMD .. -G "Unix Makefiles" \
        -DCMAKE_BUILD_TYPE=Release \
        -DCMAKE_INSTALL_PREFIX:PATH=$TP_INSTALL_DIR/ \
        -DCMAKE_INSTALL_LIBDIR=lib \
        -DBUILD_SHARED_LIBS=OFF \
        -DSTREAMVBYTE_ENABLE_TESTS=OFF \
        -DSTREAMVBYTE_ENABLE_EXAMPLES=OFF

    make -j$PARALLEL
    rm -f $TP_INSTALL_DIR/lib/libstreamvbyte.so*
    make install
    ln -sf libstreamvbyte.a $TP_INSTALL_DIR/lib/libstreamvbyte_static.a
}

# jansson
build_jansson() {
    check_if_source_exist $JANSSON_SOURCE
    cd $TP_SOURCE_DIR/$JANSSON_SOURCE/
    mkdir -p build
    cd build
    $CMAKE_CMD .. -DCMAKE_INSTALL_PREFIX=${TP_INSTALL_DIR} -DCMAKE_INSTALL_LIBDIR=lib
    ${BUILD_SYSTEM} -j$PARALLEL
    ${BUILD_SYSTEM} install
}

# avro-c
build_avro_c() {
    check_if_source_exist $AVRO_SOURCE
    cd $TP_SOURCE_DIR/$AVRO_SOURCE/lang/c
    mkdir -p build
    cd build
    
    LDFLAGS="-L${TP_LIB_DIR} -static-libstdc++ -static-libgcc" \
    $CMAKE_CMD .. -DCMAKE_INSTALL_PREFIX=${TP_INSTALL_DIR} -DCMAKE_INSTALL_LIBDIR=lib64 -DCMAKE_BUILD_TYPE=Release
    ${BUILD_SYSTEM} -j$PARALLEL
    ${BUILD_SYSTEM} install
    rm ${TP_INSTALL_DIR}/lib64/libavro.so*
}

# avro-cpp
build_avro_cpp() {
    check_if_source_exist $AVRO_SOURCE
    cd $TP_SOURCE_DIR/$AVRO_SOURCE/lang/c++
    mkdir -p build
    cd build
    local cmake_prefix_path="${TP_INSTALL_DIR};${TP_INSTALL_DIR}/lib/cmake;${TP_INSTALL_DIR}/lib64/cmake"

    LDFLAGS="-L${TP_LIB_DIR} -static-libstdc++ -static-libgcc" \
    $CMAKE_CMD .. -DCMAKE_BUILD_TYPE=Release -DBOOST_ROOT=${TP_INSTALL_DIR} -DBoost_USE_STATIC_RUNTIME=ON  -DCMAKE_PREFIX_PATH="${cmake_prefix_path}" -DSNAPPY_INCLUDE_DIR=${TP_INSTALL_DIR}/include -DSNAPPY_LIBRARIES=${TP_INSTALL_DIR}/lib
    # Only the static library is installed; skip the shared library, the code
    # generators and the unit tests, which would otherwise compile everything twice.
    LIBRARY_PATH=${TP_INSTALL_DIR}/lib64:$LIBRARY_PATH LD_LIBRARY_PATH=${STARROCKS_GCC_HOME}/lib64:$LD_LIBRARY_PATH ${BUILD_SYSTEM} -j$PARALLEL avrocpp_s

    # cp include and lib
    cp libavrocpp_s.a ${TP_INSTALL_DIR}/lib64/
    cp -r ../include/avro ${TP_INSTALL_DIR}/include/avrocpp
}

# serders
build_serdes() {
    export CFLAGS="$(append_flags "-O3 -fno-omit-frame-pointer -fPIC ${TP_DEBUG_FLAGS}" "${TP_TARGET_ARCH_FLAGS}")"
    check_if_source_exist $SERDES_SOURCE
    cd $TP_SOURCE_DIR/$SERDES_SOURCE
    export LIBS="-lrt -lpthread -lcurl -ljansson -lrdkafka -lrdkafka++ -lavro -lssl -lcrypto -ldl"
    ./configure --prefix=${TP_INSTALL_DIR} \
                --libdir=${TP_INSTALL_DIR}/lib \
                --CFLAGS="$(append_flags "-I ${TP_INSTALL_DIR}/include" "${TP_TARGET_ARCH_FLAGS}")" \
                --CXXFLAGS="$(append_flags "-I ${TP_INSTALL_DIR}/include" "${TP_TARGET_ARCH_FLAGS}")" \
                --LDFLAGS="-L ${TP_INSTALL_DIR}/lib -L ${TP_INSTALL_DIR}/lib64" \
                --enable-static \
                --disable-shared

    make -j$PARALLEL
    make install
    rm ${TP_INSTALL_DIR}/lib/libserdes.so*
    # these symbols also be definition in librdkafka, change these symbols to be local.
    objcopy --localize-symbol=cnd_timedwait ${TP_INSTALL_DIR}/lib/libserdes.a
    objcopy --localize-symbol=cnd_timedwait_ms ${TP_INSTALL_DIR}/lib/libserdes.a
    objcopy --localize-symbol=thrd_is_current ${TP_INSTALL_DIR}/lib/libserdes.a
    unset LIBS
    restore_compile_flags
}

# datasketches
build_datasketches() {
    check_if_source_exist $DATASKETCHES_SOURCE
    mkdir -p $TP_INSTALL_DIR/include/datasketches
    cp -r $TP_SOURCE_DIR/$DATASKETCHES_SOURCE/common/include/* $TP_INSTALL_DIR/include/datasketches/
    cp -r $TP_SOURCE_DIR/$DATASKETCHES_SOURCE/cpc/include/* $TP_INSTALL_DIR/include/datasketches/
    cp -r $TP_SOURCE_DIR/$DATASKETCHES_SOURCE/fi/include/* $TP_INSTALL_DIR/include/datasketches/
    cp -r $TP_SOURCE_DIR/$DATASKETCHES_SOURCE/hll/include/* $TP_INSTALL_DIR/include/datasketches/
    cp -r $TP_SOURCE_DIR/$DATASKETCHES_SOURCE/kll/include/* $TP_INSTALL_DIR/include/datasketches/
    cp -r $TP_SOURCE_DIR/$DATASKETCHES_SOURCE/quantiles/include/* $TP_INSTALL_DIR/include/datasketches/
    cp -r $TP_SOURCE_DIR/$DATASKETCHES_SOURCE/req/include/* $TP_INSTALL_DIR/include/datasketches/
    cp -r $TP_SOURCE_DIR/$DATASKETCHES_SOURCE/sampling/include/* $TP_INSTALL_DIR/include/datasketches/
    cp -r $TP_SOURCE_DIR/$DATASKETCHES_SOURCE/theta/include/* $TP_INSTALL_DIR/include/datasketches/
    cp -r $TP_SOURCE_DIR/$DATASKETCHES_SOURCE/tuple/include/* $TP_INSTALL_DIR/include/datasketches/
}

# fiu
build_fiu() {
    check_if_source_exist $FIU_SOURCE
    cd $TP_SOURCE_DIR/$FIU_SOURCE
    mkdir -p $TP_SOURCE_DIR/$FIU_SOURCE/installed
    make -j$PARALLEL
    make PREFIX=$TP_SOURCE_DIR/$FIU_SOURCE/installed install

    mkdir -p $TP_INSTALL_DIR/include/fiu
    cp $TP_SOURCE_DIR/$FIU_SOURCE/installed/include/* $TP_INSTALL_DIR/include/fiu/
    cp $TP_SOURCE_DIR/$FIU_SOURCE/installed/lib/libfiu.a $TP_INSTALL_DIR/lib/
}

# libdeflate
build_libdeflate() {
    check_if_source_exist $LIBDEFLATE_SOURCE
    mkdir -p $TP_SOURCE_DIR/$LIBDEFLATE_SOURCE/build
    cd $TP_SOURCE_DIR/$LIBDEFLATE_SOURCE/build
    $CMAKE_CMD .. -DCMAKE_INSTALL_LIBDIR=lib64 -DCMAKE_INSTALL_PREFIX=${TP_INSTALL_DIR} -DCMAKE_BUILD_TYPE=Release
    ${BUILD_SYSTEM} -j$PARALLEL
    ${BUILD_SYSTEM} install
}

#clucene
build_clucene() {
    check_if_source_exist "${CLUCENE_SOURCE}"
    cd "$TP_SOURCE_DIR/${CLUCENE_SOURCE}"

    mkdir -p "${BUILD_DIR}"
    cd "${BUILD_DIR}"
    rm -rf CMakeCache.txt CMakeFiles/

    ${CMAKE_CMD} -G "${CMAKE_GENERATOR}" \
        -DCMAKE_INSTALL_PREFIX="$TP_INSTALL_DIR" \
        -DCMAKE_INSTALL_LIBDIR=lib64 \
        -DBUILD_STATIC_LIBRARIES=ON \
        -DBUILD_SHARED_LIBRARIES=OFF \
        -DBOOST_ROOT="$TP_INSTALL_DIR" \
        -DZLIB_ROOT="$TP_INSTALL_DIR" \
        -DCMAKE_CXX_FLAGS="$(append_flags "${TP_DEBUG_FLAGS} -fno-omit-frame-pointer -Wno-narrowing ${FILE_PREFIX_MAP_OPTION}" "${TP_TARGET_ARCH_FLAGS}")" \
        -DUSE_STAT64=0 \
        -DCMAKE_BUILD_TYPE=Release \
        -DUSE_AVX2=$THIRD_PARTY_BUILD_WITH_AVX2 \
        -DBUILD_CONTRIBS_LIB=ON ..
    ${BUILD_SYSTEM} -j "${PARALLEL}"
    ${BUILD_SYSTEM} install

    cd "$TP_SOURCE_DIR/${CLUCENE_SOURCE}"
    if [[ ! -d "$TP_INSTALL_DIR"/share ]]; then
        mkdir -p "$TP_INSTALL_DIR"/share
    fi
}

build_absl() {
    check_if_source_exist "${ABSL_SOURCE}"
    cd "$TP_SOURCE_DIR/${ABSL_SOURCE}"

    ${CMAKE_CMD} -G "${CMAKE_GENERATOR}" \
        -DCMAKE_INSTALL_LIBDIR=lib \
        -DCMAKE_INSTALL_PREFIX="$TP_INSTALL_DIR" \
        -DCMAKE_CXX_STANDARD=17

    ${BUILD_SYSTEM} -j "${PARALLEL}"
    ${BUILD_SYSTEM} install
}

build_grpc() {
    check_if_source_exist "${GRPC_SOURCE}"
    cd "$TP_SOURCE_DIR/${GRPC_SOURCE}"

    mkdir -p "${BUILD_DIR}"
    cd "${BUILD_DIR}"
    rm -rf CMakeCache.txt CMakeFiles/

    ${CMAKE_CMD} -G "${CMAKE_GENERATOR}" \
        -DCMAKE_PREFIX_PATH=${TP_INSTALL_DIR}               \
        -DCMAKE_INSTALL_PREFIX=${TP_INSTALL_DIR}            \
        -DgRPC_INSTALL=ON                                   \
        -DgRPC_BUILD_TESTS=OFF                              \
        -DgRPC_BUILD_CSHARP_EXT=OFF                         \
        -DgRPC_BUILD_GRPC_RUBY_PLUGIN=OFF                   \
        -DgRPC_BUILD_GRPC_PYTHON_PLUGIN=OFF                 \
        -DgRPC_BUILD_GRPC_PHP_PLUGIN=OFF                    \
        -DgRPC_BUILD_GRPC_OBJECTIVE_C_PLUGIN=OFF            \
        -DgRPC_BUILD_GRPC_NODE_PLUGIN=OFF                   \
        -DgRPC_BUILD_GRPC_CSHARP_PLUGIN=OFF                 \
        -DgRPC_BACKWARDS_COMPATIBILITY_MODE=ON              \
        -DgRPC_SSL_PROVIDER=package                         \
        -DOPENSSL_ROOT_DIR=${TP_INSTALL_DIR}                \
        -DOPENSSL_USE_STATIC_LIBS=TRUE                      \
        -DgRPC_ZLIB_PROVIDER=package                        \
        -DZLIB_LIBRARY_RELEASE=${TP_INSTALL_DIR}/lib/libz.a \
        -DgRPC_ABSL_PROVIDER=package                        \
        -Dabsl_DIR=${TP_INSTALL_DIR}/lib/cmake/absl         \
        -DgRPC_PROTOBUF_PROVIDER=package                    \
        -DgRPC_RE2_PROVIDER=package                         \
        -DRE2_INCLUDE_DIR=${TP_INSTALL_DIR}/include    \
        -DRE2_LIBRARY=${TP_INSTALL_DIR}/libre2.a \
        -DgRPC_CARES_PROVIDER=module                        \
        -DCARES_ROOT_DIR=$TP_SOURCE_DIR/$CARES_SOURCE/      \
        -DCMAKE_EXE_LINKER_FLAGS="-static-libstdc++ -static-libgcc" \
        -DCMAKE_CXX_STANDARD=17 ..

    ${BUILD_SYSTEM} -j "${PARALLEL}"
    ${BUILD_SYSTEM} install
}

build_simdutf() {
    check_if_source_exist "${SIMDUTF_SOURCE}"
    cd "$TP_SOURCE_DIR/${SIMDUTF_SOURCE}"

    ${CMAKE_CMD} -G "${CMAKE_GENERATOR}" \
        -DCMAKE_INSTALL_LIBDIR=lib \
        -DCMAKE_INSTALL_PREFIX="$TP_INSTALL_DIR"    \
        -DSIMDUTF_TESTS=OFF \
        -DSIMDUTF_TOOLS=OFF \
        -DSIMDUTF_ICONV=OFF

    ${BUILD_SYSTEM} -j "${PARALLEL}"
    ${BUILD_SYSTEM} install
}

# tenann
build_tenann() {
    check_if_source_exist $TENANN_SOURCE
    rm -rf $TP_INSTALL_DIR/include/tenann
    rm -rf $TP_INSTALL_DIR/lib/libtenann-bundl*.a
    cp -r $TP_SOURCE_DIR/$TENANN_SOURCE/include/tenann $TP_INSTALL_DIR/include/
    cp -r $TP_SOURCE_DIR/$TENANN_SOURCE/lib/libtenann-bundl*.a $TP_INSTALL_DIR/lib/
}

build_icu() {
    check_if_source_exist $ICU_SOURCE
    cd $TP_SOURCE_DIR/$ICU_SOURCE/source

    sed -i 's/\r$//' ./runConfigureICU
    sed -i 's/\r$//' ./config.*
    sed -i 's/\r$//' ./configure
    sed -i 's/\r$//' ./mkinstalldirs

    unset CPPFLAGS
    unset CXXFLAGS
    unset CFLAGS

    # Use a subshell to prevent LD_LIBRARY_PATH from affecting the external environment
    (
        export LD_LIBRARY_PATH=${STARROCKS_GCC_HOME}/lib:${STARROCKS_GCC_HOME}/lib64:${LD_LIBRARY_PATH:-}
        export CFLAGS="$(append_flags "-O3 -fno-omit-frame-pointer -fPIC" "${TP_TARGET_ARCH_FLAGS}")"
        export CXXFLAGS="$(append_flags "-O3 -fno-omit-frame-pointer -fPIC" "${TP_TARGET_ARCH_FLAGS}")"
        ./runConfigureICU Linux --prefix=$TP_INSTALL_DIR --enable-static --disable-shared
        make -j$PARALLEL
        make install
    )
    restore_compile_flags
}

build_xsimd() {
    check_if_source_exist $XSIMD_SOURCE
    cd $TP_SOURCE_DIR/$XSIMD_SOURCE

    # xsimd only has header files
    ${CMAKE_CMD} -G "${CMAKE_GENERATOR}" \
        -DCMAKE_INSTALL_LIBDIR=lib \
        -DCMAKE_INSTALL_PREFIX="$TP_INSTALL_DIR"
    ${BUILD_SYSTEM} install
}

build_libxml2() {
    check_if_source_exist $LIBXML2_SOURCE
    cd $TP_SOURCE_DIR/$LIBXML2_SOURCE

    ${CMAKE_CMD} -DCMAKE_INSTALL_PREFIX=$TP_INSTALL_DIR \
        -DBUILD_SHARED_LIBS=OFF \
        -DLIBXML2_WITH_ICONV=OFF \
        -DLIBXML2_WITH_LZMA=OFF \
        -DLIBXML2_WITH_PYTHON=OFF \
        -DLIBXML2_WITH_ZLIB=OFF \
        -DLIBXML2_WITH_TESTS=OFF \
        -DCMAKE_INSTALL_LIBDIR=lib

    ${BUILD_SYSTEM} -j "${PARALLEL}"
    ${BUILD_SYSTEM} install
}

build_azure() {
    check_if_source_exist $AZURE_SOURCE
    cd $TP_SOURCE_DIR/$AZURE_SOURCE

    export AZURE_SDK_DISABLE_AUTO_VCPKG=true
    export PKG_CONFIG_LIBDIR=$TP_INSTALL_DIR

    ${CMAKE_CMD} -DCMAKE_INSTALL_PREFIX=$TP_INSTALL_DIR \
        -DBUILD_SHARED_LIBS=OFF \
        -DDISABLE_AZURE_CORE_OPENTELEMETRY=ON \
        -DWARNINGS_AS_ERRORS=OFF \
        -DCURL_INCLUDE_DIR=$TP_INSTALL_DIR/include \
        -DCURL_LIBRARY=$TP_INSTALL_DIR/lib/libcurl.a \
        -DOPENSSL_ROOT_DIR=$TP_INSTALL_DIR \
        -DOPENSSL_USE_STATIC_LIBS=TRUE \
        -DLibXml2_ROOT=$TP_INSTALL_DIR \
        -DCMAKE_INSTALL_LIBDIR=lib

    # The repository configures every SDK (keyvault, attestation, tables, queues, ...),
    # but BE and starlet link only these five. Build and install just them; each SDK
    # directory has its own cmake_install.cmake.
    local azure_sdks=(core/azure-core identity/azure-identity storage/azure-storage-common
                      storage/azure-storage-blobs storage/azure-storage-files-datalake)
    local azure_targets=()
    local azure_sdk
    for azure_sdk in "${azure_sdks[@]}"; do
        azure_targets+=("${azure_sdk#*/}")
    done
    ${BUILD_SYSTEM} -j "${PARALLEL}" "${azure_targets[@]}"
    for azure_sdk in "${azure_sdks[@]}"; do
        ${CMAKE_CMD} --install "sdk/${azure_sdk}"
    done

    unset AZURE_SDK_DISABLE_AUTO_VCPKG
    unset PKG_CONFIG_LIBDIR
}

# prometheus-cpp, crc32c, nlohmann_json and google-cloud-cpp are dependencies of starlet
# (USE_STAROS). They are built here with the options starlet's third_party uses, so that BE
# takes them from this tree instead of from the starlet artifacts.

# prometheus-cpp: the core library only; starlet and BE use its metric types.
build_prometheus_cpp() {
    check_if_source_exist $PROMETHEUS_CPP_SOURCE
    cd $TP_SOURCE_DIR/$PROMETHEUS_CPP_SOURCE

    rm -rf $BUILD_DIR
    ${CMAKE_CMD} -S . -B $BUILD_DIR -G "${CMAKE_GENERATOR}" \
        -DCMAKE_BUILD_TYPE=Release \
        -DCMAKE_INSTALL_PREFIX=${TP_INSTALL_DIR} \
        -DCMAKE_INSTALL_LIBDIR=lib \
        -DCMAKE_POSITION_INDEPENDENT_CODE=ON \
        -DCMAKE_CXX_STANDARD=17 \
        -DBUILD_SHARED_LIBS=OFF \
        -DBUILD_TESTING=OFF \
        -DENABLE_TESTING=OFF \
        -DUSE_THIRDPARTY_LIBRARIES=OFF \
        -DENABLE_PUSH=OFF \
        -DENABLE_PULL=OFF \
        -DZLIB_LIBRARY_RELEASE=${TP_LIB_DIR}/libz.a
    ${BUILD_SYSTEM} -C $BUILD_DIR -j "${PARALLEL}"
    ${BUILD_SYSTEM} -C $BUILD_DIR install
}

build_crc32c() {
    check_if_source_exist $CRC32C_SOURCE
    cd $TP_SOURCE_DIR/$CRC32C_SOURCE

    rm -rf $BUILD_DIR
    ${CMAKE_CMD} -S . -B $BUILD_DIR -G "${CMAKE_GENERATOR}" \
        -DCMAKE_BUILD_TYPE=Release \
        -DCMAKE_INSTALL_PREFIX=${TP_INSTALL_DIR} \
        -DCMAKE_INSTALL_LIBDIR=lib \
        -DCMAKE_POSITION_INDEPENDENT_CODE=ON \
        -DCMAKE_CXX_STANDARD=17 \
        -DBUILD_SHARED_LIBS=OFF \
        -DCRC32C_BUILD_TESTS=OFF \
        -DCRC32C_BUILD_BENCHMARKS=OFF \
        -DCRC32C_USE_GLOG=OFF
    ${BUILD_SYSTEM} -C $BUILD_DIR -j "${PARALLEL}"
    ${BUILD_SYSTEM} -C $BUILD_DIR install
}

# nlohmann_json is header only; this installs the headers and its CMake package.
build_nlohmann_json() {
    check_if_source_exist $NLOHMANN_JSON_SOURCE
    cd $TP_SOURCE_DIR/$NLOHMANN_JSON_SOURCE

    rm -rf $BUILD_DIR
    ${CMAKE_CMD} -S . -B $BUILD_DIR -G "${CMAKE_GENERATOR}" \
        -DCMAKE_INSTALL_PREFIX=${TP_INSTALL_DIR} \
        -DJSON_BuildTests=OFF
    ${BUILD_SYSTEM} -C $BUILD_DIR install
}

# google-cloud-cpp: only the storage client, which is what starlet's GCS file system uses.
# storage is a REST client, so gRPC and the googleapis protos (downloaded at configure time)
# are not needed.
build_google_cloud_cpp() {
    check_if_source_exist $GOOGLE_CLOUD_CPP_SOURCE
    cd $TP_SOURCE_DIR/$GOOGLE_CLOUD_CPP_SOURCE

    rm -rf $BUILD_DIR
    ${CMAKE_CMD} -S . -B $BUILD_DIR -G "${CMAKE_GENERATOR}" \
        -DCMAKE_BUILD_TYPE=Release \
        -DCMAKE_INSTALL_PREFIX=${TP_INSTALL_DIR} \
        -DCMAKE_INSTALL_LIBDIR=lib \
        -DCMAKE_PREFIX_PATH=${TP_INSTALL_DIR} \
        -DCMAKE_POSITION_INDEPENDENT_CODE=ON \
        -DCMAKE_CXX_STANDARD=17 \
        -DBUILD_SHARED_LIBS=OFF \
        -DBUILD_TESTING=OFF \
        -DGOOGLE_CLOUD_CPP_ENABLE=storage \
        -DGOOGLE_CLOUD_CPP_ENABLE_GRPC=OFF \
        -DGOOGLE_CLOUD_CPP_WITH_MOCKS=OFF \
        -DGOOGLE_CLOUD_CPP_ENABLE_EXAMPLES=OFF \
        -DOPENSSL_ROOT_DIR=${TP_INSTALL_DIR} \
        -DOPENSSL_USE_STATIC_LIBS=TRUE \
        -DCURL_INCLUDE_DIR=${TP_INCLUDE_DIR} \
        -DCURL_LIBRARY=${TP_LIB_DIR}/libcurl.a \
        -DZLIB_INCLUDE_DIR=${TP_INCLUDE_DIR} \
        -DZLIB_LIBRARY=${TP_LIB_DIR}/libz.a
    ${BUILD_SYSTEM} -C $BUILD_DIR -j "${PARALLEL}"
    ${BUILD_SYSTEM} -C $BUILD_DIR install
}

build_libdivide() {
    check_if_source_exist $LIBDIVIDE_SOURCE
    cd $TP_SOURCE_DIR/$LIBDIVIDE_SOURCE
    cp libdivide.h $TP_INSTALL_DIR/include/
}

# pprof
build_pprof() {
    check_if_archieve_exist $PPROF_SOURCE
    mkdir -p $TP_INSTALL_DIR/flamegraph
    cp $TP_SOURCE_DIR/$PPROF_SOURCE $TP_INSTALL_DIR/flamegraph/
    chmod +x $TP_INSTALL_DIR/flamegraph/pprof
}

# flamegraph
build_flamegraph() {
    check_if_source_exist $FLAMEGRAPH_SOURCE
    mkdir -p $TP_INSTALL_DIR/flamegraph
    cp -r $TP_SOURCE_DIR/$FLAMEGRAPH_SOURCE/stackcollapse-perf.pl $TP_INSTALL_DIR/flamegraph/
    cp -r $TP_SOURCE_DIR/$FLAMEGRAPH_SOURCE/stackcollapse-go.pl $TP_INSTALL_DIR/flamegraph/
    cp -r $TP_SOURCE_DIR/$FLAMEGRAPH_SOURCE/flamegraph.pl $TP_INSTALL_DIR/flamegraph/
    chmod +x $TP_INSTALL_DIR/flamegraph/*.pl
}

# benchgen
build_benchgen() {
    check_if_source_exist ${BENCHGEN_SOURCE}
    cd ${TP_SOURCE_DIR}/${BENCHGEN_SOURCE}
    perl -0pi -e 's/brotlicommon snappy zstd\)/brotlicommon lz4 snappy zstd)/' \
        cmake_modules/BenchmarkArrow.cmake
    perl -0pi -e 's/set\(CMAKE_CXX_STANDARD 17\)/set(CMAKE_CXX_STANDARD 20)/' CMakeLists.txt
    ${CMAKE_CMD} -G "${CMAKE_GENERATOR}" -DCMAKE_BUILD_TYPE=Release \
        -DCMAKE_INSTALL_LIBDIR=lib \
        -DCMAKE_INSTALL_PREFIX="${TP_INSTALL_DIR}" \
        -DCMAKE_POSITION_INDEPENDENT_CODE=ON \
        -DCMAKE_CXX_FLAGS="${CXXFLAGS} -fno-sized-deallocation" \
        -DBENCHGEN_ARROW_PREFIX="${TP_INSTALL_DIR}" -S . -B build
    ${CMAKE_CMD} --build build -j "${PARALLEL}"
    ${CMAKE_CMD} --install build
}

# Downloaded and built independently, like tenann. No Rust toolchain is needed here.
build_lance() {
    if [[ "${LANCE_SUPPORTED:-0}" != "1" ]]; then
        echo "Prebuilt Lance requires Linux with glibc >= 2.17; build its standalone repository for other platforms."
        return 1
    fi
    check_if_source_exist "${LANCE_SOURCE}"
    echo "${LANCE_SHA256}  ${TP_SOURCE_DIR}/${LANCE_NAME}" | sha256sum --check --status
    rm -rf "${TP_INSTALL_DIR}/lance"
    cp -a "${TP_SOURCE_DIR}/${LANCE_SOURCE}" "${TP_INSTALL_DIR}/lance"
}

# wasmtime: the official prebuilt C API release. No Rust toolchain is needed here.
build_wasmtime() {
    if [[ "${WASMTIME_SUPPORTED:-0}" != "1" ]]; then
        echo "Prebuilt wasmtime requires Linux with glibc >= 2.17; build the wasmtime C API from source for other platforms."
        return 1
    fi
    check_if_source_exist "${WASMTIME_SOURCE}"
    echo "${WASMTIME_SHA256}  ${TP_SOURCE_DIR}/${WASMTIME_NAME}" | sha256sum --check --status
    rm -rf "${TP_INSTALL_DIR}/wasmtime"
    mkdir -p "${TP_INSTALL_DIR}/wasmtime/lib"
    cp -a "${TP_SOURCE_DIR}/${WASMTIME_SOURCE}/include" "${TP_INSTALL_DIR}/wasmtime/"
    # Link statically: the BE should not need another shared library at runtime.
    cp -a "${TP_SOURCE_DIR}/${WASMTIME_SOURCE}/lib/libwasmtime.a" "${TP_INSTALL_DIR}/wasmtime/lib/"
}

# paimon-cpp
# Third-party deps are BUNDLED: paimon-cpp's cmake downloads them at build
# time from the URLs pinned in its third_party/versions.txt (network required).
# Exceptions:
# - Lumina is pre-downloaded by download-thirdparty.sh and passed via
#   PAIMON_LUMINA_URL (same pattern as ARROW_*_URL in build_arrow).
# - Protobuf reuses the thirdparty-built one: protoc is a build-time executable,
#   and the protoc built by the bundled protobuf may require a newer runtime
#   libstdc++ than the host provides (e.g. rocky9), while the thirdparty protoc
#   is linked with -static-libstdc++ and runs anywhere. paimon's bundled ORC
#   inherits the resolved protobuf automatically.
build_paimon_cpp() {
    check_if_source_exist $PAIMON_CPP_SOURCE

    # build_arrow exports ARROW_*_URL to feed StarRocks' own Arrow build
    # offline; paimon-cpp's bundled Arrow honors the same env vars, so they
    # must not leak into this build (those tarballs do not match the
    # versions pinned by paimon's bundled Arrow and fail its SHA256 check).
    local arrow_url_var
    for arrow_url_var in $(compgen -v | grep -E '^ARROW_[A-Z0-9_]+_URL$'); do
        unset "${arrow_url_var}"
    done

    cd $TP_SOURCE_DIR/$PAIMON_CPP_SOURCE
    mkdir -p $BUILD_DIR
    cd $BUILD_DIR
    rm -rf CMakeCache.txt CMakeFiles/

    if [[ -z "${PAIMON_LUMINA_URL+x}" && -f "${TP_SOURCE_DIR}/${PAIMON_LUMINA_NAME}" ]]; then
        local -x PAIMON_LUMINA_URL="${TP_SOURCE_DIR}/${PAIMON_LUMINA_NAME}"
    fi

    # protobuf required for rocky9
    ${CMAKE_CMD} .. -G "${CMAKE_GENERATOR}" \
        -DCMAKE_BUILD_TYPE=Release \
        -DCMAKE_INSTALL_PREFIX=$TP_INSTALL_DIR/paimon-cpp \
        -DCMAKE_INSTALL_LIBDIR=lib \
        '-DCMAKE_INSTALL_RPATH=$ORIGIN' \
        -DPAIMON_BUILD_STATIC=OFF \
        -DPAIMON_ENABLE_ORC=ON \
        -DPAIMON_ENABLE_AVRO=ON \
        -DPAIMON_ENABLE_LUMINA=ON \
        -DPAIMON_ENABLE_LUCENE=OFF \
        -DPAIMON_ENABLE_FULL_TEXT=OFF \
        -DPAIMON_ENABLE_JINDO=OFF \
        -DPAIMON_DEPENDENCY_SOURCE=BUNDLED \
        -DProtobuf_SOURCE=SYSTEM \
        -DProtobuf_ROOT=$TP_INSTALL_DIR \
        -DCMAKE_PREFIX_PATH=$TP_INSTALL_DIR

    ${BUILD_SYSTEM} -j$PARALLEL
    ${BUILD_SYSTEM} install
    # be/ resolves paimon strictly from <prefix>/lib (CMAKE_INSTALL_LIBDIR pinned above).
    local library
    for library in libpaimon.so libpaimon_lumina_index.so liblumina.so; do
        if [[ ! -f "${TP_INSTALL_DIR}/paimon-cpp/lib/${library}" ]]; then
            echo "Error: ${TP_INSTALL_DIR}/paimon-cpp/lib/${library} not found after install" >&2
            exit 1
        fi
    done
    restore_compile_flags
}

# libnl
# Only nsjail uses it, and only for the macvlan support it includes unconditionally.
build_libnl() {
    check_if_source_exist $LIBNL_SOURCE
    cd $TP_SOURCE_DIR/$LIBNL_SOURCE

    # Its configure insists on pkg-config existing, but only consults it for optional
    # dependencies none of which are built here, so hand it a stand-in rather than
    # require the tool (`true` is resolved from PATH: a build sandbox may have no
    # /bin). The objects are linked into nsjail, which is a PIE.
    PKG_CONFIG=true \
    CFLAGS="$(append_flags "${CFLAGS}" "-fPIC")" \
        ./configure --prefix=$TP_INSTALL_DIR --disable-shared --enable-static --disable-cli
    make -j$PARALLEL
    make install
}

# nsjail
build_nsjail() {
    check_if_source_exist $NSJAIL_SOURCE
    cd $TP_SOURCE_DIR/$NSJAIL_SOURCE

    # Kafel's Makefile gives parser.c/parser.h and lexer.c/lexer.h separate
    # recipes that write the same files. Parallel make can run bison or flex
    # twice and compile an incomplete generated header. Build Kafel serially
    # before the parallel nsjail build.
    LDFLAGS="" CFLAGS=-fPIE make -j1 -C kafel

    # nsjail resolves protobuf and libnl through pkg-config, which here would find a
    # host protobuf or nothing at all. Hand it the ones built above instead: PKG_CONFIG
    # only has to be set for its "install pkg-config" check, NL3_EXISTS=no stops it from
    # calling pkg-config for libnl, and the flags below are what pkg-config would have
    # printed. protoc is taken from PATH, and the generated config parser links the
    # static libraries, so the binary needs none of them at run time.
    #
    # The include directories are given with -isystem because nsjail builds with -Werror
    # and protobuf's headers still use std::iterator, which C++17 deprecates.
    PATH="$TP_INSTALL_DIR/bin:$PATH" \
    LDFLAGS="$TP_LIB_DIR/libnl-route-3.a $TP_LIB_DIR/libnl-3.a" \
        make -j$PARALLEL \
            PKG_CONFIG=none \
            NL3_EXISTS=no \
            PROTOBUF_CFLAGS="-isystem $TP_INCLUDE_DIR" \
            PROTOBUF_LIBS="$TP_LIB_DIR/libprotobuf.a" \
            USER_DEFINES="-isystem $TP_INCLUDE_DIR/libnl3"

    mkdir -p $TP_INSTALL_DIR/bin
    cp -f nsjail $TP_INSTALL_DIR/bin/nsjail
}

# restore cxxflags/cppflags/cflags to default one
restore_compile_flags() {
    # c preprocessor flags
    export CPPFLAGS=$GLOBAL_CPPFLAGS
    # c flags
    export CFLAGS=$GLOBAL_CFLAGS
    # c++ flags
    export CXXFLAGS=$GLOBAL_CXXFLAGS

    unset LDFLAGS
}

# Set the debug info flags of package $1: TP_DEBUG_FLAGS for the build functions that set
# their own compile flags, and GLOBAL_CFLAGS/GLOBAL_CXXFLAGS/CFLAGS/CXXFLAGS for the others.
set_debug_flags() {
    local level="-g2"
    local pkg
    for pkg in "${MINIMAL_DEBUG_INFO_PACKAGES[@]}"; do
        if [[ "$1" == "${pkg}" ]]; then
            level="-g1"
        fi
    done
    export TP_DEBUG_FLAGS="${level} -gz=zlib"
    export GLOBAL_CFLAGS="${GLOBAL_CFLAGS_NO_DEBUG} ${TP_DEBUG_FLAGS}"
    export GLOBAL_CXXFLAGS="${GLOBAL_CXXFLAGS_NO_DEBUG} ${TP_DEBUG_FLAGS}"
    export CFLAGS=$GLOBAL_CFLAGS
    export CXXFLAGS=$GLOBAL_CXXFLAGS
}

strip_binary() {
    # strip binary tools and ignore any errors
    echo "Strip binaries in $TP_INSTALL_DIR/bin/ ..."
    strip $TP_INSTALL_DIR/bin/* 2>/dev/null || true
}


# strip `$TP_SOURCE_DIR` and `$TP_INSTALL_DIR` from source code file path
export FILE_PREFIX_MAP_OPTION="-ffile-prefix-map=${TP_SOURCE_DIR}=. -ffile-prefix-map=${TP_INSTALL_DIR}=."
# Debug info level of the thirdparty libraries.
# Packages are built with full debug info (-g2), except the packages listed below, which are
# built with -g1: line tables plus function and inlined-function records. That is enough to
# symbolize a stack trace, inlined frames included, with addr2line or gdb, at a fraction of
# the size of full debug info; local variables and types are not kept.
# The list is hardcoded on purpose: building one more package with -g1 needs a change to this
# list. Entries are package names as in package-manifest.sh.
MINIMAL_DEBUG_INFO_PACKAGES=(
    arrow
    aws_cpp_sdk
    azure
    benchgen
    google_cloud_cpp
    grpc
    paimon_cpp
    poco
    protobuf
    thrift
)
for pkg in "${MINIMAL_DEBUG_INFO_PACKAGES[@]}"; do
    if ! declare -F "build_${pkg}" > /dev/null; then
        echo "Unknown package ${pkg} in MINIMAL_DEBUG_INFO_PACKAGES"
        exit 1
    fi
done

# CMake adds "-O2 -g -DNDEBUG" for RelWithDebInfo, and that -g would override the level in
# CFLAGS/CXXFLAGS. Packages built as RelWithDebInfo pass these to keep -O2 and NDEBUG only.
CMAKE_RELWITHDEBINFO_NO_G=(
    "-DCMAKE_C_FLAGS_RELWITHDEBINFO=-O2 -DNDEBUG"
    "-DCMAKE_CXX_FLAGS_RELWITHDEBINFO=-O2 -DNDEBUG"
)

# set GLOBAL_C*FLAGS for easy restore in each sub build process.
# The debug info flags are added per package by set_debug_flags.
export GLOBAL_CPPFLAGS="-I${TP_INCLUDE_DIR} "
export GLOBAL_CFLAGS_NO_DEBUG="-O3 -fno-omit-frame-pointer -std=gnu17 -fPIC ${FILE_PREFIX_MAP_OPTION}"
export GLOBAL_CXXFLAGS_NO_DEBUG="-O3 -fno-omit-frame-pointer -Wno-class-memaccess -fPIC ${FILE_PREFIX_MAP_OPTION}"

if [[ -n "${TP_TARGET_ARCH_FLAGS}" ]]; then
    export GLOBAL_CFLAGS_NO_DEBUG="$(append_flags "${GLOBAL_CFLAGS_NO_DEBUG}" "${TP_TARGET_ARCH_FLAGS}")"
    export GLOBAL_CXXFLAGS_NO_DEBUG="$(append_flags "${GLOBAL_CXXFLAGS_NO_DEBUG}" "${TP_TARGET_ARCH_FLAGS}")"
fi

# set GLOBAL_CPPFLAGS to CPPFLAGS; CFLAGS/CXXFLAGS are set per package by set_debug_flags
export CPPFLAGS=$GLOBAL_CPPFLAGS

# Initialize packages array - if none specified, build all
if [[ "${#packages[@]}" -eq 0 ]]; then
    packages=("${STARROCKS_THIRDPARTY_ALL_PACKAGES[@]}")
fi

# Build packages
PACKAGE_FOUND=0
for package in "${packages[@]}"; do
    if [[ "${package}" == "${start_package}" ]]; then
        PACKAGE_FOUND=1
    fi
    if [[ "${CONTINUE}" -eq 0 ]] || [[ "${PACKAGE_FOUND}" -eq 1 ]]; then
        command="build_${package}"
        package_start=${SECONDS}
        set_debug_flags "${package}"
        ${command}
        echo "===== finish build ${package} in $((SECONDS - package_start))s"
    fi
done

# strip unnecessary debug symbol for binaries in thirdparty
strip_binary

echo "Finished to build all thirdparties"
