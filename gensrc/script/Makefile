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
#
# This file is based on code available under the Apache license here:
#   https://github.com/apache/incubator-doris/blob/master/gensrc/script/Makefile

# generate files with python

BUILD_DIR = ${CURDIR}/../build/
FE_TARGET_DIR = ${CURDIR}/../../fe/fe-core/target/generated-sources/build

# Prerequisites on the right side of '|' is only order
all: gen_version gen_functions gen_zone_index
.PHONY: all

# generated vectorized engine function
GEN_FUNCTIONS_OUTPUT = ${FE_TARGET_DIR}/com/starrocks/builtins/VectorizedBuiltinFunctions.java  \
					${BUILD_DIR}/gen_cpp/opcode/AIFunctionDescriptors.inc \
					${BUILD_DIR}/gen_cpp/opcode/PaimonFunctions.inc \
					${BUILD_DIR}/gen_cpp/opcode/MathFunctions.inc \
					${BUILD_DIR}/gen_cpp/opcode/StringFunctions.inc \
					${BUILD_DIR}/gen_cpp/opcode/LikePredicate.inc \
					${BUILD_DIR}/gen_cpp/opcode/BinaryFunctions.inc \
					${BUILD_DIR}/gen_cpp/opcode/BitFunctions.inc \
					${BUILD_DIR}/gen_cpp/opcode/TimeFunctions.inc \
					${BUILD_DIR}/gen_cpp/opcode/ConditionFunctions.inc \
					${BUILD_DIR}/gen_cpp/opcode/HyperloglogFunctions.inc \
					${BUILD_DIR}/gen_cpp/opcode/BitmapFunctions.inc \
					${BUILD_DIR}/gen_cpp/opcode/HashFunctions.inc \
					${BUILD_DIR}/gen_cpp/opcode/GroupingSetsFunctions.inc \
					${BUILD_DIR}/gen_cpp/opcode/StructFunctions.inc \
					${BUILD_DIR}/gen_cpp/opcode/FileFunctions.inc \
					${BUILD_DIR}/gen_cpp/opcode/UtilityFunctions.inc \
					${BUILD_DIR}/gen_cpp/opcode/JsonFunctions.inc \
					${BUILD_DIR}/gen_cpp/opcode/EncryptionFunctions.inc \
					${BUILD_DIR}/gen_cpp/opcode/ESFunctions.inc \
					${BUILD_DIR}/gen_cpp/opcode/GeoFunctions.inc \
					${BUILD_DIR}/gen_cpp/opcode/PercentileFunctions.inc \
					${BUILD_DIR}/gen_cpp/opcode/ArrayFunctions.inc \
					${BUILD_DIR}/gen_cpp/opcode/MapFunctions.inc \
					${BUILD_DIR}/gen_cpp/opcode/GinFunctions.inc \

${GEN_FUNCTIONS_OUTPUT}: functions.py gen_functions.py 
	${PYTHON} ${CURDIR}/gen_functions.py --cpp ${BUILD_DIR}/gen_cpp  --java ${FE_TARGET_DIR}

gen_functions: ${GEN_FUNCTIONS_OUTPUT}
.PHONY: gen_functions

# generated time zone key tables
GEN_ZONE_INDEX_OUTPUT = ${FE_TARGET_DIR}/com/starrocks/common/util/ZoneIndexData.java \
					${BUILD_DIR}/gen_cpp/zone_index/utc_ids.inc \
					${BUILD_DIR}/gen_cpp/zone_index/aliases.inc \
					${BUILD_DIR}/gen_cpp/zone_index/region_ids.inc

${GEN_ZONE_INDEX_OUTPUT}: zone_index.txt gen_zone_index.py
	${PYTHON} ${CURDIR}/gen_zone_index.py --cpp ${BUILD_DIR}/gen_cpp --java ${FE_TARGET_DIR}

gen_zone_index: ${GEN_ZONE_INDEX_OUTPUT}
.PHONY: gen_zone_index

# generate version info
gen_version:
	${PYTHON} ${CURDIR}/../../build-support/gen_build_version.py --cpp ${BUILD_DIR}/gen_cpp
.PHONY: gen_version

