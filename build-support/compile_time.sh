#!/usr/bin/env bash
#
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
# Modified from hyrise project

CURR_DIR=$(dirname "$0")
PARENT_DIR=$(cd "$CURR_DIR/.."; pwd)
output="$PARENT_DIR"/compile_times.txt

start=$(date +%s)
"$@"
compile_status=$?
end=$(date +%s)
runtime=$((end-start))
echo "$runtime ${*: -1}" >> "$output"
log_status=$?

if [ "$compile_status" -ne 0 ]; then
    exit "$compile_status"
fi
exit "$log_status"
