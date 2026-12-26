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

set -eo pipefail

ROOT=`dirname "$0"`
ROOT=`cd "$ROOT"; pwd`

export STARROCKS_HOME=${ROOT}

. ${STARROCKS_HOME}/env.sh

# Check args
usage() {
  echo "
Usage: $0 <options>
  Optional options:
     --test [TEST_NAME]         run specific test
     --filter [TEST_NAME]       skip run specific test,
                                multiple tests separated by commas and enclosed in quotation marks
     --dry-run                  dry-run unit tests
     --coverage                 run coverage statistic tasks
     --dumpcase [PATH]          run dump case and save to path
     --enable-profiler [0|1]    enable/disable async-profiler for performance profiling
     -j [N]                     build parallel, default is ${FE_UT_PARALLEL:-4}

  Eg.
    $0                                            run all unit tests
    $0 --test com.starrocks.utframe.Demo          run demo test
    $0 --filter com.starrocks.utframe.Demo#Test0  skip run demo test0
    $0 --dry-run                                  dry-run unit tests
    $0 --coverage                                 run coverage statistic tasks
    $0 --dumpcase /home/disk1/                    run dump case and save to path
    $0 --enable-profiler 1                        run tests with async-profiler enabled
    $0 --enable-profiler 0                        run tests with async-profiler disabled
    $0 -j16 --test com.starrocks.utframe.Demo     run demo test with 16 parallel threads
  "
  exit 1
}

HELP=0
DRY_RUN=0
RUN_SPECIFIED_TEST=0
TEST_NAME=*
FILTER_TEST=""
COVERAGE=0
DUMPCASE=0
ENABLE_PROFILER=0
PARALLEL=${FE_UT_PARALLEL:-4}
FE_TRIAL_EXPLICIT_J=0

# Prefer GNU getopt when available. Fall back to a manual parser on macOS/BSD.
USE_GNU_GETOPT=0
if getopt --version >/dev/null 2>&1; then
    if getopt --version 2>/dev/null | grep -qiE 'gnu|util-linux'; then
        USE_GNU_GETOPT=1
    fi
fi

if [ ${USE_GNU_GETOPT} -eq 1 ]; then
    # -l run only used for compatibility
    OPTS=$(getopt \
      -n $0 \
      -o 'j:' \
      -l 'test:' \
      -l 'filter:' \
      -l 'dry-run' \
      -l 'coverage' \
      -l 'dumpcase' \
      -l 'enable-profiler:' \
      -l 'help' \
      -l 'run' \
      -- "$@")

    if [ $? != 0 ] ; then
        usage
    fi

    eval set -- "$OPTS"
    while true; do
        case "$1" in
            --coverage) COVERAGE=1 ; shift ;;
            --test) RUN_SPECIFIED_TEST=1; TEST_NAME=$2; shift 2;;
            --filter) FILTER_TEST=$2; shift 2;;
            --run) shift ;; # only used for compatibility
            --dumpcase) DUMPCASE=1; shift ;;
            --dry-run) DRY_RUN=1 ; shift ;;
            --enable-profiler) ENABLE_PROFILER=$2; shift 2;;
            --help) HELP=1 ; shift ;;
            -j) FE_TRIAL_EXPLICIT_J=1; PARALLEL=$2; shift 2 ;;
            --) shift ;  break ;;
            *) echo "Internal error" ; exit 1 ;;
        esac
    done
else
    while [ $# -gt 0 ]; do
        case "$1" in
            --coverage) COVERAGE=1 ; shift ;;
            --test)
                if [ -z "$2" ]; then usage; fi
                RUN_SPECIFIED_TEST=1; TEST_NAME=$2; shift 2;;
            --filter)
                if [ -z "$2" ]; then usage; fi
                FILTER_TEST=$2; shift 2;;
            --run) shift ;; # only used for compatibility
            --dumpcase) DUMPCASE=1; shift ;;
            --dry-run) DRY_RUN=1 ; shift ;;
            --enable-profiler)
                if [ -z "$2" ]; then usage; fi
                ENABLE_PROFILER=$2; shift 2;;
            --help) HELP=1 ; shift ;;
            -j)
                if [ -z "$2" ]; then usage; fi
                FE_TRIAL_EXPLICIT_J=1; PARALLEL=$2; shift 2 ;;
            --) shift ; break ;;
            -*) usage ;;
            *) break ;;
        esac
    done
fi

if [ ${HELP} -eq 1 ]; then
    usage
    exit 0
fi

echo "*********************************"
echo "  Starting to Run FE Unit Tests  "
echo "*********************************"

cd ${STARROCKS_HOME}/fe/
mkdir -p build/compile

# Temporary ECI measurement only. Leave the normal filters and Maven invocation intact.
# Resolve the launcher's cgroup, including containers with a nested mount.
# Ignore unrelated host totals if membership cannot be established.
fe_ut_group() {
    local base=/sys/fs/cgroup dir id controllers path
    [[ -z $1 ]] || base="$base/$1"
    [[ -d $base ]] || return 1
    if grep -qx "$$" "$base/cgroup.procs" 2>/dev/null; then
        printf '%s' "$base"
        return
    fi
    while IFS=: read -r id controllers path; do
        [[ $path == /* && $path != *..* ]] || continue
        [[ $controllers == "$1" || ( -n $1 && ,$controllers, == *,"$1",* ) ]] || continue
        # A subtree mount may hide leading components of the membership path.
        # Require this PID at the selected leaf, never assume a host-wide total.
        while [[ $path == /* && $path != / ]]; do
            dir="$base$path"
            if grep -qx "$$" "$dir/cgroup.procs" 2>/dev/null; then
                printf '%s' "$dir"
                return
            fi
            path=${path#/}
            [[ $path == */* ]] || break
            path="/${path#*/}"
        done
    done < "/proc/$$/cgroup"
    return 1
}

# Read only container counters. Keep missing counters distinguishable from zero.
fe_ut_resources() (
    set +x
    local key value group dir
    printf '[fe-ut] phase=%s forks=%s heap_mib=%s' "$1" "$FE_UT_PARALLEL" "$2"
    for key in cpu.max cpu.stat memory.current memory.max memory.peak memory.events \
               cpu/cpu.cfs_quota_us cpu/cpu.cfs_period_us cpu/cpu.stat cpuacct/cpuacct.usage \
               cpu,cpuacct/cpuacct.usage memory/memory.usage_in_bytes memory/memory.limit_in_bytes \
               memory/memory.max_usage_in_bytes memory/memory.failcnt memory/memory.oom_control; do
        group=""
        [[ $key != */* ]] || group=${key%%/*}
        dir=$(fe_ut_group "$group") || continue
        [[ -r $dir/${key##*/} ]] || continue
        value=$(tr '\n' ',' < "$dir/${key##*/}" 2>/dev/null) || continue
        printf ' %s=%s' "$key" "${value%,}"
    done
    printf '\n'
)

# Older kernels may lack memory.peak. Keep a sampled high-water mark too.
fe_ut_sample() {
    set +x
    local file dir value
    if dir=$(fe_ut_group ""); then
        file=$dir/memory.current
    elif dir=$(fe_ut_group memory); then
        file=$dir/memory.usage_in_bytes
    else
        return 0
    fi
    [[ -r $file ]] || return 0
    trap 'kill "$wait_pid" 2>/dev/null || :; exit 0' TERM
    while kill -0 "$1" 2>/dev/null && read -r value < "$file"; do
        printf '[fe-ut] elapsed_s=%s memory_bytes=%s\n' "$((SECONDS - $2))" "$value"
        sleep 15 &
        wait_pid=$!
        wait "$wait_pid" || break
    done
}

fe_ut_finish() {
    local rc=$?
    kill "${fe_ut_sampler:-}" 2>/dev/null || :
    fe_ut_resources after "$fe_ut_heap" || :
    if [[ -n $fe_ut_saved_pom ]] && ! mv "$fe_ut_saved_pom" "$fe_ut_pom"; then
        echo "[fe-ut] could not restore pom.xml" >&2
        [[ $rc != 0 ]] || rc=2
    fi
    echo "[fe-ut] elapsed_s=$((SECONDS - fe_ut_start)) exit=$rc"
    exit "$rc"
}

if [[ -n ${OSS_UT_REPORT_PATH:-} && ${FE_UT_PARALLEL:-} == 18 && $PARALLEL == 18 && $FE_TRIAL_EXPLICIT_J == 0 &&
      -n $FILTER_TEST && $DRY_RUN == 0 && $RUN_SPECIFIED_TEST == 0 && $COVERAGE == 0 && $DUMPCASE == 0 ]]; then
    PARALLEL=32
    export FE_UT_PARALLEL=$PARALLEL
    fe_ut_heap=1536
    fe_ut_pom="$STARROCKS_HOME/fe/fe-core/pom.xml"
    fe_ut_saved_pom=""
    # Check the unique heap option after dispatcher's normal substitution.
    [[ $(grep -c -- '-Xmx' "$fe_ut_pom") == 1 ]]
    grep -Eq '^[[:space:]]*-Xmx3072m[[:space:]]*$' "$fe_ut_pom"
    fe_ut_start=$SECONDS
    trap fe_ut_finish EXIT
    trap 'exit 143' TERM
    if [[ $fe_ut_heap != 3072 ]]; then
        fe_ut_backup=$(mktemp)
        cp -p "$fe_ut_pom" "$fe_ut_backup"
        fe_ut_saved_pom=$fe_ut_backup
        sed "s/-Xmx3072m/-Xmx${fe_ut_heap}m/" "$fe_ut_saved_pom" > "$fe_ut_pom"
    fi
    grep -Eq "^[[:space:]]*-Xmx${fe_ut_heap}m[[:space:]]*$" "$fe_ut_pom"
    fe_ut_resources before "$fe_ut_heap" || :
    fe_ut_sample "$$" "$fe_ut_start" &
    fe_ut_sampler=$!
fi

# Set FE_UT_PARALLEL if -j parameter is provided
export FE_UT_PARALLEL=$PARALLEL
echo "Unit test parallel is: $FE_UT_PARALLEL"

# Set ASYNC_PROFILER_ENABLED based on --enable-profiler parameter and platform detection
if [ "${ENABLE_PROFILER}" = "1" ]; then
    # Check if we're on Linux platform
    if [[ "$OSTYPE" == "linux-gnu"* ]]; then
        # Check if async profiler library exists
        ASYNC_PROFILER_LIB="${STARROCKS_HOME}/build-support/libasyncProfiler.so"
        if [ -f "$ASYNC_PROFILER_LIB" ]; then
            export ASYNC_PROFILER_ENABLED=true
            echo "Async-profiler is enabled (Linux platform, library found)"
        else
            export ASYNC_PROFILER_ENABLED=false
            echo "Async-profiler is disabled (Linux platform, but library not found: $ASYNC_PROFILER_LIB)"
        fi
    else
        export ASYNC_PROFILER_ENABLED=false
        echo "Async-profiler is disabled (non-Linux platform: $OSTYPE)"
    fi
else
    export ASYNC_PROFILER_ENABLED=false
    echo "Async-profiler is disabled (explicitly disabled)"
fi

if [ -d "./mocked" ]; then
    rm -r ./mocked
fi

if [ -d "./ut_ports" ]; then
    rm -r ./ut_ports
fi

mkdir ut_ports

if [[ ${DUMPCASE} -ne 1 ]]; then
    DUMP_FILTER_TEST="com.starrocks.sql.dump.QueryDumpRegressionTest,com.starrocks.sql.dump.QueryDumpCaseRewriter"

    if [[ $FILTER_TEST != "" ]];then
        FILTER_TEST="${FILTER_TEST},${DUMP_FILTER_TEST}"
    else
        FILTER_TEST="${DUMP_FILTER_TEST}"
    fi

    FILTER_TEST=`echo $FILTER_TEST | sed -E 's/([^,]+)/!\1/g'`
    TEST_NAME="$TEST_NAME,$FILTER_TEST"
fi

if [ ${COVERAGE} -eq 1 ]; then
    echo "Run coverage statistic tasks"
    ant cover-test
elif [ ${DUMPCASE} -eq 1 ]; then
    ${MVN_CMD} test -DfailIfNoTests=false -DtrimStackTrace=false -D test=com.starrocks.sql.dump.QueryDumpRegressionTest -D dumpJsonConfig=$1
else
    if [ $DRY_RUN -eq 0 ]; then
        if [ ${RUN_SPECIFIED_TEST} -eq 1 ]; then
            echo "Run test: $TEST_NAME"
        else
            echo "Run All Frontend Unittests"
        fi

        # set trimStackTrace to false to show full stack when debugging specified class or case
        # The wrapper runs the same Maven command, then prints one FE_UT_CASE line per test case
        # from the Surefire reports written by this run. It always exits with Maven's exit code.
        FE_UT_CASE_TIMING="${STARROCKS_HOME}/build-support/fe_ut_case_timing.py"
        if [ -f "${FE_UT_CASE_TIMING}" ] && command -v ${PYTHON:-python3} >/dev/null 2>&1; then
            ${PYTHON:-python3} "${FE_UT_CASE_TIMING}" --root "${STARROCKS_HOME}/fe" -- \
                ${MVN_CMD} verify -DfailIfNoTests=false -Dsurefire.failIfNoSpecifiedTests=false -DtrimStackTrace=false -D test="$TEST_NAME" -T $PARALLEL
        else
            ${MVN_CMD} verify -DfailIfNoTests=false -Dsurefire.failIfNoSpecifiedTests=false -DtrimStackTrace=false -D test="$TEST_NAME" -T $PARALLEL
        fi
    fi
fi
