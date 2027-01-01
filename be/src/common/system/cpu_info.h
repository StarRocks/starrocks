// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

#pragma once

#include <cstdint>
#include <functional>
#include <iosfwd>
#include <memory>
#include <set>
#include <string>
#include <string_view>
#include <vector>

#include "common/logging.h"

namespace starrocks {

/// CpuInfo is an interface to query for cpu information at runtime.  The caller can
/// ask for the sizes of the caches and what hardware features are supported.
/// On Linux, this information is pulled from a couple of sys files (/proc/cpuinfo and
/// /sys/devices)
class CpuInfo {
public:
#if defined(__x86_64__) || defined(__i386__)
    static const int64_t SSSE3 = (1LL << 1);
    static const int64_t SSE4_1 = (1LL << 2);
    static const int64_t SSE4_2 = (1LL << 3);
    static const int64_t POPCNT = (1LL << 4);
    static const int64_t AVX = (1LL << 5);
    static const int64_t AVX2 = (1LL << 6);
    static const int64_t AVX512F = (1LL << 7);
    static const int64_t AVX512BW = (1LL << 8);
    static const int64_t AVX512VL = (1LL << 9);
    static const int64_t AVX512VBMI2 = (1LL << 10);
#elif defined(__aarch64__)
    // Detected at runtime via /proc/cpuinfo "Features" and getauxval(AT_HWCAP/AT_HWCAP2).
    static const int64_t ARM_NEON = (1LL << 1);  ///< Advanced SIMD (NEON); mandatory on aarch64
    static const int64_t ARM_CRC32 = (1LL << 2); ///< Hardware CRC-32C (__crc32cw / __crc32cd)
    static const int64_t ARM_PMULL = (1LL << 3); ///< Polynomial multiply (vmull_p64 / PMULL)
    static const int64_t ARM_AES = (1LL << 4);   ///< Hardware AES encryption/decryption
    static const int64_t ARM_LSE = (1LL << 5);   ///< ARMv8.1-A Large System Extensions atomics
    static const int64_t ARM_SVE = (1LL << 6);   ///< Scalable Vector Extension
    static const int64_t ARM_SVE2 = (1LL << 7);  ///< Scalable Vector Extension 2
    static const int64_t ARM_SHA1 = (1LL << 8);  ///< Hardware SHA-1
    static const int64_t ARM_SHA2 = (1LL << 9);  ///< Hardware SHA-256
#else
#error "CpuInfo CPU feature detection supports only x86 or aarch64"
#endif

    /// Cache enums for L1 (data), L2 and L3
    enum CacheLevel {
        L1_CACHE = 0,
        L2_CACHE = 1,
        L3_CACHE = 2,
    };
    static const int NUM_CACHE_LEVELS = L3_CACHE + 1;

    /// Initialize CpuInfo.
    static void init();

    /// Returns whether of not the cpu supports this flag
    inline static bool is_supported(long flag) {
        DCHECK(initialized_);
        return (hardware_flags_ & flag) != 0;
    }

    /// Returns the number of cpu cycles per millisecond
    static int64_t cycles_per_ms() {
        DCHECK(initialized_);
        return cycles_per_ms_;
    }

    /// Returns the number of cores (including hyper-threaded) on this machine that are
    /// available for use by Impala (either the number of online cores or the value of
    /// the --num_cores command-line flag).
    static int num_cores() {
        DCHECK(initialized_);
        return num_cores_;
    }

    /// Returns the maximum number of cores that will be online in the system, including
    /// any offline cores or cores that could be added via hot-plugging.
    static int get_max_num_cores() { return max_num_cores_; }

    /// Returns the core that the current thread is running on. Always in range
    /// [0, GetMaxNumCores()). Note that the thread may be migrated to a different core
    /// at any time by the scheduler, so the caller should not assume the answer will
    /// remain stable.
    static int get_current_core();

    static std::string debug_string();

    static const std::vector<long>& get_cache_sizes() { return cache_sizes; }
    static const std::vector<long>& get_cache_line_sizes() { return cache_line_sizes; }

    static long get_l2_cache_size() {
        const auto& cache_sizes = CpuInfo::get_cache_sizes();
        return cache_sizes[CpuInfo::L2_CACHE] > 0 ? cache_sizes[CpuInfo::L2_CACHE] : DEFAULT_L2_CACHE_SIZE;
    }

    // Returns the size of the last-level cache. A CPU with no shared L3 (e.g.
    // ARM Cortex-A, some small x86) still reports a real L2, which is then the
    // last-level cache, so fall back to it; fall back to a fixed default only
    // when neither level is reported (cache info unreadable). Always positive,
    // so callers can use the result directly without re-guarding it.
    static long get_l3_cache_size() {
        const auto& cache_sizes = CpuInfo::get_cache_sizes();
        if (cache_sizes[CpuInfo::L3_CACHE] > 0) return cache_sizes[CpuInfo::L3_CACHE];
        if (cache_sizes[CpuInfo::L2_CACHE] > 0) return cache_sizes[CpuInfo::L2_CACHE];
        return DEFAULT_L3_CACHE_SIZE;
    }

    static std::vector<size_t> get_core_ids();

    static bool is_cgroup_with_cpuset() { return is_cgroup_with_cpuset_; }
    static bool is_cgroup_with_cpu_quota() { return is_cgroup_with_cpu_quota_; }

    /// Parse a string-formatted cpus in the format "0-3,5,7-9" and return the parsed core IDs.
    static std::vector<size_t> parse_cpus(const std::string& cpus_str);

    // Check cpu flags in runtime, whether the running CPU matches the compiled binary with necessary
    // CPU instruction set such as SSE4/AVX/AVX2/AVX512/...
    // Return value: the cpu instruction sets that are not supported in the current running env.
    static std::vector<std::string> unsupported_cpu_flags_from_current_env();

    struct FlagMapping {
        std::string_view name;
        int64_t flag;
        std::string_view alias = {};
    };

    // For TEST only
    static int64_t* TEST_mutable_hardware_flags() { return &hardware_flags_; }
    static const std::vector<FlagMapping>& TEST_flag_mappings() { return _flag_mappings(); }
    static int64_t TEST_parse_flags(const std::string& values, const std::vector<FlagMapping>& mappings) {
        return _parse_flags(values, mappings);
    }
    static int64_t TEST_intersect_procfs_features(std::istream& stream, const std::vector<FlagMapping>& mappings) {
        return _intersect_procfs_features(stream, mappings);
    }
#if defined(__aarch64__)
    static int64_t TEST_init_arm_auxval(unsigned long hwcap, unsigned long hwcap2) {
        return _init_arm_auxval(hwcap, hwcap2);
    }
    static int64_t TEST_init_arm_procfs(std::istream& stream) { return _init_arm_procfs(stream); }
    static int64_t TEST_init_arm_darwin(const std::function<bool(const char*)>& check_sysctl) {
        return _init_arm_darwin(check_sysctl);
    }
#endif
    static int64_t TEST_resolve_arm_flags(bool aux_available, int64_t aux_flags, int64_t procfs_flags) {
        return _resolve_arm_flags(aux_available, aux_flags, procfs_flags);
    }
    static bool TEST_hwcap_available(unsigned long hwcap) { return _hwcap_available(hwcap); }
#if defined(__linux__)
    static void TEST_parse_sysfs_cache_info(const std::string& sysfs_cache_root, long cache_sizes[NUM_CACHE_LEVELS],
                                            long cache_line_sizes[NUM_CACHE_LEVELS]) {
        _parse_sysfs_cache_info(sysfs_cache_root, cache_sizes, cache_line_sizes);
    }
#endif

private:
    // OS probes and architecture decoding are supplied by the selected source files.
    static void _init_cpu_info();
    static void _init_max_num_cores();
    static int64_t _detect_hardware_flags(const std::string& cpuinfo_content);
    static int64_t _compiled_hardware_flags();
    static int64_t _parse_procfs_flags(const std::string& cpuinfo_content);

#if defined(__aarch64__)
    static int64_t _init_arm_auxval(unsigned long hwcap, unsigned long hwcap2);
    static int64_t _init_arm_procfs(std::istream& stream);
    static int64_t _init_arm_darwin(const std::function<bool(const char*)>& check_sysctl);
#endif
    static int64_t _resolve_arm_flags(bool aux_available, int64_t aux_flags, int64_t procfs_flags);

    // Arch-independent precedence/predicate helpers -- no dependency on ARM_*/x86 constants,
    // so they stay testable on any host regardless of which vocabulary Task 3 compiles in.
    static bool _hwcap_available(unsigned long hwcap);

    // This build's single feature vocabulary (see cpu_info_x86.cpp or cpu_info_arm64.cpp).
    // Exactly one definition exists per binary; x86 and ARM64 tokens are never in the same table.
    static const std::vector<FlagMapping>& _flag_mappings();

    // Arch-independent parsing primitives -- table-driven so unit tests can exercise the
    // tokenizer and multi-core-intersection algorithms on any host using synthetic data,
    // independent of which vocabulary this binary was actually built with.
    static int64_t _parse_flags(const std::string& values, const std::vector<FlagMapping>& mappings);
    static int64_t _intersect_procfs_features(std::istream& stream, const std::vector<FlagMapping>& mappings);

    static constexpr size_t DEFAULT_L2_CACHE_SIZE = 1 * 1024 * 1024;
    static constexpr size_t DEFAULT_L3_CACHE_SIZE = 32 * 1024 * 1024;

    /// Initialize NUMA-related state - called from Init();
    static void _init_numa();

    /// Initialize num cores taking cgroup config into consideration
    static void _init_num_cores_with_cgroup();

    /// Initialize 'numa_node_to_cores_' based on 'max_num_numa_nodes_' and
    /// 'core_to_numa_node_'. Called from InitNuma();
    static void _init_numa_node_to_cores();

    /// Initialize 'core_to_numa_node_' from `/sys/devices/system/cpu/offline`.
    static void _init_offline_cores();

    /// Populates the arguments with information about this machine's caches.
    /// The values returned are not reliable in some environments, e.g. RHEL5 on EC2, so
    /// so we will keep this as a private method.
    static void _get_cache_info(long cache_sizes[NUM_CACHE_LEVELS], long cache_line_sizes[NUM_CACHE_LEVELS]);
#if defined(__linux__)
    static void _parse_sysfs_cache_info(const std::string& sysfs_cache_root, long cache_sizes[NUM_CACHE_LEVELS],
                                        long cache_line_sizes[NUM_CACHE_LEVELS]);
#endif
    static void _init_cache_info();

    static bool initialized_;
    static int64_t hardware_flags_;
    static int64_t cycles_per_ms_;
    static int num_cores_;
    static int max_num_cores_;
    static std::string model_name_;

    static bool is_cgroup_with_cpuset_;
    static bool is_cgroup_with_cpu_quota_;

    /// Maximum possible number of NUMA nodes.
    static int max_num_numa_nodes_;

    /// Array with 'max_num_cores_' entries, each of which is the NUMA node of that core.
    static std::unique_ptr<int[]> core_to_numa_node_;

    /// Vector with 'max_num_numa_nodes_' entries, each of which is a vector of the cores
    /// belonging to that NUMA node.
    static std::vector<std::vector<int>> numa_node_to_cores_;
    static std::vector<size_t> cpuset_cores_;
    static std::set<size_t> offline_cores_;

    /// Array with 'max_num_cores_' entries, each of which is the index of that core in its
    /// NUMA node.
    static std::vector<int> numa_node_core_idx_;

    static std::vector<long> cache_sizes;
    static std::vector<long> cache_line_sizes;
};
} // namespace starrocks
