// Copyright 2021-present StarRocks, Inc. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Per-row cost of date::add / timestamp::add, which the date add functions (days_add, months_add, ...,
// all on DATETIME in the BE) and the DATE callers (makedate, array_generate) run once per row.
//
//   * BM_timestamp_add<UNIT>: the loop of the days_add / weeks_add / months_add / ... scalar functions:
//     one timestamp::add<UNIT> per row over a 4096-row batch, the INT offset a runtime constant.
//   * BM_date_add<UNIT>: the same loop on DATE (date::add, behind DateValue::add).
//   * BM_makedate_like / BM_series_like: DATE DAY add the way makedate (per-row from_date + add) and
//     array_generate (each element depends on the previous one) call it.
//
// To compare two versions, build this file against each version's types/time_types.h with the BE Release
// flags and run both binaries on the same pinned CPU, e.g.
//   taskset -c 15 ./date_add_bench --benchmark_repetitions=5 --benchmark_report_aggregates_only=true
//
// ns/row before and after the range checks of #84245 (gcc 14.3, -O3 -mavx2, Xeon Platinum 8269CY KVM guest,
// one pinned core, median of 3 interleaved rounds x 5 repetitions):
//
//   benchmark                 before   after
//   timestamp_add<DAY>         0.746   0.517   both range checks fold into one 64-bit compare
//   timestamp_add<WEEK>        0.745   0.516
//   timestamp_add<MONTH>      14.875  14.848   dominated by to_date_with_cache + from_date
//   timestamp_add<QUARTER>    14.457  14.841
//   timestamp_add<YEAR>        9.022   8.950
//   timestamp_add<HOUR>        2.311   2.360   unchanged path
//   date_add<DAY>              0.082   0.623   the bare loop no longer vectorizes to a single vpaddd;
//   date_add<WEEK>             0.083   0.625   no BE caller runs date::add in such a loop
//   date_add<MONTH>           13.175  12.834
//   date_add<YEAR>             6.993   7.559
//   makedate_like              3.513   3.876
//   series_like                0.974   0.973

#include <benchmark/benchmark.h>

#include <random>
#include <vector>

#include "runtime/time_types.h"

namespace starrocks {

static constexpr size_t kRows = 4096;

struct DateCacheInit {
    DateCacheInit() { date::init_date_cache(); }
};
static DateCacheInit g_date_cache_init;

static std::vector<Timestamp> make_timestamps() {
    std::mt19937_64 rng(42);
    std::uniform_int_distribution<int> year(1970, 2030), month(1, 12), day(1, 28), hour(0, 23), minsec(0, 59);
    std::vector<Timestamp> v(kRows);
    for (auto& ts : v) {
        ts = timestamp::from_datetime(year(rng), month(rng), day(rng), hour(rng), minsec(rng), minsec(rng), 0);
    }
    return v;
}

static std::vector<JulianDate> make_dates() {
    std::vector<JulianDate> v;
    v.reserve(kRows);
    for (Timestamp ts : make_timestamps()) {
        v.push_back(timestamp::to_julian(ts));
    }
    return v;
}

template <TimeUnit UNIT>
static void BM_timestamp_add(benchmark::State& state) {
    const std::vector<Timestamp> in = make_timestamps();
    std::vector<Timestamp> out(kRows);
    int count = static_cast<int>(state.range(0));
    for (auto _ : state) {
        benchmark::DoNotOptimize(count); // a runtime value, as read from a constant column
        for (size_t i = 0; i < kRows; ++i) {
            out[i] = timestamp::add<UNIT>(in[i], count);
        }
        benchmark::DoNotOptimize(out.data());
        benchmark::ClobberMemory();
    }
    state.SetItemsProcessed(state.iterations() * kRows);
}

template <TimeUnit UNIT>
static void BM_date_add(benchmark::State& state) {
    const std::vector<JulianDate> in = make_dates();
    std::vector<JulianDate> out(kRows);
    int count = static_cast<int>(state.range(0));
    for (auto _ : state) {
        benchmark::DoNotOptimize(count);
        for (size_t i = 0; i < kRows; ++i) {
            out[i] = date::add<UNIT>(in[i], count);
        }
        benchmark::DoNotOptimize(out.data());
        benchmark::ClobberMemory();
    }
    state.SetItemsProcessed(state.iterations() * kRows);
}

static void BM_makedate_like(benchmark::State& state) {
    std::mt19937_64 rng(42);
    std::uniform_int_distribution<int> year(1970, 2030), day_of_year(1, 365);
    std::vector<int> years(kRows), days_of_year(kRows);
    for (size_t i = 0; i < kRows; ++i) {
        years[i] = year(rng);
        days_of_year[i] = day_of_year(rng);
    }
    std::vector<JulianDate> out(kRows);
    for (auto _ : state) {
        for (size_t i = 0; i < kRows; ++i) {
            JulianDate julian = date::add<TimeUnit::DAY>(date::from_date(years[i], 1, 1), days_of_year[i] - 1);
            out[i] = julian == date::INVALID_DATE ? 0 : julian;
        }
        benchmark::DoNotOptimize(out.data());
        benchmark::ClobberMemory();
    }
    state.SetItemsProcessed(state.iterations() * kRows);
}

static void BM_series_like(benchmark::State& state) {
    const JulianDate start = date::from_date(2000, 1, 1);
    const JulianDate stop = start + static_cast<int>(kRows) - 1;
    std::vector<JulianDate> out;
    out.reserve(kRows);
    int step = 1;
    for (auto _ : state) {
        benchmark::DoNotOptimize(step);
        out.clear();
        for (JulianDate cur = start; cur <= stop;) {
            out.push_back(cur);
            JulianDate next = date::add<TimeUnit::DAY>(cur, step);
            if (next == date::INVALID_DATE || next == cur) break;
            cur = next;
        }
        benchmark::DoNotOptimize(out.data());
        benchmark::ClobberMemory();
    }
    state.SetItemsProcessed(state.iterations() * kRows);
}

BENCHMARK_TEMPLATE(BM_timestamp_add, TimeUnit::SECOND)->Arg(1);
BENCHMARK_TEMPLATE(BM_timestamp_add, TimeUnit::HOUR)->Arg(1);
BENCHMARK_TEMPLATE(BM_timestamp_add, TimeUnit::DAY)->Arg(1);
BENCHMARK_TEMPLATE(BM_timestamp_add, TimeUnit::WEEK)->Arg(1);
BENCHMARK_TEMPLATE(BM_timestamp_add, TimeUnit::MONTH)->Arg(1);
BENCHMARK_TEMPLATE(BM_timestamp_add, TimeUnit::QUARTER)->Arg(1);
BENCHMARK_TEMPLATE(BM_timestamp_add, TimeUnit::YEAR)->Arg(1);
BENCHMARK_TEMPLATE(BM_date_add, TimeUnit::DAY)->Arg(1);
BENCHMARK_TEMPLATE(BM_date_add, TimeUnit::WEEK)->Arg(1);
BENCHMARK_TEMPLATE(BM_date_add, TimeUnit::MONTH)->Arg(1);
BENCHMARK_TEMPLATE(BM_date_add, TimeUnit::YEAR)->Arg(1);
BENCHMARK(BM_makedate_like);
BENCHMARK(BM_series_like);

} // namespace starrocks

BENCHMARK_MAIN();
