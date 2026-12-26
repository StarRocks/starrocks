# SIMD Microbenchmarks

Drop-in Google Benchmark translation units in this directory (`*_bench.cpp`) are
auto-discovered by `be/src/bench/CMakeLists.txt` via `file(GLOB ... CONFIGURE_DEPENDS ...)`
and linked into a single `simd_bench` executable when building with `-DWITH_BENCH=ON`.

## Adding a Benchmark

1. Add a new file named `be/src/bench/simd/<topic>_bench.cpp` (no edits to
   `be/src/bench/CMakeLists.txt` are required).
2. Register benchmarks with `BENCHMARK(...)` and keep helper functions inside an
   anonymous `namespace { ... }` to avoid symbol collisions across translation units.
3. Do **not** call `BENCHMARK_MAIN()` or define `main()` — the `simd_bench` target
   links `benchmark_main` automatically.

## Building and Running

```bash
# Build backend benchmarks
./build.sh --be --with-bench

# Run a specific benchmark suite or kernel
./be/build_Release/src/bench/output/simd_bench --benchmark_filter=<regex>
```
