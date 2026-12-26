### Usage
```
sh build.sh --be --with-bench

find . -name 'runtime_filter_bench'
./build_Release/src/bench/output/runtime_filter_bench
```

### hash_join_bench

Runs a whole hash join, build then probe, on generated data. It drives a real `HashJoiner`, with
`enable_partition_hash_join` off and on. The comment at the top of `hash_join_bench.cpp` explains the counters.

```
# The defaults of the BE configs refer to these two variables. The benchmark does not read or write the directories.
export STARROCKS_HOME=$(pwd)
export UDF_RUNTIME_DIR=${STARROCKS_HOME}/lib/udf-runtime
# The binary loads libjemalloc.so.2 and libjvm.so from the thirdparty tree.
export LD_LIBRARY_PATH=${STARROCKS_THIRDPARTY}/installed/jemalloc/lib-shared:${STARROCKS_THIRDPARTY}/installed/open_jdk/lib/server:${LD_LIBRARY_PATH}
# Use the allocator settings of starrocks_be: the default of jemalloc_conf in bin/start_backend.sh.
export JEMALLOC_CONF="percpu_arena:percpu,oversize_threshold:134217728,muzzy_decay_ms:5000,dirty_decay_ms:5000,metadata_thp:auto,background_thread:true,prof:true,prof_active:false"

# All cases. The largest ones take about 20 GB of memory. Three repetitions take about 20 minutes.
./build_Release/src/bench/output/hash_join_bench --benchmark_counters_tabular=true --benchmark_repetitions=3

# One group of cases, or all cases below 30 million build rows.
./build_Release/src/bench/output/hash_join_bench --benchmark_filter='join/rows/'
./build_Release/src/bench/output/hash_join_bench --benchmark_filter='-build_rows=([3-9][0-9]{7}|[0-9]{9})/'
```
