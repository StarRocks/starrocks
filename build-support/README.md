# build-support

Brief notes on helper scripts in this directory.

- `build-support/check-format.sh`: Check clang-format across `be/src` and `be/test` without modifying files. Usage: `bash build-support/check-format.sh`
- `build-support/check_be_module_boundaries.py`: Enforce the BE module-boundary manifest in `be/module_boundary_manifest.json`, including include edges, explicit target links, focused core-test link deps, and shrink-only `ExecEnv` guardrails. Uses `build-support/be_module_boundary_baseline.json` for reviewed legacy debt, `build-support/exec_env_header_include_allowlist.txt` for direct header includes of `exec/exec_env.h`, `build-support/exec_env_singleton_allowlist.txt` for production `ExecEnv::GetInstance()` call sites, and `--enforce-baseline-shrink` to ensure that baseline can only shrink over time. Usage: `python3 build-support/check_be_module_boundaries.py --mode full`, `python3 build-support/check_be_module_boundaries.py --mode changed --base origin/main`, or `python3 build-support/check_be_module_boundaries.py --mode changed --base origin/main --enforce-baseline-shrink`
- `build-support/check_gensrc_schema_compatibility.py`: Enforce thrift and protobuf compatibility rules for `gensrc/thrift/*.thrift` and `gensrc/proto/*.proto`, including optional-compatible additions, renumber detection, type/cardinality stability, deletion waivers, and stale-waiver cleanup. Usage: `python3 build-support/check_gensrc_schema_compatibility.py --mode changed --base origin/main` or `python3 build-support/check_gensrc_schema_compatibility.py --mode full --base origin/main`
- `build-support/check_thirdparty_merge_base.py`: Fail when a PR that changes the Linux thirdparty build (`thirdparty/` except the darwin scripts, or `docker/dockerfiles/dev-env/dev-env.Dockerfile`) is not based on every thirdparty change of its base branch. The merge pipeline promotes the PR's CI thirdparty image to the base branch's CI image, so such PRs must land in order; CI runs it as the `Thirdparty Merge Base` job, and `Thirdparty Info` fails when it does not pass. Usage: `python3 build-support/check_thirdparty_merge_base.py --head HEAD --base origin/main`
- `build-support/check_repo_handbook.py`: Validate the internal `handbook/` knowledge tree, including required entrypoints, domain/policy/quality indexes, page heading contracts, active-plan metadata, and AGENTS/CLAUDE navigation links. Usage: `python3 build-support/check_repo_handbook.py`
- `build-support/check_common_config_header_includes.sh`: Guardrail check that generated `config_<domain>_fwd.h` headers are up to date and only allowlisted C++ files in `be/src` or `be/test` directly include `common/config.h`. Usage: `bash build-support/check_common_config_header_includes.sh` (also the manual command for branch/backport validation).
- `build-support/handbook_plan.py`: Create, list, and complete gitignored local handbook plans under `handbook/plans/local/`, including checkout-local overrides of tracked plans and directory-root local trees at `handbook/plans/local/active/<slug>/README.md`. Usage: `python3 build-support/handbook_plan.py list`, `python3 build-support/handbook_plan.py create --local --title "Scratch Plan" --owner "Engineering Productivity"`, `python3 build-support/handbook_plan.py create --local --from handbook/plans/active/<plan>.md`, or `python3 build-support/handbook_plan.py complete --local --plan <path-or-slug>`
- `build-support/clang-format-changed-check.sh`: Check clang-format only on C++ files changed since `origin/main` (falls back to full check if missing). Usage: `bash build-support/clang-format-changed-check.sh`
- `build-support/clang-format-changed.sh`: Apply clang-format to C++ files changed since `origin/main` (falls back to full format if missing). Usage: `bash build-support/clang-format-changed.sh`
- `build-support/clang-format.sh`: Apply clang-format across `be/src` and `be/test`. Usage: `bash build-support/clang-format.sh`
- `build-support/clang-tidy.sh`: Unified clang-tidy entry for CI and local runs.
  - Full mode: `./build-support/clang-tidy.sh --mode full --branch main --build-type Release -j 32 --add-compile-options "--use-staros"`
  - Changed mode: `./build-support/clang-tidy.sh --mode changed --base-version <base_sha> --branch main --build-type Release -j 32 --add-compile-options "--use-staros"`
  - Legacy-compatible forms:
    - `./build-support/clang-tidy.sh run-full <branch> <build_type> <j_parallel> [add_compile_options]`
    - `./build-support/clang-tidy.sh run-changed <base_version> <branch> <build_type> <j_parallel> [add_compile_options]`
- `build-support/compile_time.sh`: Collect and report compile-time statistics (clang). Usage: `bash build-support/compile_time.sh`
- `build-support/darwin_build_env.sh`: Internal macOS ARM64 environment setup sourced by the root build helpers. Use `./build.sh --be` rather than sourcing it directly.
- `build-support/format_changed_files.py`: Filter a list of changed files to C++ sources within target dirs. Usage: `python3 build-support/format_changed_files.py --help`
- `build-support/gen_config_fwd_headers.py`: Generate or validate committed `be/src/common/config_<domain>_fwd.h` headers from `be/src/common/config.h`. The selection manifest lives at `be/src/common/config_fwd_headers_manifest.json`. The generator preserves selected configs' surrounding preprocessor guards and, by default, only rewrites files whose content changed so unchanged headers keep their timestamps. Usage: `python3 build-support/gen_config_fwd_headers.py`, `python3 build-support/gen_config_fwd_headers.py --check`, or `python3 build-support/gen_config_fwd_headers.py --force`
- `build-support/gen_build_version.py`: Generate build version metadata. Usage: `python3 build-support/gen_build_version.py --help`
- `build-support/gen_notice.py`: Generate NOTICE file content from bundled licenses. Usage: `python3 build-support/gen_notice.py --help`
- `build-support/lintutils.py`: Shared helpers for lint/format scripts. Imported by other scripts.
- `build-support/render_be_agents.py`: Render or verify the generated module-boundary section inside `be/AGENTS.md` from `be/module_boundary_manifest.json`. Usage: `python3 build-support/render_be_agents.py --write` or `python3 build-support/render_be_agents.py --check`
- `build-support/run_clang_format.py`: Run clang-format in check or fix mode for given dirs. Usage: `python3 build-support/run_clang_format.py --help`
- `build-support/schema_compatibility_waivers.json`: Reviewed compatibility exceptions for deliberate thrift or protobuf removals or other schema waivers. Keep entries narrow and delete them once no longer needed.
- `build-support/sync_pom_to_gradle.py`: Sync Maven POM settings into Gradle config. Usage: `python3 build-support/sync_pom_to_gradle.py --help`

## Optional Kudu catalog build

Kudu support is enabled by default. Use the same setting for FE and BE:

```bash
./build.sh --fe --be -j 20 --without-connector-kudu
./build.sh --fe --be -j 20 --with-connector-kudu
```

Disabling Kudu leaves the client available for FE compilation but excludes it
from the FE runtime package. The BE build skips the `kudu-reader` Maven module
and its JNI package. Existing Kudu catalogs remain listed and can be dropped;
using them reports that Kudu is not included in the build. Unified catalogs
continue to serve other table formats. Kudu tables reached through Hive or
unified catalogs and Kudu scan ranges sent to BE report the same limitation.

For BE unit tests, `run-be-ut.sh` accepts the same two flags. Direct CMake builds
can set `-DWITH_CONNECTOR_KUDU=OFF` (default `ON`).

FE Kudu table, operator, optimizer, and planner classes still compile into the
FE package's `fe-core` JAR. Metadata access rejects Kudu queries when the client is
absent, before those queries reach scan planning. The switch controls runtime
dependencies and reader packaging; the FE classes remain compiled and packaged.

## Paimon ANN runtime qualification

From the repository root on Linux, use a configured `JAVA_HOME` and the Paimon
C++ and Lumina libraries from the artifact being qualified. Set
`STARROCKS_THIRDPARTY` if the dependencies are outside the default directory.

```bash
./run-be-ut.sh --build-target paimon_cpp_test --module paimon_cpp_test --without-java-ext
python3 -m unittest build-support/test_run_paimon_ann_runtime_tests.py

# The exports in run-be-ut.sh do not persist in the calling shell.
export STARROCKS_HOME="$PWD"
export UDF_RUNTIME_DIR="$STARROCKS_HOME/lib/udf-runtime" LOG_DIR="$STARROCKS_HOME/log"
mkdir -p "$UDF_RUNTIME_DIR" "$LOG_DIR"
tp="${STARROCKS_THIRDPARTY:-$STARROCKS_HOME/thirdparty}/installed"
export LD_LIBRARY_PATH="$tp/jemalloc/lib-shared:$tp/lib:$tp/lib64:$tp/paimon-cpp/lib:$JAVA_HOME/lib/server:$JAVA_HOME/lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
test_dir="${CMAKE_BUILD_PREFIX:-$STARROCKS_HOME/be}/ut_build_${BUILD_TYPE:-ASAN}/test"
python3 build-support/run_paimon_ann_runtime_tests.py \
  --test-binary "$test_dir/connector/paimon/paimon_cpp_test" \
  --output-dir "$(mktemp -d)/results" --timeout 600 --repetitions 3
```

Match any additional library paths used by your toolchain. The output directory
must be new so a stale XML file cannot make a failed run pass. On Linux, the
runner kills the entire test process group when an iteration reaches its deadline.
It neither builds nor downloads code.

The gate sets the test-only `STARROCKS_REQUIRE_PAIMON_LUMINA=1` environment
variable and requires every selected testcase to complete without failure or
skip. With on-demand plugin loading, a normal run can skip the Lumina tests
when the plugin is missing. If the binary lists `libpaimon_lumina_index.so`
as a direct dependency, a missing library prevents GTest from starting, so
there is no XML report. The gate fails in both cases and retains the process
output and any GTest XML produced.

The real brute-force Lumina case must retrieve the three nearest of five eligible
rows: a provider error or `NotSupported` does not pass. The existing filtered
DiskANN case checks either all required filtered hits or explicit rejection
without partial results; it does **not** claim that every graph search succeeds.
Other selected cases check shared-query concurrent memory-budget rejection and
rollback, cancellation isolation and callback cleanup, and rejection of legacy
or future node-request versions before I/O. They do not prove peak SDK memory
accounting, in-call cooperative cancellation, or rolling-upgrade interoperability.

For release qualification, additionally record exact FE/BE commits, packaged
Paimon/Lumina libraries, actual native/JNI scan paths, and the results of real
SQL/EXPLAIN/Trace tests. Test both old-FE/new-BE and new-FE/old-BE combinations
against supported releases. This runner cannot substitute for those cluster
tests: an expected protocol rejection is safe failure, not upgrade success.
