# SQL Integration Domain

## Purpose

Map the SQL-tester framework and the end-to-end regression surface used to validate FE/BE behavior against a running StarRocks cluster.

## Entrypoints

- [`test/AGENTS.md`](../../test/AGENTS.md)
- [`test/README.md`](../../test/README.md)
- [`docs/en/developers/mac-compile-run-test.md`](../../docs/en/developers/mac-compile-run-test.md)

## Commands

- `cd test && python3 run.py -v`
- `cd test && python3 run.py -d sql/<suite> -v`
- `cd test && python3 run.py -d sql/<suite>/T/<case> -r`
- `cd test && python3 run.py -l`
- `cd test && python3 run.py -a sequential -c 1 -C cloud -v`
- `cd test && python3 run.py -a sequential -c 1 -C native -v`
- `cd test && python3 -m unittest discover -s lib -t . -p 'test_*.py' -v`

## Guardrails

- Use `${uuid0}` for objects that must be unique across runs.
- Put a case's final drops and storage removal in its `CLEANUP { ... } END CLEANUP` block, not at the end of the case body; a drop that is a step of the test stays in the body.
- Never hard-code object storage (`oss://`, `${oss_bucket}`, `ossutil64`, credentials); use `${storage_root}`, `${storage_cli}`, `create_catalog`, and `${storage_props}`. Rules and example: `test/AGENTS.md`, "Cleanup" and "External Storage and Catalogs".
- Prefer focused tags and filters over whole-tree runs during iteration.

## Test and Validation

- `T/` files define statements; `R/` files define validation expectations.
- Use `[ORDER]`, `[UC]`, shell commands, and helper functions deliberately so expectations stay deterministic.
- Cloud/native mode tags should reflect the actual runtime dependency of a case.
- The framework's own code (`test/lib`, `test/*.py`) has unit tests in `test/lib/test_*.py` that need no cluster. The PR pipeline's `SQL-Tester Lib UT` job runs them on Python 3.9, the SQL-tester's version, when `test/lib/**`, `test/*.py` or `test/requirements.txt` changes.
- Cross-FE behavior (a change made through one FE seen through another, e.g. external-table cache invalidation) is checked with `other_fe:` statements in `@multi_fe` cases. They check cross-FE behavior only on a cluster with a second FE; on a one-FE cluster their `other_fe:` statements run on the case's own FE. The PR pipeline deploys a second FE only for a PR labeled `multi-fe`; the inspection's Release/Ubuntu runs deploy one too. Rules in `test/README.md`, "RUN A STATEMENT ON ANOTHER FE".

## Sequential CI Coverage

The [PR pipeline](../../.github/workflows/ci-pipeline.yml) and [reusable inspection workflow](../../.github/workflows/inspection-reusable-pipeline.yml) invoke [ci-tool/bin/run-sql-tester.sh](https://github.com/StarRocks/ci-tool/blob/c466ac932e549bb6f8d77412502f6fc0bfac1d3d/bin/run-sql-tester.sh#L474). Pass selection lives in this external runner, rather than the workflow YAML alone.

- `run_sequential_cases()` selects the positive `sequential` attribute and uses `-c 1`. Normal validation with no positive attribute skips `@sequential` in [choose_cases.py](../../test/lib/choose_cases.py).
- The serial pass is enabled when `GITHUB_REPOSITORY=StarRocks/starrocks`, `IS_INSPECTION=true`, or `RUN_SEQUENTIAL_CASES=true`. ASAN builds skip it. Other repositories' PRs require the opt-in.
- [INSPECTION PIPELINE](../../.github/workflows/inspection-pipeline.yml) sets `IS_INSPECTION=true`; its Release cloud/native SQL-Tester jobs run the serial pass. `-C cloud` excludes `@native`, and `-C native` excludes `@cloud`. Ordinary serial passes exclude `@slow`; eligible inspection slow passes handle slow sequential cases separately. Other filters and disabled markers still apply.
- Its `Release/Ubuntu Native (random settings)` job runs once a day on main (the `0 0 * * 1-5` schedule) with `RANDOM_SETTINGS=true`: the runner runs only the normal parallel pass, with `run.py --random-settings=<seed>`, the seed of the day from a 30-day cycle, so the same day of each cycle repeats the same settings (rules in `test/README.md`, "KEEP THE DEFAULT SESSION VARIABLES"). Its report is `SQL-Tester Report (... random settings)`, its XML goes to `sql-tester-random/` on OSS, and it is left out of Teardown, so it never feeds the unstable-case baseline and a failure does not fail the inspection. The same commit's `Release/Ubuntu Native` job is its default-settings baseline.

The runner calls serial passes before the normal parallel pass, then eligible slow passes. These calls block and do not overlap. Cases that mutate global FE configuration must restore it even after failure; preserve this isolation when changing pass order.

Reports are saved as `nosetests-sequential.xml`, optionally `nosetests-sequential-system.xml`, and `nosetests-normal.xml`. PR jobs upload XMLs to OSS; inspection also publishes all `test/*.xml` through `Publish SQL-Tester Report`.

## Open Gaps

- Suite ownership and change-based selection are not encoded mechanically.
- Flake policy and retry evidence are not tracked in repo-local metadata.
- SQL-tester artifacts are not yet normalized into an agent-legible eval registry.
