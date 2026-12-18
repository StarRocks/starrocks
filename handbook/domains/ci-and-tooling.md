# CI and Tooling Domain

## Purpose

Map the local scripts and GitHub workflows that enforce structural rules, run validation, and expose repo-native guardrails to contributors and agents.

## Entrypoints

- [`build-support/README.md`](../../build-support/README.md)
- [`build-support/check_gensrc_schema_compatibility.py`](../../build-support/check_gensrc_schema_compatibility.py)
- [`.github/workflows/ci-pipeline.yml`](../../.github/workflows/ci-pipeline.yml)
- [`.github/workflows/ci-pipeline-branch.yml`](../../.github/workflows/ci-pipeline-branch.yml)

## Commands

- `python3 -m unittest build-support/test_check_repo_handbook.py`
- `python3 -m unittest build-support/test_check_gensrc_schema_compatibility.py`
- `python3 build-support/check_repo_handbook.py`
- `python3 build-support/check_gensrc_schema_compatibility.py --mode changed --base origin/main`
- `python3 -m unittest build-support/test_check_thirdparty_merge_base.py`
- `python3 build-support/check_thirdparty_merge_base.py --head HEAD --base origin/main`
- `python3 build-support/check_be_module_boundaries.py --mode full`

## Guardrails

- Structural rules should be enforced by small repo-local scripts with actionable error messages.
- CI path filters must stay aligned with the files each checker owns.
- The BE UT and FE UT filters must list the files outside `be/` / `fe/` that change what those UTs build or load: the scripts `run-be-ut.sh` / `run-fe-ut.sh` run, the `conf/` files BE tests load, and the `java-extensions` modules whose classes BE tests load over JNI. When either starts depending on a new file, add it in both `ci-pipeline.yml` and `ci-pipeline-branch.yml`, and in the `BE_CHANGE` / `FE_CHANGE` lists of `ci-tool` `scripts/check-blacklist.sh`, which decide whether a later push may reuse the previous commit's UT result.
- Generated handbook or AGENTS content should be validated mechanically when a generator exists.

## Test and Validation

- Keep checker unit tests next to the checker implementation in `build-support/`.
- Add CI coverage when a new checker becomes part of the contributor contract.
- Prefer changed-files filters for expensive jobs and structural checks for fast feedback.

## Open Gaps

- There is no repo-native eval registry or environment descriptor layer yet.
- Many CI decisions still live only in workflow YAML and external `ci-tool` scripts.
- Observability, performance budgets, and evidence collection are not standardized for agent loops.
