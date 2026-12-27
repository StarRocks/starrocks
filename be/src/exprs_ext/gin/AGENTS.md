<!-- BEGIN GENERATED: BE MODULE HARNESSES -->
## Module Harness

This section is generated from `be/module_boundary_manifest.json`.
Run `python3 build-support/render_be_agents.py --write` after changing the manifest.
Run `python3 build-support/check_be_module_boundaries.py --mode full` to validate the same rules mechanically.

### ExprGin (`exprgin`)
GIN full-text expression extensions that evaluate MATCH row by row with the storage-owned GIN tokenizers.
- Targets: `ExprGin`
- Allowed internal include prefixes: `exprs_ext/gin/`, `exprs/`, `storage/`, `storage_primitive/`, `runtime/`, `column/`, `types/`, `common/`, `base/`, `gutil/`, `gen_cpp/`
- Allowed target deps: `Expr`, `Storage`, `StoragePrimitive`, `Runtime`, `ChunkCore`, `ColumnCore`, `Types`, `Common`, `Base`, `Gutil`, `StarRocksGen`
- Remediation: Keep GIN-specific expression implementations in ExprGin; tokenization and match semantics belong to the GIN index in Storage, and shared expression contracts belong in Expr.
<!-- END GENERATED: BE MODULE HARNESSES -->
