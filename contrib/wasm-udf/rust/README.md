# starrocks-wasm-udf

Write StarRocks [WebAssembly UDFs](../../../docs/en/sql-reference/sql-functions/Wasm_UDF.md) as plain Rust functions.

A scalar UDF takes the arguments of a batch of rows, one Arrow column per argument, and returns the result column, one value per row. `#[scalar]` exports it with the calling convention of the BE, so the function is all you write:

```rust
use starrocks_wasm_udf::prelude::*;

/// add_one(BIGINT) -> BIGINT; NULL stays NULL.
#[scalar]
fn add_one(args: &RecordBatch) -> Result<Int64Array, ArrowError> {
    Ok(args.column(0).as_primitive::<Int64Type>().unary(|x| x.wrapping_add(1)))
}
```

## Build

`Cargo.toml` of your UDF crate:

```toml
[package]
name = "my_udfs"
version = "0.1.0"
edition = "2021"

[lib]
crate-type = ["cdylib"]

[dependencies]
starrocks-wasm-udf = { git = "https://github.com/StarRocks/starrocks", branch = "main" }

[profile.release]
opt-level = 3
lto = true
panic = "abort"
strip = true
```

Build the module:

```bash
rustup target add wasm32-wasip1
cargo build --release --target wasm32-wasip1
# target/wasm32-wasip1/release/my_udfs.wasm
```

One module can hold several UDFs. Each is exported under the name of its Rust function, which is the `symbol` of `CREATE FUNCTION`; `#[scalar(name = "...")]` exports it under another name.

```sql
CREATE FUNCTION add_one(BIGINT) RETURNS BIGINT
PROPERTIES ("type" = "Wasm", "symbol" = "add_one", "file" = "http://host:port/my_udfs.wasm");
```

## Writing a UDF

- The function is `fn(&RecordBatch) -> Result<A, E>`: `A` is any Arrow array type (`Int64Array`, `StringArray`, `ArrayRef`, ...) and `E` anything that implements `Display`.
- Column `i` of the batch is argument `i`. Downcast it with `AsArray` (`as_primitive::<Int64Type>()`, `as_string::<i32>()`, ...). The Arrow type of each SQL type is listed in the [Wasm UDF documentation](../../../docs/en/sql-reference/sql-functions/Wasm_UDF.md#arrow-data-types).
- NULLs are in the arrays. With `"strict" = "true"` in `CREATE FUNCTION`, rows with a NULL argument return NULL without being passed to the UDF.
- Return as many values as the batch has rows.
- An `Err` fails the query with its message. A panic stops the call as a trap: the query fails too, but without the message.
- `starrocks_wasm_udf::arrow_array` and `starrocks_wasm_udf::arrow_schema` are the Arrow crates the SDK uses; use them instead of depending on another version.

## Testing on the host

`#[scalar]` exports the function only when building for wasm32, so it is an ordinary function in host tests. `testing::invoke` calls it as the BE does, with the arguments and the result passed as Arrow IPC streams:

```rust
#[cfg(test)]
mod tests {
    use super::*;
    use starrocks_wasm_udf::testing::invoke;
    use std::sync::Arc;

    #[test]
    fn adds_one() {
        let x: ArrayRef = Arc::new(Int64Array::from(vec![Some(1), None]));
        let args = RecordBatch::try_from_iter([("x", x)]).unwrap();
        let result = invoke(add_one, &args).unwrap();
        assert_eq!(result.as_primitive::<Int64Type>(), &Int64Array::from(vec![Some(2), None]));
    }
}
```

## Examples

[`examples/`](examples/src/lib.rs) has `add_one`, `upper_case`, `byte_len`, `concat2` and `checked_div` (which fails the query on a division by zero):

```bash
cargo test
cargo build --release --target wasm32-wasip1 -p starrocks-wasm-udf-examples
```
