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

//! Example UDFs. Build them with
//!
//! ```sh
//! cargo build --release --target wasm32-wasip1 -p starrocks-wasm-udf-examples
//! ```
//!
//! and create each one from target/wasm32-wasip1/release/starrocks_wasm_udf_examples.wasm with its function
//! name as the symbol, for example:
//!
//! ```sql
//! CREATE FUNCTION add_one(BIGINT) RETURNS BIGINT
//! PROPERTIES ("type" = "Wasm", "symbol" = "add_one",
//!             "file" = "http://host:port/starrocks_wasm_udf_examples.wasm");
//! ```

use starrocks_wasm_udf::prelude::*;

/// add_one(BIGINT) -> BIGINT
#[scalar]
pub fn add_one(args: &RecordBatch) -> Result<Int64Array, ArrowError> {
    Ok(args.column(0).as_primitive::<Int64Type>().unary(|x| x.wrapping_add(1)))
}

/// upper_case(VARCHAR) -> VARCHAR, in Unicode upper case (the builtin upper() changes only ASCII letters).
#[scalar]
pub fn upper_case(args: &RecordBatch) -> Result<StringArray, ArrowError> {
    let s = args.column(0).as_string::<i32>();
    Ok(s.iter().map(|s| s.map(str::to_uppercase)).collect())
}

/// byte_len(VARCHAR) -> BIGINT
#[scalar]
pub fn byte_len(args: &RecordBatch) -> Result<Int64Array, ArrowError> {
    let s = args.column(0).as_string::<i32>();
    Ok(s.iter().map(|s| s.map(|s| s.len() as i64)).collect())
}

/// concat2(VARCHAR, VARCHAR) -> VARCHAR; NULL if either is NULL.
#[scalar(name = "concat2")]
pub fn concat_two(args: &RecordBatch) -> Result<StringArray, ArrowError> {
    let (a, b) = (args.column(0).as_string::<i32>(), args.column(1).as_string::<i32>());
    Ok(a.iter()
        .zip(b.iter())
        .map(|(a, b)| Some(format!("{}{}", a?, b?)))
        .collect())
}

/// checked_div(BIGINT, BIGINT) -> BIGINT; fails the query on a division by zero.
#[scalar]
pub fn checked_div(args: &RecordBatch) -> Result<Int64Array, String> {
    let (a, b) = (
        args.column(0).as_primitive::<Int64Type>(),
        args.column(1).as_primitive::<Int64Type>(),
    );
    a.iter()
        .zip(b.iter())
        .map(|(a, b)| match (a, b) {
            (Some(_), Some(0)) => Err("checked_div: division by zero".to_string()),
            (Some(a), Some(b)) => Ok(Some(a.wrapping_div(b))),
            _ => Ok(None),
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use starrocks_wasm_udf::testing::invoke;
    use std::sync::Arc;

    #[test]
    fn checked_div_divides_and_rejects_zero() {
        let args = RecordBatch::try_from_iter([
            (
                "a",
                Arc::new(Int64Array::from(vec![Some(7), None, Some(-9)])) as ArrayRef,
            ),
            (
                "b",
                Arc::new(Int64Array::from(vec![Some(2), Some(0), Some(3)])) as ArrayRef,
            ),
        ])
        .unwrap();
        let result = invoke(checked_div, &args).unwrap();
        assert_eq!(
            result.as_primitive::<Int64Type>(),
            &Int64Array::from(vec![Some(3), None, Some(-3)])
        );

        let zero = RecordBatch::try_from_iter([
            ("a", Arc::new(Int64Array::from(vec![1])) as ArrayRef),
            ("b", Arc::new(Int64Array::from(vec![0])) as ArrayRef),
        ])
        .unwrap();
        assert_eq!(invoke(checked_div, &zero).unwrap_err(), "checked_div: division by zero");
    }
}
