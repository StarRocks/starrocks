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

//! Write StarRocks WebAssembly scalar UDFs as plain Rust functions over Arrow arrays.
//!
//! A UDF takes the arguments of a batch of rows, one column per argument, and returns the result column,
//! one value per row. `#[scalar]` exports it with the calling convention of the BE, so the crate is all a
//! UDF needs:
//!
//! ```
//! use starrocks_wasm_udf::prelude::*;
//!
//! /// add_one(BIGINT) -> BIGINT; NULL stays NULL.
//! #[scalar]
//! fn add_one(args: &RecordBatch) -> Result<Int64Array, ArrowError> {
//!     Ok(args.column(0).as_primitive::<Int64Type>().unary(|x| x.wrapping_add(1)))
//! }
//! ```
//!
//! Build it as a `cdylib` for `wasm32-wasip1` and create the function with the name of the Rust function as
//! its symbol:
//!
//! ```sql
//! CREATE FUNCTION add_one(BIGINT) RETURNS BIGINT
//! PROPERTIES ("type" = "Wasm", "symbol" = "add_one", "file" = "http://host:port/udfs.wasm");
//! ```
//!
//! An `Err` fails the query with its message. A panic stops the call as a trap, which fails the query too,
//! without the message. The crate re-exports the `arrow-array` and `arrow-schema` versions it uses, so a UDF
//! does not need to depend on them itself.

use std::fmt::Display;
use std::io::Cursor;
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, RecordBatch};
use arrow_ipc::reader::StreamReader;
use arrow_ipc::writer::StreamWriter;
use arrow_schema::{Field, Schema};

pub use arrow_array;
pub use arrow_schema;
pub use starrocks_wasm_udf_macros::scalar;

/// What most UDFs need: the attribute, the Arrow array types, `AsArray` to downcast the arguments and
/// `ArrowError`.
pub mod prelude {
    pub use crate::scalar;
    pub use arrow_array::cast::AsArray;
    pub use arrow_array::types::*;
    pub use arrow_array::*;
    pub use arrow_schema::{ArrowError, DataType};
}

/// Helpers to test a UDF on the host.
pub mod testing {
    use super::*;

    /// Calls `udf` as the BE does, with `args` passed and the result read back as Arrow IPC streams.
    pub fn invoke<F, T, E>(udf: F, args: &RecordBatch) -> Result<ArrayRef, String>
    where
        F: FnOnce(&RecordBatch) -> Result<T, E>,
        T: Array + 'static,
        E: Display,
    {
        let input = write_stream(args).map_err(|e| e.to_string())?;
        let output = call(&input, udf)?;
        let result = read_stream(&output).map_err(|e| e.to_string())?;
        Ok(result.column(0).clone())
    }
}

// One call: the input is an Arrow IPC stream with one batch of arguments; the output an Arrow IPC stream with
// one batch of one column, the results, or an error message.
fn call<F, T, E>(input: &[u8], udf: F) -> Result<Vec<u8>, String>
where
    F: FnOnce(&RecordBatch) -> Result<T, E>,
    T: Array + 'static,
    E: Display,
{
    let args = read_stream(input).map_err(|e| format!("cannot read the arguments: {e}"))?;
    let result = into_array_ref(udf(&args).map_err(|e| e.to_string())?);
    if result.len() != args.num_rows() {
        return Err(format!(
            "the UDF returned {} values for {} rows",
            result.len(),
            args.num_rows()
        ));
    }
    let schema = Schema::new(vec![Field::new("result", result.data_type().clone(), true)]);
    let batch = RecordBatch::try_new(Arc::new(schema), vec![result]).map_err(|e| e.to_string())?;
    write_stream(&batch).map_err(|e| format!("cannot write the result: {e}"))
}

fn into_array_ref<T: Array + 'static>(array: T) -> ArrayRef {
    let any: Box<dyn std::any::Any> = Box::new(array);
    match any.downcast::<ArrayRef>() {
        Ok(array) => *array,
        Err(any) => Arc::new(*any.downcast::<T>().expect("the type it was made from")),
    }
}

fn read_stream(input: &[u8]) -> Result<RecordBatch, arrow_schema::ArrowError> {
    let mut reader = StreamReader::try_new(Cursor::new(input), None)?;
    reader.next().unwrap_or_else(|| {
        Err(arrow_schema::ArrowError::IpcError(
            "the stream has no record batch".into(),
        ))
    })
}

fn write_stream(batch: &RecordBatch) -> Result<Vec<u8>, arrow_schema::ArrowError> {
    let mut writer = StreamWriter::try_new(Vec::new(), &batch.schema())?;
    writer.write(batch)?;
    writer.finish()?;
    writer.into_inner()
}

// The calling convention of the BE (be/src/exprs/udf/wasm/wasm_udf.h), on wasm32 only.
#[cfg(target_arch = "wasm32")]
#[doc(hidden)]
pub mod __private {
    use super::*;
    use std::cell::UnsafeCell;
    use std::mem::MaybeUninit;

    // [status, out_ptr, out_len] of the last call; the BE reads it before it calls the module again.
    struct Descriptor(UnsafeCell<[u32; 3]>);
    // wasm32 modules run on one thread.
    unsafe impl Sync for Descriptor {}
    static RESULT: Descriptor = Descriptor(UnsafeCell::new([0; 3]));

    // A buffer the BE frees with sr_free.
    fn leak(bytes: Vec<u8>) -> (u32, u32) {
        let bytes = bytes.into_boxed_slice();
        let len = bytes.len() as u32;
        (Box::into_raw(bytes) as *mut u8 as usize as u32, len)
    }

    pub fn evaluate<F, T, E>(ptr: u32, len: u32, udf: F) -> u32
    where
        F: FnOnce(&RecordBatch) -> Result<T, E>,
        T: Array + 'static,
        E: Display,
    {
        // SAFETY: the BE passes a buffer of `len` bytes it got from sr_alloc and wrote the input into.
        let input = unsafe { std::slice::from_raw_parts(ptr as usize as *const u8, len as usize) };
        let (status, output) = match call(input, udf) {
            Ok(ipc) => (0, ipc),
            Err(message) => (1, message.into_bytes()),
        };
        let (out_ptr, out_len) = leak(output);
        // SAFETY: one thread, and no reference to RESULT outlives this statement.
        unsafe { *RESULT.0.get() = [status, out_ptr, out_len] };
        RESULT.0.get() as usize as u32
    }

    /// Returns a buffer of `len` bytes, or 0 if there is no memory for it.
    #[no_mangle]
    pub extern "C" fn sr_alloc(len: u32) -> u32 {
        let mut buffer: Vec<MaybeUninit<u8>> = Vec::new();
        if buffer.try_reserve_exact(len as usize).is_err() {
            return 0;
        }
        // SAFETY: the capacity is at least len, and MaybeUninit needs no initialization.
        unsafe { buffer.set_len(len as usize) };
        Box::into_raw(buffer.into_boxed_slice()) as *mut u8 as usize as u32
    }

    /// Frees a buffer of `len` bytes returned by sr_alloc or by a UDF.
    ///
    /// # Safety
    /// `ptr` and `len` must be those of a buffer that has not been freed yet.
    #[no_mangle]
    pub unsafe extern "C" fn sr_free(ptr: u32, len: u32) {
        let slice = std::ptr::slice_from_raw_parts_mut(ptr as usize as *mut MaybeUninit<u8>, len as usize);
        drop(Box::from_raw(slice));
    }
}

#[cfg(test)]
mod tests {
    use super::prelude::*;
    use super::testing::invoke;
    use std::sync::Arc;

    fn add_one(args: &RecordBatch) -> Result<Int64Array, ArrowError> {
        Ok(args.column(0).as_primitive::<Int64Type>().unary(|x| x + 1))
    }

    fn batch(columns: Vec<ArrayRef>) -> RecordBatch {
        RecordBatch::try_from_iter(columns.into_iter().enumerate().map(|(i, c)| (format!("c{i}"), c))).unwrap()
    }

    #[test]
    fn values_and_nulls_round_trip() {
        let args = batch(vec![Arc::new(Int64Array::from(vec![Some(1), None, Some(-3)]))]);
        let result = invoke(add_one, &args).unwrap();
        assert_eq!(
            result.as_primitive::<Int64Type>(),
            &Int64Array::from(vec![Some(2), None, Some(-2)])
        );
    }

    #[test]
    fn strings_and_several_arguments() {
        let args = batch(vec![
            Arc::new(StringArray::from(vec![Some("a"), Some("b"), None])),
            Arc::new(StringArray::from(vec![Some("x"), None, Some("z")])),
        ]);
        let concat = |args: &RecordBatch| -> Result<StringArray, ArrowError> {
            let (a, b) = (args.column(0).as_string::<i32>(), args.column(1).as_string::<i32>());
            Ok(a.iter()
                .zip(b.iter())
                .map(|(a, b)| Some(format!("{}{}", a?, b?)))
                .collect())
        };
        let result = invoke(concat, &args).unwrap();
        assert_eq!(
            result.as_string::<i32>(),
            &StringArray::from(vec![Some("ax"), None, None])
        );
    }

    #[test]
    fn array_ref_is_returned_as_is() {
        let args = batch(vec![Arc::new(Int32Array::from(vec![1, 2]))]);
        let echo = |args: &RecordBatch| -> Result<ArrayRef, ArrowError> { Ok(args.column(0).clone()) };
        let result = invoke(echo, &args).unwrap();
        assert_eq!(result.as_primitive::<Int32Type>(), &Int32Array::from(vec![1, 2]));
    }

    #[test]
    fn error_message_is_returned() {
        let args = batch(vec![Arc::new(Int64Array::from(vec![1]))]);
        let fail = |_: &RecordBatch| -> Result<Int64Array, String> { Err("division by zero".to_string()) };
        assert_eq!(invoke(fail, &args).unwrap_err(), "division by zero");
    }

    #[test]
    fn wrong_number_of_results_is_an_error() {
        let args = batch(vec![Arc::new(Int64Array::from(vec![1, 2, 3]))]);
        let short = |_: &RecordBatch| -> Result<Int64Array, ArrowError> { Ok(Int64Array::from(vec![1])) };
        assert_eq!(
            invoke(short, &args).unwrap_err(),
            "the UDF returned 1 values for 3 rows"
        );
    }

    #[test]
    fn garbage_input_is_an_error() {
        let err = super::call(b"not arrow", add_one).unwrap_err();
        assert!(err.starts_with("cannot read the arguments: "), "{err}");
    }
}
