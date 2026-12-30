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

//! The `#[scalar]` attribute of the `starrocks-wasm-udf` crate; use it from there.

use proc_macro::{Delimiter, TokenStream, TokenTree};

/// Exports a function as a StarRocks scalar UDF.
///
/// The function takes the arguments of one batch of rows, as the columns of a `RecordBatch`, and returns
/// the result column, as many rows as the batch:
///
/// ```ignore
/// #[starrocks_wasm_udf::scalar]
/// fn add_one(args: &RecordBatch) -> Result<Int64Array, ArrowError> { ... }
/// ```
///
/// The function is exported under its own name, the `symbol` of `CREATE FUNCTION`; `#[scalar(name = "...")]`
/// exports it under another one. The export exists only when building for wasm32, so the function can also
/// be tested on the host.
#[proc_macro_attribute]
pub fn scalar(attr: TokenStream, item: TokenStream) -> TokenStream {
    match expand(attr, &item) {
        Ok(export) => {
            let mut out = item;
            out.extend(export);
            out
        }
        Err(message) => {
            let mut out: TokenStream = format!("::core::compile_error!({message:?});").parse().unwrap();
            out.extend(item);
            out
        }
    }
}

const RESERVED: [&str; 4] = ["memory", "sr_alloc", "sr_free", "_initialize"];

fn expand(attr: TokenStream, item: &TokenStream) -> Result<TokenStream, String> {
    let function = function_name(item)?;
    let export = export_name(attr)?.unwrap_or_else(|| function.trim_start_matches("r#").to_string());
    if export.is_empty() || RESERVED.contains(&export.as_str()) {
        return Err(format!("#[scalar] cannot export a UDF as {export:?}"));
    }
    let code = format!(
        r#"
const _: () = {{
    #[cfg(target_arch = "wasm32")]
    #[export_name = {export:?}]
    extern "C" fn __starrocks_wasm_udf(ptr: u32, len: u32) -> u32 {{
        ::starrocks_wasm_udf::__private::evaluate(ptr, len, {function})
    }}
}};
"#
    );
    code.parse().map_err(|e| format!("#[scalar]: {e}"))
}

// The name of the function the attribute is on: the identifier after `fn`. A generic function cannot be
// exported, as its export would need to pick the types.
fn function_name(item: &TokenStream) -> Result<String, String> {
    let mut tokens = item.clone().into_iter();
    while let Some(token) = tokens.next() {
        if let TokenTree::Ident(ident) = &token {
            if ident.to_string() == "fn" {
                let name = match tokens.next() {
                    Some(TokenTree::Ident(name)) => name.to_string(),
                    _ => break,
                };
                return match tokens.next() {
                    Some(TokenTree::Group(group)) if group.delimiter() == Delimiter::Parenthesis => Ok(name),
                    _ => Err(format!("#[scalar] function {name} cannot be generic")),
                };
            }
        }
    }
    Err("#[scalar] can only be put on a function".to_string())
}

// `name = "..."`, or nothing.
fn export_name(attr: TokenStream) -> Result<Option<String>, String> {
    let tokens: Vec<TokenTree> = attr.into_iter().collect();
    match tokens.as_slice() {
        [] => Ok(None),
        [TokenTree::Ident(key), TokenTree::Punct(eq), TokenTree::Literal(value)]
            if key.to_string() == "name" && eq.as_char() == '=' =>
        {
            let value = value.to_string();
            match value.strip_prefix('"').and_then(|v| v.strip_suffix('"')) {
                Some(name) if !name.contains('\\') => Ok(Some(name.to_string())),
                _ => Err(format!(
                    "#[scalar(name = ...)] takes a plain string literal, got {value}"
                )),
            }
        }
        _ => Err("#[scalar] takes no arguments or name = \"<export name>\"".to_string()),
    }
}
