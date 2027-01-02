---
displayed_sidebar: docs
sidebar_position: 0.92
description: "Create scalar UDFs from WebAssembly modules that run inside the BE in a sandbox."
products: [oss, enterprise, cloud, anywhere]
---

import Experimental from '../../_assets/commonMarkdown/_experimental.mdx'

# WebAssembly UDF

<Experimental />

This topic describes how to develop scalar User Defined Functions (UDFs) as WebAssembly (Wasm) modules.

A Wasm UDF is a `.wasm` file compiled from any language that targets WebAssembly, such as Rust, C, C++, Go, or Zig. The BE runs it inside its own process in a WebAssembly sandbox: the UDF can only reach its own memory, and it has no access to files, the network, or the environment of the BE. A faulty UDF fails the query that calls it, not the BE.

Rows are passed to the UDF in batches, in the [Arrow IPC streaming format](https://arrow.apache.org/docs/format/Columnar.html#ipc-streaming-format), so the UDF can use the Arrow library of its language to read its arguments and build its results.

Currently, StarRocks only supports scalar Wasm UDFs.

## Prerequisites

- Enable UDF in StarRocks by setting `enable_udf` to `true` in the FE configuration file **fe/conf/fe.conf**, and then restart the FE nodes to allow the configuration to take effect. For more information, see [FE configuration - enable_udf](../../administration/configuration/FE_parameters/FE_parameters.md#enable_udf).
- The BE must be built with WebAssembly UDF support (the build option `WITH_WASM_UDF=ON`). A BE built without it fails queries that call a Wasm UDF.
- Serve the `.wasm` file over HTTP, so that the FE and the BEs can download it.

## Develop a Wasm UDF

A Wasm UDF is a WebAssembly core module (for example, built for the target `wasm32-wasip1`) that exports the following:

| **Export**                         | **Description**                                              |
| ---------------------------------- | ------------------------------------------------------------ |
| `memory`                           | The linear memory of the module.                             |
| `sr_alloc(len: i32) -> i32`        | Allocates a buffer of `len` bytes in `memory` and returns its address, or `0` if it cannot. The BE writes the input of a call there. |
| `sr_free(ptr: i32, len: i32)`      | Frees a buffer returned by `sr_alloc` or by the UDF function. |
| `<symbol>(ptr: i32, len: i32) -> i32` | The UDF function. The input at `ptr` is an Arrow IPC stream that holds one record batch, whose columns are the arguments of the function. The function returns the address of three little-endian unsigned 32-bit integers: `status`, `out_ptr`, and `out_len`. If `status` is `0`, the output at `out_ptr` is an Arrow IPC stream that holds one record batch of one column, the results, with as many rows as the input. Otherwise, the output is a UTF-8 error message, and the query fails with it. |

After each call, the BE copies the output out and frees both the input and the output buffers by calling `sr_free`.

If the module exports `_initialize`, the BE calls it once before any other function, as WASI requires.

A module can import the WASI preview 1 functions (`wasi_snapshot_preview1`), so that it can be built with the standard library of its language. The BE grants no WASI resources: there are no preopened directories, environment variables, or arguments, and output to stdout and stderr is discarded. A module that imports anything else cannot be used.

### Example: a C++ UDF

The following C++ program implements `add_one(BIGINT) -> BIGINT` with [nanoarrow](https://arrow.apache.org/nanoarrow/), a small Arrow library that compiles to WebAssembly. The function `add_one` holds the logic of the UDF. The rest is the calling convention described above, and is the same for every UDF.

**CMakeLists.txt**:

```cmake
cmake_minimum_required(VERSION 3.28)
project(add_one LANGUAGES C CXX)

include(FetchContent)
set(NANOARROW_IPC ON)
FetchContent_Declare(
    nanoarrow
    URL https://github.com/apache/arrow-nanoarrow/releases/download/apache-arrow-nanoarrow-0.10.0/apache-arrow-nanoarrow-0.10.0.tar.gz
    EXCLUDE_FROM_ALL)
FetchContent_MakeAvailable(nanoarrow)

add_executable(add_one add_one.cc)
target_link_libraries(add_one PRIVATE nanoarrow::nanoarrow nanoarrow::nanoarrow_ipc)
target_compile_options(add_one PRIVATE -fno-exceptions)
target_link_options(add_one PRIVATE -mexec-model=reactor)
set_target_properties(add_one PROPERTIES SUFFIX .wasm)
```

**add_one.cc**:

```cpp
#include <cstdint>
#include <cstdlib>
#include <cstring>

#include "nanoarrow/nanoarrow.hpp"
#include "nanoarrow/nanoarrow_ipc.hpp"

// The UDF itself: add_one(BIGINT) -> BIGINT. NULL in, NULL out.
static ArrowErrorCode add_one(const ArrowArrayView* args, ArrowArray* result) {
    const ArrowArrayView* x = args->children[0];
    for (int64_t i = 0; i < args->length; i++) {
        if (ArrowArrayViewIsNull(x, i)) {
            NANOARROW_RETURN_NOT_OK(ArrowArrayAppendNull(result, 1));
        } else {
            NANOARROW_RETURN_NOT_OK(ArrowArrayAppendInt(result, ArrowArrayViewGetIntUnsafe(x, i) + 1));
        }
    }
    return NANOARROW_OK;
}

// Everything below is the calling convention, the same for every UDF.

using Udf = ArrowErrorCode (*)(const ArrowArrayView* args, ArrowArray* result);

static ArrowErrorCode run(const uint8_t* data, int64_t len, ArrowType result_type, Udf udf, ArrowBuffer* output,
                          ArrowError* error) {
    // Read the record batch of arguments.
    nanoarrow::UniqueBuffer input;
    NANOARROW_RETURN_NOT_OK(ArrowBufferAppend(input.get(), data, len));
    nanoarrow::ipc::UniqueInputStream input_stream;
    NANOARROW_RETURN_NOT_OK(ArrowIpcInputStreamInitBuffer(input_stream.get(), input.get()));
    nanoarrow::UniqueArrayStream reader;
    NANOARROW_RETURN_NOT_OK(ArrowIpcArrayStreamReaderInit(reader.get(), input_stream.get(), nullptr));
    nanoarrow::UniqueSchema args_schema;
    NANOARROW_RETURN_NOT_OK(ArrowArrayStreamGetSchema(reader.get(), args_schema.get(), error));
    nanoarrow::UniqueArray args;
    NANOARROW_RETURN_NOT_OK(ArrowArrayStreamGetNext(reader.get(), args.get(), error));
    nanoarrow::UniqueArrayView args_view;
    NANOARROW_RETURN_NOT_OK(ArrowArrayViewInitFromSchema(args_view.get(), args_schema.get(), error));
    NANOARROW_RETURN_NOT_OK(ArrowArrayViewSetArray(args_view.get(), args.get(), error));

    // Build a record batch of one column, the results.
    nanoarrow::UniqueSchema schema;
    ArrowSchemaInit(schema.get());
    NANOARROW_RETURN_NOT_OK(ArrowSchemaSetTypeStruct(schema.get(), 1));
    NANOARROW_RETURN_NOT_OK(ArrowSchemaSetType(schema->children[0], result_type));
    NANOARROW_RETURN_NOT_OK(ArrowSchemaSetName(schema->children[0], "result"));
    nanoarrow::UniqueArray batch;
    NANOARROW_RETURN_NOT_OK(ArrowArrayInitFromSchema(batch.get(), schema.get(), error));
    NANOARROW_RETURN_NOT_OK(ArrowArrayStartAppending(batch.get()));
    NANOARROW_RETURN_NOT_OK(udf(args_view.get(), batch->children[0]));
    batch->length = batch->children[0]->length;
    NANOARROW_RETURN_NOT_OK(ArrowArrayFinishBuildingDefault(batch.get(), error));

    // Write it as an Arrow IPC stream.
    nanoarrow::UniqueArrayView batch_view;
    NANOARROW_RETURN_NOT_OK(ArrowArrayViewInitFromSchema(batch_view.get(), schema.get(), error));
    NANOARROW_RETURN_NOT_OK(ArrowArrayViewSetArray(batch_view.get(), batch.get(), error));
    nanoarrow::ipc::UniqueOutputStream output_stream;
    NANOARROW_RETURN_NOT_OK(ArrowIpcOutputStreamInitBuffer(output_stream.get(), output));
    nanoarrow::ipc::UniqueWriter writer;
    NANOARROW_RETURN_NOT_OK(ArrowIpcWriterInit(writer.get(), output_stream.get()));
    NANOARROW_RETURN_NOT_OK(ArrowIpcWriterWriteSchema(writer.get(), schema.get(), error));
    NANOARROW_RETURN_NOT_OK(ArrowIpcWriterWriteArrayView(writer.get(), batch_view.get(), error));
    return ArrowIpcWriterWriteArrayView(writer.get(), nullptr, error);
}

static uint32_t result[3];

static uint32_t evaluate(uint32_t ptr, uint32_t len, ArrowType result_type, Udf udf) {
    nanoarrow::UniqueBuffer output;
    ArrowError error;
    error.message[0] = '\0';
    if (run(reinterpret_cast<const uint8_t*>(ptr), len, result_type, udf, output.get(), &error) == NANOARROW_OK) {
        // Hand the output over to the BE, which frees it with sr_free.
        result[0] = 0;
        result[1] = reinterpret_cast<uintptr_t>(output->data);
        result[2] = output->size_bytes;
        output->data = nullptr;
    } else {
        size_t size = strlen(error.message);
        char* message = static_cast<char*>(malloc(size + 1));
        memcpy(message, error.message, size + 1);
        result[0] = 1;
        result[1] = reinterpret_cast<uintptr_t>(message);
        result[2] = size;
    }
    return reinterpret_cast<uintptr_t>(result);
}

extern "C" __attribute__((export_name("sr_alloc"))) uint32_t sr_alloc(uint32_t len) {
    return reinterpret_cast<uintptr_t>(malloc(len > 0 ? len : 1));
}

extern "C" __attribute__((export_name("sr_free"))) void sr_free(uint32_t ptr, uint32_t len) {
    free(reinterpret_cast<void*>(ptr));
}

extern "C" __attribute__((export_name("add_one_udf"))) uint32_t add_one_udf(uint32_t ptr, uint32_t len) {
    return evaluate(ptr, len, NANOARROW_TYPE_INT64, add_one);
}
```

Build it with [wasi-sdk](https://github.com/WebAssembly/wasi-sdk/releases). CMake downloads nanoarrow when it configures the build:

```bash
export WASI_SDK=/path/to/wasi-sdk
cmake -B build -DCMAKE_TOOLCHAIN_FILE=$WASI_SDK/share/cmake/wasi-sdk-p1.cmake -DCMAKE_BUILD_TYPE=Release
cmake --build build
# The module is build/add_one.wasm
```

## Create and use a Wasm UDF

Syntax:

```SQL
CREATE [GLOBAL] FUNCTION function_name(arg_type [, ...])
RETURNS return_type
PROPERTIES ("key" = "value" [, ...])
```

Properties include:

| **Property** | **Required** | **Description**                                              |
| ------------ | ------------ | ------------------------------------------------------------ |
| type         | Yes          | The type of the UDF. Set it to `Wasm`.                       |
| symbol       | Yes          | The name of the UDF function that the module exports.        |
| file         | Yes          | The HTTP URL from which the `.wasm` file can be downloaded. The file name must have the suffix `.wasm`. |
| input        | No           | Type of input. Only `arrow` is supported, which is also the default. |
| strict       | No           | Set to `true` to return NULL for a row with any NULL argument without calling the function, so the function never receives NULL (`RETURNS NULL ON NULL INPUT` in the SQL standard). Default: `false`, which calls the function for every row and passes NULL arguments to it. |

Example:

```SQL
CREATE FUNCTION add_one(BIGINT)
RETURNS BIGINT
PROPERTIES (
    "type" = "Wasm",
    "symbol" = "add_one_udf",
    "file" = "http://HTTP_IP:HTTP_PORT/add_one.wasm"
);

SELECT add_one(41);
```

The FE does not run the module, so a module that does not export the functions above is only reported when a query calls the function.

## Arrow data types

The columns of the input batch, and the result column, use the same Arrow types as the vectorized input of [Python UDFs](./Python_UDF.md#mapping-between-sql-data-types-and-python-data-types). For example, `BIGINT` is passed as Arrow `Int64`, and `VARCHAR` as Arrow `Utf8`. The result column must have the Arrow type of the return type of the function.

Arrow `Utf8` holds UTF-8 text, and most Arrow libraries check that it does when they read a batch. A `VARCHAR` value that is not valid UTF-8 can then fail the call, with the error of the library in the UDF.

## Compilation and caching

A BE compiles a module to machine code before a query can call it. Compiling takes from less than a second for a module of a few hundred KB to several seconds for a module of more than 10 MB. It runs in the background: a query that calls a module not compiled yet waits for it before it starts, and the wait is reported in the query profile as `PreconditionBlockTime`, next to the info string `WasmUdfModule(<symbol>)`, which says whether the module was compiled, loaded from the disk cache, or already loaded.

The BE compiles each module once:

- It keeps compiled modules in memory for later queries, up to `wasm_udf_module_cache_mb` (default: `1024`).
- It keeps compiled modules on disk, in the directory of `user_function_dir`, up to `wasm_udf_disk_cache_mb` (default: `4096`), so that it does not compile them again after a restart.
- Functions created from the same `.wasm` file share one compiled module.
- At most `wasm_udf_compile_thread_num` (default: `2`) modules compile at the same time.

When a module fails to compile, the queries that call it fail with the reason. The BE does not compile it again for one minute.

## Limits

The following BE configuration items limit Wasm UDFs. You can change them without restarting the BE.

- `wasm_udf_max_memory_mb` (default: `1024`): the most memory that one instance of a Wasm UDF can use. When the UDF needs more, the query fails.
- `wasm_udf_call_timeout_ms` (default: `300000`): how long one call (one batch of rows) can run. When a call runs longer, it is stopped and the query fails. `0` means no limit. A call is also stopped within about 50 ms when its query is cancelled or times out, for example by `KILL QUERY`.

The arguments of a batch are passed in one call. They must fit in the memory of the instance (`wasm_udf_max_memory_mb`) and take less than 2 GB. Otherwise, the query fails.

Each pipeline driver that evaluates a Wasm UDF uses its own instance of the module, so that calls run in parallel. The memory of these instances counts in the memory of their queries, so `query_mem_limit` and resource groups also bound it; the metric `wasm_udf_instance_memory_bytes` shows their total. The compiled code of loaded modules is reported by the BE memory tracker `wasm_udf`.
