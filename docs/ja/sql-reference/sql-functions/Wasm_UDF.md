---
displayed_sidebar: docs
sidebar_position: 0.92
description: "BE 内のサンドボックスで実行される WebAssembly モジュールからスカラー UDF を作成します。"
products: [oss, enterprise, cloud, anywhere]
---

import Experimental from '../../_assets/commonMarkdown/_experimental.mdx'

# WebAssembly UDF

<Experimental />

このトピックでは、スカラーのユーザー定義関数（UDF）を WebAssembly（Wasm）モジュールとして開発する方法について説明します。

Wasm UDF は、Rust、C、C++、Go、Zig など、WebAssembly にコンパイルできる任意の言語から生成した `.wasm` ファイルです。BE は自身のプロセス内の WebAssembly サンドボックスでこれを実行します。UDF は自身のメモリにのみアクセスでき、BE のファイル、ネットワーク、環境にはアクセスできません。不具合のある UDF は、それを呼び出したクエリを失敗させるだけで、BE には影響しません。

行はバッチ単位で [Arrow IPC ストリーミング形式](https://arrow.apache.org/docs/format/Columnar.html#ipc-streaming-format) で UDF に渡されるため、UDF は使用する言語の Arrow ライブラリで引数を読み取り、結果を構築できます。

現在、StarRocks はスカラー Wasm UDF のみをサポートしています。

## 前提条件

- FE 設定ファイル **fe/conf/fe.conf** で `enable_udf` を `true` に設定して UDF を有効にし、設定を反映するために FE ノードを再起動します。詳細は [FE configuration - enable_udf](../../administration/configuration/FE_parameters/FE_parameters.md#enable_udf) を参照してください。
- BE は WebAssembly UDF サポート付き（ビルドオプション `WITH_WASM_UDF=ON`）でビルドされている必要があります。このオプションなしでビルドされた BE では、Wasm UDF を呼び出すクエリは失敗します。
- FE と BE がダウンロードできるように、`.wasm` ファイルを HTTP で提供します。

## Wasm UDF の開発

Wasm UDF は、以下をエクスポートする WebAssembly コアモジュール（例えば `wasm32-wasip1` 向けにビルドしたもの）です。

| **エクスポート**                   | **説明**                                                     |
| ---------------------------------- | ------------------------------------------------------------ |
| `memory`                           | モジュールの線形メモリ。                                     |
| `sr_alloc(len: i32) -> i32`        | `memory` 内に `len` バイトのバッファを割り当て、そのアドレスを返します。割り当てられない場合は `0` を返します。BE は各呼び出しの入力をここに書き込みます。 |
| `sr_free(ptr: i32, len: i32)`      | `sr_alloc` または UDF 関数が返したバッファを解放します。     |
| `<symbol>(ptr: i32, len: i32) -> i32` | UDF 関数。`ptr` の入力は、関数の引数を列とする 1 つのレコードバッチを含む Arrow IPC ストリームです。関数は 3 つのリトルエンディアン符号なし 32 ビット整数 `status`、`out_ptr`、`out_len` のアドレスを返します。`status` が `0` の場合、`out_ptr` の出力は、結果の 1 列のみを持ち入力と同じ行数のレコードバッチを 1 つ含む Arrow IPC ストリームです。それ以外の場合、出力は UTF-8 のエラーメッセージで、クエリはそのメッセージで失敗します。 |

各呼び出しの後、BE は出力をコピーし、`sr_free` を呼び出して入力と出力の両方のバッファを解放します。

モジュールが `_initialize` をエクスポートしている場合、BE は WASI の要件に従い、他の関数より先に一度だけそれを呼び出します。

モジュールは、使用する言語の標準ライブラリでビルドできるように、WASI preview 1 の関数（`wasi_snapshot_preview1`）をインポートできます。BE は WASI のリソースを一切付与しません。事前オープンされたディレクトリ、環境変数、引数はなく、stdout と stderr への出力は破棄されます。それ以外をインポートするモジュールは使用できません。

### 例: C++ UDF

次の C++ プログラムは、[nanoarrow](https://arrow.apache.org/nanoarrow/)（WebAssembly にコンパイルできる小さな Arrow ライブラリ）を使用して `add_one(BIGINT) -> BIGINT` を実装します。関数 `add_one` が UDF のロジックで、残りは上記の呼び出し規約であり、すべての UDF で共通です。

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

[wasi-sdk](https://github.com/WebAssembly/wasi-sdk/releases) でビルドします。CMake はビルドの構成時に nanoarrow をダウンロードします:

```bash
export WASI_SDK=/path/to/wasi-sdk
cmake -B build -DCMAKE_TOOLCHAIN_FILE=$WASI_SDK/share/cmake/wasi-sdk-p1.cmake -DCMAKE_BUILD_TYPE=Release
cmake --build build
# The module is build/add_one.wasm
```

## Wasm UDF の作成と使用

構文:

```SQL
CREATE [GLOBAL] FUNCTION function_name(arg_type [, ...])
RETURNS return_type
PROPERTIES ("key" = "value" [, ...])
```

プロパティは以下の通りです。

| **プロパティ** | **必須** | **説明**                                                 |
| -------------- | -------- | -------------------------------------------------------- |
| type           | はい     | UDF のタイプ。`Wasm` を設定します。                      |
| symbol         | はい     | モジュールがエクスポートする UDF 関数の名前。            |
| file           | はい     | `.wasm` ファイルをダウンロードできる HTTP URL。ファイル名の拡張子は `.wasm` である必要があります。 |
| input          | いいえ   | 入力のタイプ。`arrow` のみサポートされ、これがデフォルトです。 |
| strict         | いいえ   | `true` に設定すると、いずれかの引数が NULL の行は関数を呼び出さずに NULL を返します。そのため、関数が NULL を受け取ることはありません (SQL 標準の `RETURNS NULL ON NULL INPUT`)。デフォルト: `false`。すべての行で関数を呼び出し、NULL 引数もそのまま渡します。 |

例:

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

FE はモジュールを実行しないため、上記の関数をエクスポートしていないモジュールは、クエリが関数を呼び出したときに初めて報告されます。

## Arrow データ型

入力バッチの列と結果列は、[Python UDF](./Python_UDF.md) のベクトル化入力と同じ Arrow 型を使用します。例えば、`BIGINT` は Arrow `Int64`、`VARCHAR` は Arrow `Utf8` として渡されます。結果列は、関数の戻り値の型に対応する Arrow 型である必要があります。

Arrow `Utf8` は UTF-8 テキストを格納し、ほとんどの Arrow ライブラリはバッチの読み取り時にこれを検査します。そのため、有効な UTF-8 ではない `VARCHAR` 値は、UDF 内の Arrow ライブラリのエラーで呼び出しを失敗させることがあります。

## コンパイルとキャッシュ

クエリがモジュールを呼び出す前に、BE はモジュールをマシンコードにコンパイルします。数百 KB のモジュールは 1 秒未満、10 MB を超えるモジュールは数秒かかります。コンパイルはバックグラウンドで実行されます。まだコンパイルされていないモジュールを呼び出すクエリは、コンパイルの完了を待ってから実行を開始します。待機時間はクエリプロファイルの `PreconditionBlockTime` に計上され、情報文字列 `WasmUdfModule(<symbol>)` は、モジュールがコンパイルされたか、ディスクキャッシュから読み込まれたか、すでに読み込まれていたかを示します。

BE は各モジュールを一度だけコンパイルします。

- BE はコンパイル済みのモジュールを後続のクエリのためにメモリに保持します。上限は `wasm_udf_module_cache_mb`（デフォルト: `1024`）です。
- BE はコンパイル済みのモジュールを `user_function_dir` のディレクトリに保持します。上限は `wasm_udf_disk_cache_mb`（デフォルト: `4096`）で、BE の再起動後に再コンパイルする必要はありません。
- 同じ `.wasm` ファイルから作成された関数は、1 つのコンパイル済みモジュールを共有します。
- 同時にコンパイルされるモジュールは `wasm_udf_compile_thread_num`（デフォルト: `2`）個までです。

モジュールのコンパイルに失敗すると、それを呼び出すクエリは理由とともに失敗します。BE は 1 分間そのモジュールを再コンパイルしません。

## 制限

以下の BE 設定項目で Wasm UDF を制限します。BE を再起動せずに変更できます。

- `wasm_udf_max_memory_mb`（デフォルト: `1024`）: Wasm UDF の 1 つのインスタンスが使用できる最大メモリ。UDF がこれ以上のメモリを必要とすると、クエリは失敗します。
- `wasm_udf_call_timeout_ms`（デフォルト: `300000`）: 1 回の呼び出し（1 バッチの行）の最大実行時間。これを超えた呼び出しは中止され、クエリは失敗します。`0` は制限なしを意味します。クエリがキャンセル（`KILL QUERY` など）またはタイムアウトした場合も、実行中の呼び出しは約 50 ミリ秒以内に中止されます。

1 バッチの引数は 1 回の呼び出しで渡されます。引数はインスタンスのメモリ（`wasm_udf_max_memory_mb`）に収まり、かつ 2 GB 未満でなければなりません。そうでない場合、クエリは失敗します。

Wasm UDF を評価する各パイプラインドライバーは、呼び出しを並列に実行できるよう、それぞれ専用のモジュールインスタンスを使用します。これらのインスタンスのメモリは所属するクエリのメモリに計上されるため、`query_mem_limit` やリソースグループによっても制限されます。その合計はメトリクス `wasm_udf_instance_memory_bytes` で確認できます。読み込まれたモジュールのコンパイル済みコードは、BE のメモリトラッカー `wasm_udf` で報告されます。
