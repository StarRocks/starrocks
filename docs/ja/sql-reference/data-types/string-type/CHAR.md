---
displayed_sidebar: docs
description: "固定長文字列型で長さは 1 から 255 バイト。"
products: [oss, enterprise, cloud, anywhere]
---

# CHAR

## 説明

CHAR(M)

固定長の文字列で、`M` は固定長文字列の長さを表します。単位: バイト。`M` の範囲は [1, 255] です。

CHAR 値は最初の NUL バイト (0x00) で終わり、クエリは NUL より前の部分だけを返します。デフォルトでは、ロードは最初の NUL より後のバイトを破棄します。BE 設定項目 [`enable_check_char_bytes_after_nul`](../../../administration/configuration/BE_parameters/query_loading.md#enable_check_char_bytes_after_nul) を `true` に設定すると、最初の NUL の後に NUL 以外のバイトがある CHAR 値を含む行は、ロード時に拒否されます。最初の NUL の後が NUL バイトだけの値は、列の長さに収まる限り引き続き受け付けられ、それらの NUL バイトは破棄されます。NUL バイトを含むデータを保存するには、VARCHAR または VARBINARY を使用してください。