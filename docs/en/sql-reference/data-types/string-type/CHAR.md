---
displayed_sidebar: docs
description: "CHAR(M)"
products: [oss, enterprise, cloud, anywhere]
---

# CHAR

CHAR(M)

A fixed-length string, `M` represents the length of a fixed-length string. Unit: bytes. The range of `M` is [1, 255].

A CHAR value ends at its first NUL byte (0x00), and queries return only the bytes before it. By default, a load drops the bytes after the first NUL. If the BE configuration item [`enable_check_char_bytes_after_nul`](../../../administration/configuration/BE_parameters/query_loading.md#enable_check_char_bytes_after_nul) is set to `true`, a load into a table rejects a row whose CHAR value has a byte other than NUL after its first NUL. A value with only NUL bytes after its first NUL is still accepted as long as it fits the column length, and those NUL bytes are dropped. To store data that contains NUL bytes, use VARCHAR or VARBINARY.
