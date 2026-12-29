Enable frame pointer
===================

When introducing thirdparty, make sure compiler option `-fno-omit-frame-pointer` is enabled. By default it's disabled, which makes profiling hard.  https://gcc.gnu.org/onlinedocs/gcc-10.3.0/gcc/Optimize-Options.html. The ovehead of it can be offset by observablity.


BPF Performance Tools.pdf Chapter2

> On x86_64 today, most software is compiled with gcc’s defaults, breaking frame pointer stack traces. Last time I studied the performance gain from frame pointer omission in our production environment, it was usually less than one percent, and it was often so close to zero that it was difficult to measure. Many microservices at Netflix are running with the frame pointer reenabled, as the performance wins found by CPU profiling outweigh the tiny loss of performance. 

## Lance native reader

Lance is an optional prebuilt dependency, installed like tenann:

```bash
./thirdparty/build-thirdparty.sh -j2 lance
```

The standard third-party build verifies the pinned archive checksum and copies
the prebuilt package to `thirdparty/installed/lance`. The package contains the
C ABI header, shared library and relocatable CMake config.

The Rust SDK wrapper, locked dependencies, build images and release tests live in
[StarRocks/starrocks-thirdparties](https://github.com/StarRocks/starrocks-thirdparties/tree/main/lance-ffi).
StarRocks consumes the official `lance-ffi-0.1.2` CentOS7-built x86_64/ARM64
packages, whose glibc 2.17 floor supports CentOS7, Rocky9 and Ubuntu 22.04/24.04.
The release also provides distribution-specific Rocky9 and Ubuntu24 packages;
those require glibc 2.34 and 2.39 respectively and are not selected here.
Lance is supported only on Linux (x86_64/ARM64, glibc >= 2.17). macOS/Darwin
is not supported. For a custom Linux build of the standalone wrapper, provide
its installation through `StarRocksLance_ROOT`.

SDK upgrades are explicit dependency updates: release and test the wrapper in its
own repository, then update the artifact URL and checksums here. The wrapper ABI
version is independent of the upstream Lance SDK version.

## Wasmtime (WebAssembly UDFs)

Wasmtime is an optional prebuilt dependency for WebAssembly UDFs:

```bash
./thirdparty/build-thirdparty.sh wasmtime
```

The build verifies the pinned checksum of the official wasmtime C API release
(`wasmtime-v52.0.0-<arch>-linux-c-api.tar.xz`) and copies its headers and static
library to `thirdparty/installed/wasmtime`. Packages exist for x86_64 and aarch64
and need glibc 2.17 or later, so CentOS7, Ubuntu 22.04/24.04 and Rocky9 are all
covered; for other platforms, build the wasmtime C API from source and install it
to the same layout.
Installing the library does not enable the feature: build the BE with
`WITH_WASM_UDF=ON`.
