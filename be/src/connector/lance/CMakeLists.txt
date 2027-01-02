# Copyright 2021-present StarRocks, Inc. All rights reserved.
# Licensed under the Apache License, Version 2.0.

# Install the prebuilt dependency with thirdparty/build-thirdparty.sh lance before configuring BE.
# BE consumes the installed library and matching header without invoking Rust tools.
set(_lance_search HINTS "${StarRocksLance_ROOT}" "$ENV{StarRocksLance_ROOT}"
                  PATHS "${THIRDPARTY_DIR}/lance" NO_DEFAULT_PATH)
find_package(StarRocksLance 0.1.5 EXACT QUIET CONFIG ${_lance_search})
if (NOT StarRocksLance_FOUND)
    find_package(StarRocksLance 0.1.4 EXACT QUIET CONFIG ${_lance_search})
endif()
if (NOT StarRocksLance_FOUND)
    find_package(StarRocksLance 0.1.3 EXACT QUIET CONFIG ${_lance_search})
endif()
if (NOT StarRocksLance_FOUND)
    # The previous package can only read unsplit plans. Reject fragment ranges at runtime.
    find_package(StarRocksLance 0.1.2 EXACT REQUIRED CONFIG ${_lance_search})
endif()

# build.sh packages this into be/lib even when Java extensions are disabled.
install(FILES "${StarRocksLance_LIBRARY}" DESTINATION "${OUTPUT_DIR}/lib")
