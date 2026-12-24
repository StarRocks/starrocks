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

#include "compute_env/staros/cache_fill_fault_injector.h"

#if defined(USE_STAROS) && defined(FIU_ENABLE) && defined(STARLET_HAS_CACHE_FILL_FAULT_INJECTOR)

#include "base/failpoint/fail_point.h"

namespace starrocks {

DEFINE_FAIL_POINT(remote_io_block_read_error);
DEFINE_FAIL_POINT(remote_io_block_short_read);
DEFINE_FAIL_POINT(remote_io_fill_complete_error);
DEFINE_FAIL_POINT(remote_io_handle_release_pause);

absl::Status inject_cache_fill_fault(staros::starlet::fslib::CacheFillFaultPoint point) {
    using Point = staros::starlet::fslib::CacheFillFaultPoint;
    switch (point) {
    case Point::BEFORE_READ:
        FAIL_POINT_TRIGGER_RETURN(remote_io_block_read_error,
                                  absl::UnavailableError("injected remote_io_block_read_error"));
        break;
    case Point::SHORT_READ:
        FAIL_POINT_TRIGGER_RETURN(remote_io_block_short_read,
                                  absl::DataLossError("injected remote_io_block_short_read"));
        break;
    case Point::BEFORE_COMPLETE:
        FAIL_POINT_TRIGGER_RETURN(remote_io_fill_complete_error,
                                  absl::UnavailableError("injected remote_io_fill_complete_error"));
        break;
    case Point::BEFORE_HANDLE_RELEASE:
        FAIL_POINT_TRIGGER_EXECUTE(remote_io_handle_release_pause, {});
        break;
    }
    return absl::OkStatus();
}

} // namespace starrocks
#endif
