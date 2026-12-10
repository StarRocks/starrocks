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

#pragma once

#ifdef USE_STAROS
#include <fslib/cache_fill.h>

#if defined(FIU_ENABLE) && defined(STARLET_HAS_CACHE_FILL_FAULT_INJECTOR)
namespace starrocks {

// Installed once before the scheduler starts. Controls and hit/pause evidence belong to
// the BE failpoint registry; StarOS owns status propagation and resource cleanup.
absl::Status inject_cache_fill_fault(staros::starlet::fslib::CacheFillFaultPoint point);

} // namespace starrocks
#endif
#endif
