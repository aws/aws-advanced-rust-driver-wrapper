// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License").
// You may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Global host availability cache shared across all plugin service instances.

use crate::host_info::HostAvailability;
use crate::storage::cache_map::CacheMap;
use std::sync::LazyLock;
use std::time::Duration;

/// Default TTL for cached host availability entries (5 minutes).
pub const DEFAULT_EXPIRE: Duration = Duration::from_secs(5 * 60);

/// Global expiring cache for host availability.
pub static CACHE: LazyLock<CacheMap<String, HostAvailability>> = LazyLock::new(CacheMap::new);

/// Remove every entry from the global host availability cache.
///
/// Not part of the supported API. It exists for the integration tests, which run
/// many tests in one process: without a reset, a host that one test's failover
/// marked unavailable stays hidden from host selection in the next test until its
/// entry expires ([`DEFAULT_EXPIRE`]).
#[doc(hidden)]
pub fn clear_host_availability_cache() {
    CACHE.clear();
}
