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

//! Connection cache policy seam — how long a cached reader connection is kept alive.
//!
//! The `auto` variant uses [`DefaultCachePolicy`], configured from
//! `cachedReaderKeepAliveTimeoutMs`. A keep-alive of zero means the cached reader
//! connection is reused indefinitely (the JDBC default).

use std::time::Duration;

/// Decides the keep-alive deadline for a cached reader connection.
pub trait ConnectionCachePolicy: Send + Sync {
    /// How long a cached reader connection should be kept before it is considered
    /// stale. `None` means keep it indefinitely (reuse the same connection).
    fn keep_alive(&self) -> Option<Duration>;
}

/// Default cache policy. A zero timeout (the default) keeps the cached reader forever.
#[derive(Debug, Default)]
pub struct DefaultCachePolicy {
    keep_alive: Option<Duration>,
}

impl DefaultCachePolicy {
    /// Build from a keep-alive in milliseconds; `0` means keep indefinitely.
    pub fn from_millis(millis: u64) -> Self {
        Self {
            keep_alive: (millis > 0).then(|| Duration::from_millis(millis)),
        }
    }
}

impl ConnectionCachePolicy for DefaultCachePolicy {
    fn keep_alive(&self) -> Option<Duration> {
        self.keep_alive
    }
}
