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
//! `cached_reader_keep_alive_timeout_ms`. A keep-alive of zero means the cached reader
//! connection is reused indefinitely.

use std::time::Duration;

/// Internal contract every cache-policy variant implements. Not part of the public API:
/// the enum [`ConnectionCachePolicySeam`] is the dispatch surface (mirrors the private
/// `Strategy` trait behind `HostSelector`).
pub(crate) trait ConnectionCachePolicy {
    /// How long a cached reader connection should be kept before it is considered
    /// stale. `None` means keep it indefinitely (reuse the same connection).
    fn keep_alive(&self) -> Option<Duration>;
}

/// Enum-dispatched cache policy.
///
/// Enum dispatch (rather than `Box<dyn ConnectionCachePolicy>`) matches the house
/// pattern used by `HostSelector` and `ConnectionPlugin`. Dispatch is via inherent
/// methods; the trait is only an internal contract the variants satisfy.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConnectionCachePolicySeam {
    Default(DefaultCachePolicy),
}

impl ConnectionCachePolicySeam {
    /// The keep-alive deadline for a cached reader connection.
    pub fn keep_alive(&self) -> Option<Duration> {
        match self {
            Self::Default(s) => s.keep_alive(),
        }
    }
}

/// Default cache policy. A zero timeout (the default) keeps the cached reader forever.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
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
