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

//! Connection provider trait — abstracts connection creation to a database host.
//!
//! Full implementation in TICKET-017.

use crate::HostSpec;

/// Provides connections to database hosts.
///
/// In Java this is `ConnectionProvider` — the default implementation creates
/// connections via the driver dialect, while custom implementations can route
/// connections through pools, proxies, or alternate endpoints.
///
/// This trait is dyn-compatible (object-safe) so it can be stored as `Arc<dyn ConnectionProvider>`.
pub trait ConnectionProvider: Send + Sync {
    /// Whether this provider accepts the given URL and host.
    fn accepts_url(&self, _url: &str, _host_spec: &HostSpec) -> bool {
        true
    }
}
