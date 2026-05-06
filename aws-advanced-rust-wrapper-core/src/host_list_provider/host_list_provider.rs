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

//! HostListProvider trait — topology discovery strategy.
//!
//! Mirrors Java's HostListProvider / C#'s IHostListProvider.
//! Implementations provide cluster topology via refresh/forceRefresh.

use crate::host_info::HostSpec;
use async_trait::async_trait;

pub type HostListProviderError = Box<dyn std::error::Error + Send + Sync + 'static>;

/// Marker trait for static host list providers that don't dynamically discover hosts.
pub trait StaticHostListProvider: HostListProvider {}

/// Marker trait for dynamic host list providers that discover hosts at runtime.
pub trait DynamicHostListProvider: HostListProvider {}

#[async_trait]
pub trait HostListProvider: Send + Sync {
    /// Refresh the host list. Returns cached topology if still valid,
    /// or queries the database for fresh topology.
    async fn refresh(&self) -> Result<Vec<HostSpec>, HostListProviderError>;

    /// Force a topology refresh, ignoring any cached data.
    async fn force_refresh(&self) -> Result<Vec<HostSpec>, HostListProviderError>;

    /// Force a topology refresh with verification and timeout options.
    ///
    /// - `verify_writer`: if true, extra steps are taken to verify the writer is correct.
    /// - `timeout_ms`: max time to wait. 0 means initiate refresh but return cached data.
    async fn force_refresh_with_timeout(
        &self,
        verify_writer: bool,
        timeout_ms: u64,
    ) -> Result<Vec<HostSpec>, HostListProviderError>;

    /// Get the cluster identifier for this provider.
    fn cluster_id(&self) -> &str;

    /// Identify which host in the topology the given connection is connected to.
    async fn identify_connection(
        &self,
        host: &HostSpec,
    ) -> Result<Option<HostSpec>, HostListProviderError>;
}
