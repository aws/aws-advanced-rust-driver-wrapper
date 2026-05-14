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

//! HostListProviderService trait — service interface for host list providers.
//!
//! Mirrors Java's HostListProviderService.
//! Provides host list providers with access to connection state, dialect, and host info.
//! Implemented by PluginService.

use crate::database_dialect::Dialect;
use crate::host_info::HostSpec;
use crate::host_list_provider::host_list_provider::HostListProvider;
use std::sync::Arc;

pub trait HostListProviderService: Send + Sync {
    /// Check if the current host list provider is static (doesn't query the database).
    fn is_static_host_list_provider(&self) -> bool;

    /// Set the host list provider.
    fn set_host_list_provider(&self, provider: Box<dyn HostListProvider>);

    /// Get the initial connection host spec (parsed from the connection string).
    fn initial_connection_host_spec(&self) -> Option<HostSpec>;

    /// Set the initial connection host spec.
    fn set_initial_connection_host_spec(&self, host_spec: HostSpec);

    /// Get the current host spec (the host we're currently connected to).
    fn current_host_spec(&self) -> Option<HostSpec>;

    /// Get the resolved database dialect.
    fn dialect(&self) -> &Arc<dyn Dialect>;

    // TODO: fn get_host_spec_builder(&self) -> HostSpecBuilder;
}
