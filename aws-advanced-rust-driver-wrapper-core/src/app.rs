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

//! `App<D>` — the explicitly-owned root of the wrapper's shared services.
//!
//! Replaces the `&'static CoreServicesContainer` singleton. An `App` owns the
//! `Arc<CoreServicesContainer>` (shared with per-connection containers and
//! monitors) and an optional application-scoped credentials handler. Consumers
//! construct an `App` once, then pass `&App<D>` into each driver crate's
//! `connect` method.

use std::marker::PhantomData;
use std::sync::Arc;

#[cfg(feature = "iam")]
use crate::authentication::AwsCredentialsProviderHandler;
use crate::core_services_container::CoreServicesContainer;
use crate::driver_dialect::DriverDialect;

/// Top-level owner of shared services.
///
/// Generic over `D: DriverDialect` so driver crates can tie an `App` to their
/// concrete dialect. It holds no connection-string-parser type: the driver
/// crates already hold their concrete parser, so `App` does not need to carry
/// it. Trait bounds are kept off the struct definition.
///
/// The `App` also owns an optional [`AwsCredentialsProviderHandler`]. It is
/// application-scoped: configure it once, and every connection opened from this
/// `App` uses it for IAM authentication. When `None`, the default AWS credential
/// chain is used.
pub struct App<D> {
    core_services: Arc<CoreServicesContainer>,
    #[cfg(feature = "iam")]
    credentials_handler: Option<Arc<dyn AwsCredentialsProviderHandler>>,
    _dialect: PhantomData<D>,
}

impl<D> App<D>
where
    D: DriverDialect,
{
    /// Construct an `App`: create the shared `CoreServicesContainer`.
    pub fn new() -> Self {
        Self {
            core_services: Arc::new(CoreServicesContainer::new()),
            #[cfg(feature = "iam")]
            credentials_handler: None,
            _dialect: PhantomData,
        }
    }

    /// Set a custom AWS credentials provider handler for IAM authentication.
    ///
    /// The handler is shared across every connection opened from this `App`.
    #[cfg(feature = "iam")]
    pub fn with_credentials_handler(
        mut self,
        handler: impl AwsCredentialsProviderHandler + 'static,
    ) -> Self {
        self.credentials_handler = Some(Arc::new(handler));
        self
    }

    /// Clone of the shared services handle for injection into containers/monitors.
    pub fn core_services(&self) -> Arc<CoreServicesContainer> {
        Arc::clone(&self.core_services)
    }

    /// Clone of the configured credentials handle, if any, for injection into
    /// the service containers.
    #[cfg(feature = "iam")]
    pub fn credentials_handler(&self) -> Option<Arc<dyn AwsCredentialsProviderHandler>> {
        self.credentials_handler.clone()
    }
}

impl<D> Default for App<D>
where
    D: DriverDialect,
{
    fn default() -> Self {
        Self::new()
    }
}

impl<D> Drop for App<D> {
    fn drop(&mut self) {
        // Best-effort teardown for the common single-owner case. Only the last
        // Arc holder can release resources; otherwise teardown defers to the
        // container's own Drop when the final clone drops.
        if let Some(core) = Arc::get_mut(&mut self.core_services) {
            core.monitor_service.release_resources();
        }
    }
}
