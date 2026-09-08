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

//! Pipeline context — runtime context passed through the plugin chain on each
//! open/execute call.
//!
//! Instead of plugins storing services at construction time (which requires
//! `Arc` cloning), services are passed by reference through each pipeline
//! invocation. This keeps plugins lightweight and stateless while giving them
//! access to everything they need at call time.

#[cfg(feature = "iam")]
use crate::authentication::AwsCredentialsProviderHandler;
use crate::connection_plugin_service::PluginServiceHolder;
use crate::connection_props::ConnectionStringParser;
use crate::connection_provider::ConnectionProviderManager;
use crate::core_services_container::CoreServicesContainer;
use crate::driver_dialect::DriverDialect;
use crate::properties::Properties;
use crate::sql_context::SqlContext;
use parking_lot::Mutex;
use std::sync::Arc;

/// Runtime context threaded through the plugin pipeline.
///
/// Owns a snapshot of `Properties` (cloned from `PluginService` at pipeline
/// start) and borrows all other services. Plugins that need to modify
/// properties for downstream plugins can use [`props()`](Self::props) and
/// [`props_mut()`](Self::props_mut) for read/write access.
///
/// Generic over `D` (driver dialect) and `P` (connection string parser),
/// giving monomorphized access to both without dynamic dispatch.
pub struct PipelineContext<'a, D: DriverDialect, P> {
    /// Connection properties (owned snapshot, cloned at pipeline start).
    /// Wrapped in a Mutex so plugins can modify properties (e.g., IAM plugin
    /// injecting a token) while the context is shared by reference.
    props_inner: Mutex<Properties>,

    /// Driver dialect for creating connections.
    pub driver_dialect: &'a D,

    /// Connection string parser for building URLs from properties.
    pub parser: &'a P,

    /// Plugin service (full per-connection service or a monitor's partial service).
    pub plugin_service: &'a PluginServiceHolder<D>,

    /// Global services container (storage, monitor, event publisher).
    pub core_services: Arc<CoreServicesContainer>,

    /// Resolves and opens physical connections (non-default provider vs. default).
    pub connection_provider_manager: &'a ConnectionProviderManager<D>,

    /// Optional AWS credentials provider handler for IAM authentication.
    #[cfg(feature = "iam")]
    pub credentials_handler: Option<&'a dyn AwsCredentialsProviderHandler>,

    /// SQL statement being executed on this pipeline call, if any.
    pub sql: Option<&'a str>,

    /// Per-operation SQL analysis shared between plugins.
    ///
    /// A producer plugin (the SQL parser) fills in individual values from the
    /// current SQL; downstream plugins (routing, encryption) read them instead of
    /// re-parsing.
    sql_context: Mutex<SqlContext>,
}

impl<'a, D: DriverDialect, P: ConnectionStringParser> PipelineContext<'a, D, P> {
    /// Create a new pipeline context with all services.
    pub fn new(
        props: Properties,
        driver_dialect: &'a D,
        parser: &'a P,
        plugin_service: &'a PluginServiceHolder<D>,
        core_services: Arc<CoreServicesContainer>,
        connection_provider_manager: &'a ConnectionProviderManager<D>,
        #[cfg(feature = "iam")] credentials_handler: Option<&'a dyn AwsCredentialsProviderHandler>,
    ) -> Self {
        Self {
            props_inner: Mutex::new(props),
            driver_dialect,
            parser,
            plugin_service,
            core_services,
            connection_provider_manager,
            #[cfg(feature = "iam")]
            credentials_handler,
            sql: None,
            sql_context: Mutex::new(SqlContext::default()),
        }
    }

    /// Create a new pipeline context with a SQL statement attached.
    pub fn with_sql(mut self, sql: &'a str) -> Self {
        self.sql = Some(sql);
        self
    }

    /// A snapshot of the shared SQL analysis for this operation.
    pub fn sql_context(&self) -> SqlContext {
        self.sql_context.lock().clone()
    }

    /// Update the shared SQL analysis for this operation.
    pub fn update_sql_context(&self, f: impl FnOnce(&mut SqlContext)) {
        let mut ctx = self.sql_context.lock();
        f(&mut ctx);
    }

    /// Create a new context with different properties (clone-on-modify pattern).
    ///
    /// Used by plugins that need to override properties for downstream plugins
    /// (e.g., IAM plugin injecting a token as the password).
    pub fn with_props(&self, props: Properties) -> PipelineContext<'_, D, P> {
        PipelineContext {
            props_inner: Mutex::new(props),
            driver_dialect: self.driver_dialect,
            parser: self.parser,
            plugin_service: self.plugin_service,
            core_services: Arc::clone(&self.core_services),
            connection_provider_manager: self.connection_provider_manager,
            #[cfg(feature = "iam")]
            credentials_handler: self.credentials_handler,
            sql: self.sql,
            sql_context: Mutex::new(SqlContext::default()),
        }
    }

    /// Get a clone of the current properties snapshot.
    ///
    /// Use this when you need to read multiple properties atomically or pass
    /// properties to a function that requires owned `Properties`.
    pub fn props(&self) -> Properties {
        self.props_inner.lock().clone()
    }

    /// Execute a closure with mutable access to the properties.
    ///
    /// Used by plugins that need to modify properties in-place (e.g., IAM plugin
    /// setting the password). The lock is held for the duration of the closure.
    pub fn with_props_mut(&self, f: impl FnOnce(&mut Properties)) {
        let mut guard = self.props_inner.lock();
        f(&mut guard);
    }
}
