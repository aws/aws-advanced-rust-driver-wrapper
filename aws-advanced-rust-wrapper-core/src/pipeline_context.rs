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
#[cfg(feature = "kms")]
use crate::encryption::param_encoder::ParamEncoder;
#[cfg(feature = "kms")]
use crate::encryption_services::EncryptionServices;
use crate::errors::Error;
use crate::parameter_substitution::ParameterSubstitution;
use crate::parser::SqlContext;
use crate::properties::Properties;
use parking_lot::Mutex;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

/// Keeps the statement a call runs prepared on the connection the call runs on.
///
/// A prepared statement belongs to the connection it was prepared on. A driver
/// attaches one of these to the [`PipelineContext`] of a call that runs a statement
/// prepared through the wrapper. A plugin that moves calls between connections
/// (read/write splitting) asks [`is_bound_to`](Self::is_bound_to) about the
/// connection the call will run on, and calls [`rebind`](Self::rebind) when the
/// answer is no, before the statement runs.
///
/// The question is asked on every such call, not only when the plugin switched the
/// connection itself: another call may have moved the connection since the statement
/// was prepared.
pub trait StatementRebinder<W>: Send + Sync {
    /// Whether the statement already has a handle that is valid on `wrapper`'s
    /// connection, so the call can run as it is.
    fn is_bound_to(&self, wrapper: &W) -> bool;

    /// Prepare the statement again on `wrapper` and make that handle the one the
    /// call runs on that connection.
    fn rebind<'a>(
        &'a self,
        wrapper: &'a mut W,
    ) -> Pin<Box<dyn Future<Output = Result<(), Error>> + Send + 'a>>;
}

/// Runtime context threaded through the plugin pipeline.
///
/// Owns a snapshot of `Properties` (cloned from `PluginService` at pipeline
/// start) and borrows all other services. Plugins that need to modify
/// properties for downstream plugins can use [`props()`](Self::props) and
/// `props_mut()` for read/write access.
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

    /// Per-connection encryption services, borrowed from the service container.
    #[cfg(feature = "kms")]
    encryption: Option<&'a EncryptionServices>,

    /// Driver-supplied probe for the plaintext wire encoding of a bound
    /// parameter on this call. Set by the driver on parameterized methods so the
    /// encryption plugin can read a parameter's marker and bytes without handling
    /// the typed value. `None` when the call carries no parameters.
    ///
    /// `Sync` is required because the context is shared by reference across
    /// `.await` points in the pipeline, so a `Send` future holds a `&` to it.
    #[cfg(feature = "kms")]
    param_encoder: Option<&'a (dyn ParamEncoder + Sync)>,

    /// SQL statement being executed on this pipeline call, if any.
    pub sql: Option<&'a str>,

    /// Per-operation SQL analysis shared between plugins.
    ///
    /// A producer plugin (the SQL parser) fills in individual values from the
    /// current SQL; downstream plugins (routing, encryption) read them instead of
    /// re-parsing.
    sql_context: Mutex<SqlContext>,

    /// Replacement values for bound parameters on this operation.
    ///
    /// Set by a plugin during pre-execute; read by the driver's terminal call,
    /// which binds each replacement in place of the application's value.
    parameter_substitution: Mutex<Option<ParameterSubstitution>>,

    /// Prepares this call's statement again on another connection. Set by the
    /// driver when the call runs a statement prepared through the wrapper; `None`
    /// otherwise. See [`StatementRebinder`].
    statement_rebinder: Option<&'a dyn StatementRebinder<D::Wrapper>>,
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
            #[cfg(feature = "kms")]
            encryption: None,
            #[cfg(feature = "kms")]
            param_encoder: None,
            sql: None,
            sql_context: Mutex::new(SqlContext::default()),
            parameter_substitution: Mutex::new(None),
            statement_rebinder: None,
        }
    }

    /// Create a new pipeline context with a SQL statement attached.
    pub fn with_sql(mut self, sql: &'a str) -> Self {
        self.sql = Some(sql);
        self
    }

    /// Attach the rebinder for the prepared statement this call runs. Pass `None`
    /// for a call that runs no statement prepared through the wrapper.
    pub fn with_statement_rebinder(
        mut self,
        rebinder: Option<&'a dyn StatementRebinder<D::Wrapper>>,
    ) -> Self {
        self.statement_rebinder = rebinder;
        self
    }

    /// The rebinder for the prepared statement this call runs, if the driver
    /// attached one.
    pub fn statement_rebinder(&self) -> Option<&'a dyn StatementRebinder<D::Wrapper>> {
        self.statement_rebinder
    }

    /// Attach a parameter encoder so the encryption plugin can probe this call's
    /// bound parameters by ordinal. Pass `None` for a call with no parameters.
    #[cfg(feature = "kms")]
    pub fn with_param_encoder(mut self, encoder: Option<&'a (dyn ParamEncoder + Sync)>) -> Self {
        self.param_encoder = encoder;
        self
    }

    /// Attach the per-connection encryption services to this context.
    #[cfg(feature = "kms")]
    pub fn with_encryption(mut self, encryption: Option<&'a EncryptionServices>) -> Self {
        self.encryption = encryption;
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

    /// Record the parameter replacements for this operation, replacing any
    /// previously set plan.
    pub fn set_parameter_substitution(&self, substitution: ParameterSubstitution) {
        *self.parameter_substitution.lock() = Some(substitution);
    }

    /// A snapshot of the parameter replacements for this operation, or `None`
    /// when no plugin set any.
    pub fn parameter_substitution(&self) -> Option<ParameterSubstitution> {
        self.parameter_substitution.lock().clone()
    }

    /// Runs `f` against the parameter replacements for this operation without
    /// cloning the plan. Prefer this over [`parameter_substitution`](Self::parameter_substitution) on hot
    /// paths (every terminal call, and again on retries); the lock is held for
    /// the duration of `f`.
    pub fn with_parameter_substitution<R>(
        &self,
        f: impl FnOnce(Option<&ParameterSubstitution>) -> R,
    ) -> R {
        f(self.parameter_substitution.lock().as_ref())
    }

    /// The per-connection encryption services for this operation, if any.
    #[cfg(feature = "kms")]
    pub fn encryption(&self) -> Option<&EncryptionServices> {
        self.encryption
    }

    /// The parameter encoder for this operation, if the driver attached one.
    #[cfg(feature = "kms")]
    pub fn param_encoder(&self) -> Option<&(dyn ParamEncoder + Sync)> {
        self.param_encoder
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
            #[cfg(feature = "kms")]
            encryption: self.encryption,
            #[cfg(feature = "kms")]
            param_encoder: self.param_encoder,
            sql: self.sql,
            sql_context: Mutex::new(SqlContext::default()),
            parameter_substitution: Mutex::new(None),
            statement_rebinder: self.statement_rebinder,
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::connection_plugin_service::PluginService;
    use crate::driver_dialect::DatabaseFamily;
    use crate::tests::mock::{MockDialect, MockParser};
    use rstest::rstest;
    use std::collections::HashMap;

    struct Fixture {
        dialect: MockDialect,
        parser: MockParser,
        holder: PluginServiceHolder<MockDialect>,
        cpm: ConnectionProviderManager<MockDialect>,
    }

    impl Fixture {
        fn new() -> Self {
            let plugin_service = PluginService::<MockDialect>::new(
                Properties::new(),
                "mock://db:5432".to_string(),
                DatabaseFamily::Postgres,
                None,
            )
            .unwrap();
            Self {
                dialect: MockDialect,
                parser: MockParser,
                holder: PluginServiceHolder::Full(plugin_service),
                cpm: ConnectionProviderManager::new(),
            }
        }

        fn ctx(&self) -> PipelineContext<'_, MockDialect, MockParser> {
            PipelineContext::new(
                Properties::new(),
                &self.dialect,
                &self.parser,
                &self.holder,
                Arc::new(CoreServicesContainer::new()),
                &self.cpm,
                #[cfg(feature = "iam")]
                None,
            )
        }
    }

    #[test]
    fn parameter_substitution_defaults_to_none() {
        let fixture = Fixture::new();
        assert!(fixture.ctx().parameter_substitution().is_none());
    }

    #[rstest]
    #[case::empty(HashMap::new())]
    #[case::single(HashMap::from([(2, vec![9, 8, 7])]))]
    #[case::several(HashMap::from([(1, vec![1]), (3, vec![]), (4, vec![0xFF; 32])]))]
    fn parameter_substitution_round_trips(#[case] by_ordinal: HashMap<u32, Vec<u8>>) {
        let fixture = Fixture::new();
        let ctx = fixture.ctx();
        let plan = ParameterSubstitution { by_ordinal };
        ctx.set_parameter_substitution(plan.clone());
        assert_eq!(ctx.parameter_substitution(), Some(plan));
    }

    #[test]
    fn set_parameter_substitution_replaces_previous_plan() {
        let fixture = Fixture::new();
        let ctx = fixture.ctx();
        ctx.set_parameter_substitution(ParameterSubstitution {
            by_ordinal: HashMap::from([(1, vec![1])]),
        });
        let second = ParameterSubstitution {
            by_ordinal: HashMap::from([(2, vec![2])]),
        };
        ctx.set_parameter_substitution(second.clone());
        assert_eq!(ctx.parameter_substitution(), Some(second));
    }

    #[test]
    fn with_parameter_substitution_borrows_the_plan() {
        let fixture = Fixture::new();
        let ctx = fixture.ctx();
        // No plan set yet: the closure sees None.
        assert!(ctx.with_parameter_substitution(|plan| plan.is_none()));

        ctx.set_parameter_substitution(ParameterSubstitution {
            by_ordinal: HashMap::from([(1, vec![9]), (2, vec![8])]),
        });
        // The closure sees the stored plan by reference, without a clone.
        let bytes = ctx
            .with_parameter_substitution(|plan| plan.unwrap().by_ordinal.get(&1).unwrap().clone());
        assert_eq!(bytes, vec![9]);
    }

    #[test]
    fn with_props_starts_without_substitution() {
        let fixture = Fixture::new();
        let ctx = fixture.ctx();
        ctx.set_parameter_substitution(ParameterSubstitution {
            by_ordinal: HashMap::from([(1, vec![1])]),
        });
        assert!(
            ctx.with_props(Properties::new())
                .parameter_substitution()
                .is_none()
        );
    }

    #[cfg(feature = "kms")]
    mod encryption {
        use super::*;

        #[test]
        fn new_context_has_no_encryption() {
            let fixture = Fixture::new();
            assert!(fixture.ctx().encryption().is_none());
        }

        #[rstest]
        #[case::direct(false)]
        #[case::through_with_props(true)]
        fn with_encryption_attaches_same_services(#[case] via_with_props: bool) {
            let fixture = Fixture::new();
            let services = EncryptionServices::new_for_tests();
            let ctx = fixture.ctx().with_encryption(Some(&services));
            let derived;
            let target = if via_with_props {
                derived = ctx.with_props(Properties::new());
                &derived
            } else {
                &ctx
            };
            assert!(std::ptr::eq(target.encryption().unwrap(), &services));
        }

        #[test]
        fn with_encryption_none_clears() {
            let fixture = Fixture::new();
            let services = EncryptionServices::new_for_tests();
            let ctx = fixture
                .ctx()
                .with_encryption(Some(&services))
                .with_encryption(None);
            assert!(ctx.encryption().is_none());
        }

        #[test]
        fn new_context_has_no_param_encoder() {
            let fixture = Fixture::new();
            assert!(fixture.ctx().param_encoder().is_none());
        }

        #[rstest]
        #[case::direct(false)]
        #[case::through_with_props(true)]
        fn with_param_encoder_attaches_and_carries_through(#[case] via_with_props: bool) {
            use crate::encryption::param_encoder::NoParamEncoder;
            let fixture = Fixture::new();
            let encoder = NoParamEncoder;
            let ctx = fixture.ctx().with_param_encoder(Some(&encoder));
            let derived;
            let target = if via_with_props {
                derived = ctx.with_props(Properties::new());
                &derived
            } else {
                &ctx
            };
            // The encoder is reachable and reports the empty encoder's length.
            assert_eq!(target.param_encoder().unwrap().len(), 0);
        }

        #[test]
        fn with_param_encoder_none_clears() {
            use crate::encryption::param_encoder::NoParamEncoder;
            let fixture = Fixture::new();
            let encoder = NoParamEncoder;
            let ctx = fixture
                .ctx()
                .with_param_encoder(Some(&encoder))
                .with_param_encoder(None);
            assert!(ctx.param_encoder().is_none());
        }
    }
}
