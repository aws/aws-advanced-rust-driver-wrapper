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

//! ConnectionPlugin trait — plugin chain interface for open and execute pipelines.
//!
//! Each plugin declares which methods it subscribes to via `subscribed_methods()`.
//! The plugin chain calls only subscribed plugins for a given method name.
//! Plugins receive a "next" callable to delegate downstream, enabling
//! pre/post hooks, short-circuiting, and error interception.
//!
//! All services are accessed through `PipelineContext` passed at call time,
//! eliminating the need for plugins to store `Arc` references.
//!
//! The execute pipeline uses ownership passing: each plugin receives the owned
//! wrapper and an owned next-function, passes them downstream, and gets the
//! wrapper back as part of the return tuple. The wrapper is always returned,
//! even on error, so the connection is never lost.

use crate::DefaultConnectionPlugin;
use crate::connection_props::ConnectionStringParser;
use crate::db_method::DBMethod;
use crate::driver_dialect::DriverDialect;
use crate::host_info::{HostRole, HostSpec};
use crate::node_change_options::NodeChangeOptions;
use crate::old_connection_suggested_action::OldConnectionSuggestedAction;
use crate::pipeline_context::PipelineContext;
use crate::plugins::blue_green_plugin::BlueGreenPlugin;
use crate::plugins::connection_lifetime_plugin::ConnectionLifetimePlugin;
use crate::plugins::connection_plugin_trait::ConnectionPlugin as ConnectionPluginTrait;
use crate::plugins::failover::failover_plugin::FailoverPlugin;
use crate::plugins::gdb::gdb_failover_plugin::GdbFailoverPlugin;
use crate::plugins::initial_connection_plugin::InitialConnectionPlugin;
#[cfg(feature = "kms")]
use crate::plugins::kms_encryption::kms_encryption_plugin::KmsEncryptionPlugin;
use crate::plugins::read_write_splitting::auto_rw_plugin::AutoReadWriteSplittingPlugin;
#[cfg(feature = "aws-secrets-manager")]
use crate::plugins::secrets_manager::aws_secrets_manager_plugin::AwsSecretsManagerPlugin;
use crate::plugins::sql_parser_plugin::SqlParserPlugin;
use enumset::EnumSet;
use std::any::Any;
use std::collections::HashMap;
use std::collections::HashSet;
use std::future::Future;
use std::pin::Pin;

use crate::errors::Error;
#[cfg(any(feature = "federated-auth", feature = "okta"))]
use crate::plugins::federated_auth::SamlAuthPlugin;
#[cfg(feature = "iam")]
use crate::plugins::iam::iam_auth_plugin::IamAuthPlugin;

/// Type-erased return value flowing through the execute pipeline.
pub(crate) type AnyResult = Box<dyn Any + Send>;

/// Next-callable for the open pipeline.
/// Receives the target host; plugins call this to delegate downstream.
/// The `PipelineContext` is captured in the closure's environment.
pub(crate) type OpenFunc<'a, D> = dyn Fn(
        &HostSpec,
    )
        -> Pin<Box<dyn Future<Output = Result<<D as DriverDialect>::Wrapper, Error>> + Send + 'a>>
    + Send
    + Sync
    + 'a;

/// Result of an execute step: the wrapper handed back alongside the call's result.
///
/// The wrapper is `None` only when the call was abandoned (for example by
/// `socket_timeout`) and its connection was closed; otherwise it is always
/// returned, even on error.
pub(crate) type ExecuteOutput<D> = (
    Option<<D as DriverDialect>::Wrapper>,
    Result<AnyResult, Error>,
);

/// Owned next-callable for the execute pipeline. Takes owned Wrapper and returns
/// an [`ExecuteOutput`].
pub(crate) type ExecuteFunc<'a, D> = Box<
    dyn FnOnce(
            <D as DriverDialect>::Wrapper,
        ) -> Pin<Box<dyn Future<Output = ExecuteOutput<D>> + Send + 'a>>
        + Send
        + 'a,
>;

// ─── Delegation macro ────────────────────────────────────────────────────────

/// Delegates a method call to the inner dialect struct for all variants.
macro_rules! delegate {
    ($self:expr, $method:ident $(, $arg:expr)*) => {
        match $self {
            #[cfg(feature = "aws-secrets-manager")]
            ConnectionPlugin::AwsSecretsManagerPlugin(d) => d.$method($($arg),*),
            ConnectionPlugin::DefaultConnectionPlugin(d) => d.$method($($arg),*),
            ConnectionPlugin::FailoverPlugin(d) => d.$method($($arg),*),
            ConnectionPlugin::GdbFailoverPlugin(d) => d.$method($($arg),*),
            #[cfg(any(feature = "federated-auth", feature = "okta"))]
            ConnectionPlugin::SamlAuthPlugin(d) => d.$method($($arg),*),
            #[cfg(feature = "iam")]
            ConnectionPlugin::IamAuthPlugin(d) => d.$method($($arg),*),
            ConnectionPlugin::InitialConnectionPlugin(d) => d.$method($($arg),*),
            ConnectionPlugin::BlueGreenPlugin(d) => d.$method($($arg),*),
            ConnectionPlugin::ConnectionLifetimePlugin(d) => d.$method($($arg),*),
            ConnectionPlugin::SqlParserPlugin(d) => d.$method($($arg),*),
            #[cfg(feature = "kms")]
            ConnectionPlugin::KmsEncryptionPlugin(d) => d.$method($($arg),*),
            ConnectionPlugin::AutoReadWriteSplittingPlugin(d) => d.$method($($arg),*),
        }
    };
}

/// Same as `delegate!` but for async methods — appends `.await`.
macro_rules! delegate_async {
    ($self:expr, $method:ident $(, $arg:expr)*) => {
        match $self {
            #[cfg(feature = "aws-secrets-manager")]
            ConnectionPlugin::AwsSecretsManagerPlugin(d) => d.$method($($arg),*).await,
            ConnectionPlugin::DefaultConnectionPlugin(d) => d.$method($($arg),*).await,
            ConnectionPlugin::FailoverPlugin(d) => d.$method($($arg),*).await,
            ConnectionPlugin::GdbFailoverPlugin(d) => d.$method($($arg),*).await,
            #[cfg(any(feature = "federated-auth", feature = "okta"))]
            ConnectionPlugin::SamlAuthPlugin(d) => d.$method($($arg),*).await,
            #[cfg(feature = "iam")]
            ConnectionPlugin::IamAuthPlugin(d) => d.$method($($arg),*).await,
            ConnectionPlugin::InitialConnectionPlugin(d) => d.$method($($arg),*).await,
            ConnectionPlugin::BlueGreenPlugin(d) => d.$method($($arg),*).await,
            ConnectionPlugin::ConnectionLifetimePlugin(d) => d.$method($($arg),*).await,
            ConnectionPlugin::SqlParserPlugin(d) => d.$method($($arg),*).await,
            #[cfg(feature = "kms")]
            ConnectionPlugin::KmsEncryptionPlugin(d) => d.$method($($arg),*).await,
            ConnectionPlugin::AutoReadWriteSplittingPlugin(d) => d.$method($($arg),*).await,
        }
    };
}

// ─── ConnectionPlugin Enum ────────────────────────────────────────────────────

// Each variant is named after the plugin type it holds.
#[allow(clippy::enum_variant_names)]
#[derive(Debug)]
pub(crate) enum ConnectionPlugin {
    #[cfg(feature = "aws-secrets-manager")]
    AwsSecretsManagerPlugin(AwsSecretsManagerPlugin),
    DefaultConnectionPlugin(DefaultConnectionPlugin),
    FailoverPlugin(FailoverPlugin),
    GdbFailoverPlugin(GdbFailoverPlugin),
    /// Both SAML codes (`federated_auth` and `okta`) resolve to this one plugin;
    /// the Identity Provider is a field on it.
    #[cfg(any(feature = "federated-auth", feature = "okta"))]
    SamlAuthPlugin(SamlAuthPlugin),
    #[cfg(feature = "iam")]
    IamAuthPlugin(IamAuthPlugin),
    InitialConnectionPlugin(InitialConnectionPlugin),
    BlueGreenPlugin(BlueGreenPlugin),
    ConnectionLifetimePlugin(ConnectionLifetimePlugin),
    SqlParserPlugin(SqlParserPlugin),
    // Boxed because the resolved encryption config is large relative to the
    // other variants; this keeps the enum compact.
    #[cfg(feature = "kms")]
    KmsEncryptionPlugin(Box<KmsEncryptionPlugin>),
    AutoReadWriteSplittingPlugin(AutoReadWriteSplittingPlugin),
}

/// Whether the IAM authentication plugin is present in this chain.
///
/// Reports false when the `iam` feature is disabled, since the variant does not
/// exist then. Callers therefore need no conditional compilation of their own.
pub(crate) fn chain_has_iam_auth(plugins: &[ConnectionPlugin]) -> bool {
    #[cfg(feature = "iam")]
    {
        plugins
            .iter()
            .any(|p| matches!(p, ConnectionPlugin::IamAuthPlugin(_)))
    }
    #[cfg(not(feature = "iam"))]
    {
        let _ = plugins;
        false
    }
}

/// Whether the blue/green plugin is present in this chain.
///
/// The variant is not feature-gated, so this needs no conditional compilation.
pub(crate) fn chain_has_blue_green(plugins: &[ConnectionPlugin]) -> bool {
    plugins
        .iter()
        .any(|p| matches!(p, ConnectionPlugin::BlueGreenPlugin(_)))
}

// Used when determining which plugin to skip. We don't need the full plugin.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub(crate) enum PluginType {
    #[cfg(feature = "aws-secrets-manager")]
    SecretsManager,
    Default,
    Failover,
    GdbFailover,
    InitialConnection,
    #[cfg(feature = "iam")]
    IamAuth,
    #[cfg(any(feature = "federated-auth", feature = "okta"))]
    SamlAuth,
    BlueGreen,
    ConnectionLifetime,
    SqlParser,
    #[cfg(feature = "kms")]
    KmsEncryption,
    AutoReadWriteSplittingPlugin,
}

impl ConnectionPlugin {
    /// Canonical plugin codes. These are the single source of truth for the
    /// string codes, shared by the registry, weight map, and `plugin_code()`.
    pub const INITIAL_CONNECTION_CODE: &'static str = "initial_connection";
    pub const FAILOVER_CODE: &'static str = "failover";
    pub const GDB_FAILOVER_CODE: &'static str = "gdb_failover";
    pub const BLUE_GREEN_CODE: &'static str = "bg";
    pub const CONNECTION_LIFETIME_CODE: &'static str = "connection_lifetime";
    // The codes below stay ungated even though a Cargo feature can leave their
    // plugin out of the build. The registry registers every code, so a code whose
    // feature is off resolves to a factory that names the feature to enable rather
    // than being reported as unknown. The weight map keeps them for the same reason.
    pub const IAM_CODE: &'static str = "iam";
    pub const AWS_SECRETS_MANAGER_CODE: &'static str = "aws_secrets_manager";
    pub const KMS_ENCRYPTION_CODE: &'static str = "kms_encryption";
    pub const FEDERATED_AUTH_CODE: &'static str = "federated_auth";
    pub const OKTA_CODE: &'static str = "okta";

    /// Method names this plugin subscribes to. Use `"*"` to subscribe to all methods.
    pub(crate) fn subscribed_methods(&self) -> &HashSet<&'static str> {
        delegate!(self, subscribed_methods)
    }

    pub(crate) fn plugin_type(&self) -> PluginType {
        match self {
            #[cfg(feature = "aws-secrets-manager")]
            ConnectionPlugin::AwsSecretsManagerPlugin(_) => PluginType::SecretsManager,
            ConnectionPlugin::DefaultConnectionPlugin(_) => PluginType::Default,
            ConnectionPlugin::FailoverPlugin(_) => PluginType::Failover,
            ConnectionPlugin::GdbFailoverPlugin(_) => PluginType::GdbFailover,
            ConnectionPlugin::InitialConnectionPlugin(_) => PluginType::InitialConnection,
            #[cfg(feature = "iam")]
            ConnectionPlugin::IamAuthPlugin(_) => PluginType::IamAuth,
            #[cfg(any(feature = "federated-auth", feature = "okta"))]
            ConnectionPlugin::SamlAuthPlugin(_) => PluginType::SamlAuth,
            ConnectionPlugin::BlueGreenPlugin(_) => PluginType::BlueGreen,
            ConnectionPlugin::ConnectionLifetimePlugin(_) => PluginType::ConnectionLifetime,
            ConnectionPlugin::SqlParserPlugin(_) => PluginType::SqlParser,
            #[cfg(feature = "kms")]
            ConnectionPlugin::KmsEncryptionPlugin(_) => PluginType::KmsEncryption,
            ConnectionPlugin::AutoReadWriteSplittingPlugin(_) => {
                PluginType::AutoReadWriteSplittingPlugin
            }
        }
    }

    /// The canonical plugin code for this plugin, used to look up its sort
    /// weight when auto-sorting the chain. The terminal `DefaultConnectionPlugin`
    /// is appended after sorting and has no code.
    pub(crate) fn plugin_code(&self) -> Option<&'static str> {
        match self {
            #[cfg(feature = "aws-secrets-manager")]
            ConnectionPlugin::AwsSecretsManagerPlugin(_) => Some(Self::AWS_SECRETS_MANAGER_CODE),
            ConnectionPlugin::DefaultConnectionPlugin(_) => None,
            ConnectionPlugin::FailoverPlugin(_) => Some(Self::FAILOVER_CODE),
            ConnectionPlugin::GdbFailoverPlugin(_) => Some(Self::GDB_FAILOVER_CODE),
            #[cfg(feature = "iam")]
            ConnectionPlugin::IamAuthPlugin(_) => Some(Self::IAM_CODE),
            #[cfg(any(feature = "federated-auth", feature = "okta"))]
            ConnectionPlugin::SamlAuthPlugin(p) => Some(p.idp().plugin_code()),
            ConnectionPlugin::InitialConnectionPlugin(_) => Some(Self::INITIAL_CONNECTION_CODE),
            ConnectionPlugin::BlueGreenPlugin(_) => Some(Self::BLUE_GREEN_CODE),
            ConnectionPlugin::ConnectionLifetimePlugin(_) => Some(Self::CONNECTION_LIFETIME_CODE),
            ConnectionPlugin::SqlParserPlugin(_) => {
                Some(crate::plugins::sql_parser_plugin::SQL_PARSER_PLUGIN_CODE)
            }
            #[cfg(feature = "kms")]
            ConnectionPlugin::KmsEncryptionPlugin(_) => {
                Some(crate::plugins::kms_encryption::kms_encryption_plugin::KMS_ENCRYPTION_PLUGIN_CODE)
            }
            ConnectionPlugin::AutoReadWriteSplittingPlugin(_) => Some(
                crate::plugins::read_write_splitting::auto_rw_plugin::AUTO_READ_WRITE_SPLITTING_CODE,
            ),
        }
    }

    /// Open pipeline: create a new connection (ClientWrapper) to the given host.
    /// Default: delegate to the next plugin via `open_func`.
    pub(crate) async fn open<D, P>(
        &self,
        plugins: &[ConnectionPlugin],
        host_spec: &HostSpec,
        ctx: &PipelineContext<'_, D, P>,
        is_initial_connection: bool,
        open_func: &OpenFunc<'_, D>,
    ) -> Result<D::Wrapper, Error>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        delegate_async!(
            self,
            open,
            plugins,
            host_spec,
            ctx,
            is_initial_connection,
            open_func
        )
    }

    /// Execute pipeline: run an operation on the existing connection.
    /// Takes owned wrapper and owned next-function, and returns the wrapper
    /// alongside the result. See [`ExecuteOutput`] for when the wrapper is absent.
    /// Default: delegate to the next plugin via `execute_func`.
    pub(crate) async fn execute<'a, D, P>(
        &'a self,
        plugins: &[ConnectionPlugin],
        wrapper: D::Wrapper,
        method: &DBMethod,
        ctx: &PipelineContext<'_, D, P>,
        execute_func: ExecuteFunc<'a, D>,
    ) -> ExecuteOutput<D>
    where
        D: DriverDialect + 'static,
        D::Wrapper: 'a,
        P: ConnectionStringParser + 'static,
    {
        delegate_async!(self, execute, plugins, wrapper, method, ctx, execute_func)
    }

    pub(crate) async fn force_open<D, P>(
        &self,
        plugins: &[ConnectionPlugin],
        host_spec: &HostSpec,
        ctx: &PipelineContext<'_, D, P>,
        is_initial_connection: bool,
        force_open_func: &OpenFunc<'_, D>,
    ) -> Result<D::Wrapper, Error>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        delegate_async!(
            self,
            force_open,
            plugins,
            host_spec,
            ctx,
            is_initial_connection,
            force_open_func
        )
    }

    pub(crate) fn accepts_strategy<D, P>(
        &self,
        role: Option<&HostRole>,
        strategy: &str,
        ctx: &PipelineContext<'_, D, P>,
    ) -> bool
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        delegate!(self, accepts_strategy, role, strategy, ctx)
    }

    pub(crate) fn get_host_spec_by_strategy_from_hosts<D, P>(
        &self,
        hosts: &[HostSpec],
        role: Option<&HostRole>,
        strategy: &str,
        ctx: &PipelineContext<'_, D, P>,
    ) -> Result<HostSpec, Error>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        delegate!(
            self,
            get_host_spec_by_strategy_from_hosts,
            hosts,
            role,
            strategy,
            ctx
        )
    }

    #[allow(dead_code)]
    pub(crate) fn notify_connection_changed(
        &self,
        changes: EnumSet<NodeChangeOptions>,
    ) -> OldConnectionSuggestedAction {
        delegate!(self, notify_connection_changed, changes)
    }

    pub(crate) fn notify_node_list_changed(
        &self,
        changes: &HashMap<String, EnumSet<NodeChangeOptions>>,
    ) {
        delegate!(self, notify_node_list_changed, changes)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn default_plugin() -> ConnectionPlugin {
        ConnectionPlugin::DefaultConnectionPlugin(DefaultConnectionPlugin::new())
    }

    #[test]
    fn an_empty_chain_has_no_iam_auth() {
        assert!(!chain_has_iam_auth(&[]));
    }

    #[test]
    fn a_chain_without_the_iam_plugin_reports_false() {
        assert!(!chain_has_iam_auth(&[default_plugin()]));
    }

    // With the `iam` feature off the variant does not exist, so the predicate has
    // nothing to find and the two cases above are the whole of its behaviour.
    #[cfg(feature = "iam")]
    #[test]
    fn a_chain_containing_the_iam_plugin_reports_true() {
        let chain = vec![
            default_plugin(),
            ConnectionPlugin::IamAuthPlugin(IamAuthPlugin::new()),
        ];
        assert!(chain_has_iam_auth(&chain));
    }
}
