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

//! Initial connection handler seam — verifies the role of the initial connection.
//!
//! Per the design decision, the read/write splitting plugin verifies the initial
//! connection's role itself rather than relying on the initial-connection plugin. The
//! `auto` variant uses [`VerifyRoleOnConnect`], configured from
//! `verifyInitialConnectionRole`: on the initial connection it probes the opened
//! connection's actual role and, if it disagrees with the role the topology attributed
//! to the host, corrects the role recorded for the connection so routing decisions are
//! made against the truth.

use crate::connection_props::ConnectionStringParser;
use crate::driver_dialect::DriverDialect;
use crate::errors::plugin_error::PluginError;
use crate::host_info::{HostRole, HostSpec};
use crate::pipeline_context::PipelineContext;
use crate::plugins::OpenFunc;
use crate::plugins::connection_plugin::ConnectionPlugin;

/// Internal contract every initial-connection-handler variant implements. Not part of
/// the public API: the enum [`InitialConnectionHandlerSeam`] is the dispatch surface
/// (mirrors the private `Strategy` trait behind `HostSelector`).
///
/// Handles the initial connection: optionally verifies its role against the database.
pub(crate) trait InitialConnectionHandler {
    /// Open-pipeline hook. Validates the host role / reader strategy, opens the
    /// connection via `open_func`, and on the initial connection (when
    /// [`verifies_role`](Self::verifies_role) is set) verifies and corrects the
    /// connection's role against the database. See
    /// [`InitialConnectionHandlerSeam::on_connect`] for the full contract.
    #[allow(async_fn_in_trait)]
    async fn on_connect<D, P>(
        &self,
        plugins: &[ConnectionPlugin],
        host_spec: &HostSpec,
        ctx: &PipelineContext<'_, D, P>,
        is_initial_connection: bool,
        open_func: &OpenFunc<'_, D>,
    ) -> Result<D::Wrapper, PluginError>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static;

    /// Whether role verification is enabled.
    fn verifies_role(&self) -> bool;

    /// The reader-selection strategy carried for use during initial-connection
    /// handling (so a verified reader can be chosen consistently with later routing).
    fn reader_strategy(&self) -> &str;
}

/// Enum-dispatched initial-connection handler.
///
/// Enum dispatch (rather than `Box<dyn InitialConnectionHandler>`) matches the house
/// pattern used by `HostSelector` and `ConnectionPlugin`. Dispatch is via inherent
/// methods; the trait is only an internal contract the variants satisfy.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InitialConnectionHandlerSeam {
    VerifyRole(VerifyRoleOnConnect),
}

impl InitialConnectionHandlerSeam {
    /// Validate the host role / reader strategy, open the connection, and on the initial
    /// connection with verification enabled, verify its role against the database.
    ///
    /// Steps, mirroring the JDBC `VerifyRoleOnConnect.onConnect`:
    /// 1. **Strategy guard (always):** before opening and regardless of `verify_role`, a
    ///    host with an unknown role or a reader strategy the chain does not
    ///    [`accept`](crate::connection_plugin_service::PluginService::accepts_strategy) is
    ///    rejected with a configuration error — the strategy could not pick a reader
    ///    later, so fail fast.
    /// 2. Open the connection through `open_func`.
    /// 3. **Verify (initial connection, when enabled):** probe the actual role via the
    ///    dialect's host-role query
    ///    ([`get_host_role`](crate::connection_plugin_service::PluginService::get_host_role)).
    ///    On a topology-backed host list a probe failure or an unknown role is fatal (the
    ///    connection is unusable for routing); on a static host list it is tolerated and
    ///    the declared role is kept. On a role mismatch the handler records a corrected
    ///    host spec (same host, probed role) via
    ///    [`set_routed_host_spec`](crate::connection_plugin_service::PluginService::set_routed_host_spec)
    ///    so the connection registers with its true role. It does not re-route to a
    ///    different host — it owns *knowing* the role, not endpoint substitution.
    pub async fn on_connect<D, P>(
        &self,
        plugins: &[ConnectionPlugin],
        host_spec: &HostSpec,
        ctx: &PipelineContext<'_, D, P>,
        is_initial_connection: bool,
        open_func: &OpenFunc<'_, D>,
    ) -> Result<D::Wrapper, PluginError>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        match self {
            Self::VerifyRole(s) => {
                s.on_connect(plugins, host_spec, ctx, is_initial_connection, open_func)
                    .await
            }
        }
    }

    /// Whether role verification is enabled.
    pub fn verifies_role(&self) -> bool {
        match self {
            Self::VerifyRole(s) => s.verifies_role(),
        }
    }

    /// The reader-selection strategy carried for initial-connection handling.
    pub fn reader_strategy(&self) -> &str {
        match self {
            Self::VerifyRole(s) => s.reader_strategy(),
        }
    }
}

/// Verifies the initial connection's role by querying the database. Owns its own
/// verification independent of the initial-connection plugin.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifyRoleOnConnect {
    reader_strategy: String,
    verify_role: bool,
}

impl VerifyRoleOnConnect {
    pub fn new(reader_strategy: impl Into<String>, verify_role: bool) -> Self {
        Self {
            reader_strategy: reader_strategy.into(),
            verify_role,
        }
    }
}

impl InitialConnectionHandler for VerifyRoleOnConnect {
    async fn on_connect<D, P>(
        &self,
        plugins: &[ConnectionPlugin],
        host_spec: &HostSpec,
        ctx: &PipelineContext<'_, D, P>,
        is_initial_connection: bool,
        open_func: &OpenFunc<'_, D>,
    ) -> Result<D::Wrapper, PluginError>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        // Strategy-acceptance guard (JDBC `onConnect` first step), run unconditionally —
        // before opening and regardless of `verify_role`. A host whose role is unknown
        // cannot be matched to a reader-selection strategy, and a strategy the chain does
        // not accept cannot be used to pick a reader later; either way fail fast rather
        // than discover it during a read switch. `HostRole::Unknown` is the analog of
        // JDBC's null role.
        if host_spec.role == HostRole::Unknown
            || !ctx.plugin_service.accepts_strategy(
                plugins,
                Some(&host_spec.role),
                &self.reader_strategy,
                ctx,
            )
        {
            return Err(PluginError::configuration(format!(
                "The host selector strategy '{}' is not supported for host {}:{} with role {:?}.",
                self.reader_strategy, host_spec.host, host_spec.port, host_spec.role
            )));
        }

        // Open the connection.
        let mut wrapper = open_func(host_spec).await?;

        // Role verification applies only to the initial connection, and only when
        // enabled. A later switch resolves its target host from topology, so its role is
        // already known and needs no probe.
        if !is_initial_connection || !self.verify_role {
            return Ok(wrapper);
        }

        // Whether the host list is static (connection-string-derived) rather than
        // topology-backed. A topology provider re-reads roles from the database, so a
        // role it cannot measure means the connection is unusable for routing and the
        // attempt fails; a static list carries a declared role, so a probe that cannot
        // confirm it is tolerated and the declared role is kept (JDBC's distinction).
        //
        // NOTE: `is_static_host_list_provider()` is currently a stub that always returns
        // `false`, so only the strict (topology) branch is live today. The static-list
        // handling is wired for parity and becomes reachable once that stub is
        // implemented.
        let static_host_list = ctx.plugin_service.is_static_host_list_provider();

        // Probe the opened connection's actual role via the dialect's host-role query.
        let probed = {
            let mut executor = ctx.driver_dialect.query_executor(&mut wrapper);
            ctx.plugin_service.get_host_role(&mut executor).await
        };

        let actual_role = match probed {
            Ok(role) => role,
            Err(error) => {
                if static_host_list {
                    // Static list: keep the connection with its declared role.
                    log::warn!(
                        "[RwSplit] on_connect() - could not verify role of {}:{} on a static \
                         host list: {error}; keeping the declared role {:?}",
                        host_spec.host,
                        host_spec.port,
                        host_spec.role
                    );
                    return Ok(wrapper);
                }
                // Topology provider: a role that cannot be measured is fatal.
                return Err(error);
            }
        };

        if actual_role == HostRole::Unknown {
            if static_host_list {
                log::warn!(
                    "[RwSplit] on_connect() - {}:{} reported an unknown role on a static host \
                     list; keeping the declared role {:?}",
                    host_spec.host,
                    host_spec.port,
                    host_spec.role
                );
                return Ok(wrapper);
            }
            return Err(PluginError::configuration(format!(
                "Could not verify the role of the initial connection to {}:{}.",
                host_spec.host, host_spec.port
            )));
        }

        if actual_role == host_spec.role {
            // Role matches the attribution: nothing to correct. Record the routed host so
            // registration uses it consistently.
            ctx.plugin_service
                .set_routed_host_spec(Some(host_spec.clone()));
            return Ok(wrapper);
        }

        // Mismatch: the server reports a different role than the attribution. Correct the
        // role recorded for this connection so routing is made against the truth.
        // Registration (in the service container) reads this routed host spec; we do not
        // re-route to another host.
        log::debug!(
            "[RwSplit] on_connect() - {}:{} reported role {actual_role:?}, correcting from {:?}",
            host_spec.host,
            host_spec.port,
            host_spec.role
        );
        let mut corrected = host_spec.clone();
        corrected.role = actual_role;
        ctx.plugin_service.set_routed_host_spec(Some(corrected));

        Ok(wrapper)
    }

    fn verifies_role(&self) -> bool {
        self.verify_role
    }

    fn reader_strategy(&self) -> &str {
        &self.reader_strategy
    }
}
