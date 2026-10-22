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

//! `AutoReadWriteSplittingPlugin` — SQL-routed, topology-aware read/write splitting.
//!
//! Routes reads to a reader and writes to the writer based on SQL analysis produced by
//! the `sqlParser` plugin (which must be ordered ahead of it). Built on the shared
//! [`RwSplitEngine`] with the `auto` seam bundle.
//!
//! Stage 0/1 scope: this is a **pass-through** that constructs the engine and declares
//! its subscription set. `open` builds the engine's seam bundle from the connection's
//! properties and then delegates; `execute` makes no routing decisions yet.
//! Routing (Stage 3+), switching (Stage 5), and caching (Stage 6) are added in later
//! stages. Keeping the skeleton inert here makes each behavioral stage independently
//! reviewable.

use std::collections::HashSet;

use async_trait::async_trait;

use crate::connection_props::ConnectionStringParser;
use crate::db_method::DBMethod;
use crate::driver_dialect::DriverDialect;
use crate::errors::plugin_error::PluginError;
use crate::host_info::HostSpec;
use crate::pipeline_context::PipelineContext;
use crate::plugins::OpenFunc;
use crate::plugins::connection_plugin::{
    ConnectionPlugin as ConnectionPluginEnum, ExecuteFunc, ExecuteOutput,
};
use crate::plugins::connection_plugin_trait::ConnectionPlugin as ConnectionPluginTrait;

use super::engine::{RwSplitEngine, subscribed_method_names};

/// Plugin code for the automatic read/write splitting plugin.
pub const AUTO_READ_WRITE_SPLITTING_CODE: &str = "autoReadWriteSplitting";

/// Automatic (SQL-routed, topology-aware) read/write splitting plugin.
///
/// `Debug`/`PartialEq`/`Eq` are derived (the `ConnectionPlugin` enum requires them on
/// every variant). Enum-dispatched seams make the engine comparable, so no hand-written
/// impls are needed; equality compares the configured seam bundle (the engine's runtime
/// routing state is ignored — see [`RwSplitEngine`]).
///
/// The engine is held inline; it boxes its large seam bundle itself.
#[derive(Debug, PartialEq, Eq)]
pub struct AutoReadWriteSplittingPlugin {
    subscribed_methods: HashSet<&'static str>,
    engine: RwSplitEngine,
}

impl Default for AutoReadWriteSplittingPlugin {
    fn default() -> Self {
        Self::new()
    }
}

impl AutoReadWriteSplittingPlugin {
    /// Build the plugin with an `auto` engine.
    ///
    /// Prop-free so it matches the plugin-registry factory signature. The engine builds
    /// its seam bundle from the connection's properties (`PipelineContext::props`) on
    /// the first call.
    pub fn new() -> Self {
        Self {
            subscribed_methods: subscribed_method_names(),
            engine: RwSplitEngine::auto(),
        }
    }

    /// The shared orchestration engine. Exposed for later stages and tests.
    #[cfg_attr(
        not(test),
        expect(dead_code, reason = "used by tests now and by later stages")
    )]
    pub(crate) fn engine(&self) -> &RwSplitEngine {
        &self.engine
    }

    /// The host `execute` should switch to on this call, if any.
    ///
    /// Stage 2 has no routing logic, so this is always `None` in a normal build and is
    /// driven only by the engine's test-only forced-switch hook under `#[cfg(test)]`.
    /// Stage 3 replaces this with the routing-signal decision.
    fn pending_switch_target(&self) -> Option<crate::host_info::HostSpec> {
        #[cfg(test)]
        {
            self.engine.take_forced_switch_target()
        }
        #[cfg(not(test))]
        {
            None
        }
    }
}

#[async_trait]
impl ConnectionPluginTrait for AutoReadWriteSplittingPlugin {
    fn subscribed_methods(&self) -> &HashSet<&'static str> {
        &self.subscribed_methods
    }

    /// Build the engine's seam bundle from this connection's properties, then open
    /// through the rest of the chain. The initial connection always comes through here,
    /// so the bundle exists before any statement runs.
    ///
    // TODO(Stage 7): verify the initial connection's role with the bundle's
    //   `initial_connection_handler`.
    async fn open<D, P>(
        &self,
        _plugins: &[ConnectionPluginEnum],
        host_spec: &HostSpec,
        ctx: &PipelineContext<'_, D, P>,
        _is_initial_connection: bool,
        open_func: &OpenFunc<'_, D>,
    ) -> Result<D::Wrapper, PluginError>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        self.engine.helpers_for(ctx);
        open_func(host_spec).await
    }

    /// Stages 2-4 scope. Stage 3 resolves the target role from the parsed SQL analysis
    /// (`ctx.sql_context()`, produced by the `sqlParser` plugin); Stage 4 resolves that
    /// role to a concrete target host via the reader/writer resolvers. Both are **logged**
    /// — no switch is driven by the decision yet. The connection-swap *mechanism*
    /// (Stage 2) is still exercised only by the test-only forced-switch hook. Stage 5
    /// connects the two: the resolved host drives the switch, replacing the forced hook.
    ///
    // TODO(Stage 5): act on the resolved host — gated by the switch gate and preceded by
    //   the topology refresh — and remove the forced-target hook.
    // TODO(Stage 6): override `notify_connection_changed` for sticky-cache lifecycle.
    async fn execute<'a, D, P>(
        &'a self,
        plugins: &[ConnectionPluginEnum],
        wrapper: D::Wrapper,
        method: &DBMethod,
        ctx: &PipelineContext<'_, D, P>,
        execute_func: ExecuteFunc<'a, D>,
    ) -> ExecuteOutput<D>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
        D::Wrapper: 'a,
    {
        // Stage 3: compute the routing decision from the parsed SQL.
        // Stage 4: resolve it to a concrete target host. Both are logged; neither drives
        // a switch yet (Stage 5 wires that). The engine builds its bundle here if this
        // connection did not pass through this plugin's `open`.
        let target_role = self.engine.resolve_target_role(ctx);
        let target_host = self.engine.resolve_target_host(target_role, ctx);
        log::debug!(
            "[AutoRwSplit] execute() method=\"{}\" routing decision = {:?}, target host = {:?}",
            method.name(),
            target_role,
            target_host
                .as_ref()
                .map(|h| format!("{}:{}", h.host, h.port))
        );

        let mut current = Some(wrapper);
        if let Some(target) = self.pending_switch_target()
            && let Err(error) = self
                .engine
                .switch_connection(plugins, &mut current, &target, ctx)
                .await
        {
            // Could not open the target; keep running on the current connection.
            log::debug!("[AutoRwSplit] switch skipped, open failed: {error}");
        }

        let wrapper = current.expect("a connection switch always leaves a connection in place");
        execute_func(wrapper).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn new_subscribes_to_lifecycle_and_execute_methods() {
        let plugin = AutoReadWriteSplittingPlugin::new();
        let methods = plugin.subscribed_methods();
        // Lifecycle hooks.
        assert!(methods.contains(crate::db_method::OPEN));
        assert!(methods.contains(crate::db_method::NOTIFY_CONNECTION_CHANGED));
        // A representative execute-family method.
        assert!(methods.contains(crate::db_method::EXECUTE));
        // It must NOT subscribe to all methods (unlike the failover stub).
        assert!(!methods.contains(crate::db_method::ALL));
    }

    #[test]
    fn new_builds_auto_engine_with_default_state() {
        let plugin = AutoReadWriteSplittingPlugin::new();
        // Fresh engine: not splitting, no sticky hosts.
        plugin.engine().with_state(|state| {
            assert!(!state.is_in_read_write_split());
            assert!(state.writer_host().is_none());
            assert!(state.reader_host().is_none());
        });
    }

    #[test]
    fn freshly_built_plugins_compare_equal() {
        let a = AutoReadWriteSplittingPlugin::new();
        let b = AutoReadWriteSplittingPlugin::new();
        assert_eq!(a, b);
    }

    // ─── Stage 2: connection-swap mechanism ──────────────────────────────────

    use crate::host_info::HostRole;
    use crate::plugins::connection_plugin::ConnectionPlugin;
    use crate::plugins::default_connection_plugin::DefaultConnectionPlugin;
    use crate::tests::mock::{MockWrapper, ScriptedDialect};
    use crate::tests::plugin_env::{PluginEnv, host};
    use crate::{ClientWrapper, db_method};
    use std::future::Future;
    use std::pin::Pin;
    const TAG_OLD: &[u8] = b"old-connection";

    /// A [`PluginEnv`] whose chain is the Auto plugin plus the terminal.
    struct Env(PluginEnv);

    impl std::ops::Deref for Env {
        type Target = PluginEnv;
        fn deref(&self) -> &PluginEnv {
            &self.0
        }
    }

    impl std::ops::DerefMut for Env {
        fn deref_mut(&mut self) -> &mut PluginEnv {
            &mut self.0
        }
    }

    impl Env {
        /// The dialect is pinned (`aurora-pg`), so opening a connection runs no dialect
        /// detection queries.
        fn new() -> Self {
            let mut env = PluginEnv::new("writer.example.com", []);
            env.plugins = vec![
                ConnectionPlugin::AutoReadWriteSplittingPlugin(AutoReadWriteSplittingPlugin::new()),
                ConnectionPlugin::DefaultConnectionPlugin(DefaultConnectionPlugin::new()),
            ];
            Self(env)
        }

        /// Install a topology (host list) on the service.
        fn with_topology(self, hosts: Vec<HostSpec>) -> Self {
            self.holder.set_hosts(hosts);
            self
        }

        /// The Auto plugin instance living in the chain.
        fn auto_plugin(&self) -> &AutoReadWriteSplittingPlugin {
            match &self.plugins[0] {
                ConnectionPlugin::AutoReadWriteSplittingPlugin(p) => p,
                _ => unreachable!("plugins[0] is the Auto plugin"),
            }
        }

        /// Seed the service with a tagged initial ("old") connection on the writer, so a
        /// later switch can be observed replacing it.
        async fn seed_old_connection(&self) {
            let mut old = crate::tests::mock::MockWrapper::new();
            old.inner_mut().extend_from_slice(TAG_OLD);
            self.holder
                .set_initial_connection(
                    &self.plugins,
                    old,
                    host("writer.example.com", HostRole::Writer),
                    None,
                )
                .await;
        }

        /// The identity tag of the current connection, read via the wrapper's inner bytes.
        fn current_tag(&self) -> Vec<u8> {
            self.holder
                .with_client_wrapper_mut(|w| w.inner_mut().clone())
                .expect("a current connection is present")
        }
    }

    /// Driving `run_execute` while a switch is forced must leave the NEWLY opened
    /// connection current (not the old one), with `current_host` updated and the split
    /// flag set: the target is opened through the chain and replaces the wrapper the
    /// pipeline carries, which the pipeline then stores back.
    #[tokio::test]
    async fn forced_switch_makes_the_new_connection_current() {
        let env = Env::new();
        env.seed_old_connection().await;

        // Sanity: the old, tagged connection is current and we are not yet splitting.
        assert_eq!(env.current_tag(), TAG_OLD);
        assert_eq!(
            env.holder.current_host().unwrap().host,
            "writer.example.com"
        );
        assert!(
            !env.auto_plugin()
                .engine()
                .with_state(|s| s.is_in_read_write_split())
        );

        // Force the next execute to switch to a reader.
        env.auto_plugin()
            .engine()
            .force_switch_to(host("reader.example.com", HostRole::Reader));

        let ctx = env.ctx();
        let method = DBMethod::new(db_method::EXECUTE, false, false, false, false);
        let result: Result<u8, PluginError> =
            crate::plugin_manager::run_execute(&env.plugins, &ctx, &method, |w| async move {
                // The user operation just returns a sentinel; it runs on whatever
                // connection the chain made current.
                (w, Ok(7u8))
            })
            .await;

        assert_eq!(result.unwrap(), 7);

        // The freshly opened connection is now current: its tag is NOT the old one
        // (create_client_wrapper produces an untagged wrapper), and the host switched.
        assert_ne!(
            env.current_tag(),
            TAG_OLD,
            "the old connection must have been replaced by the newly opened one"
        );
        assert_eq!(
            env.holder.current_host().unwrap().host,
            "reader.example.com",
            "current host must be the switch target"
        );
        assert!(
            env.auto_plugin()
                .engine()
                .with_state(|s| s.is_in_read_write_split()),
            "the split flag must be set after a switch"
        );
    }

    /// The engine's seam bundle comes from the connection's properties, read on the first
    /// `open`, not from defaults fixed at construction.
    #[tokio::test]
    async fn open_builds_the_seam_bundle_from_the_connection_properties() {
        let mut env = Env::new();
        env.props.set(
            "readerHostSelectorStrategy",
            crate::host_selector::STRATEGY_ROUND_ROBIN,
        );
        assert!(env.auto_plugin().engine().helpers().is_none());

        let ctx = env.ctx();
        let terminal: Box<OpenFunc<'static, ScriptedDialect>> = Box::new(|_host: &HostSpec| {
            Box::pin(async { Ok(MockWrapper::new()) })
                as Pin<Box<dyn Future<Output = Result<MockWrapper, PluginError>> + Send>>
        });
        env.auto_plugin()
            .open(
                &env.plugins,
                &host("writer.example.com", HostRole::Writer),
                &ctx,
                true,
                &*terminal,
            )
            .await
            .expect("open succeeds");

        let helpers = env.auto_plugin().engine().helpers().expect("built on open");
        assert_eq!(
            helpers.initial_connection_handler.reader_strategy(),
            crate::host_selector::STRATEGY_ROUND_ROBIN
        );
    }

    /// With no forced switch, `execute` is a pure pass-through: the original connection
    /// stays current and no split is flagged.
    #[tokio::test]
    async fn without_a_forced_switch_execute_passes_through() {
        let env = Env::new();
        env.seed_old_connection().await;

        let ctx = env.ctx();
        let method = DBMethod::new(db_method::EXECUTE, false, false, false, false);
        let result: Result<u8, PluginError> =
            crate::plugin_manager::run_execute(&env.plugins, &ctx, &method, |w| async move {
                (w, Ok(9u8))
            })
            .await;

        assert_eq!(result.unwrap(), 9);
        assert_eq!(
            env.current_tag(),
            TAG_OLD,
            "the original connection must remain current"
        );
        assert_eq!(
            env.holder.current_host().unwrap().host,
            "writer.example.com"
        );
        assert!(
            !env.auto_plugin()
                .engine()
                .with_state(|s| s.is_in_read_write_split())
        );
    }

    // ─── Stage 4: reader/writer host resolution ──────────────────────────────

    use crate::plugins::read_write_splitting::seams::TargetRole;

    fn multi_host_topology() -> Vec<HostSpec> {
        vec![
            host("writer.example.com", HostRole::Writer),
            host("reader-1.example.com", HostRole::Reader),
            host("reader-2.example.com", HostRole::Reader),
        ]
    }

    #[test]
    fn resolve_writer_role_returns_the_topology_writer() {
        let env = Env::new().with_topology(multi_host_topology());
        let ctx = env.ctx();
        let host = env
            .auto_plugin()
            .engine()
            .resolve_target_host(TargetRole::Writer, &ctx)
            .expect("a writer exists in the topology");
        assert_eq!(host.host, "writer.example.com");
        assert_eq!(host.role, HostRole::Writer);
    }

    #[test]
    fn resolve_reader_role_returns_a_reader() {
        let env = Env::new().with_topology(multi_host_topology());
        let ctx = env.ctx();
        let host = env
            .auto_plugin()
            .engine()
            .resolve_target_host(TargetRole::Reader, &ctx)
            .expect("a reader exists in the topology");
        assert_eq!(host.role, HostRole::Reader);
        assert!(host.host.starts_with("reader-"));
    }

    #[test]
    fn resolve_reader_role_falls_back_to_writer_when_no_readers() {
        // Single-host (writer-only) cluster: a read must fall back to the writer.
        let env = Env::new().with_topology(vec![host("writer.example.com", HostRole::Writer)]);
        let ctx = env.ctx();
        let host = env
            .auto_plugin()
            .engine()
            .resolve_target_host(TargetRole::Reader, &ctx)
            .expect("falls back to the writer");
        assert_eq!(host.host, "writer.example.com");
        assert_eq!(host.role, HostRole::Writer);
    }

    #[test]
    fn resolve_keep_and_no_decision_select_no_host() {
        let env = Env::new().with_topology(multi_host_topology());
        let ctx = env.ctx();
        let engine = env.auto_plugin().engine();
        assert!(engine.resolve_target_host(TargetRole::Keep, &ctx).is_none());
        assert!(
            engine
                .resolve_target_host(TargetRole::NoDecision, &ctx)
                .is_none()
        );
    }

    #[test]
    fn resolve_writer_role_with_empty_topology_returns_none() {
        let env = Env::new(); // no topology set
        let ctx = env.ctx();
        assert!(
            env.auto_plugin()
                .engine()
                .resolve_target_host(TargetRole::Writer, &ctx)
                .is_none()
        );
    }
}
