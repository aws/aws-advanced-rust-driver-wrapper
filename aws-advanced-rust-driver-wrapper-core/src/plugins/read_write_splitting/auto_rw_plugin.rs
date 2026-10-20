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
//! its subscription set but relies on the trait's default `open`/`execute`
//! implementations — it makes no routing decisions and switches no connections yet.
//! Routing (Stage 3+), switching (Stage 5), and caching (Stage 6) are added in later
//! stages. Keeping the skeleton inert here makes each behavioral stage independently
//! reviewable.

use std::collections::HashSet;

use async_trait::async_trait;

use crate::connection_props::ConnectionStringParser;
use crate::db_method::DBMethod;
use crate::driver_dialect::DriverDialect;
use crate::errors::plugin_error::PluginError;
use crate::pipeline_context::PipelineContext;
use crate::plugins::connection_plugin::{
    AnyResult, ConnectionPlugin as ConnectionPluginEnum, ExecuteFunc,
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
/// The engine is boxed so this plugin stays small as a `ConnectionPlugin` enum variant:
/// the nine-seam `RwSplitHelpers` bundle it carries is large, and keeping it inline
/// would bloat every enum value (clippy's `large_enum_variant`). Boxing moves that
/// weight to the heap; the enum variant becomes a pointer plus the method set.
#[derive(Debug, PartialEq, Eq)]
pub struct AutoReadWriteSplittingPlugin {
    subscribed_methods: HashSet<&'static str>,
    engine: Box<RwSplitEngine>,
}

impl Default for AutoReadWriteSplittingPlugin {
    fn default() -> Self {
        Self::new()
    }
}

impl AutoReadWriteSplittingPlugin {
    /// Build the plugin, assembling the `auto` engine.
    ///
    /// Prop-free so it matches the plugin-registry factory signature; configuration is
    /// read from the `PipelineContext` at call time in later stages.
    pub fn new() -> Self {
        Self {
            subscribed_methods: subscribed_method_names(),
            engine: Box::new(RwSplitEngine::auto()),
        }
    }

    /// The shared orchestration engine. Exposed for later stages and tests.
    pub fn engine(&self) -> &RwSplitEngine {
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

    /// Stage 2 scope: `execute` only exercises the connection-swap *mechanism*. In a
    /// normal build it is a pure pass-through (no routing logic exists yet). Under test,
    /// a forced-switch target on the engine drives a switch so the ownership handoff can
    /// be verified end-to-end through `run_execute`.
    ///
    // TODO(Stage 3): resolve the target role from the engine's routing signal and log
    //   the decision (no switch yet) — replacing the test-only forced-target hook.
    // TODO(Stage 5): open the target via the plugin chain (`connect`) rather than the
    //   dialect directly, gated by the switch gate and preceded by the topology refresh.
    // TODO(Stage 6): override `notify_connection_changed` for sticky-cache lifecycle.
    // TODO(Stage 7): override `open` to verify the initial connection's role.
    async fn execute<'a, D, P>(
        &'a self,
        _plugins: &[ConnectionPluginEnum],
        wrapper: D::Wrapper,
        method: &DBMethod,
        ctx: &PipelineContext<'_, D, P>,
        execute_func: ExecuteFunc<'a, D>,
    ) -> (D::Wrapper, Result<AnyResult, PluginError>)
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
        D::Wrapper: 'a,
    {
        if let Some(target) = self.pending_switch_target() {
            // Open the replacement connection. Stage 2 uses the dialect directly; Stage 5
            // replaces this with the plugin-chain `connect` (see engine TODOs).
            match ctx.driver_dialect.create_client_wrapper(&ctx.props()).await {
                Ok(new_wrapper) => {
                    let outcome =
                        self.engine
                            .switch_connection::<D, P>(wrapper, new_wrapper, &target, ctx);
                    // Returning `new_wrapper` is what makes it the current connection:
                    // `with_client_wrapper_async` stores back exactly what we return.
                    // `old_wrapper` is dropped here until Stage 6 adds sticky caching.
                    let _ = outcome.old_wrapper;
                    return execute_func(outcome.new_wrapper).await;
                }
                Err(error) => {
                    // Could not open the target; keep running on the current connection.
                    log::debug!("[AutoRwSplit] switch skipped, open failed: {error}");
                }
            }
        }

        let _ = method;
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
        assert!(methods.contains(crate::db_method::INIT_HOST_PROVIDER));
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

    use crate::connection_plugin_service::{PluginService, PluginServiceHolder};
    use crate::connection_provider::ConnectionProviderManager;
    use crate::core_services_container::CoreServicesContainer;
    use crate::driver_dialect::DatabaseFamily;
    use crate::host_info::{HostRole, HostSpec};
    use crate::plugins::connection_plugin::ConnectionPlugin;
    use crate::plugins::default_connection_plugin::DefaultConnectionPlugin;
    use crate::properties::Properties;
    use crate::tests::mock::{MockDialect, MockParser};
    use crate::{ClientWrapper, db_method};
    use std::sync::Arc;

    const TAG_OLD: &[u8] = b"old-connection";

    fn host(name: &str, role: HostRole) -> HostSpec {
        HostSpec::new(name.to_string(), name.to_string(), 5432, role, 0)
    }

    /// Owns everything a `PipelineContext` borrows for these tests.
    struct Env {
        holder: PluginServiceHolder<MockDialect>,
        dialect: MockDialect,
        parser: MockParser,
        core: Arc<CoreServicesContainer>,
        providers: ConnectionProviderManager<MockDialect>,
        plugins: Vec<ConnectionPlugin>,
        props: Properties,
    }

    impl Env {
        fn new() -> Self {
            let mut props = Properties::new();
            props.set("host", "writer.example.com");
            props.set("port", "5432");

            let service = PluginService::<MockDialect>::new(
                props.clone(),
                "mock://writer.example.com:5432".to_string(),
                DatabaseFamily::Postgres,
                None,
            )
            .unwrap();

            Self {
                holder: PluginServiceHolder::Full(service),
                dialect: MockDialect,
                parser: MockParser,
                core: Arc::new(CoreServicesContainer::new()),
                providers: ConnectionProviderManager::new(),
                // The Auto plugin plus a terminal; DefaultConnectionPlugin is the terminal.
                plugins: vec![
                    ConnectionPlugin::AutoReadWriteSplittingPlugin(
                        AutoReadWriteSplittingPlugin::new(),
                    ),
                    ConnectionPlugin::DefaultConnectionPlugin(DefaultConnectionPlugin::new()),
                ],
                props,
            }
        }

        fn ctx(&self) -> PipelineContext<'_, MockDialect, MockParser> {
            PipelineContext::new(
                self.props.clone(),
                &self.dialect,
                &self.parser,
                &self.holder,
                Arc::clone(&self.core),
                &self.providers,
                #[cfg(feature = "iam")]
                None,
            )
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
        fn seed_old_connection(&self) {
            let mut old = crate::tests::mock::MockWrapper::new();
            old.inner_mut().extend_from_slice(TAG_OLD);
            // No existing connection → initial-connection branch installs it as current.
            let _ = self.holder.set_current_connection(
                &self.plugins,
                old,
                host("writer.example.com", HostRole::Writer),
                None,
            );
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
    /// flag set — proving the returned wrapper is what the pipeline stores back.
    #[tokio::test]
    async fn forced_switch_makes_the_new_connection_current() {
        let env = Env::new();
        env.seed_old_connection();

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

    /// With no forced switch, `execute` is a pure pass-through: the original connection
    /// stays current and no split is flagged.
    #[tokio::test]
    async fn without_a_forced_switch_execute_passes_through() {
        let env = Env::new();
        env.seed_old_connection();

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
}
