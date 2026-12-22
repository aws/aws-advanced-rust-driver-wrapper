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
//! the `sql_parser` plugin (which must be ordered ahead of it). Built on the shared
//! `RwSplitEngine` with the `auto` seam bundle.
//!
//! The plugin forwards the `ConnectionPlugin` hooks to the engine, which holds the
//! routing, switching, and caching logic. `open` builds the engine's seam bundle from
//! the connection's properties and verifies the initial connection's role; `execute`
//! switches the connection when the call warrants it and then runs the statement.

use std::collections::HashSet;

use async_trait::async_trait;
use enumset::EnumSet;

use crate::connection_props::ConnectionStringParser;
use crate::db_method::DBMethod;
use crate::driver_dialect::DriverDialect;
use crate::errors::{Error, ErrorInfo};
use crate::host_info::HostSpec;
use crate::node_change_options::NodeChangeOptions;
use crate::old_connection_suggested_action::OldConnectionSuggestedAction;
use crate::pipeline_context::PipelineContext;
use crate::plugins::connection_plugin::{
    ConnectionPlugin as ConnectionPluginEnum, ExecuteFunc, ExecuteOutput, OpenFunc,
};
use crate::plugins::connection_plugin_trait::ConnectionPlugin as ConnectionPluginTrait;

use super::ALLOW_STATEMENT_RECREATION_ON_CONNECTION_SWITCH;
use super::engine::{RwSplitEngine, subscribed_method_names};

/// Plugin code for the automatic read/write splitting plugin.
pub const AUTO_READ_WRITE_SPLITTING_CODE: &str = "auto_read_write_splitting";

/// SQLSTATE `26000` (`invalid_sql_statement_name`): the statement does not exist on the
/// connection it was sent to. The same code the server answers with in that case.
const INVALID_SQL_STATEMENT_NAME: &str = "26000";

/// A call's prepared statement is not prepared on the connection the call runs on, and
/// `allow_statement_recreation_on_connection_switch` is off, so it is not prepared again.
#[derive(Debug, thiserror::Error)]
#[error(
    "the prepared statement is not prepared on the connection this call runs on, and \
     allow_statement_recreation_on_connection_switch is false"
)]
struct StatementNotPreparedOnConnection;

fn statement_not_prepared_on_connection() -> Error {
    Error::driver_with_info(
        StatementNotPreparedOnConnection,
        ErrorInfo {
            sql_state: Some(INVALID_SQL_STATEMENT_NAME.to_string()),
            error_code: None,
        },
    )
}

/// Automatic (SQL-routed, topology-aware) read/write splitting plugin.
///
/// `Debug`/`PartialEq`/`Eq` are derived (the `ConnectionPlugin` enum requires them on
/// every variant). Enum-dispatched seams make the engine comparable, so no hand-written
/// impls are needed; equality compares the configured seam bundle (the engine's runtime
/// routing state is ignored — see `RwSplitEngine`).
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

    /// The shared orchestration engine. Exposed for tests.
    #[cfg_attr(not(test), expect(dead_code, reason = "used by tests"))]
    pub(crate) fn engine(&self) -> &RwSplitEngine {
        &self.engine
    }
}

#[async_trait]
impl ConnectionPluginTrait for AutoReadWriteSplittingPlugin {
    fn subscribed_methods(&self) -> &HashSet<&'static str> {
        &self.subscribed_methods
    }

    /// Opens a connection and, on the initial connection with `verify_initial_connection_role`
    /// enabled, verifies the opened connection's actual role against the database,
    /// correcting the recorded role on a mismatch. All logic lives in
    /// `RwSplitEngine::verify_initial_connection`, which also builds the engine's seam
    /// bundle from this connection's properties; this hook just forwards. A later
    /// read/write switch needs no verification (its target host's role is known from
    /// topology), so only the initial connection is probed.
    async fn open<D, P>(
        &self,
        plugins: &[ConnectionPluginEnum],
        host_spec: &HostSpec,
        ctx: &PipelineContext<'_, D, P>,
        is_initial_connection: bool,
        open_func: &OpenFunc<'_, D>,
    ) -> Result<D::Wrapper, Error>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        log::debug!(
            "[AutoRwSplit] open() host={}:{} initial={is_initial_connection}",
            host_spec.host,
            host_spec.port
        );
        self.engine
            .verify_initial_connection(plugins, host_spec, ctx, is_initial_connection, open_func)
            .await
    }

    /// Routes the call: resolves the target role from the parsed SQL analysis
    /// (`ctx.sql_context()`, produced by the `sql_parser` plugin), resolves a target host,
    /// and, when a switch is warranted and the transaction gate allows it, switches the
    /// connection the pipeline is carrying to the target. All orchestration lives in
    /// `RwSplitEngine::perform_switch`; `execute` hands it the plugin chain and the
    /// in-flight wrapper, then runs the operation on whichever connection results.
    ///
    /// When a warranted switch fails fatally (a failed writer switch, or a fatal topology
    /// refresh), the operation is **not** run on the current connection: the error is
    /// returned instead. The current connection is still returned (never lost) so the pipeline
    /// keeps a live wrapper.
    ///
    /// When the call runs a prepared statement (the driver attached a
    /// [`StatementRebinder`](crate::StatementRebinder)), the plugin checks that the
    /// statement is prepared on the connection the operation will run on. This is
    /// checked on every such call, whether or not this call switched the connection,
    /// because another call may have moved it since the statement was prepared. If it
    /// is not, then with `allow_statement_recreation_on_connection_switch` on (the
    /// default) the statement is prepared again on that connection before the operation
    /// runs, and with it off the call fails with SQLSTATE `26000`. A failure to prepare
    /// the statement again is returned too. In both cases the operation does not run
    /// and the connection is returned.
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
        log::debug!("[AutoRwSplit] execute() method=\"{}\"", method.name());

        // Resolve and, if warranted, switch. A switch replaces `wrapper` in place, so the
        // operation runs on the new connection and the pipeline stores it back. The
        // engine builds its bundle here if this connection did not pass through this
        // plugin's `open`.
        let mut current = Some(wrapper);
        match self
            .engine
            .perform_switch(plugins, &mut current, method, ctx)
            .await
        {
            Ok(_switched) => {
                let mut wrapper =
                    current.expect("a connection switch always leaves a connection in place");
                // A prepared statement belongs to the connection it was prepared on. Make
                // sure the call's statement is prepared on the connection it now runs on,
                // whether or not this call switched: another call may have moved the
                // connection since. The property is read only when it is not.
                if let Some(rebinder) = ctx.statement_rebinder()
                    && !rebinder.is_bound_to(&wrapper)
                {
                    if !ALLOW_STATEMENT_RECREATION_ON_CONNECTION_SWITCH.get_bool(&ctx.props()) {
                        return (Some(wrapper), Err(statement_not_prepared_on_connection()));
                    }
                    log::debug!(
                        "[AutoRwSplit] execute() - the statement is not prepared on this \
                         connection; preparing it again"
                    );
                    if let Err(error) = rebinder.rebind(&mut wrapper).await {
                        return (Some(wrapper), Err(error));
                    }
                }
                execute_func(wrapper).await
            }
            // A warranted switch failed fatally. Do not run the statement on the current
            // connection; surface the error. The connection is returned unchanged so the
            // pipeline still has a live wrapper to store back.
            Err(error) => (current, Err(error)),
        }
    }

    /// Reacts to a connection change notified by the pipeline (e.g. a failover that
    /// promoted a reader to writer): delegates to the engine, which invalidates any
    /// parked connection whose host's new role no longer matches the cache slot it sits
    /// in, so a stale reader/writer is never reused after a role change.
    fn notify_connection_changed(
        &self,
        changes: EnumSet<NodeChangeOptions>,
    ) -> OldConnectionSuggestedAction {
        log::debug!("[AutoRwSplit] notify_connection_changed() changes={changes:?}");
        self.engine.handle_connection_changed(changes)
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
    fn freshly_built_plugins_compare_equal() {
        let a = AutoReadWriteSplittingPlugin::new();
        let b = AutoReadWriteSplittingPlugin::new();
        assert_eq!(a, b);
    }

    // ─── Connection-swap mechanism ───────────────────────────────────────────

    use crate::host_info::HostRole;
    use crate::plugins::connection_plugin::ConnectionPlugin;
    use crate::plugins::default_connection_plugin::DefaultConnectionPlugin;
    use crate::plugins::read_write_splitting::seams::{
        InitialConnectionHandlerSeam, VerifyRoleOnConnect,
    };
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
        /// The dialect is pinned (`aurora_pg`), so opening a connection runs no dialect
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
            self.seed_old(MockWrapper::new()).await;
        }

        /// Like [`seed_old_connection`](Self::seed_old_connection), but the connection
        /// reports an open transaction.
        async fn seed_old_connection_in_transaction(&self) {
            self.seed_old(MockWrapper::in_transaction()).await;
        }

        async fn seed_old(&self, old: MockWrapper) {
            self.seed_old_on(old, host("writer.example.com", HostRole::Writer))
                .await;
        }

        /// Seed a tagged initial ("old") connection on `current_host`.
        async fn seed_old_on(&self, mut old: MockWrapper, current_host: HostSpec) {
            old.inner_mut().extend_from_slice(TAG_OLD);
            self.holder
                .set_initial_connection(&self.plugins, old, current_host, None)
                .await;
        }

        /// The identity tag of the current connection, read via the wrapper's inner bytes.
        fn current_tag(&self) -> Vec<u8> {
            self.holder
                .with_client_wrapper_mut(|w| w.inner_mut().clone())
                .expect("a current connection is present")
        }
    }

    /// Force a read decision by planting a reader routing hint in the shared SqlContext
    /// (what the `sql_parser` plugin would produce for a read).
    fn plant_read_decision(ctx: &PipelineContext<'_, ScriptedDialect, MockParser>) {
        ctx.update_sql_context(|sql| sql.routing_hint = Some(RoutingHint::Reader));
    }

    fn exec_method() -> DBMethod {
        DBMethod::new(db_method::EXECUTE, false, false, false, false)
    }

    /// A read, with a reader available, switches to a newly opened reader: the target
    /// is opened through the chain and replaces the wrapper the pipeline carries, which
    /// the pipeline then stores back as current.
    #[tokio::test]
    async fn read_switches_to_a_reader() {
        let env = Env::new().with_topology(multi_host_topology());
        env.seed_old_connection().await;
        assert_eq!(env.current_tag(), TAG_OLD);

        let ctx = env.ctx();
        plant_read_decision(&ctx);
        let method = exec_method();
        let result: Result<u8, Error> =
            crate::plugin_manager::run_execute_chain(&env.plugins, &ctx, &method, |w| async move {
                (w, Ok(7u8))
            })
            .await;

        assert_eq!(result.unwrap(), 7);
        // The old (tagged) connection was replaced by a freshly opened one, and the
        // current host is now a reader.
        assert_ne!(
            env.current_tag(),
            TAG_OLD,
            "reader connection must be current"
        );
        assert_eq!(
            env.holder.current_host().unwrap().role,
            HostRole::Reader,
            "current host must be a reader"
        );
    }

    /// Preparing a read is routed too, so the statement is prepared on a reader.
    #[tokio::test]
    async fn prepare_of_a_read_switches_to_a_reader() {
        let env = Env::new().with_topology(multi_host_topology());
        env.seed_old_connection().await;

        let ctx = env.ctx();
        plant_read_decision(&ctx);
        let method = DBMethod::new(db_method::PREPARE, false, false, false, false);
        let result: Result<u8, Error> =
            crate::plugin_manager::run_execute_chain(&env.plugins, &ctx, &method, |w| async move {
                (w, Ok(3u8))
            })
            .await;

        assert_eq!(result.unwrap(), 3);
        assert_ne!(
            env.current_tag(),
            TAG_OLD,
            "reader connection must be current"
        );
        assert_eq!(
            env.holder.current_host().unwrap().role,
            HostRole::Reader,
            "current host must be a reader"
        );
    }

    /// Plant a plain, non-locking read in the shared SqlContext, with no routing hint.
    fn plant_plain_read(ctx: &PipelineContext<'_, ScriptedDialect, MockParser>) {
        ctx.update_sql_context(|sql| {
            sql.statement_types = Some(vec![crate::parser::statement_type::StatementType::Read]);
            sql.for_update = Some(false);
        });
    }

    /// Run a plain read on a connection seeded on a reader with autocommit off, with
    /// `assume_write_transaction` set to `assume`. Returns the host the read ran on.
    async fn plain_read_with_autocommit_off_on_a_reader(assume: &str) -> HostSpec {
        let mut env = Env::new();
        env.props.set("assume_write_transaction", assume);
        let env = env.with_topology(multi_host_topology());
        let mut old = MockWrapper::new();
        crate::client_wrapper::SessionStateMutable::session_values_mut(&mut old).auto_commit =
            Some(false);
        env.seed_old_on(old, host("reader-1.example.com", HostRole::Reader))
            .await;

        let ctx = env.ctx();
        plant_plain_read(&ctx);
        let method = exec_method();
        let result: Result<u8, Error> =
            crate::plugin_manager::run_execute_chain(&env.plugins, &ctx, &method, |w| async move {
                (w, Ok(2u8))
            })
            .await;
        assert_eq!(result.unwrap(), 2);
        env.holder.current_host().unwrap()
    }

    /// With `assume_write_transaction`, the read about to open a transaction (autocommit
    /// off) moves to the writer, so the transaction starts there.
    #[tokio::test]
    async fn assumed_write_transaction_moves_the_read_to_the_writer() {
        let host = plain_read_with_autocommit_off_on_a_reader("true").await;
        assert_eq!(host.role, HostRole::Writer);
    }

    /// Without the setting, the same read stays on the reader.
    #[tokio::test]
    async fn without_assume_write_transaction_the_read_stays_on_the_reader() {
        let host = plain_read_with_autocommit_off_on_a_reader("false").await;
        assert_eq!(host.host, "reader-1.example.com");
    }

    /// A read while in a transaction is pinned by the switch gate: no switch happens.
    #[tokio::test]
    async fn read_in_transaction_does_not_switch() {
        let env = Env::new().with_topology(multi_host_topology());
        env.seed_old_connection_in_transaction().await;

        let ctx = env.ctx();
        plant_read_decision(&ctx);
        let method = exec_method();
        let result: Result<u8, Error> =
            crate::plugin_manager::run_execute_chain(&env.plugins, &ctx, &method, |w| async move {
                (w, Ok(1u8))
            })
            .await;

        assert_eq!(result.unwrap(), 1);
        assert_eq!(
            env.current_tag(),
            TAG_OLD,
            "must stay on the current connection mid-transaction"
        );
        assert_eq!(
            env.holder.current_host().unwrap().host,
            "writer.example.com"
        );
    }

    /// A read on a writer-only cluster falls back to the writer: already on it, so no
    /// switch, and the original connection stays current.
    #[tokio::test]
    async fn read_with_no_readers_stays_on_writer() {
        let env = Env::new().with_topology(vec![host("writer.example.com", HostRole::Writer)]);
        env.seed_old_connection().await;

        let ctx = env.ctx();
        plant_read_decision(&ctx);
        let method = exec_method();
        let result: Result<u8, Error> =
            crate::plugin_manager::run_execute_chain(&env.plugins, &ctx, &method, |w| async move {
                (w, Ok(2u8))
            })
            .await;

        assert_eq!(result.unwrap(), 2);
        assert_eq!(
            env.current_tag(),
            TAG_OLD,
            "writer-fallback resolves to the current writer, so no switch"
        );
        assert_eq!(
            env.holder.current_host().unwrap().host,
            "writer.example.com"
        );
    }

    /// A topology with no writer is a fatal refresh failure. The topology refresh
    /// requires a writer; without one, `perform_switch` surfaces an error
    /// and the statement does NOT run on the current connection
    #[tokio::test]
    async fn read_with_no_writer_in_topology_surfaces_an_error() {
        // Reader-only topology (no writer) — the refresh's writer check fails.
        let env = Env::new().with_topology(vec![
            host("reader-1.example.com", HostRole::Reader),
            host("reader-2.example.com", HostRole::Reader),
        ]);
        env.seed_old_connection().await;

        let ctx = env.ctx();
        plant_read_decision(&ctx);
        let method = exec_method();
        let result: Result<u8, Error> =
            crate::plugin_manager::run_execute_chain(&env.plugins, &ctx, &method, |w| async move {
                // Must never run: a fatal topology refresh short-circuits before execute.
                (w, Ok(3u8))
            })
            .await;

        assert!(
            result.is_err(),
            "a no-writer topology must surface an error, not run the statement"
        );
        // The current connection is kept (never lost), still the seeded writer.
        assert_eq!(
            env.current_tag(),
            TAG_OLD,
            "the current connection must be kept after a fatal switch"
        );
    }

    /// A failed switch to the **writer** surfaces an error instead of running the write on
    /// the current (reader) connection. The current connection is kept so the pipeline
    /// still has a live wrapper.
    #[tokio::test]
    async fn failed_writer_switch_surfaces_an_error() {
        // An env whose dialect fails to connect to the writer host, with the current
        // connection seeded on a reader so a write warrants a writer switch.
        let mut env = Env::new();
        env.dialect = std::mem::take(&mut env.dialect).failing_connect_to("writer.example.com");
        let env = env.with_topology(multi_host_topology());
        env.seed_old_on(
            MockWrapper::new(),
            host("reader-1.example.com", HostRole::Reader),
        )
        .await;

        let ctx = env.ctx();
        // No routing hint → SQL signal falls back to Writer → wants to switch to the
        // writer, whose connect is scripted to fail.
        let method = exec_method();
        let result: Result<u8, Error> =
            crate::plugin_manager::run_execute_chain(&env.plugins, &ctx, &method, |w| async move {
                // Must never run: the fatal writer-switch failure short-circuits execute.
                (w, Ok(5u8))
            })
            .await;

        assert!(
            result.is_err(),
            "a failed writer switch must surface an error, not run the write on the reader"
        );
        // The current (reader) connection is kept, never lost.
        assert_eq!(
            env.current_tag(),
            TAG_OLD,
            "the current connection must be kept after a fatal writer switch"
        );
    }

    /// The engine's seam bundle comes from the connection's properties, read on the first
    /// `open`, not from defaults fixed at construction.
    #[tokio::test]
    async fn open_builds_the_seam_bundle_from_the_connection_properties() {
        let mut env = Env::new();
        env.props.set(
            "reader_host_selector_strategy",
            crate::host_selector::STRATEGY_ROUND_ROBIN,
        );
        // This test is about where the bundle comes from, not role verification (which
        // has its own tests and would need a scripted role answer here).
        env.props.set("verify_initial_connection_role", "false");
        assert!(env.auto_plugin().engine().helpers().is_none());

        let ctx = env.ctx();
        let terminal: Box<OpenFunc<'static, ScriptedDialect>> = Box::new(|_host: &HostSpec| {
            Box::pin(async { Ok(MockWrapper::new()) })
                as Pin<Box<dyn Future<Output = Result<MockWrapper, Error>> + Send>>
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
            helpers.initial_connection_handler,
            InitialConnectionHandlerSeam::VerifyRole(VerifyRoleOnConnect::new(
                crate::host_selector::STRATEGY_ROUND_ROBIN,
                false
            ))
        );
    }

    /// A write (the default decision when no reader hint is present) stays on the writer:
    /// the current connection is unchanged.
    #[tokio::test]
    async fn write_stays_on_the_writer() {
        let env = Env::new().with_topology(multi_host_topology());
        env.seed_old_connection().await;

        let ctx = env.ctx();
        // No routing hint → SQL signal falls back to Writer; already on the writer, so no
        // switch.
        let method = exec_method();
        let result: Result<u8, Error> =
            crate::plugin_manager::run_execute_chain(&env.plugins, &ctx, &method, |w| async move {
                (w, Ok(9u8))
            })
            .await;

        assert_eq!(result.unwrap(), 9);
        assert_eq!(
            env.current_tag(),
            TAG_OLD,
            "writer connection must be unchanged"
        );
        assert_eq!(
            env.holder.current_host().unwrap().host,
            "writer.example.com"
        );
    }

    /// A read while already on a reader stays put, even when the reader strategy would
    /// pick a different reader: the already-on-target check is by role, not by host.
    #[tokio::test]
    async fn read_on_a_reader_stays_on_it() {
        // The only reader the selector can pick is reader-1; the current connection is on
        // reader-2. A host match would switch, the role check must not.
        let env = Env::new().with_topology(vec![
            host("writer.example.com", HostRole::Writer),
            host("reader-1.example.com", HostRole::Reader),
        ]);
        env.seed_old_on(
            MockWrapper::new(),
            host("reader-2.example.com", HostRole::Reader),
        )
        .await;

        let ctx = env.ctx();
        plant_read_decision(&ctx);
        let method = exec_method();
        let result: Result<u8, Error> =
            crate::plugin_manager::run_execute_chain(&env.plugins, &ctx, &method, |w| async move {
                (w, Ok(4u8))
            })
            .await;

        assert_eq!(result.unwrap(), 4);
        assert_eq!(
            env.current_tag(),
            TAG_OLD,
            "already on a reader, so no switch"
        );
        assert_eq!(
            env.holder.current_host().unwrap().host,
            "reader-2.example.com"
        );
    }

    /// A write while on a reader switches to the writer: the role check only skips the
    /// switch when the current host already has the target role.
    #[tokio::test]
    async fn write_on_a_reader_switches_to_the_writer() {
        let env = Env::new().with_topology(multi_host_topology());
        env.seed_old_on(
            MockWrapper::new(),
            host("reader-1.example.com", HostRole::Reader),
        )
        .await;

        let ctx = env.ctx();
        // No routing hint → SQL signal falls back to Writer.
        let method = exec_method();
        let result: Result<u8, Error> =
            crate::plugin_manager::run_execute_chain(&env.plugins, &ctx, &method, |w| async move {
                (w, Ok(5u8))
            })
            .await;

        assert_eq!(result.unwrap(), 5);
        assert_ne!(
            env.current_tag(),
            TAG_OLD,
            "writer connection must be current"
        );
        assert_eq!(
            env.holder.current_host().unwrap().host,
            "writer.example.com"
        );
    }

    /// A read on a host whose role is unknown (e.g. opened through a cluster endpoint)
    /// is not treated as already on a reader, so it switches to a reader.
    #[tokio::test]
    async fn read_on_an_unknown_role_host_switches_to_a_reader() {
        let env = Env::new().with_topology(multi_host_topology());
        env.seed_old_on(
            MockWrapper::new(),
            host("cluster.example.com", HostRole::Unknown),
        )
        .await;

        let ctx = env.ctx();
        plant_read_decision(&ctx);
        let method = exec_method();
        let result: Result<u8, Error> =
            crate::plugin_manager::run_execute_chain(&env.plugins, &ctx, &method, |w| async move {
                (w, Ok(6u8))
            })
            .await;

        assert_eq!(result.unwrap(), 6);
        assert_ne!(
            env.current_tag(),
            TAG_OLD,
            "reader connection must be current"
        );
        assert_eq!(
            env.holder.current_host().unwrap().role,
            HostRole::Reader,
            "current host must be a reader"
        );
    }

    // ─── Prepared statements on the connection a call runs on ────────────────

    /// A [`StatementRebinder`] over [`MockWrapper`]. The statement counts as prepared
    /// on the connection whose identity bytes equal `bound_to`; `rebind` counts its
    /// calls and can be made to fail.
    struct StubRebinder {
        bound_to: Vec<u8>,
        rebinds: std::sync::atomic::AtomicUsize,
        fail_rebind: bool,
    }

    impl StubRebinder {
        fn bound_to(tag: &[u8]) -> Self {
            Self {
                bound_to: tag.to_vec(),
                rebinds: std::sync::atomic::AtomicUsize::new(0),
                fail_rebind: false,
            }
        }

        fn rebinds(&self) -> usize {
            self.rebinds.load(std::sync::atomic::Ordering::SeqCst)
        }
    }

    impl crate::StatementRebinder<MockWrapper> for StubRebinder {
        fn is_bound_to(&self, wrapper: &MockWrapper) -> bool {
            wrapper.inner() == self.bound_to.as_slice()
        }

        fn rebind<'a>(
            &'a self,
            _wrapper: &'a mut MockWrapper,
        ) -> Pin<Box<dyn Future<Output = Result<(), Error>> + Send + 'a>> {
            Box::pin(async move {
                self.rebinds
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                if self.fail_rebind {
                    Err(Error::configuration("could not prepare the statement"))
                } else {
                    Ok(())
                }
            })
        }
    }

    /// Run one execution of a call that carries `rebinder` on a connection seeded on the
    /// writer (a write: no routing hint, so there is no switch). Returns the result and
    /// whether the operation itself ran.
    async fn run_with_rebinder(env: &Env, rebinder: &StubRebinder) -> (Result<u8, Error>, bool) {
        let ran = std::sync::atomic::AtomicBool::new(false);
        let ran_ref = &ran;
        let ctx = env
            .ctx()
            .with_statement_rebinder(Some(rebinder as &dyn crate::StatementRebinder<MockWrapper>));
        let method = exec_method();
        let result: Result<u8, Error> =
            crate::plugin_manager::run_execute_chain(&env.plugins, &ctx, &method, |w| async move {
                ran_ref.store(true, std::sync::atomic::Ordering::SeqCst);
                (w, Ok(7u8))
            })
            .await;
        (result, ran.load(std::sync::atomic::Ordering::SeqCst))
    }

    /// The statement is prepared on some other connection, and this call does not switch:
    /// another call moved the connection since. It is prepared again before it runs.
    #[tokio::test]
    async fn a_statement_prepared_elsewhere_is_prepared_again_without_a_switch() {
        let env = Env::new().with_topology(multi_host_topology());
        env.seed_old_connection().await;
        let rebinder = StubRebinder::bound_to(b"another-connection");

        let (result, ran) = run_with_rebinder(&env, &rebinder).await;

        assert_eq!(result.unwrap(), 7);
        assert!(ran);
        assert_eq!(rebinder.rebinds(), 1);
        assert_eq!(env.current_tag(), TAG_OLD, "no switch happened");
    }

    /// A statement already prepared on the connection the call runs on is left alone.
    #[tokio::test]
    async fn a_statement_prepared_on_the_current_connection_is_not_prepared_again() {
        let env = Env::new().with_topology(multi_host_topology());
        env.seed_old_connection().await;
        let rebinder = StubRebinder::bound_to(TAG_OLD);

        let (result, ran) = run_with_rebinder(&env, &rebinder).await;

        assert_eq!(result.unwrap(), 7);
        assert!(ran);
        assert_eq!(rebinder.rebinds(), 0);
    }

    /// With the property off, a statement not prepared on the connection fails the call
    /// with SQLSTATE 26000 before anything is sent, and the connection is kept.
    #[tokio::test]
    async fn without_recreation_a_statement_prepared_elsewhere_fails_with_26000() {
        let mut env = Env::new().with_topology(multi_host_topology());
        env.props
            .set("allow_statement_recreation_on_connection_switch", "false");
        env.seed_old_connection().await;
        let rebinder = StubRebinder::bound_to(b"another-connection");

        let (result, ran) = run_with_rebinder(&env, &rebinder).await;

        let error = result.expect_err("the call must fail");
        assert_eq!(error.error_info().sql_state.as_deref(), Some("26000"));
        assert!(!ran, "the operation must not run");
        assert_eq!(rebinder.rebinds(), 0);
        assert_eq!(env.current_tag(), TAG_OLD, "the connection is kept");
    }

    /// With the property off, a statement prepared on the connection still runs.
    #[tokio::test]
    async fn without_recreation_a_statement_prepared_on_the_connection_still_runs() {
        let mut env = Env::new().with_topology(multi_host_topology());
        env.props
            .set("allow_statement_recreation_on_connection_switch", "false");
        env.seed_old_connection().await;
        let rebinder = StubRebinder::bound_to(TAG_OLD);

        let (result, ran) = run_with_rebinder(&env, &rebinder).await;

        assert_eq!(result.unwrap(), 7);
        assert!(ran);
        assert_eq!(rebinder.rebinds(), 0);
    }

    /// A statement that cannot be prepared again fails the call instead of running it,
    /// and the connection is kept.
    #[tokio::test]
    async fn a_failed_rebind_fails_the_call_and_keeps_the_connection() {
        let env = Env::new().with_topology(multi_host_topology());
        env.seed_old_connection().await;
        let mut rebinder = StubRebinder::bound_to(b"another-connection");
        rebinder.fail_rebind = true;

        let (result, ran) = run_with_rebinder(&env, &rebinder).await;

        assert!(result.is_err());
        assert!(!ran, "the operation must not run");
        assert_eq!(rebinder.rebinds(), 1);
        assert_eq!(env.current_tag(), TAG_OLD, "the connection is kept");
    }

    // ─── Reader retry with writer fallback ───────────────────────────────────

    fn weighted(name: &str, role: HostRole, weight: i64) -> HostSpec {
        HostSpec::new(name.to_string(), name.to_string(), 5432, role, weight)
    }

    /// Env using `highest_weight` selection (deterministic: reader-1, then reader-2, then
    /// reader-3), a dialect adjusted by `configure` (to script connect failures), and a
    /// current connection seeded on a host that is not in the topology (so a writer
    /// fallback is a real switch). Its role is `Unknown` so the "already on a reader"
    /// role check does not skip the switch.
    async fn retry_env(configure: impl FnOnce(ScriptedDialect) -> ScriptedDialect) -> Env {
        let mut env = Env::new();
        env.props
            .set("reader_host_selector_strategy", "highest_weight");
        env.dialect = configure(std::mem::take(&mut env.dialect));
        let env = env.with_topology(vec![
            weighted("writer.example.com", HostRole::Writer, 0),
            weighted("reader-1.example.com", HostRole::Reader, 10),
            weighted("reader-2.example.com", HostRole::Reader, 5),
            weighted("reader-3.example.com", HostRole::Reader, 1),
        ]);
        env.seed_old_on(
            MockWrapper::new(),
            host("stale.example.com", HostRole::Unknown),
        )
        .await;
        env
    }

    async fn run_read(env: &Env) -> Result<u8, Error> {
        let ctx = env.ctx();
        plant_read_decision(&ctx);
        let method = exec_method();
        crate::plugin_manager::run_execute_chain(&env.plugins, &ctx, &method, |w| async move {
            (w, Ok(7u8))
        })
        .await
    }

    /// A failed reader open retries with the next reader, never retrying the same host.
    #[tokio::test]
    async fn failed_reader_is_retried_with_another_reader() {
        let env = retry_env(|d| d.failing_connect_to("reader-1.example.com")).await;

        assert_eq!(run_read(&env).await.unwrap(), 7);

        assert_eq!(
            env.dialect.attempted_hosts(),
            vec!["reader-1.example.com", "reader-2.example.com"]
        );
        assert_eq!(
            env.holder.current_host().unwrap().host,
            "reader-2.example.com"
        );
    }

    /// When every reader fails, the switch falls back to the writer.
    #[tokio::test]
    async fn all_readers_failing_falls_back_to_the_writer() {
        let env = retry_env(|d| {
            d.failing_connect_to("reader-1.example.com")
                .failing_connect_to("reader-2.example.com")
                .failing_connect_to("reader-3.example.com")
        })
        .await;

        assert_eq!(run_read(&env).await.unwrap(), 7);

        assert_eq!(
            env.dialect.attempted_hosts(),
            vec![
                "reader-1.example.com",
                "reader-2.example.com",
                "reader-3.example.com",
                "writer.example.com"
            ]
        );
        assert_eq!(
            env.holder.current_host().unwrap().host,
            "writer.example.com"
        );
    }

    /// If the writer fallback also fails, the current connection is kept and the
    /// statement still runs.
    #[tokio::test]
    async fn failed_writer_fallback_keeps_the_current_connection() {
        let env = retry_env(|d| {
            d.failing_connect_to("reader-1.example.com")
                .failing_connect_to("reader-2.example.com")
                .failing_connect_to("reader-3.example.com")
                .failing_connect_to("writer.example.com")
        })
        .await;

        assert_eq!(run_read(&env).await.unwrap(), 7);

        assert_eq!(env.current_tag(), TAG_OLD);
        assert_eq!(env.holder.current_host().unwrap().host, "stale.example.com");
    }

    /// A login failure on a reader stops the retries on other readers, but the read still
    /// falls back to the writer instead of failing.
    #[tokio::test]
    async fn login_failure_stops_reader_retries_and_falls_back_to_the_writer() {
        let env = retry_env(|d| {
            d.failing_connect_to("reader-1.example.com")
                .failing_connect_with_sql_state("28P01")
        })
        .await;

        assert_eq!(run_read(&env).await.unwrap(), 7);

        assert_eq!(
            env.dialect.attempted_hosts(),
            vec!["reader-1.example.com", "writer.example.com"],
            "no other reader is tried after a login failure"
        );
        assert_eq!(
            env.holder.current_host().unwrap().host,
            "writer.example.com"
        );
    }

    /// If the writer also rejects the login, the read runs on the current connection.
    #[tokio::test]
    async fn login_failure_on_the_writer_too_keeps_the_current_connection() {
        let env = retry_env(|d| {
            d.failing_connect_to("reader-1.example.com")
                .failing_connect_to("writer.example.com")
                .failing_connect_with_sql_state("28P01")
        })
        .await;

        assert_eq!(run_read(&env).await.unwrap(), 7);

        assert_eq!(
            env.dialect.attempted_hosts(),
            vec!["reader-1.example.com", "writer.example.com"]
        );
        assert_eq!(env.current_tag(), TAG_OLD);
        assert_eq!(env.holder.current_host().unwrap().host, "stale.example.com");
    }

    /// When no reader can be selected at all (a multi-host cluster with no eligible
    /// reader), the read falls back to the writer instead of failing.
    #[tokio::test]
    async fn read_with_no_selectable_reader_falls_back_to_the_writer() {
        let env = Env::new().with_topology(vec![
            host("writer.example.com", HostRole::Writer),
            host("unknown.example.com", HostRole::Unknown),
        ]);
        env.seed_old_on(
            MockWrapper::new(),
            host("stale.example.com", HostRole::Unknown),
        )
        .await;

        assert_eq!(run_read(&env).await.unwrap(), 7);

        assert_eq!(env.dialect.attempted_hosts(), vec!["writer.example.com"]);
        assert_eq!(
            env.holder.current_host().unwrap().host,
            "writer.example.com"
        );
    }

    // ─── Reader/writer host resolution ───────────────────────────────────────

    use crate::parser::routing_hint::RoutingHint;
    use crate::plugins::read_write_splitting::seams::TargetRole;
    use crate::tests::mock::MockParser;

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
            .resolve_target_host(&env.plugins, TargetRole::Writer, &[], &ctx)
            .expect("writer resolution does not error")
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
            .resolve_target_host(&env.plugins, TargetRole::Reader, &[], &ctx)
            .expect("reader resolution does not error")
            .expect("a reader exists in the topology");
        assert_eq!(host.role, HostRole::Reader);
        assert!(host.host.starts_with("reader-"));
    }

    #[test]
    fn resolve_reader_role_falls_back_to_writer_when_no_readers() {
        // Single-host (writer-only) cluster: a read falls back to the writer.
        let env = Env::new().with_topology(vec![host("writer.example.com", HostRole::Writer)]);
        let ctx = env.ctx();
        let host = env
            .auto_plugin()
            .engine()
            .resolve_target_host(&env.plugins, TargetRole::Reader, &[], &ctx)
            .expect("single-host reader resolution falls back, not errors")
            .expect("falls back to the writer");
        assert_eq!(host.host, "writer.example.com");
        assert_eq!(host.role, HostRole::Writer);
    }

    #[test]
    fn resolve_reader_role_errors_on_multi_host_with_no_reader() {
        // Multi-host cluster but every host is a writer (no reader): a read cannot be
        // routed, so resolution errors rather than falling
        // back — fallback is only for a single-host cluster.
        let env = Env::new().with_topology(vec![
            host("writer.example.com", HostRole::Writer),
            host("writer-2.example.com", HostRole::Writer),
        ]);
        let ctx = env.ctx();
        let result = env.auto_plugin().engine().resolve_target_host(
            &env.plugins,
            TargetRole::Reader,
            &[],
            &ctx,
        );
        assert!(
            matches!(result, Err(Error::HostSelection(_))),
            "a multi-host cluster with no reader must report the selection error, \
             not an unsupported strategy, got {result:?}"
        );
    }

    #[test]
    fn resolve_keep_and_no_decision_select_no_host() {
        let env = Env::new().with_topology(multi_host_topology());
        let ctx = env.ctx();
        let engine = env.auto_plugin().engine();
        assert!(
            engine
                .resolve_target_host(&env.plugins, TargetRole::Keep, &[], &ctx)
                .expect("keep does not error")
                .is_none()
        );
        assert!(
            engine
                .resolve_target_host(&env.plugins, TargetRole::NoDecision, &[], &ctx)
                .expect("no-decision does not error")
                .is_none()
        );
    }

    #[test]
    fn resolve_writer_role_with_empty_topology_errors() {
        let env = Env::new(); // no topology set, so no writer to route a write to
        let ctx = env.ctx();
        let result = env.auto_plugin().engine().resolve_target_host(
            &env.plugins,
            TargetRole::Writer,
            &[],
            &ctx,
        );
        assert!(
            result.is_err(),
            "a topology with no writer must error, got {result:?}"
        );
    }

    // ─── Connection reuse + notify_connection_changed ─────────────────────────

    use crate::node_change_options::NodeChangeOptions;
    use crate::plugins::read_write_splitting::connection_cache::CacheSlot;
    use enumset::EnumSet;

    const TAG_READER: &[u8] = b"reader-connection";

    /// A writer + a single reader, so the reader host a read routes to is deterministic
    /// (reuse assertions compare the exact parked host).
    fn single_reader_topology() -> Vec<HostSpec> {
        vec![
            host("writer.example.com", HostRole::Writer),
            host("reader-1.example.com", HostRole::Reader),
        ]
    }

    /// Force a write decision by planting a writer routing hint.
    fn plant_write_decision(ctx: &PipelineContext<'_, ScriptedDialect, MockParser>) {
        ctx.update_sql_context(|sql| sql.routing_hint = Some(RoutingHint::Writer));
    }

    /// Overwrite the current connection's identity tag (replacing any existing bytes), so
    /// a later reuse can be recognized by that exact tag.
    fn retag_current(env: &Env, tag: &[u8]) {
        env.holder
            .with_client_wrapper_mut(|w| {
                let inner = w.inner_mut();
                inner.clear();
                inner.extend_from_slice(tag);
            })
            .expect("a current connection is present");
    }

    /// Run one execute call on `env` with the SqlContext already planted on `ctx`.
    async fn run_once(env: &Env, ctx: &PipelineContext<'_, ScriptedDialect, MockParser>) {
        let method = exec_method();
        let _: Result<u8, Error> =
            crate::plugin_manager::run_execute_chain(&env.plugins, ctx, &method, |w| async move {
                (w, Ok(0u8))
            })
            .await;
    }

    /// Flipping read → write → read reuses the parked connections: the writer parked on
    /// the first read comes back on the write (recognized by its tag, which a fresh
    /// connect would not carry), and the reader parked on the write comes back on the
    /// second read. This is the whole point of the cache.
    #[tokio::test]
    async fn flipping_roles_reuses_parked_connections() {
        let env = Env::new().with_topology(single_reader_topology());
        env.seed_old_connection().await; // current = writer, tagged TAG_OLD

        // 1. Read: switch to a freshly opened reader; the writer (TAG_OLD) is parked.
        let ctx = env.ctx();
        plant_read_decision(&ctx);
        run_once(&env, &ctx).await;
        assert_eq!(env.holder.current_host().unwrap().role, HostRole::Reader);
        assert_ne!(env.current_tag(), TAG_OLD, "on a fresh reader now");
        // Tag the reader so its reuse is recognizable.
        retag_current(&env, TAG_READER);

        // 2. Write: must reuse the parked writer — recognized by TAG_OLD. A fresh connect
        //    would produce an empty tag, so this proves reuse, not reopen.
        let ctx = env.ctx();
        plant_write_decision(&ctx);
        run_once(&env, &ctx).await;
        assert_eq!(env.holder.current_host().unwrap().role, HostRole::Writer);
        assert_eq!(
            env.current_tag(),
            TAG_OLD,
            "the write must reuse the parked writer connection, not open a new one"
        );

        // 3. Read again: must reuse the parked reader — recognized by TAG_READER.
        let ctx = env.ctx();
        plant_read_decision(&ctx);
        run_once(&env, &ctx).await;
        assert_eq!(env.holder.current_host().unwrap().role, HostRole::Reader);
        assert_eq!(
            env.current_tag(),
            TAG_READER,
            "the read must reuse the parked reader connection, not open a new one"
        );
    }

    /// With a short keep-alive, a parked **reader** that has expired is not reused: the
    /// flip back to a reader opens a fresh connection instead (empty tag). The keep-alive
    /// applies to the reader slot only (the writer never expires — see
    /// `the_writer_slot_is_reused_regardless_of_keep_alive`).
    #[tokio::test]
    async fn an_expired_cached_reader_is_not_reused() {
        // 1ms keep-alive so the parked reader expires before the second read. The seam
        // bundle is built from the connection properties on first use.
        let mut env = Env::new();
        env.props.set("cached_reader_keep_alive_timeout_ms", "1");
        let env = env.with_topology(single_reader_topology());
        env.seed_old_connection().await; // current = writer, tagged TAG_OLD

        // 1. Read: open a reader; tag it so a reuse would be recognizable.
        let ctx = env.ctx();
        plant_read_decision(&ctx);
        run_once(&env, &ctx).await;
        assert_eq!(env.holder.current_host().unwrap().role, HostRole::Reader);
        retag_current(&env, TAG_READER);

        // 2. Write: reuse the parked writer; the reader (TAG_READER) is now parked with a
        //    1ms keep-alive.
        let ctx = env.ctx();
        plant_write_decision(&ctx);
        run_once(&env, &ctx).await;
        assert_eq!(env.holder.current_host().unwrap().role, HostRole::Writer);

        // 3. Let the reader keep-alive lapse, then read again: the expired reader is
        //    evicted, so a fresh reader is opened (not the parked TAG_READER).
        std::thread::sleep(std::time::Duration::from_millis(5));
        let ctx = env.ctx();
        plant_read_decision(&ctx);
        run_once(&env, &ctx).await;
        assert_eq!(env.holder.current_host().unwrap().role, HostRole::Reader);
        assert_ne!(
            env.current_tag(),
            TAG_READER,
            "an expired parked reader must not be reused"
        );
    }

    /// The writer slot never expires: even with a 1ms keep-alive configured, a parked
    /// writer is reused on the flip back (only the reader carries a keep-alive
    /// deadline).
    #[tokio::test]
    async fn the_writer_slot_is_reused_regardless_of_keep_alive() {
        let mut env = Env::new();
        env.props.set("cached_reader_keep_alive_timeout_ms", "1");
        let env = env.with_topology(single_reader_topology());
        env.seed_old_connection().await; // current = writer, tagged TAG_OLD

        // Read: park the writer (TAG_OLD).
        let ctx = env.ctx();
        plant_read_decision(&ctx);
        run_once(&env, &ctx).await;

        // Let the (writer-irrelevant) keep-alive lapse, then write: the writer is reused.
        std::thread::sleep(std::time::Duration::from_millis(5));
        let ctx = env.ctx();
        plant_write_decision(&ctx);
        run_once(&env, &ctx).await;
        assert_eq!(env.holder.current_host().unwrap().role, HostRole::Writer);
        assert_eq!(
            env.current_tag(),
            TAG_OLD,
            "the writer slot must be reused regardless of keep-alive"
        );
    }

    /// A role-changing `notify_connection_changed` conservatively drops the cache: the
    /// hook has no live topology, so rather than risk reusing a connection whose host was
    /// promoted, it invalidates both slots. The next flip reopens. (The authoritative,
    /// per-host staleness check runs at reuse time against live topology; see
    /// `a_cached_connection_whose_host_changed_role_is_not_reused`.)
    #[tokio::test]
    async fn notify_connection_changed_drops_the_cache_on_a_role_change() {
        let env = Env::new().with_topology(single_reader_topology());
        env.seed_old_connection().await;

        // Read: park the writer (TAG_OLD).
        let ctx = env.ctx();
        plant_read_decision(&ctx);
        run_once(&env, &ctx).await;
        assert!(
            env.auto_plugin()
                .engine()
                .cached_host(CacheSlot::Writer)
                .is_some(),
            "the writer is parked after the read"
        );

        // A role-changing notification drops both cached slots.
        let action = env
            .auto_plugin()
            .notify_connection_changed(EnumSet::only(NodeChangeOptions::PromotedToWriter));
        assert_eq!(action, OldConnectionSuggestedAction::NoOpinion);
        assert!(
            env.auto_plugin()
                .engine()
                .cached_host(CacheSlot::Writer)
                .is_none(),
            "a role change drops the cached writer"
        );

        // Write: nothing to reuse, so a fresh writer is opened (empty tag, not TAG_OLD).
        let ctx = env.ctx();
        plant_write_decision(&ctx);
        run_once(&env, &ctx).await;
        assert_eq!(env.holder.current_host().unwrap().role, HostRole::Writer);
        assert_ne!(
            env.current_tag(),
            TAG_OLD,
            "the dropped writer must not be reused after a role-change notification"
        );
    }

    /// A non-role-changing notification leaves the cache intact: the parked writer is
    /// still reused on the flip back.
    #[tokio::test]
    async fn notify_connection_changed_keeps_the_cache_when_no_role_changed() {
        let env = Env::new().with_topology(single_reader_topology());
        env.seed_old_connection().await;

        // Read: park the writer (TAG_OLD).
        let ctx = env.ctx();
        plant_read_decision(&ctx);
        run_once(&env, &ctx).await;

        // An empty change set is not a role change: the cache survives.
        let action = env
            .auto_plugin()
            .notify_connection_changed(EnumSet::empty());
        assert_eq!(action, OldConnectionSuggestedAction::NoOpinion);

        // Write: the still-parked writer is reused.
        let ctx = env.ctx();
        plant_write_decision(&ctx);
        run_once(&env, &ctx).await;
        assert_eq!(
            env.current_tag(),
            TAG_OLD,
            "a cached connection survives a non-role-changing notification"
        );
    }

    /// Reuse-time staleness: a reader parked in the Reader slot whose host is later
    /// re-reported as a **writer** in the topology is not reused. The reuse path
    /// re-validates the parked host's role against the live topology and, finding a
    /// mismatch, drops it and opens fresh.
    #[tokio::test]
    async fn a_cached_connection_whose_host_changed_role_is_not_reused() {
        let env = Env::new().with_topology(single_reader_topology());
        env.seed_old_connection().await;

        // Read: open reader-1 and park the writer; tag the reader.
        let ctx = env.ctx();
        plant_read_decision(&ctx);
        run_once(&env, &ctx).await;
        assert_eq!(env.holder.current_host().unwrap().role, HostRole::Reader);
        retag_current(&env, TAG_READER);

        // Write: reuse the writer; reader-1 is now parked in the Reader slot.
        let ctx = env.ctx();
        plant_write_decision(&ctx);
        run_once(&env, &ctx).await;
        assert_eq!(
            env.auto_plugin()
                .engine()
                .cached_host(CacheSlot::Reader)
                .unwrap()
                .host,
            "reader-1.example.com"
        );

        // Topology changes: reader-1 is now a WRITER (a promotion). The parked reader's
        // slot no longer matches its live role.
        env.holder.set_hosts(vec![
            host("writer.example.com", HostRole::Writer),
            host("reader-1.example.com", HostRole::Writer),
        ]);

        // Read again: the parked reader-1 is stale (now a writer), so it must not be
        // reused. With no other reader, resolution falls back to the writer.
        let ctx = env.ctx();
        plant_read_decision(&ctx);
        run_once(&env, &ctx).await;
        assert_ne!(
            env.current_tag(),
            TAG_READER,
            "a parked reader whose host became a writer must not be reused"
        );
        // And the stale entry was dropped from the slot.
        assert!(
            env.auto_plugin()
                .engine()
                .cached_host(CacheSlot::Reader)
                .is_none(),
            "the stale reader entry is invalidated at reuse time"
        );
    }

    /// A reader parked in the Reader slot whose host has left the topology entirely is not
    /// reused: the reuse path looks the parked host up in the live topology, finds no
    /// entry, and drops the parked connection. A fresh reader is then opened from the
    /// hosts that remain.
    #[tokio::test]
    async fn a_cached_reader_whose_host_left_the_topology_is_dropped() {
        let env = Env::new().with_topology(vec![
            host("writer.example.com", HostRole::Writer),
            host("reader-1.example.com", HostRole::Reader),
        ]);
        env.seed_old_connection().await;

        // Read: open reader-1 and park the writer; tag the reader.
        let ctx = env.ctx();
        plant_read_decision(&ctx);
        run_once(&env, &ctx).await;
        assert_eq!(
            env.holder.current_host().unwrap().host,
            "reader-1.example.com"
        );
        retag_current(&env, TAG_READER);

        // Write: reuse the writer; reader-1 is now parked in the Reader slot.
        let ctx = env.ctx();
        plant_write_decision(&ctx);
        run_once(&env, &ctx).await;
        assert_eq!(
            env.auto_plugin()
                .engine()
                .cached_host(CacheSlot::Reader)
                .unwrap()
                .host,
            "reader-1.example.com"
        );

        // Topology changes: reader-1 is gone and reader-2 takes its place.
        env.holder.set_hosts(vec![
            host("writer.example.com", HostRole::Writer),
            host("reader-2.example.com", HostRole::Reader),
        ]);

        // Read again: the parked reader-1 is no longer in the topology, so it must not be
        // reused; a fresh connection to reader-2 is opened instead.
        let ctx = env.ctx();
        plant_read_decision(&ctx);
        run_once(&env, &ctx).await;
        assert_eq!(
            env.holder.current_host().unwrap().host,
            "reader-2.example.com",
            "a reader missing from the topology must be replaced by one that is present"
        );
        assert_ne!(
            env.current_tag(),
            TAG_READER,
            "a parked reader whose host left the topology must not be reused"
        );
        assert!(
            env.auto_plugin()
                .engine()
                .cached_host(CacheSlot::Reader)
                .is_none(),
            "the departed reader's entry is dropped from the slot"
        );
    }

    /// Reuse rate: with multiple readers, the parked reader is reused on every read↔write
    /// flip, not re-selected. Reuse restores the parked reader's own host regardless of
    /// what the strategy would pick, so flipping back lands on the same reader (recognized
    /// by its tag) rather than reopening a possibly-different one.
    #[tokio::test]
    async fn a_parked_reader_is_reused_with_multiple_readers() {
        let env = Env::new().with_topology(vec![
            host("writer.example.com", HostRole::Writer),
            host("reader-1.example.com", HostRole::Reader),
            host("reader-2.example.com", HostRole::Reader),
            host("reader-3.example.com", HostRole::Reader),
        ]);
        env.seed_old_connection().await;

        // 1. Read: open some reader; tag it so a reuse is recognizable.
        let ctx = env.ctx();
        plant_read_decision(&ctx);
        run_once(&env, &ctx).await;
        assert_eq!(env.holder.current_host().unwrap().role, HostRole::Reader);
        let first_reader = env.holder.current_host().unwrap().host;
        retag_current(&env, TAG_READER);

        // 2. Write: reuse the parked writer; the reader is parked.
        let ctx = env.ctx();
        plant_write_decision(&ctx);
        run_once(&env, &ctx).await;
        assert_eq!(env.holder.current_host().unwrap().role, HostRole::Writer);

        // 3. Read again: must reuse the *same* parked reader (TAG_READER), not re-select
        //    among the three readers and reopen.
        let ctx = env.ctx();
        plant_read_decision(&ctx);
        run_once(&env, &ctx).await;
        assert_eq!(env.holder.current_host().unwrap().role, HostRole::Reader);
        assert_eq!(
            env.current_tag(),
            TAG_READER,
            "the parked reader must be reused on every flip, not re-selected"
        );
        assert_eq!(
            env.holder.current_host().unwrap().host,
            first_reader,
            "reuse restores the parked reader's own host"
        );
    }

    /// A connection is never parked while a transaction is in progress. The gate blocks a
    /// switch mid-transaction, so no park happens, and nothing is cached to reuse.
    #[tokio::test]
    async fn no_connection_is_parked_mid_transaction() {
        let env = Env::new().with_topology(single_reader_topology());
        env.seed_old_connection_in_transaction().await;

        let ctx = env.ctx();
        plant_read_decision(&ctx);
        run_once(&env, &ctx).await;

        // No switch happened (gate pinned it), so the writer slot holds nothing.
        assert_eq!(env.current_tag(), TAG_OLD, "stayed put mid-transaction");
        assert!(
            env.auto_plugin()
                .engine()
                .cached_host(CacheSlot::Writer)
                .is_none(),
            "nothing may be parked when the switch was vetoed"
        );
    }

    // ─── Initial-connection role verification ─────────────────────────────────

    /// An env on a plain PostgreSQL deployment with the dialect pinned (so opening runs no
    /// dialect-detection probe, leaving the role probe as the sole consumer of the
    /// scripted roles), the given scripted `host_role` answers, and extra properties.
    fn rw_env(roles: impl IntoIterator<Item = bool>, props: &[(&str, &str)]) -> Env {
        let mut env = PluginEnv::with_dialect("writer.example.com", "pg", roles);
        for (name, value) in props {
            env.props.set(*name, *value);
        }
        env.plugins = vec![
            ConnectionPlugin::AutoReadWriteSplittingPlugin(AutoReadWriteSplittingPlugin::new()),
            ConnectionPlugin::DefaultConnectionPlugin(DefaultConnectionPlugin::new()),
        ];
        Env(env)
    }

    /// An env whose scripted `host_role` probe reports `is_reader`; `verify` controls
    /// `verify_initial_connection_role`.
    fn verify_env(is_reader: bool, verify: bool) -> Env {
        rw_env(
            [is_reader],
            &[(
                "verify_initial_connection_role",
                if verify { "true" } else { "false" },
            )],
        )
    }

    /// Open the initial connection through the chain to the given host.
    async fn open_initial(env: &Env, target: &HostSpec) -> Result<(), Error> {
        let ctx = env.ctx();
        crate::plugin_manager::run_open(&env.plugins, target, &ctx, None, true)
            .await
            .map(|_wrapper| ())
    }

    /// When the probed role disagrees with the topology-attributed role, the routed host
    /// spec is corrected to the probed role so the connection is registered as what it
    /// actually is. Here the host is labelled Writer but the server reports a reader.
    #[tokio::test]
    async fn initial_connection_role_mismatch_corrects_the_routed_role() {
        let env = verify_env(/* is_reader */ true, /* verify */ true);
        // The host we try to open is labelled a writer...
        let target = host("writer.example.com", HostRole::Writer);
        open_initial(&env, &target).await.unwrap();

        // ...but the probe said reader, so the routed host is corrected to Reader.
        let routed = env
            .holder
            .routed_host_spec()
            .expect("the handler records a routed host after verification");
        assert_eq!(
            routed.role,
            HostRole::Reader,
            "the routed role must be corrected to the probed role"
        );
    }

    /// When the probed role matches the attributed role, the routed host keeps that role.
    #[tokio::test]
    async fn initial_connection_role_match_keeps_the_role() {
        let env = verify_env(/* is_reader */ false, /* verify */ true);
        let target = host("writer.example.com", HostRole::Writer);
        open_initial(&env, &target).await.unwrap();

        let routed = env
            .holder
            .routed_host_spec()
            .expect("a routed host is recorded");
        assert_eq!(
            routed.role,
            HostRole::Writer,
            "a matching role is left unchanged"
        );
    }

    /// With `verify_initial_connection_role=false`, no probe runs and the role is not
    /// touched — even though the scripted probe (were it consulted) would say reader.
    #[tokio::test]
    async fn verification_disabled_does_not_probe_or_correct() {
        let env = verify_env(/* is_reader */ true, /* verify */ false);
        let target = host("writer.example.com", HostRole::Writer);
        open_initial(&env, &target).await.unwrap();

        // No routed host recorded by the handler (it short-circuited before the probe),
        // so the current host keeps the attributed writer role after registration.
        assert!(
            env.holder.routed_host_spec().is_none(),
            "verification disabled must not record a corrected routed host"
        );
    }

    /// The strategy guard runs before opening, regardless of verification: a host whose
    /// role is `Unknown` cannot be matched to a reader strategy, so the connection is
    /// rejected with a configuration error.
    #[tokio::test]
    async fn unknown_host_role_is_rejected_before_opening() {
        // verify=false to prove the guard is independent of role verification.
        let env = verify_env(/* is_reader */ false, /* verify */ false);
        let target = host("some-host.example.com", HostRole::Unknown);
        let err = open_initial(&env, &target)
            .await
            .expect_err("an unknown host role must be rejected");
        assert!(
            matches!(err, Error::Configuration(_)),
            "expected a configuration error, got {err:?}"
        );
    }

    /// A reader strategy the chain does not recognize is rejected up front.
    #[tokio::test]
    async fn unsupported_reader_strategy_is_rejected() {
        let env = rw_env(
            [false],
            &[("reader_host_selector_strategy", "definitely-not-a-strategy")],
        );

        let target = host("writer.example.com", HostRole::Writer);
        let err = open_initial(&env, &target)
            .await
            .expect_err("an unsupported reader strategy must be rejected");
        assert!(
            matches!(err, Error::Configuration(_)),
            "expected a configuration error, got {err:?}"
        );
    }

    /// On a topology-backed host list (the only live kind today), a role probe that
    /// cannot be answered is fatal: the connection attempt fails rather than routing
    /// against an unverifiable role. An empty role script makes `query_bool` return
    /// `None`, which the dialect maps to a host-role error.
    #[tokio::test]
    async fn topology_probe_failure_fails_the_connection() {
        // Empty script → query_bool yields None → host_role errors.
        let env = rw_env(std::iter::empty::<bool>(), &[]);

        let target = host("writer.example.com", HostRole::Writer);
        assert!(
            open_initial(&env, &target).await.is_err(),
            "a topology-provider probe failure must fail the connection"
        );
    }
}
