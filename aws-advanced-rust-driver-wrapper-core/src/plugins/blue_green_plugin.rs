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

//! Blue/Green Deployment Connection Plugin.
//!
//! Intercepts connect and execute calls to apply routing during blue/green
//! switchover. Delegates state management to a shared `BlueGreenStatusProvider`
//! (one per bgd_id, shared across all connections).

use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};
use std::time::{Duration, Instant};

use async_trait::async_trait;

use crate::connection_props::ConnectionStringParser;
use crate::core_services_container::CoreServicesContainer;
use crate::db_method::{self, DBMethod};
use crate::driver_dialect::DriverDialect;
use crate::errors::error_handler::ErrorCategory;
use crate::errors::plugin_error::PluginError;
use crate::host_info::HostSpec;
use crate::host_info::HostSpecBuilder;
use crate::host_list_provider::MonitoringConnectFn;
use crate::monitoring::blue_green::{
    BlueGreenPhase, BlueGreenStatusProvider, BlueGreenSummaryStatus, ConnectAction, ExecuteAction,
    IamHostPlan, MonitorConnectFn, build_monitoring_properties, get_or_create_provider,
};
use crate::pipeline_context::PipelineContext;
use crate::plugins::connection_plugin::ConnectionPlugin as ConnectionPluginEnum;
use crate::plugins::connection_plugin::{ExecuteFunc, ExecuteOutput, OpenFunc, chain_has_iam_auth};
use crate::plugins::connection_plugin_trait::ConnectionPlugin as ConnectionPluginTrait;
use crate::plugins::initial_connection_plugin::ENDPOINT_SUBSTITUTION_ROLE;
use crate::properties::{Properties, WrapperProperty};
use crate::storage::StorageService;

const DEFAULT_BG_CONNECT_TIMEOUT_MS: u64 = 30_000;
const SUSPEND_SLEEP_MS: u64 = 100;

pub const BG_CONNECT_TIMEOUT_MS: WrapperProperty = WrapperProperty::new(
    "bgConnectTimeoutMs",
    Some("30000"),
    "Connect timeout (in msec) during Blue/Green Deployment switchover.",
);

pub const BGD_ID: WrapperProperty = WrapperProperty::new(
    "bgdId",
    Some("1"),
    "Blue/Green Deployment identifier that helps the driver to distinguish different deployments.",
);

/// Property key that signals force_open should bypass routing.
/// Set by monitor connections to avoid routing interference.
pub const BG_SKIP_ROUTING_IN_FORCE_CONNECT: &str = "3a864d24-568f-4b55-a227-6f649ae3021a";

/// Reported when a connection opened before a Blue/Green switchover is used again.
const STALE_BLUE_CONNECTION_MSG: &str = "Connection has been closed since a Blue/Green switchover moved this host off the blue cluster.";

/// Property keys the IAM authentication plugin reads to override the host and the port
/// an authentication token is generated for.
///
/// Spelled out here rather than imported because the plugin that defines them only
/// exists with the `iam` feature enabled, while this routing path compiles either way.
/// A test asserts the two spellings agree whenever the feature is on.
pub(crate) const IAM_HOST_KEY: &str = "iamHost";
const IAM_DEFAULT_PORT_KEY: &str = "iamDefaultPort";

/// Sets the IAM token host for a single connect attempt and restores the prior state
/// when dropped.
///
/// The properties a connection is built from live on the pipeline context, not on the
/// arguments to this plugin, so a per-attempt token host has to be written there. Both
/// keys are wrapper-owned and stripped before the driver's connection string is built,
/// so writing them influences only IAM token generation.
///
/// Restoration is in `Drop` rather than on the success path so it also covers a failed
/// attempt, an early return, and a caller-supplied `iamHost` that must survive the loop.
struct IamHostGuard<'a, D: DriverDialect, P: ConnectionStringParser> {
    ctx: &'a PipelineContext<'a, D, P>,
    prior_host: Option<String>,
    prior_port: Option<String>,
}

impl<'a, D: DriverDialect, P: ConnectionStringParser> IamHostGuard<'a, D, P> {
    fn set(ctx: &'a PipelineContext<'a, D, P>, iam_host: &str, port: Option<u16>) -> Self {
        let props = ctx.props();
        let prior_host = props.get(IAM_HOST_KEY).map(str::to_string);
        let prior_port = props.get(IAM_DEFAULT_PORT_KEY).map(str::to_string);

        ctx.with_props_mut(|p| {
            p.set(IAM_HOST_KEY, iam_host);
            if let Some(port) = port {
                p.set(IAM_DEFAULT_PORT_KEY, port.to_string());
            }
        });

        Self {
            ctx,
            prior_host,
            prior_port,
        }
    }
}

impl<D: DriverDialect, P: ConnectionStringParser> Drop for IamHostGuard<'_, D, P> {
    fn drop(&mut self) {
        self.ctx.with_props_mut(|p| {
            match self.prior_host.take() {
                Some(v) => p.set(IAM_HOST_KEY, v),
                None => {
                    p.remove(IAM_HOST_KEY);
                }
            }
            match self.prior_port.take() {
                Some(v) => p.set(IAM_DEFAULT_PORT_KEY, v),
                None => {
                    p.remove(IAM_DEFAULT_PORT_KEY);
                }
            }
        });
    }
}

/// Holds `endpointSubstitutionRole=none` for a substituted connect, so the initial
/// connection plugin keeps the host this rule chose. Restoration is in `Drop`, which
/// also covers a failed attempt and an early return.
struct SubstitutionGuard<'a, D: DriverDialect, P: ConnectionStringParser> {
    ctx: &'a PipelineContext<'a, D, P>,
    prior: Option<String>,
}

impl<'a, D: DriverDialect, P: ConnectionStringParser> SubstitutionGuard<'a, D, P> {
    fn set(ctx: &'a PipelineContext<'a, D, P>) -> Self {
        let prior = ctx
            .props()
            .get(ENDPOINT_SUBSTITUTION_ROLE.name)
            .map(str::to_string);

        ctx.with_props_mut(|p| p.set(ENDPOINT_SUBSTITUTION_ROLE.name, "none"));

        Self { ctx, prior }
    }
}

impl<D: DriverDialect, P: ConnectionStringParser> Drop for SubstitutionGuard<'_, D, P> {
    fn drop(&mut self) {
        self.ctx.with_props_mut(|p| match self.prior.take() {
            Some(v) => p.set(ENDPOINT_SUBSTITUTION_ROLE.name, v),
            None => {
                p.remove(ENDPOINT_SUBSTITUTION_ROLE.name);
            }
        });
    }
}

/// Blue/Green deployment identifier from `props`, trimmed and lowercased so values
/// differing only in case or surrounding whitespace select the same provider.
pub(crate) fn resolve_bgd_id(props: &Properties) -> String {
    BGD_ID
        .get_string(props)
        .unwrap_or("1")
        .trim()
        .to_lowercase()
}

/// Whether a routing rule's host and role criteria admit `host`/`role`.
///
/// `None` on either criterion is a wildcard. A rule that names a role never matches
/// a host with no role, since such a host is not part of the deployment.
fn rule_matches(
    host_match: &Option<String>,
    role_match: &Option<crate::monitoring::blue_green::BlueGreenRole>,
    host: &str,
    role: Option<crate::monitoring::blue_green::BlueGreenRole>,
) -> bool {
    let host_matches = match host_match {
        None => true,
        Some(h) => h == host,
    };
    let role_matches = match (role_match, role) {
        (None, _) => true,
        (Some(r), Some(h)) => *r == h,
        (Some(_), None) => false,
    };
    host_matches && role_matches
}

// ─── BlueGreenPlugin ────────────────────────────────────────────────────────

pub struct BlueGreenPlugin {
    bgd_id: parking_lot::Mutex<String>,
    provider: parking_lot::Mutex<Option<Arc<BlueGreenStatusProvider>>>,
    subscribed_methods: HashSet<&'static str>,
    // Hold time tracking: measures how long routing decisions hold a connection/execute attempt
    start_time_ns: AtomicU64,
    end_time_ns: AtomicU64,
    // Switchover counter read from the provider when this connection was opened.
    // Compared against the provider's current value to detect a connection that
    // predates a switchover. Re-stamped on every successful open, so a reconnect
    // (failover, for instance) is judged from when it actually connected.
    opened_epoch: AtomicU64,
    // Host this connection was asked to open, lowercased. The requested host is
    // recorded rather than any substituted target so the value stays comparable
    // against the provider's blue host set.
    opened_host: parking_lot::Mutex<Option<String>>,
}

impl std::fmt::Debug for BlueGreenPlugin {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BlueGreenPlugin")
            .field("bgd_id", &*self.bgd_id.lock())
            .field("initialized", &self.provider.lock().is_some())
            .finish()
    }
}

impl PartialEq for BlueGreenPlugin {
    fn eq(&self, other: &Self) -> bool {
        *self.bgd_id.lock() == *other.bgd_id.lock()
    }
}

impl Eq for BlueGreenPlugin {}

impl BlueGreenPlugin {
    pub fn new_uninitialized(network_bound_methods: &[&'static str]) -> Self {
        Self {
            bgd_id: parking_lot::Mutex::new(String::new()),
            provider: parking_lot::Mutex::new(None),
            subscribed_methods: Self::build_subscribed_methods(network_bound_methods),
            start_time_ns: AtomicU64::new(0),
            end_time_ns: AtomicU64::new(0),
            opened_epoch: AtomicU64::new(0),
            opened_host: parking_lot::Mutex::new(None),
        }
    }

    /// Returns the set of methods this plugin subscribes to: the connect methods
    /// it owns, plus every network-bound method the target driver declares.
    /// Routing must be able to hold any call that reaches the server.
    fn build_subscribed_methods(network_bound_methods: &[&'static str]) -> HashSet<&'static str> {
        let mut methods = HashSet::from([db_method::OPEN, db_method::FORCE_OPEN]);
        methods.extend(network_bound_methods);
        methods
    }

    #[allow(clippy::too_many_arguments)]
    pub fn init_provider(
        &self,
        bgd_id: &str,
        initial_host: HostSpec,
        props: Properties,
        connection_provider: MonitorConnectFn,
        monitoring_connect_fn: MonitoringConnectFn,
        database_dialect: crate::database_dialect::DatabaseDialect,
        storage: &StorageService,
        core_services: Arc<CoreServicesContainer>,
    ) {
        let mut guard = self.provider.lock();
        if guard.is_some() {
            return;
        }

        let provider = get_or_create_provider(
            storage,
            bgd_id,
            initial_host,
            props,
            connection_provider,
            monitoring_connect_fn,
            database_dialect,
            core_services,
        );
        provider.start();
        *guard = Some(provider);
    }

    fn ensure_initialized<D, P>(
        &self,
        ctx: &PipelineContext<'_, D, P>,
        host_hint: Option<&HostSpec>,
    ) where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        if self.provider.lock().is_some() {
            return;
        }

        // The dialect selects the status queries the monitors will use, and the provider is
        // cached for the process lifetime, so a dialect guessed before any connection exists
        // binds the monitors to queries that may not exist on this deployment — permanently,
        // and silently, because an absent object is reported as "no deployment" rather than
        // as an error. Wait for confirmation; the execute path retries this on every call.
        if !ctx.plugin_service.is_dialect_confirmed() {
            log::debug!(
                "[BlueGreenPlugin, bgdId: '{}'] deferring initialization until the dialect is confirmed",
                resolve_bgd_id(&ctx.props())
            );
            return;
        }

        let db_dialect = ctx.plugin_service.dialect();
        let bg_info = match db_dialect.blue_green_info() {
            Some(info) => info,
            None => return,
        };

        let props = ctx.props();
        let bgd_id = resolve_bgd_id(&props);

        // Store the resolved bgd_id so debug/observability reflects the actual value.
        *self.bgd_id.lock() = bgd_id.clone();

        let initial_host = host_hint
            .cloned()
            .or_else(|| ctx.plugin_service.current_host())
            .unwrap_or_else(|| {
                HostSpecBuilder::new()
                    .host(props.get("host").unwrap_or("localhost"))
                    .port(
                        props
                            .get("port")
                            .and_then(|p| p.parse().ok())
                            .unwrap_or(5432),
                    )
                    .build()
                    .unwrap()
            });

        // Status connections must use the monitoring properties so that
        // `blue-green-monitoring-*` overrides actually reach them.
        let monitoring_props = build_monitoring_properties(&props);

        // Container initialization installs one of these under the bgdId of every
        // connection whose chain holds this plugin, and this runs only on such a chain,
        // so an absent factory means the container was built some other way.
        let Some(factory) = ctx.core_services.bg_connect_factory(&bgd_id) else {
            debug_assert!(
                false,
                "container initialization did not install the bg connect factory"
            );
            log::warn!(
                "[BlueGreenPlugin, bgdId: '{bgd_id}'] no monitor connection factory on the \
                 shared container; a switchover will not be detected"
            );
            return;
        };
        let fns = factory(monitoring_props, db_dialect, bg_info);

        self.init_provider(
            &bgd_id,
            initial_host,
            props.clone(),
            fns.status,
            fns.topology,
            db_dialect,
            &ctx.core_services.storage_service,
            Arc::clone(&ctx.core_services),
        );
    }

    fn get_provider(&self) -> Option<Arc<BlueGreenStatusProvider>> {
        self.provider.lock().clone()
    }

    /// Returns how long (in nanoseconds) the last routing decision held the operation.
    /// Returns 0 if no routing was applied.
    pub fn hold_time_ns(&self) -> u64 {
        let start = self.start_time_ns.load(AtomicOrdering::Acquire);
        if start == 0 {
            return 0;
        }
        let end = self.end_time_ns.load(AtomicOrdering::Acquire);
        if end == 0 {
            // Still in progress — measure from start to now
            Self::now_ns().saturating_sub(start)
        } else {
            end.saturating_sub(start)
        }
    }

    /// Reset hold time tracking for a new operation.
    fn reset_hold_time(&self) {
        self.start_time_ns.store(0, AtomicOrdering::Release);
        self.end_time_ns.store(0, AtomicOrdering::Release);
    }

    /// Mark the start of a routing hold.
    fn start_hold_time(&self) {
        self.start_time_ns
            .store(Self::now_ns(), AtomicOrdering::Release);
    }

    /// Mark the end of a routing hold.
    fn end_hold_time(&self) {
        self.end_time_ns
            .compare_exchange(
                0,
                Self::now_ns(),
                AtomicOrdering::AcqRel,
                AtomicOrdering::Acquire,
            )
            .ok();
    }

    fn now_ns() -> u64 {
        static START: std::sync::OnceLock<Instant> = std::sync::OnceLock::new();
        let start = START.get_or_init(Instant::now);
        start.elapsed().as_nanos() as u64
    }

    /// Switchover did not leave the in-progress phase before the deadline.
    fn switchover_timeout(timeout_ms: u64) -> PluginError {
        PluginError::timeout(format!(
            "Blue/Green Deployment switchover is still in progress after {} ms. \
             Adjust \"{}\" to allow more time.",
            timeout_ms, BG_CONNECT_TIMEOUT_MS.name
        ))
    }

    /// No corresponding node appeared for `host` before the deadline.
    fn corresponding_node_timeout(host: &str, timeout_ms: u64) -> PluginError {
        PluginError::timeout(format!(
            "Blue/Green Deployment switchover is still in progress and a corresponding node \
             for '{host}' was not found after {timeout_ms} ms. \
             Adjust \"{}\" to allow more time.",
            BG_CONNECT_TIMEOUT_MS.name
        ))
    }

    /// Wait in a loop until the phase leaves IN_PROGRESS (Switchover) or the deadline passes.
    /// Returns Ok(()) when the phase changed, Err on timeout.
    async fn wait_for_phase_change(
        &self,
        deadline: Instant,
        timeout_ms: u64,
    ) -> Result<(), PluginError> {
        let Some(provider) = self.get_provider() else {
            return Ok(());
        };
        let mut rx = provider.status_receiver();

        loop {
            match rx.borrow_and_update().as_ref() {
                None => return Ok(()),
                Some(s) if s.phase != BlueGreenPhase::Switchover => return Ok(()),
                _ => {}
            }

            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(Self::switchover_timeout(timeout_ms));
            }

            // Wakes as soon as the provider publishes; no polling interval.
            if tokio::time::timeout(remaining, rx.changed()).await.is_err() {
                return Err(Self::switchover_timeout(timeout_ms));
            }
        }
    }

    /// Wait in a loop until a corresponding node is found, phase reaches COMPLETED, or deadline.
    async fn wait_for_corresponding_node(
        &self,
        host: &str,
        deadline: Instant,
        timeout_ms: u64,
    ) -> Result<Option<String>, PluginError> {
        let Some(provider) = self.get_provider() else {
            return Ok(None);
        };
        let mut rx = provider.status_receiver();

        loop {
            match rx.borrow_and_update().as_ref() {
                None => return Ok(None),
                Some(s) if s.phase == BlueGreenPhase::Completed => return Ok(None),
                Some(s) => {
                    if let Some((_, Some(target))) = s.corresponding_nodes.get(host) {
                        return Ok(Some(target.clone()));
                    }
                }
            }

            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(Self::corresponding_node_timeout(host, timeout_ms));
            }

            if tokio::time::timeout(remaining, rx.changed()).await.is_err() {
                return Err(Self::corresponding_node_timeout(host, timeout_ms));
            }
        }
    }

    /// Classify a connect error to determine if it's a login/auth failure.
    /// Login errors should not be retried during substitute routing.
    fn classify_connect_error(&self, error: &PluginError) -> ErrorCategory {
        let info = error.error_info();
        match info.sql_state.as_deref() {
            Some(sql_state) => {
                let provider = self.get_provider();
                let dialect = provider
                    .as_ref()
                    .map(|p| p.database_dialect())
                    .unwrap_or(crate::database_dialect::DatabaseDialect::Unknown);
                crate::error_manager::classify(dialect, sql_state, info.error_code)
            }
            None => ErrorCategory::Network,
        }
    }

    /// First rule matching `host` and `role`, or `None` for pass-through.
    ///
    /// A rule with no `host_match` matches any host of its role, and one with no
    /// `role_match` matches any role. Port is not part of the match: `host` is
    /// always a bare hostname or IP, so a rule keyed on it covers every port.
    fn find_connect_rule<'a>(
        status: &'a BlueGreenSummaryStatus,
        host: &str,
        role: Option<crate::monitoring::blue_green::BlueGreenRole>,
    ) -> Option<&'a crate::monitoring::blue_green::ConnectRoutingRule> {
        status
            .connect_routing
            .iter()
            .find(|rule| rule_matches(&rule.host_match, &rule.role_match, host, role))
    }

    /// Execute-side counterpart of [`find_connect_rule`], with the same match rules.
    fn find_execute_rule<'a>(
        status: &'a BlueGreenSummaryStatus,
        host: &str,
        role: Option<crate::monitoring::blue_green::BlueGreenRole>,
    ) -> Option<&'a crate::monitoring::blue_green::ExecuteRoutingRule> {
        status
            .execute_routing
            .iter()
            .find(|rule| rule_matches(&rule.host_match, &rule.role_match, host, role))
    }

    /// Record which host this connection opened against and the switchover counter
    /// value at that moment.
    ///
    /// Called after every successful open, including reconnects, so the recorded
    /// values always describe the connection currently in hand.
    fn stamp_connection(&self, host_spec: &HostSpec) {
        let epoch = self
            .get_provider()
            .map(|p| p.switchover_epoch())
            .unwrap_or(0);
        self.opened_epoch.store(epoch, AtomicOrdering::Release);
        *self.opened_host.lock() = Some(host_spec.host.to_lowercase());
    }

    /// Whether this connection predates a switchover that moved its host off the
    /// blue cluster, meaning it is still attached to a cluster that is no longer
    /// serving traffic.
    ///
    /// Both inputs are frozen at switchover time, so this keeps answering correctly
    /// long after the deployment completes and the provider has reset. Returns
    /// false when the host is unknown, matching the pass-through behaviour used
    /// elsewhere when no routing decision applies.
    fn is_stale_blue_connection(&self) -> bool {
        let Some(provider) = self.get_provider() else {
            return false;
        };

        if provider.switchover_epoch() <= self.opened_epoch.load(AtomicOrdering::Acquire) {
            return false;
        }

        let host = self.opened_host.lock().clone();
        match host {
            Some(host) => provider.is_stale_blue_host(&host),
            None => false,
        }
    }

    /// Records a winning token host against the green host key the rule named, so the
    /// provider can tell when every green node has taken on its blue name.
    ///
    /// A rule with no key carries no name-change information — a blue node reached by
    /// its own name, or a cluster-level endpoint that has no single name to change.
    fn report_iam_host(&self, plan: &IamHostPlan, candidate: &str) {
        if let Some(key) = &plan.report_as
            && let Some(provider) = self.get_provider()
        {
            provider.register_iam_host(key, candidate);
        }
    }

    /// One connect attempt with `iam_host` as the token host for its duration.
    async fn attempt_with_iam_host<D, P>(
        &self,
        redirected: &HostSpec,
        ctx: &PipelineContext<'_, D, P>,
        iam_host: &str,
        connect_func: &OpenFunc<'_, D>,
    ) -> Result<D::Wrapper, PluginError>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        let _guard = IamHostGuard::set(
            ctx,
            iam_host,
            redirected.is_port_specified().then_some(redirected.port),
        );
        connect_func(redirected).await
    }

    /// Connect to a substituted target, alternating over the token hosts the rule named.
    ///
    /// Every target is a name, and during a rename that name is not always the one the
    /// node authenticates under, so the candidates name the token hosts to try. A chain
    /// with no IAM plugin takes a single plain attempt instead.
    ///
    /// During POST a green node may still answer to its own name or already answer to
    /// the blue name it is assuming, and only a rejected login distinguishes the two, so
    /// a login failure moves on to the next candidate. Every other error, and the login
    /// failure of the last candidate, is returned for the caller to classify.
    async fn connect_substituted<D, P>(
        &self,
        redirected: &HostSpec,
        ctx: &PipelineContext<'_, D, P>,
        iam_in_use: bool,
        iam_hosts: &IamHostPlan,
        connect_func: &OpenFunc<'_, D>,
    ) -> Result<D::Wrapper, PluginError>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        if !iam_in_use {
            return connect_func(redirected).await;
        }

        let bgd_id = self.bgd_id.lock().clone();

        // Splitting the last candidate off keeps "try the next one" and "give up" as
        // separate code paths, so neither needs a bounds check to tell them apart.
        let Some((last, earlier)) = iam_hosts.candidates.split_last() else {
            return Err(PluginError::configuration(format!(
                "Blue/Green switchover redirects this connection to '{}', which cannot be \
                 used to generate an IAM authentication token, and the routing rule names \
                 no host to use in its place.",
                redirected.host
            )));
        };

        log::debug!(
            "[BlueGreenPlugin, bgdId: '{bgd_id}'] connecting to '{}' with IAM host candidates {:?}",
            redirected.host,
            iam_hosts.candidates
        );

        for candidate in earlier {
            match self
                .attempt_with_iam_host(redirected, ctx, candidate, connect_func)
                .await
            {
                Ok(conn) => {
                    self.report_iam_host(iam_hosts, candidate);
                    return Ok(conn);
                }
                Err(e) => {
                    if self.classify_connect_error(&e) != ErrorCategory::Login {
                        return Err(e);
                    }
                    log::debug!(
                        "[BlueGreenPlugin, bgdId: '{bgd_id}'] IAM host '{candidate}' was rejected, trying the next candidate: {e}"
                    );
                }
            }
        }

        let conn = self
            .attempt_with_iam_host(redirected, ctx, last, connect_func)
            .await?;
        self.report_iam_host(iam_hosts, last);
        Ok(conn)
    }

    /// Shared routing loop for both `open` and `force_open`.
    /// Reads status, matches routing rules, and applies actions (suspend, substitute, etc.).
    async fn route_connect<D, P>(
        &self,
        host_spec: &HostSpec,
        ctx: &PipelineContext<'_, D, P>,
        iam_in_use: bool,
        connect_func: &OpenFunc<'_, D>,
    ) -> Result<D::Wrapper, PluginError>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        self.reset_hold_time();

        let timeout_ms =
            BG_CONNECT_TIMEOUT_MS.get_positive_ms(&ctx.props(), DEFAULT_BG_CONNECT_TIMEOUT_MS);
        let deadline = Instant::now() + Duration::from_millis(timeout_ms);
        let host_lower = host_spec.host.to_lowercase();
        let bgd_id = self.bgd_id.lock().clone();

        // Hold time spans the entire routing loop (set once before loop, end after)
        self.start_hold_time();

        loop {
            let status = match self.get_provider().and_then(|p| p.summary_status()) {
                Some(s) => s,
                None => {
                    self.end_hold_time();
                    return connect_func(host_spec).await;
                }
            };

            // A host with no role is not necessarily outside the deployment: an app may
            // address a blue or green node by its literal IP, which the role map cannot
            // key on. Rule lookup still runs, so the role-agnostic IP rules apply here
            // exactly as they do on the execute path. A host that matches nothing falls
            // through to the pass-through below.
            let role = status.role_by_host.get(&host_lower).copied();

            let rule = Self::find_connect_rule(&status, &host_lower, role);
            let Some(rule) = rule else {
                self.end_hold_time();
                log::debug!(
                    "[BlueGreenPlugin, bgdId: '{bgd_id}'] connect: no routing rule for host='{}' role={:?} phase={:?}, passing through",
                    host_lower,
                    role,
                    status.phase
                );
                return connect_func(host_spec).await;
            };

            match &rule.action {
                ConnectAction::Reject => {
                    self.end_hold_time();
                    log::info!(
                        "[BlueGreenPlugin, bgdId: '{bgd_id}'] connect rejected for host='{}' role={:?} phase={:?}",
                        host_lower,
                        role,
                        status.phase
                    );
                    return Err(PluginError::configuration(
                        "Connection rejected: blue/green switchover in progress, endpoint is no longer valid.",
                    ));
                }
                ConnectAction::Substitute {
                    target_host,
                    iam_hosts,
                } => {
                    let mut redirected = host_spec.clone();
                    redirected.host = target_host.clone();
                    let _substitution = SubstitutionGuard::set(ctx);
                    match self
                        .connect_substituted(&redirected, ctx, iam_in_use, iam_hosts, connect_func)
                        .await
                    {
                        Ok(conn) => {
                            self.end_hold_time();
                            log::info!(
                                "[BlueGreenPlugin, bgdId: '{bgd_id}'] connect substituted host='{}' -> '{}' role={:?}, held for {}ms",
                                host_lower,
                                target_host,
                                role,
                                self.hold_time_ns() / 1_000_000
                            );
                            return Ok(conn);
                        }
                        Err(e) => {
                            // A login failure will not resolve by retrying the same
                            // substitute host, so surface it directly.
                            if self.classify_connect_error(&e) == ErrorCategory::Login {
                                self.end_hold_time();
                                return Err(e);
                            }

                            // Network failures are retried with a short backoff until
                            // the connect deadline, since a green node can briefly
                            // refuse connections while it takes over the blue node's
                            // identity. Returning the last error keeps the root cause.
                            if Instant::now() >= deadline {
                                self.end_hold_time();
                                return Err(e);
                            }

                            log::debug!(
                                "[BlueGreenPlugin, bgdId: '{bgd_id}'] substitute connect failed, retrying: {e}"
                            );
                            tokio::time::sleep(Duration::from_millis(SUSPEND_SLEEP_MS)).await;
                            continue;
                        }
                    }
                }
                ConnectAction::Suspend => {
                    log::info!(
                        "[BlueGreenPlugin, bgdId: '{bgd_id}'] suspending connect for host='{}' role={:?} during switchover",
                        host_lower,
                        role
                    );
                    if let Err(e) = self.wait_for_phase_change(deadline, timeout_ms).await {
                        self.end_hold_time();
                        log::warn!(
                            "[BlueGreenPlugin, bgdId: '{bgd_id}'] connect suspend timed out: {e}"
                        );
                        return Err(e);
                    }
                    log::info!(
                        "[BlueGreenPlugin, bgdId: '{bgd_id}'] switchover phase ended, resuming connect for host='{}' after {}ms",
                        host_lower,
                        self.hold_time_ns() / 1_000_000
                    );
                    // Loop back to re-read status and re-fetch routing after suspend
                    continue;
                }
                ConnectAction::SuspendUntilCorrespondingNodeFound => {
                    log::info!(
                        "[BlueGreenPlugin, bgdId: '{bgd_id}'] suspending connect for host='{}' role={:?} until a corresponding node is found",
                        host_lower,
                        role
                    );
                    match self
                        .wait_for_corresponding_node(&host_lower, deadline, timeout_ms)
                        .await
                    {
                        Ok(Some(target)) => {
                            self.end_hold_time();
                            log::info!(
                                "[BlueGreenPlugin, bgdId: '{bgd_id}'] corresponding node for host='{}' resolved to '{}' after {}ms",
                                host_lower,
                                target,
                                self.hold_time_ns() / 1_000_000
                            );
                            let mut redirected = host_spec.clone();
                            redirected.host = target;
                            let _substitution = SubstitutionGuard::set(ctx);
                            return connect_func(&redirected).await;
                        }
                        Ok(None) => {
                            // Provider gone or switchover completed. Re-reading status here
                            // would match this same rule again and spin until the connect
                            // deadline, so connect to the requested host directly.
                            self.end_hold_time();
                            log::debug!(
                                "[BlueGreenPlugin, bgdId: '{bgd_id}'] no corresponding node for host='{}' and switchover is no longer in progress, continuing with connect after {}ms",
                                host_lower,
                                self.hold_time_ns() / 1_000_000
                            );
                            return connect_func(host_spec).await;
                        }
                        Err(e) => {
                            self.end_hold_time();
                            log::warn!(
                                "[BlueGreenPlugin, bgdId: '{bgd_id}'] corresponding-node wait timed out for host='{}': {e}",
                                host_lower
                            );
                            return Err(e);
                        }
                    }
                }
            }
        }
    }
}

// ─── ConnectionPluginTrait ──────────────────────────────────────────────────

#[async_trait]
impl ConnectionPluginTrait for BlueGreenPlugin {
    fn subscribed_methods(&self) -> &HashSet<&'static str> {
        &self.subscribed_methods
    }

    async fn open<D, P>(
        &self,
        plugins: &[ConnectionPluginEnum],
        host_spec: &HostSpec,
        ctx: &PipelineContext<'_, D, P>,
        _is_initial_connection: bool,
        open_func: &OpenFunc<'_, D>,
    ) -> Result<D::Wrapper, PluginError>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        self.ensure_initialized(ctx, Some(host_spec));
        let iam_in_use = chain_has_iam_auth(plugins);
        let result = self
            .route_connect(host_spec, ctx, iam_in_use, open_func)
            .await;
        if result.is_ok() {
            self.stamp_connection(host_spec);
        }
        result
    }

    async fn force_open<D, P>(
        &self,
        plugins: &[ConnectionPluginEnum],
        host_spec: &HostSpec,
        ctx: &PipelineContext<'_, D, P>,
        _is_initial_connection: bool,
        force_open_func: &OpenFunc<'_, D>,
    ) -> Result<D::Wrapper, PluginError>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        // Only bypass routing when the caller explicitly sets the skip flag
        // (monitor connections set this property). Regular force_open calls still get routing.
        if ctx.props().get(BG_SKIP_ROUTING_IN_FORCE_CONNECT).is_some() {
            return force_open_func(host_spec).await;
        }

        self.ensure_initialized(ctx, Some(host_spec));
        let iam_in_use = chain_has_iam_auth(plugins);
        let result = self
            .route_connect(host_spec, ctx, iam_in_use, force_open_func)
            .await;
        if result.is_ok() {
            self.stamp_connection(host_spec);
        }
        result
    }

    /// Routing decisions depend on the host and the switchover phase, not on which
    /// call is being made, so `_method` is unused: every subscribed method is
    /// network-bound and is held or released as a group.
    async fn execute<'a, D, P>(
        &'a self,
        _plugins: &[ConnectionPluginEnum],
        wrapper: D::Wrapper,
        _method: &DBMethod,
        ctx: &PipelineContext<'_, D, P>,
        execute_func: ExecuteFunc<'a, D>,
    ) -> ExecuteOutput<D>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
        D::Wrapper: 'a,
    {
        self.ensure_initialized(ctx, None);

        // A connection opened before a switchover is still attached to the blue
        // cluster, which no longer serves traffic. Letting the call through would
        // silently read from and write to a cluster that has been retired, so close
        // the connection and surface the reason. The caller reconnects and lands on
        // the promoted cluster.
        if self.is_stale_blue_connection() {
            let bgd_id = self.bgd_id.lock().clone();
            let host = self.opened_host.lock().clone().unwrap_or_default();
            log::info!(
                "[BlueGreenPlugin, bgdId: '{bgd_id}'] closing connection to blue host='{host}': \
                 it was opened before a Blue/Green switchover and is no longer current"
            );
            ctx.plugin_service
                .request_dispose(STALE_BLUE_CONNECTION_MSG);
            return (
                Some(wrapper),
                Err(PluginError::configuration(STALE_BLUE_CONNECTION_MSG)),
            );
        }

        self.reset_hold_time();

        let timeout_ms =
            BG_CONNECT_TIMEOUT_MS.get_positive_ms(&ctx.props(), DEFAULT_BG_CONNECT_TIMEOUT_MS);
        let deadline = Instant::now() + Duration::from_millis(timeout_ms);
        let bgd_id = self.bgd_id.lock().clone();

        // Hold time spans the entire routing loop
        self.start_hold_time();

        // Outer routing loop for execute
        loop {
            let status = match self.get_provider().and_then(|p| p.summary_status()) {
                Some(s) => s,
                None => {
                    self.end_hold_time();
                    return execute_func(wrapper).await;
                }
            };

            let current_host = ctx
                .plugin_service
                .current_host()
                .map(|h| h.host.to_lowercase())
                .unwrap_or_default();
            let role = status.role_by_host.get(&current_host).copied();

            let rule = Self::find_execute_rule(&status, &current_host, role);
            let Some(rule) = rule else {
                log::debug!(
                    "[BlueGreenPlugin, bgdId: '{bgd_id}'] execute: no routing rule for host='{}' role={:?} phase={:?}, passing through",
                    current_host,
                    role,
                    status.phase
                );
                self.end_hold_time();
                return execute_func(wrapper).await;
            };

            match &rule.action {
                ExecuteAction::Suspend => {
                    log::info!(
                        "[BlueGreenPlugin, bgdId: '{bgd_id}'] suspending query for host='{}' role={:?} during switchover",
                        current_host,
                        role
                    );
                    // Wait until phase leaves Switchover or timeout
                    match self.wait_for_phase_change(deadline, timeout_ms).await {
                        Ok(()) => {
                            log::info!(
                                "[BlueGreenPlugin, bgdId: '{bgd_id}'] switchover phase ended, resuming query"
                            );
                            // Loop back to re-read status and check next routing
                            continue;
                        }
                        Err(e) => {
                            self.end_hold_time();
                            log::warn!(
                                "[BlueGreenPlugin, bgdId: '{bgd_id}'] switchover suspend timed out: {e}"
                            );
                            return (Some(wrapper), Err(e));
                        }
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::monitoring::blue_green::{BlueGreenRole, ConnectRoutingRule, ExecuteRoutingRule};
    use std::collections::HashMap;

    const BLUE: &str = "cl-pg.cluster-cx422ywmsto6.us-east-2.rds.amazonaws.com";
    const GREEN: &str = "cl-pg-green-qx70wm.cluster-cx422ywmsto6.us-east-2.rds.amazonaws.com";

    fn connect_rule(
        host_match: Option<&str>,
        role_match: Option<BlueGreenRole>,
        action: ConnectAction,
    ) -> ConnectRoutingRule {
        ConnectRoutingRule {
            host_match: host_match.map(str::to_string),
            role_match,
            action,
        }
    }

    fn execute_rule(
        host_match: Option<&str>,
        role_match: Option<BlueGreenRole>,
    ) -> ExecuteRoutingRule {
        ExecuteRoutingRule {
            host_match: host_match.map(str::to_string),
            role_match,
            action: ExecuteAction::Suspend,
        }
    }

    fn status(
        connect_routing: Vec<ConnectRoutingRule>,
        execute_routing: Vec<ExecuteRoutingRule>,
    ) -> BlueGreenSummaryStatus {
        let mut role_by_host = HashMap::new();
        role_by_host.insert(BLUE.to_string(), BlueGreenRole::Source);
        role_by_host.insert(GREEN.to_string(), BlueGreenRole::Target);
        BlueGreenSummaryStatus {
            phase: BlueGreenPhase::Switchover,
            role_by_host,
            corresponding_nodes: HashMap::new(),
            connect_routing,
            execute_routing,
        }
    }

    // ─── rule_matches ────────────────────────────────────────────────────────

    #[test]
    fn a_rule_with_no_criteria_matches_anything() {
        assert!(rule_matches(
            &None,
            &None,
            BLUE,
            Some(BlueGreenRole::Source)
        ));
        assert!(rule_matches(&None, &None, "10.0.0.1", None));
    }

    #[test]
    fn host_criterion_is_exact() {
        let host = Some(BLUE.to_string());
        assert!(rule_matches(&host, &None, BLUE, None));
        assert!(!rule_matches(&host, &None, GREEN, None));
    }

    #[test]
    fn role_criterion_matches_only_its_role() {
        let role = Some(BlueGreenRole::Source);
        assert!(rule_matches(
            &None,
            &role,
            BLUE,
            Some(BlueGreenRole::Source)
        ));
        assert!(!rule_matches(
            &None,
            &role,
            GREEN,
            Some(BlueGreenRole::Target)
        ));
    }

    // A host with no role is not part of the deployment as far as the role map is
    // concerned, so a rule that names a role must not claim it. Rules that name no role
    // still apply, which is how connections addressed by literal IP are caught.
    #[test]
    fn a_role_scoped_rule_never_matches_a_host_without_a_role() {
        assert!(!rule_matches(
            &None,
            &Some(BlueGreenRole::Source),
            "10.0.0.1",
            None
        ));
        assert!(rule_matches(
            &Some("10.0.0.1".to_string()),
            &None,
            "10.0.0.1",
            None
        ));
    }

    #[test]
    fn both_criteria_must_hold() {
        let host = Some(BLUE.to_string());
        let role = Some(BlueGreenRole::Source);
        assert!(rule_matches(
            &host,
            &role,
            BLUE,
            Some(BlueGreenRole::Source)
        ));
        assert!(!rule_matches(
            &host,
            &role,
            BLUE,
            Some(BlueGreenRole::Target)
        ));
        assert!(!rule_matches(
            &host,
            &role,
            GREEN,
            Some(BlueGreenRole::Source)
        ));
    }

    // ─── Rule lookup ─────────────────────────────────────────────────────────

    #[test]
    fn connect_lookup_returns_none_when_nothing_matches() {
        let s = status(vec![], vec![]);
        assert!(
            BlueGreenPlugin::find_connect_rule(&s, BLUE, Some(BlueGreenRole::Source)).is_none()
        );
    }

    #[test]
    fn connect_lookup_returns_the_first_match() {
        let s = status(
            vec![
                connect_rule(
                    Some(BLUE),
                    Some(BlueGreenRole::Source),
                    ConnectAction::Suspend,
                ),
                connect_rule(
                    Some(BLUE),
                    Some(BlueGreenRole::Source),
                    ConnectAction::Reject,
                ),
            ],
            vec![],
        );

        let rule = BlueGreenPlugin::find_connect_rule(&s, BLUE, Some(BlueGreenRole::Source))
            .expect("a rule matches");
        assert_eq!(rule.action, ConnectAction::Suspend);
    }

    // Port is not part of the match: a HostSpec always carries a port, so a rule keyed
    // on the hostname alone has to cover every port the caller might ask for.
    #[test]
    fn connect_lookup_ignores_the_port() {
        let s = status(
            vec![connect_rule(
                Some(BLUE),
                Some(BlueGreenRole::Source),
                ConnectAction::Suspend,
            )],
            vec![],
        );
        assert!(
            BlueGreenPlugin::find_connect_rule(&s, BLUE, Some(BlueGreenRole::Source)).is_some()
        );
    }

    #[test]
    fn execute_lookup_matches_a_role_wide_rule() {
        let s = status(
            vec![],
            vec![execute_rule(None, Some(BlueGreenRole::Source))],
        );
        let rule = BlueGreenPlugin::find_execute_rule(&s, BLUE, Some(BlueGreenRole::Source))
            .expect("a rule matches");
        assert_eq!(rule.action, ExecuteAction::Suspend);
    }

    #[test]
    fn execute_lookup_matches_an_ip_rule_for_a_host_without_a_role() {
        let s = status(vec![], vec![execute_rule(Some("10.0.0.1"), None)]);
        assert!(BlueGreenPlugin::find_execute_rule(&s, "10.0.0.1", None).is_some());
        assert!(BlueGreenPlugin::find_execute_rule(&s, "10.0.0.9", None).is_none());
    }

    // ─── Subscriptions ───────────────────────────────────────────────────────

    // Routing must be able to hold any call that reaches the server, so the plugin
    // subscribes to the driver's network-bound methods on top of its own connect ones.
    #[test]
    fn subscriptions_cover_connect_and_the_drivers_network_bound_methods() {
        let plugin = BlueGreenPlugin::new_uninitialized(&[db_method::QUERY, db_method::EXECUTE]);
        let methods = plugin.subscribed_methods();

        assert!(methods.contains(db_method::OPEN));
        assert!(methods.contains(db_method::FORCE_OPEN));
        assert!(methods.contains(db_method::QUERY));
        assert!(methods.contains(db_method::EXECUTE));
    }

    #[test]
    fn subscriptions_with_no_network_bound_methods_still_cover_connect() {
        let plugin = BlueGreenPlugin::new_uninitialized(&[]);
        assert_eq!(plugin.subscribed_methods().len(), 2);
    }

    // ─── Hold time ───────────────────────────────────────────────────────────

    #[test]
    fn hold_time_is_zero_before_any_routing_applies() {
        let plugin = BlueGreenPlugin::new_uninitialized(&[]);
        assert_eq!(plugin.hold_time_ns(), 0);
    }

    #[test]
    fn hold_time_is_measured_between_start_and_end() {
        let plugin = BlueGreenPlugin::new_uninitialized(&[]);
        plugin.start_hold_time();
        plugin.end_hold_time();
        // Both ends recorded, so the span is bounded rather than open-ended.
        let first = plugin.hold_time_ns();
        assert_eq!(first, plugin.hold_time_ns(), "a closed span must not grow");
    }

    // While a call is still held the end is unknown, so the elapsed time is measured
    // against now and keeps growing.
    #[test]
    fn hold_time_runs_from_the_start_while_still_held() {
        let plugin = BlueGreenPlugin::new_uninitialized(&[]);
        plugin.start_hold_time();
        let first = plugin.hold_time_ns();
        std::thread::sleep(Duration::from_millis(2));
        assert!(plugin.hold_time_ns() >= first);
    }

    #[test]
    fn resetting_clears_a_previous_hold() {
        let plugin = BlueGreenPlugin::new_uninitialized(&[]);
        plugin.start_hold_time();
        plugin.end_hold_time();
        plugin.reset_hold_time();
        assert_eq!(plugin.hold_time_ns(), 0);
    }

    // The first recorded end wins, so a later call cannot stretch the reported span.
    #[test]
    fn the_end_of_a_hold_is_recorded_once() {
        let plugin = BlueGreenPlugin::new_uninitialized(&[]);
        plugin.start_hold_time();
        plugin.end_hold_time();
        let first = plugin.hold_time_ns();
        std::thread::sleep(Duration::from_millis(2));
        plugin.end_hold_time();
        assert_eq!(plugin.hold_time_ns(), first);
    }

    // ─── bgd_id normalization ────────────────────────────────────────────────

    // The resolved id keys the provider map, so values that differ only in surrounding
    // whitespace must not each build their own provider and monitor pair.
    #[test]
    fn bgd_id_is_normalized_for_surrounding_whitespace() {
        for raw in ["1", " 1", "1 ", "  1  "] {
            let mut props = Properties::new();
            props.set("bgdId", raw);
            assert_eq!(resolve_bgd_id(&props), "1", "raw input {raw:?}");
        }
    }

    #[test]
    fn bgd_id_is_lowercased() {
        let mut props = Properties::new();
        props.set("bgdId", " Deployment-A ");
        assert_eq!(resolve_bgd_id(&props), "deployment-a");
    }

    #[test]
    fn bgd_id_falls_back_to_the_property_default() {
        assert_eq!(resolve_bgd_id(&Properties::new()), "1");
    }

    // ─── Stale blue connections ──────────────────────────────────────────────

    // Without a provider there is no switchover to compare against, which matches the
    // pass-through behaviour used elsewhere when no routing decision applies.
    #[test]
    fn a_connection_is_not_stale_without_a_provider() {
        let plugin = BlueGreenPlugin::new_uninitialized(&[]);
        assert!(!plugin.is_stale_blue_connection());
    }

    #[test]
    fn stamping_without_a_provider_records_the_host_at_epoch_zero() {
        let plugin = BlueGreenPlugin::new_uninitialized(&[]);
        let host = HostSpecBuilder::new()
            .host(BLUE)
            .port(5432)
            .build()
            .unwrap();

        plugin.stamp_connection(&host);

        assert_eq!(plugin.opened_epoch.load(AtomicOrdering::Acquire), 0);
        assert_eq!(plugin.opened_host.lock().as_deref(), Some(BLUE));
        assert!(!plugin.is_stale_blue_connection());
    }

    // The requested host is recorded rather than any substituted target, so the value
    // stays comparable against the provider's blue host set.
    #[test]
    fn the_stamped_host_is_lowercased() {
        let plugin = BlueGreenPlugin::new_uninitialized(&[]);
        let host = HostSpecBuilder::new()
            .host("CL-PG.Cluster-CX422YWMSTO6.us-east-2.rds.amazonaws.com")
            .port(5432)
            .build()
            .unwrap();

        plugin.stamp_connection(&host);

        assert_eq!(
            plugin.opened_host.lock().as_deref(),
            Some("cl-pg.cluster-cx422ywmsto6.us-east-2.rds.amazonaws.com")
        );
    }

    // ─── Identity ────────────────────────────────────────────────────────────

    #[test]
    fn plugins_compare_by_deployment_id() {
        let a = BlueGreenPlugin::new_uninitialized(&[]);
        let b = BlueGreenPlugin::new_uninitialized(&[]);
        assert_eq!(a, b);

        *b.bgd_id.lock() = "other".to_string();
        assert_ne!(a, b);
    }

    #[test]
    fn debug_output_reports_the_id_and_whether_it_is_initialised() {
        let plugin = BlueGreenPlugin::new_uninitialized(&[]);
        *plugin.bgd_id.lock() = "7".to_string();
        let rendered = format!("{plugin:?}");
        assert!(rendered.contains('7'));
        assert!(rendered.contains("initialized"));
    }

    // ─── IAM host alternation ────────────────────────────────────────────────

    mod iam_alternation {
        use super::*;
        use crate::connection_plugin_service::{PluginService, PluginServiceHolder};
        use crate::connection_provider::ConnectionProviderManager;
        use crate::core_services_container::CoreServicesContainer;
        use crate::driver_dialect::DatabaseFamily;
        use crate::errors::plugin_error::ErrorInfo;
        use crate::monitoring::blue_green::BlueGreenStatusProvider;
        use crate::tests::mock::{MockDialect, MockParser, MockWrapper};
        use std::future::Future;
        use std::pin::Pin;

        const GREEN_IP: &str = "10.0.0.2";

        /// The token host and port a single attempt was made with.
        type Attempt = (Option<String>, Option<String>);

        // Dropping the guard must leave the properties exactly as found.
        #[test]
        fn the_guard_suppresses_the_downstream_substitution_and_leaves_no_trace() {
            let env = Env::new();
            let ctx = env.ctx();

            {
                let _guard = SubstitutionGuard::set(&ctx);
                assert_eq!(
                    ctx.props().get(ENDPOINT_SUBSTITUTION_ROLE.name),
                    Some("none")
                );
            }

            assert_eq!(ctx.props().get(ENDPOINT_SUBSTITUTION_ROLE.name), None);
        }

        #[test]
        fn the_guard_restores_a_caller_supplied_role() {
            let env = Env::new().prop(ENDPOINT_SUBSTITUTION_ROLE.name, "reader");
            let ctx = env.ctx();

            {
                let _guard = SubstitutionGuard::set(&ctx);
                assert_eq!(
                    ctx.props().get(ENDPOINT_SUBSTITUTION_ROLE.name),
                    Some("none")
                );
            }

            assert_eq!(
                ctx.props().get(ENDPOINT_SUBSTITUTION_ROLE.name),
                Some("reader")
            );
        }

        // The `iamHost` spellings must agree with the plugin that reads them. They are
        // duplicated because that plugin only exists with the feature enabled.
        #[cfg(feature = "iam")]
        #[test]
        fn the_iam_property_keys_match_the_plugin_definitions() {
            use crate::plugins::iam::iam_auth_plugin::{IAM_DEFAULT_PORT, IAM_HOST};
            assert_eq!(IAM_HOST_KEY, IAM_HOST.name);
            assert_eq!(IAM_DEFAULT_PORT_KEY, IAM_DEFAULT_PORT.name);
        }

        /// Owns everything a [`PipelineContext`] borrows.
        struct Env {
            dialect: MockDialect,
            parser: MockParser,
            holder: PluginServiceHolder<MockDialect>,
            core: Arc<CoreServicesContainer>,
            providers: ConnectionProviderManager<MockDialect>,
            props: Properties,
        }

        impl Env {
            fn new() -> Self {
                let mut props = Properties::new();
                props.set("host", BLUE);
                props.set("port", "5432");
                let service = PluginService::<MockDialect>::new(
                    props.clone(),
                    format!("mock://{BLUE}:5432"),
                    DatabaseFamily::Postgres,
                    None,
                )
                .unwrap();
                Self {
                    dialect: MockDialect,
                    parser: MockParser,
                    holder: PluginServiceHolder::Full(service),
                    core: Arc::new(CoreServicesContainer::new()),
                    providers: ConnectionProviderManager::new(),
                    props,
                }
            }

            fn prop(mut self, key: &str, value: &str) -> Self {
                self.props.set(key, value);
                self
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
        }

        fn plugin_with_provider() -> (BlueGreenPlugin, Arc<BlueGreenStatusProvider>) {
            let plugin = BlueGreenPlugin::new_uninitialized(&[]);
            let provider = Arc::new(BlueGreenStatusProvider::for_test("1"));
            *plugin.provider.lock() = Some(Arc::clone(&provider));
            (plugin, provider)
        }

        fn host(name: &str, port: u16) -> HostSpec {
            HostSpecBuilder::new()
                .host(name)
                .port(port)
                .build()
                .unwrap()
        }

        fn driver_error(sql_state: &str) -> PluginError {
            PluginError::driver_with_info(
                std::io::Error::other(format!("simulated {sql_state}")),
                ErrorInfo {
                    sql_state: Some(sql_state.to_string()),
                    error_code: None,
                },
            )
        }

        const LOGIN_STATE: &str = "28P01";
        const NETWORK_STATE: &str = "08006";

        /// Terminal open function that records the token host each attempt carried and
        /// answers according to `outcome`.
        fn recording_open<'a>(
            ctx: &'a PipelineContext<'a, MockDialect, MockParser>,
            log: Arc<parking_lot::Mutex<Vec<Attempt>>>,
            outcome: impl Fn(Option<&str>) -> Result<(), PluginError> + Send + Sync + 'a,
        ) -> Box<OpenFunc<'a, MockDialect>> {
            Box::new(move |_host_spec: &HostSpec| {
                let props = ctx.props();
                let iam_host = props.get(IAM_HOST_KEY).map(str::to_string);
                let iam_port = props.get(IAM_DEFAULT_PORT_KEY).map(str::to_string);
                let result = outcome(iam_host.as_deref());
                log.lock().push((iam_host, iam_port));
                Box::pin(async move { result.map(|()| MockWrapper::new()) })
                    as Pin<Box<dyn Future<Output = Result<MockWrapper, PluginError>> + Send>>
            })
        }

        fn plan(candidates: &[&str], report_as: Option<&str>) -> IamHostPlan {
            IamHostPlan {
                candidates: candidates.iter().map(|c| c.to_string()).collect(),
                report_as: report_as.map(str::to_string),
            }
        }

        // A green node that has not yet taken on the blue name rejects a token issued
        // for it, and only a rejected login says so — hence the second attempt.
        #[tokio::test]
        async fn a_rejected_login_advances_to_the_next_candidate() {
            let env = Env::new();
            let ctx = env.ctx();
            let (plugin, provider) = plugin_with_provider();
            let log = Arc::new(parking_lot::Mutex::new(Vec::new()));

            let open = recording_open(&ctx, Arc::clone(&log), |iam_host| {
                if iam_host == Some(GREEN) {
                    Err(driver_error(LOGIN_STATE))
                } else {
                    Ok(())
                }
            });

            let result = plugin
                .connect_substituted(
                    &host(GREEN_IP, 5432),
                    &ctx,
                    true,
                    &plan(&[GREEN, BLUE], Some(GREEN)),
                    &open,
                )
                .await;

            assert!(result.is_ok(), "the blue name must be tried and succeed");
            assert_eq!(
                log.lock()
                    .iter()
                    .map(|(h, _)| h.clone())
                    .collect::<Vec<_>>(),
                vec![Some(GREEN.to_string()), Some(BLUE.to_string())]
            );
            assert!(
                provider.all_green_nodes_changed_name(),
                "the winning name must be reported to the provider"
            );
        }

        #[tokio::test]
        async fn the_port_travels_with_the_token_host() {
            let env = Env::new();
            let ctx = env.ctx();
            let plugin = BlueGreenPlugin::new_uninitialized(&[]);
            let log = Arc::new(parking_lot::Mutex::new(Vec::new()));
            let open = recording_open(&ctx, Arc::clone(&log), |_| Ok(()));

            plugin
                .connect_substituted(
                    &host(GREEN_IP, 3306),
                    &ctx,
                    true,
                    &plan(&[GREEN], None),
                    &open,
                )
                .await
                .expect("connect succeeds");

            assert_eq!(log.lock()[0].1.as_deref(), Some("3306"));
        }

        // A HostSpec with no port carries nothing to override the default with, so the
        // key stays absent rather than being written as zero.
        #[tokio::test]
        async fn an_unspecified_port_sets_no_default_port() {
            let env = Env::new();
            let ctx = env.ctx();
            let plugin = BlueGreenPlugin::new_uninitialized(&[]);
            let log = Arc::new(parking_lot::Mutex::new(Vec::new()));
            let open = recording_open(&ctx, Arc::clone(&log), |_| Ok(()));

            plugin
                .connect_substituted(
                    &host(GREEN_IP, crate::host_info::NO_PORT),
                    &ctx,
                    true,
                    &plan(&[GREEN], None),
                    &open,
                )
                .await
                .expect("connect succeeds");

            assert_eq!(log.lock()[0].1, None);
        }

        #[tokio::test]
        async fn the_first_success_stops_the_alternation() {
            let env = Env::new();
            let ctx = env.ctx();
            let (plugin, provider) = plugin_with_provider();
            let log = Arc::new(parking_lot::Mutex::new(Vec::new()));
            let open = recording_open(&ctx, Arc::clone(&log), |_| Ok(()));

            plugin
                .connect_substituted(
                    &host(GREEN_IP, 5432),
                    &ctx,
                    true,
                    &plan(&[GREEN, BLUE], Some(GREEN)),
                    &open,
                )
                .await
                .expect("connect succeeds");

            assert_eq!(log.lock().len(), 1);
            assert_eq!(log.lock()[0].0.as_deref(), Some(GREEN));
            // The green node answered to its own name, so its name has not changed.
            assert!(!provider.all_green_nodes_changed_name());
        }

        #[tokio::test]
        async fn every_candidate_rejected_returns_the_last_error() {
            let env = Env::new();
            let ctx = env.ctx();
            let (plugin, provider) = plugin_with_provider();
            let log = Arc::new(parking_lot::Mutex::new(Vec::new()));
            let open = recording_open(&ctx, Arc::clone(&log), |_| Err(driver_error(LOGIN_STATE)));

            let result = plugin
                .connect_substituted(
                    &host(GREEN_IP, 5432),
                    &ctx,
                    true,
                    &plan(&[GREEN, BLUE], Some(GREEN)),
                    &open,
                )
                .await;

            assert!(result.is_err());
            assert_eq!(log.lock().len(), 2, "both candidates must be tried");
            assert!(!provider.all_green_nodes_changed_name());
        }

        // Only a rejected login says a different token host might work. Anything else is
        // handed straight back for the routing loop's own retry handling.
        #[tokio::test]
        async fn a_non_login_failure_does_not_advance_to_the_next_candidate() {
            let env = Env::new();
            let ctx = env.ctx();
            let plugin = BlueGreenPlugin::new_uninitialized(&[]);
            let log = Arc::new(parking_lot::Mutex::new(Vec::new()));
            let open = recording_open(&ctx, Arc::clone(&log), |_| Err(driver_error(NETWORK_STATE)));

            let result = plugin
                .connect_substituted(
                    &host(GREEN_IP, 5432),
                    &ctx,
                    true,
                    &plan(&[GREEN, BLUE], Some(GREEN)),
                    &open,
                )
                .await;

            assert!(result.is_err());
            assert_eq!(log.lock().len(), 1);
        }

        #[tokio::test]
        // Targets are names now, so the walk must run for names or the alternation is
        // unreachable. The first candidate is the target, so one plain attempt.
        async fn a_hostname_target_walks_the_candidates() {
            let env = Env::new();
            let ctx = env.ctx();
            let (plugin, _provider) = plugin_with_provider();
            let log = Arc::new(parking_lot::Mutex::new(Vec::new()));
            let open = recording_open(&ctx, Arc::clone(&log), |_| Ok(()));

            plugin
                .connect_substituted(
                    &host(GREEN, 5432),
                    &ctx,
                    true,
                    &plan(&[GREEN, BLUE], Some(GREEN)),
                    &open,
                )
                .await
                .expect("connect succeeds");

            assert_eq!(log.lock().len(), 1, "the first candidate succeeds");
            assert_eq!(log.lock()[0].0.as_deref(), Some(GREEN));
        }

        // Nothing reads the token host without the IAM plugin, so setting it would only
        // be noise — and a plain connect says nothing about green node names.
        #[tokio::test]
        async fn a_chain_without_the_iam_plugin_takes_a_single_plain_attempt() {
            let env = Env::new();
            let ctx = env.ctx();
            let (plugin, provider) = plugin_with_provider();
            let log = Arc::new(parking_lot::Mutex::new(Vec::new()));
            let open = recording_open(&ctx, Arc::clone(&log), |_| Ok(()));

            plugin
                .connect_substituted(
                    &host(GREEN_IP, 5432),
                    &ctx,
                    false,
                    &plan(&[GREEN, BLUE], Some(GREEN)),
                    &open,
                )
                .await
                .expect("connect succeeds");

            assert_eq!(log.lock().as_slice(), [(None, None)]);
            assert!(!provider.all_green_nodes_changed_name());
        }

        // A target with no token host named for it cannot produce a working token, so
        // the attempt is not worth making.
        #[tokio::test]
        async fn an_empty_candidate_list_errors_without_connecting() {
            let env = Env::new();
            let ctx = env.ctx();
            let plugin = BlueGreenPlugin::new_uninitialized(&[]);
            let log = Arc::new(parking_lot::Mutex::new(Vec::new()));
            let open = recording_open(&ctx, Arc::clone(&log), |_| Ok(()));

            let result = plugin
                .connect_substituted(&host(GREEN_IP, 5432), &ctx, true, &plan(&[], None), &open)
                .await;

            assert!(result.is_err());
            assert!(log.lock().is_empty(), "no connection must be attempted");
        }

        #[tokio::test]
        async fn a_candidate_does_not_outlive_its_attempt() {
            let env = Env::new();
            let ctx = env.ctx();
            let plugin = BlueGreenPlugin::new_uninitialized(&[]);
            let log = Arc::new(parking_lot::Mutex::new(Vec::new()));
            let open = recording_open(&ctx, Arc::clone(&log), |_| Err(driver_error(LOGIN_STATE)));

            let _ = plugin
                .connect_substituted(
                    &host(GREEN_IP, 5432),
                    &ctx,
                    true,
                    &plan(&[GREEN, BLUE], None),
                    &open,
                )
                .await;

            let props = ctx.props();
            assert_eq!(props.get(IAM_HOST_KEY), None);
            assert_eq!(props.get(IAM_DEFAULT_PORT_KEY), None);
        }

        // A user who set `iamHost` themselves must still have it afterwards, so the
        // guard restores the prior value rather than removing the key.
        #[tokio::test]
        async fn a_user_supplied_token_host_survives_the_alternation() {
            let env = Env::new()
                .prop(IAM_HOST_KEY, "chosen.example.com")
                .prop(IAM_DEFAULT_PORT_KEY, "1234");
            let ctx = env.ctx();
            let plugin = BlueGreenPlugin::new_uninitialized(&[]);
            let log = Arc::new(parking_lot::Mutex::new(Vec::new()));
            let open = recording_open(&ctx, Arc::clone(&log), |_| Err(driver_error(LOGIN_STATE)));

            let _ = plugin
                .connect_substituted(
                    &host(GREEN_IP, 5432),
                    &ctx,
                    true,
                    &plan(&[GREEN, BLUE], None),
                    &open,
                )
                .await;

            // Each attempt saw its own candidate, not the user's value.
            assert_eq!(
                log.lock()
                    .iter()
                    .map(|(h, _)| h.clone())
                    .collect::<Vec<_>>(),
                vec![Some(GREEN.to_string()), Some(BLUE.to_string())]
            );

            let props = ctx.props();
            assert_eq!(props.get(IAM_HOST_KEY), Some("chosen.example.com"));
            assert_eq!(props.get(IAM_DEFAULT_PORT_KEY), Some("1234"));
        }

        // A green node can briefly refuse connections while it assumes the blue node's
        // identity, so a non-login failure is retried until the deadline.
        #[tokio::test]
        async fn a_non_login_failure_is_retried_until_the_connect_deadline() {
            let env = Env::new().prop(BG_CONNECT_TIMEOUT_MS.name, "250");
            let ctx = env.ctx();
            let (plugin, provider) = plugin_with_provider();
            provider.publish_for_test(status(
                vec![connect_rule(
                    Some(BLUE),
                    None,
                    ConnectAction::Substitute {
                        target_host: GREEN_IP.to_string(),
                        iam_hosts: plan(&[GREEN, BLUE], Some(GREEN)),
                    },
                )],
                vec![],
            ));

            let log = Arc::new(parking_lot::Mutex::new(Vec::new()));
            let open = recording_open(&ctx, Arc::clone(&log), |_| Err(driver_error(NETWORK_STATE)));

            let result = plugin
                .route_connect(&host(BLUE, 5432), &ctx, false, &open)
                .await;

            assert!(result.is_err());
            assert!(
                log.lock().len() > 1,
                "a network failure must be retried, saw {} attempt(s)",
                log.lock().len()
            );
        }

        /// The host an attempt dialled, and the endpoint substitution role it carried.
        type Redirect = (String, Option<String>);

        /// Terminal open function that records the host each attempt dialled and the
        /// endpoint substitution role in force while it ran.
        fn recording_target_open<'a>(
            ctx: &'a PipelineContext<'a, MockDialect, MockParser>,
            log: Arc<parking_lot::Mutex<Vec<Redirect>>>,
        ) -> Box<OpenFunc<'a, MockDialect>> {
            Box::new(move |host_spec: &HostSpec| {
                let role = ctx
                    .props()
                    .get(ENDPOINT_SUBSTITUTION_ROLE.name)
                    .map(str::to_string);
                log.lock().push((host_spec.host.clone(), role));
                Box::pin(async move { Ok(MockWrapper::new()) })
                    as Pin<Box<dyn Future<Output = Result<MockWrapper, PluginError>> + Send>>
            })
        }

        // Waiting for a corresponding node ends in a redirect to the green name, so it
        // needs the same suppression the substitute rules apply. Without it the host
        // this rule resolved is replaced again further down the chain.
        #[tokio::test]
        async fn a_resolved_corresponding_node_suppresses_the_downstream_substitution() {
            let env = Env::new();
            let ctx = env.ctx();
            let (plugin, provider) = plugin_with_provider();

            let mut waiting = status(
                vec![connect_rule(
                    Some(BLUE),
                    Some(BlueGreenRole::Source),
                    ConnectAction::SuspendUntilCorrespondingNodeFound,
                )],
                vec![],
            );
            waiting.phase = BlueGreenPhase::Post;
            waiting
                .corresponding_nodes
                .insert(BLUE.to_string(), (BLUE.to_string(), None));
            provider.publish_for_test(waiting.clone());

            // The wait ends only when a later status names the green counterpart.
            let resolver = Arc::clone(&provider);
            tokio::spawn(async move {
                let mut resolved = waiting;
                resolved.corresponding_nodes.insert(
                    BLUE.to_string(),
                    (BLUE.to_string(), Some(GREEN.to_string())),
                );
                resolver.publish_for_test(resolved);
            });

            let log = Arc::new(parking_lot::Mutex::new(Vec::new()));
            let open = recording_target_open(&ctx, Arc::clone(&log));

            plugin
                .route_connect(&host(BLUE, 5432), &ctx, false, &open)
                .await
                .expect("connect succeeds");

            assert_eq!(
                log.lock().as_slice(),
                [(GREEN.to_string(), Some("none".to_string()))],
                "the resolved green name must be dialled with substitution suppressed"
            );
            assert_eq!(ctx.props().get(ENDPOINT_SUBSTITUTION_ROLE.name), None);
        }
    }
}
