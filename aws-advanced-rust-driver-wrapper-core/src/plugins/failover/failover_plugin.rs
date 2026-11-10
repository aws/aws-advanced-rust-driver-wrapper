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

use std::{collections::HashSet, sync::Mutex};
use tokio::time::{Duration, Instant};

use async_trait::async_trait;

use crate::{
    AnyResult, ClientWrapper, ConnectionStringParser, DriverDialect, HostAvailability, HostRole,
    HostSpec, HostSpecBuilder, PipelineContext, PluginError, PluginServiceHolder, Properties,
    RdsUrlType, TransactionState, WrapperProperty,
    db_method::{self, DBMethod},
    error_handler::ErrorCategory,
    failover_error::FailoverError,
    plugins::{
        ExecuteFunc, OpenFunc,
        connection_plugin::{ConnectionPlugin as ConnectionPluginEnum, PluginType},
        connection_plugin_trait::ConnectionPlugin,
        failover::{failover_mode::FailoverMode, loop_result::LoopResult},
        stale_dns::aurora_stale_dns_helper::AuroraStaleDnsHelper,
    },
    property_definition, rds_utils, retry_util,
};

pub const FAILOVER_TIMEOUT_MS: WrapperProperty = WrapperProperty::new(
    "failoverTimeoutMs",
    Some("300000"),
    "Maximum allowed time for the failover process.",
);

pub const FAILOVER_MODE: WrapperProperty = WrapperProperty::new(
    "failoverMode",
    None,
    "Set node role to follow during failover.",
);

pub const FAILOVER_READER_HOST_SELECTOR_STRATEGY: WrapperProperty = WrapperProperty::new(
    "failoverReaderHostSelectorStrategy",
    Some("random"),
    "The strategy that should be used to select a new reader host while opening a new connection.",
);

pub const ENABLE_CONNECT_FAILOVER: WrapperProperty = WrapperProperty::with_choices(
    "enableConnectFailover",
    Some("false"),
    "Enable/disable cluster-aware failover if the initial connection to the database fails due to a network exception. Note that this may result in a connection to a different instance in the cluster than was specified by the URL.",
    &["true", "false"],
);

pub const SKIP_FAILOVER_ON_INTERRUPTED_THREAD: WrapperProperty = WrapperProperty::with_choices(
    "skipFailoverOnInterruptedThread",
    Some("false"),
    "When true, the plugin never starts a failover. Rust has no thread interruption, so \
     this disables failover unconditionally.",
    &["true", "false"],
);

/// Reported when a connect through a writer cluster endpoint lands on a reader
/// and the topology offers no instance-level writer to redirect to.
const STALE_DNS_NO_WRITER_MSG: &str = concat!(
    "the cluster writer endpoint resolved to a reader and the topology has no ",
    "instance-level writer to redirect to, which indicates stale DNS after a ",
    "failover. Retry the connection."
);

/// Failover plugin: reacts to connection failures by switching to a healthy
/// host and reports the outcome as a `FailoverError`.
pub struct FailoverPlugin {
    subscribed_methods: HashSet<&'static str>,
    rds_url_type: Mutex<Option<RdsUrlType>>,
    failover_mode: Mutex<Option<FailoverMode>>,
    stale_dns_helper: AuroraStaleDnsHelper,
    closed_explicitly: Mutex<bool>,
    is_in_transaction: Mutex<bool>,
}

impl std::fmt::Debug for FailoverPlugin {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FailoverPlugin")
            .field("rds_url_type", &self.rds_url_type.lock().unwrap())
            .field("failover_mode", &self.failover_mode)
            .field("closed_explicitly", &self.closed_explicitly.lock().unwrap())
            .field("is_in_transaction", &self.is_in_transaction)
            .finish()
    }
}

#[async_trait]
impl ConnectionPlugin for FailoverPlugin {
    fn subscribed_methods(&self) -> &HashSet<&'static str> {
        &self.subscribed_methods
    }

    async fn open<D, P>(
        &self,
        plugins: &[ConnectionPluginEnum],
        host_spec: &HostSpec,
        ctx: &PipelineContext<'_, D, P>,
        is_initial_connection: bool,
        open_func: &OpenFunc<'_, D>,
    ) -> Result<D::Wrapper, PluginError>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        let props = &ctx.props();
        self.init_failover_mode(ctx.plugin_service, props)?;
        // Reject negative failover timeout values on connect.
        if FAILOVER_TIMEOUT_MS.get_u64(props).is_none() {
            return Err(PluginError::configuration(format!(
                "Parameter '{}' must be a non-negative number of milliseconds.",
                FAILOVER_TIMEOUT_MS.name
            )));
        }

        if !ENABLE_CONNECT_FAILOVER.get_bool(props) {
            let conn = self
                .stale_dns_helper
                .get_verified_connection(
                    is_initial_connection,
                    host_spec.clone(),
                    props,
                    plugins,
                    ctx,
                    open_func,
                )
                .await?;
            if let Some(conn) = conn {
                return Ok(conn);
            } else {
                return Err(PluginError::HostSelection(
                    STALE_DNS_NO_WRITER_MSG.to_string(),
                ));
            }
        }

        let plugin_service = ctx.plugin_service;
        let hosts = plugin_service.hosts(&ctx.core_services);
        let host_spec_with_availability = hosts
            .iter()
            .find(|x| x.host_and_port() == host_spec.host_and_port());

        let mut conn: Option<D::Wrapper> = None;
        if host_spec_with_availability.is_none()
            || host_spec_with_availability.unwrap().availability() != HostAvailability::NotAvailable
        {
            match self
                .stale_dns_helper
                .get_verified_connection(
                    is_initial_connection,
                    host_spec.clone(),
                    props,
                    plugins,
                    ctx,
                    open_func,
                )
                .await
            {
                Ok(c) => conn = c,
                Err(e) => {
                    if !self.should_err_trigger_connection_switch(&e, plugin_service, props) {
                        return Err(e);
                    }

                    // Only reached when the direct connect failed with a switch-worthy
                    // error. Marking the host unavailable and failing over must stay
                    // scoped to this arm: doing it after a successful connect would
                    // move every connection off the host the caller asked for.
                    plugin_service.set_availability(
                        plugins,
                        host_spec,
                        HostAvailability::NotAvailable,
                    );

                    match self.failover(plugins, plugin_service, props, ctx).await {
                        Ok(_) => {}
                        Err(err) => match err {
                            PluginError::Failover(FailoverError::Success { .. }) => {
                                conn = plugin_service.take_client_wrapper()
                            }
                            e => return Err(e),
                        },
                    }
                }
            }
        } else {
            plugin_service.refresh_host_list(plugins, props).await?;
            match self.failover(plugins, plugin_service, props, ctx).await {
                Ok(_) => {}
                Err(err) => match err {
                    PluginError::Failover(FailoverError::Success { .. }) => {
                        conn = plugin_service.take_client_wrapper()
                    }
                    e => return Err(e),
                },
            }
        }

        // A successful connect can still yield no connection: the stale-DNS helper
        // reports "writer cluster endpoint resolved to a reader, and topology has no
        // instance-level writer to redirect to" that way. Report it instead of
        // unwrapping, so callers can retry rather than take a panic.
        let Some(conn) = conn else {
            return Err(PluginError::HostSelection(
                STALE_DNS_NO_WRITER_MSG.to_string(),
            ));
        };

        if is_initial_connection {
            plugin_service.refresh_host_list(plugins, props).await?;
        }

        Ok(conn)
    }

    async fn execute<'a, D, P>(
        &'a self,
        plugins: &[ConnectionPluginEnum],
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
        let plugin_service = ctx.plugin_service;
        let props = &ctx.props();
        let conn_exists = plugin_service.with_client_wrapper_mut(|_| ()).is_some();
        if conn_exists && !self.can_direct_execute(method.name()) && !self.is_closed_explicitly() {
            let res = self
                .pick_new_connection(plugins, plugin_service, props, ctx)
                .await;
            match res {
                Ok(_) => {}
                Err(e) => return (wrapper, Err(e)),
            }
        }

        if self.can_direct_execute(method.name()) {
            if db_method::CONNECTION_CLOSE == method.name()
                || db_method::CONNECTION_ABORT == method.name()
            {
                *self.closed_explicitly.lock().unwrap() = true;
            }
            return execute_func(wrapper).await;
        }

        // Capture whether the connection is mid-transaction before the call
        // consumes the wrapper. The pipeline takes the wrapper out of the plugin
        // service for the duration of execute, so once the call fails the service
        // can no longer report the transaction state; record it here so a
        // mid-transaction failover is reported as TransactionStateUnknown.
        let in_transaction = wrapper.transaction_state() == TransactionState::Active;

        match execute_func(wrapper).await {
            (w, Ok(out)) => (w, Ok(out)),
            (w, Err(err)) => {
                if in_transaction {
                    *self.is_in_transaction.lock().unwrap() = true;
                }
                (
                    w,
                    Err(self
                        .deal_with_original_error(plugins, plugin_service, props, ctx, err)
                        .await),
                )
            }
        }
    }
}

impl Default for FailoverPlugin {
    fn default() -> Self {
        Self::new()
    }
}

impl FailoverPlugin {
    pub fn new() -> Self {
        Self {
            subscribed_methods: HashSet::from([db_method::ALL]),
            rds_url_type: None.into(),
            failover_mode: None.into(),
            stale_dns_helper: AuroraStaleDnsHelper::default(),
            closed_explicitly: false.into(),
            is_in_transaction: false.into(),
        }
    }

    async fn deal_with_original_error<D, P>(
        &self,
        plugins: &[ConnectionPluginEnum],
        plugin_service: &PluginServiceHolder<D>,
        props: &Properties,
        ctx: &PipelineContext<'_, D, P>,
        err: PluginError,
    ) -> PluginError
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        if self.should_err_trigger_connection_switch(&err, plugin_service, props) {
            self.invalidate_current_connection(plugin_service).await;
            plugin_service.set_availability(
                plugins,
                &plugin_service.current_host().unwrap(),
                HostAvailability::NotAvailable,
            );
            if let Err(e) = self
                .pick_new_connection(plugins, plugin_service, props, ctx)
                .await
            {
                return e;
            }
        }
        err
    }

    async fn invalidate_current_connection<D>(&self, plugin_service: &PluginServiceHolder<D>)
    where
        D: DriverDialect + 'static,
    {
        // Read the transaction state off the connection being taken; the plugin
        // service no longer reports it once the wrapper is removed.
        let conn = plugin_service.take_client_wrapper();
        if let Some(mut conn) = conn
            && conn.transaction_state() == TransactionState::Active
        {
            *self.is_in_transaction.lock().unwrap() = true;
            // `rollbackOnSwitch=false` leaves the abandoned transaction to the server,
            // which rolls it back when the old connection closes.
            if property_definition::ROLLBACK_ON_SWITCH.get_bool(&plugin_service.props()) {
                let _ = conn.rollback().await;
            }
        }
    }

    fn is_closed_explicitly(&self) -> bool {
        *self.closed_explicitly.lock().unwrap()
    }

    async fn pick_new_connection<D, P>(
        &self,
        plugins: &[ConnectionPluginEnum],
        plugin_service: &PluginServiceHolder<D>,
        props: &Properties,
        ctx: &PipelineContext<'_, D, P>,
    ) -> Result<(), PluginError>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        if self.is_closed_explicitly() {
            //LOGGER.fine(() -> Messages.get("Failover.connectionClosedExplicitly"));
            return Ok(());
        }

        self.failover(plugins, plugin_service, props, ctx).await
    }

    /// Whether `method_name` can be executed directly, bypassing failover.
    ///
    /// Returns true for close/isClosed/abort, which must work on an already-failed
    /// connection; false otherwise.
    fn can_direct_execute(&self, method_name: &str) -> bool {
        method_name == db_method::CONNECTION_CLOSE
            || method_name == db_method::CONNECTION_ISCLOSED
            || method_name == db_method::CONNECTION_ABORT
    }

    fn init_failover_mode<D: DriverDialect + 'static>(
        &self,
        plugin_service: &PluginServiceHolder<D>,
        props: &Properties,
    ) -> Result<(), PluginError> {
        if self.rds_url_type().is_none() {
            let mut failover_mode = self.failover_mode.lock().unwrap();
            *failover_mode = FAILOVER_MODE
                .get_string(props)
                .map(FailoverMode::try_from)
                .transpose()?;

            let mut rds_url_type = self.rds_url_type.lock().unwrap();
            let initial_host_spec =
                plugin_service
                    .initial_connection_host_spec()
                    .ok_or_else(|| {
                        PluginError::configuration(
                            "failover: initial connection host spec is not set",
                        )
                    })?;
            *rds_url_type = Some(rds_utils::identify_rds_type(&initial_host_spec.host));

            if failover_mode.is_none() {
                *failover_mode = Some(if *rds_url_type == Some(RdsUrlType::RdsReaderCluster) {
                    FailoverMode::ReaderOrWriter
                } else {
                    FailoverMode::StrictWriter
                });
            }
        }
        Ok(())
    }

    fn rds_url_type(&self) -> Option<RdsUrlType> {
        *self.rds_url_type.lock().unwrap()
    }

    fn is_failover_enabled<D: DriverDialect + 'static>(
        &self,
        plugin_service: &PluginServiceHolder<D>,
    ) -> bool {
        Some(RdsUrlType::RdsProxy) != self.rds_url_type()
            && Some(RdsUrlType::RdsProxyEndpoint) != self.rds_url_type()
            && !plugin_service.all_hosts().is_empty()
    }

    fn failover_mode(&self) -> FailoverMode {
        *self.failover_mode.lock().unwrap().as_ref().unwrap()
    }

    fn is_strict_writer_failover_mode(&self) -> bool {
        *self.failover_mode.lock().unwrap().as_ref().unwrap() == FailoverMode::StrictWriter
    }

    fn should_err_trigger_connection_switch<D: DriverDialect + 'static>(
        &self,
        err: &PluginError,
        plugin_service: &PluginServiceHolder<D>,
        props: &Properties,
    ) -> bool {
        if !self.is_failover_enabled(plugin_service) {
            //LOGGER.fine(() -> Messages.get("Failover.failoverDisabled"));
            return false;
        }

        let skip_failover_on_interrupted_thread =
            SKIP_FAILOVER_ON_INTERRUPTED_THREAD.get_bool(props);

        if skip_failover_on_interrupted_thread {
            //LOGGER.fine(() -> Messages.get("Failover.skipFailoverOnInterruptedThread"));
            return false;
        }

        let err_cat = plugin_service.classify_plugin_error(err);
        if err_cat == ErrorCategory::Network {
            return true;
        }

        // For STRICT_WRITER failover mode when connection error indicate that the connection's in read-only mode,
        // initiate a failover by returning true.
        self.is_strict_writer_failover_mode() && err_cat == ErrorCategory::ReadOnly
    }

    async fn failover<D, P>(
        &self,
        plugins: &[ConnectionPluginEnum],
        plugin_service: &PluginServiceHolder<D>,
        props: &Properties,
        ctx: &PipelineContext<'_, D, P>,
    ) -> Result<(), PluginError>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        if *self.failover_mode.lock().unwrap().as_ref().unwrap() == FailoverMode::StrictWriter {
            self.failover_writer(plugins, plugin_service, props, ctx)
                .await
        } else {
            self.failover_reader(plugins, plugin_service, props, ctx)
                .await
        }
    }

    async fn get_writer_connection<D, P>(
        &self,
        plugins: &[ConnectionPluginEnum],
        plugin_service: &PluginServiceHolder<D>,
        props: &Properties,
        timeout_duration: Duration,
        ctx: &PipelineContext<'_, D, P>,
    ) -> Result<(), PluginError>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        //LOGGER.info(() -> Messages.get("Failover.startWriterFailover"));
        //this.servicesContainer.getImportantEventService().registerEvent(
        //    () -> Messages.get("Failover.startWriterFailover"));

        // It's expected that this method synchronously returns when topology is stabilized,
        // i.e. when cluster control plane has already chosen a new writer.
        let failover_timeout_ms_setting = FAILOVER_TIMEOUT_MS
            .get_u64(props)
            .ok_or_else(|| PluginError::from("Failed to parse failover timeout ms setting."))?;
        if !plugin_service
            .force_refresh_host_list_with_timeout(plugins, props, true, failover_timeout_ms_setting)
            .await?
        {
            /*
            if (this.failoverWriterFailedCounter != null) {
                this.failoverWriterFailedCounter.inc();
            }
            */
            //LOGGER.severe(Messages.get("Failover.unableToRefreshHostList"));
            return Err(PluginError::Failover(FailoverError::Failed {
                cause: "unable to refresh host list".into(),
            }));
        }

        let (conn, host_spec) = retry_util::get_writer_connection(
            plugins,
            plugin_service,
            props,
            Some(PluginType::Failover),
            true,
            timeout_duration,
            ctx,
        )
        .await?;

        let _ = plugin_service.set_current_connection(plugins, conn, host_spec, None);

        //LOGGER.fine(() -> Messages.get(
        //    "Failover.establishedConnection",
        //    new Object[]{this.pluginService.getCurrentHostSpec()}));
        Err(PluginError::Failover(
            self.return_failover_success(plugin_service),
        ))
    }

    async fn failover_writer<D, P>(
        &self,
        plugins: &[ConnectionPluginEnum],
        plugin_service: &PluginServiceHolder<D>,
        props: &Properties,
        ctx: &PipelineContext<'_, D, P>,
    ) -> Result<(), PluginError>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        /*
        TelemetryFactory telemetryFactory = this.pluginService.getTelemetryFactory();
        TelemetryContext telemetryContext = telemetryFactory.openTelemetryContext(
            TELEMETRY_WRITER_FAILOVER, TelemetryTraceLevel.NESTED);
        if (this.failoverWriterTriggeredCounter != null) {
          this.failoverWriterTriggeredCounter.inc();
        }
        */

        let failover_timeout_ms_setting = FAILOVER_TIMEOUT_MS
            .get_u64(props)
            .ok_or_else(|| PluginError::from("Failed to parse failover timeout ms setting."))?;
        let timeout_duration = Duration::from_millis(failover_timeout_ms_setting);

        match self
            .get_writer_connection(plugins, plugin_service, props, timeout_duration, ctx)
            .await
        {
            Ok(_) => Ok(()),
            Err(e) => match e {
                PluginError::Timeout(msg) => Err(PluginError::Failover(FailoverError::Failed {
                    cause: msg.into(),
                })),
                err => Err(err),
            },
        }
    }

    fn is_in_transaction(&self) -> bool {
        *self.is_in_transaction.lock().unwrap()
    }

    fn return_failover_success<D>(&self, plugin_service: &PluginServiceHolder<D>) -> FailoverError
    where
        D: DriverDialect + 'static,
    {
        if self.is_in_transaction() || plugin_service.is_in_transaction() {
            plugin_service.set_in_transaction(false);
            *self.is_in_transaction.lock().unwrap() = false;
            // "Transaction resolution unknown. Please re-configure session state if required and try
            // restarting transaction."
            //final String errorMessage = Messages.get("Failover.transactionResolutionUnknownError");
            //LOGGER.info(errorMessage);
            FailoverError::TransactionStateUnknown {
                cause: "transaction resolution unknown".into(),
            }
        } else {
            // "The active SQL connection has changed due to a connection failure. Please re-configure
            // session state if required. "
            //LOGGER.info(() -> Messages.get("Failover.connectionChangedError"));
            FailoverError::Success {
                cause: "connection changed".into(),
            }
        }
    }

    async fn failover_reader<D, P>(
        &self,
        plugins: &[ConnectionPluginEnum],
        plugin_service: &PluginServiceHolder<D>,
        props: &Properties,
        ctx: &PipelineContext<'_, D, P>,
    ) -> Result<(), PluginError>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        /*
        LOGGER.fine(() -> Messages.get("Failover.startReaderFailover"));
        this.servicesContainer.getImportantEventService().registerEvent(
            () -> Messages.get("Failover.startReaderFailover"));
        */
        let start = Instant::now();
        let failover_timeout_ms_setting = FAILOVER_TIMEOUT_MS
            .get_u64(props)
            .ok_or_else(|| PluginError::from("Failed to parse failover timeout ms setting."))?;
        let timeout_duration = Duration::from_millis(failover_timeout_ms_setting);

        // When we pass a timeout of 0, we inform the plugin service that it should update its topology without waiting
        // for it to get updated, since we do not need updated topology to establish a reader connection.
        if !plugin_service
            .force_refresh_host_list_with_timeout(plugins, props, false, 0)
            .await?
        {
            //LOGGER.severe(Messages.get("Failover.failoverReaderUnableToRefreshHostList"));
            return Err(PluginError::Failover(FailoverError::Failed {
                cause: Box::new(PluginError::from(
                    "Failover reader unable to refresh host list",
                )),
            }));
        }
        let result = self
            .get_reader_failover_connection(
                plugins,
                plugin_service,
                props,
                ctx,
                start,
                timeout_duration,
            )
            .await;
        match result {
            Ok((conn, host_spec)) => {
                plugin_service.set_current_connection(plugins, conn, host_spec, None);
            }
            Err(PluginError::Timeout(_err)) => {
                return Err(PluginError::Failover(FailoverError::Failed {
                    cause: "Failover unable to connect to reader".into(),
                }));
            }
            Err(err) => return Err(err),
        }
        Err(PluginError::Failover(
            self.return_failover_success(plugin_service),
        ))
    }

    async fn get_reader_failover_connection<D, P>(
        &self,
        plugins: &[ConnectionPluginEnum],
        plugin_service: &PluginServiceHolder<D>,
        props: &Properties,
        ctx: &PipelineContext<'_, D, P>,
        start: Instant,
        timeout_duration: Duration,
    ) -> Result<(D::Wrapper, HostSpec), PluginError>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        let mut original_writer: Option<HostSpec> = None;
        let mut is_original_writer_still_writer = false;
        let mut need_delay = false;
        loop {
            match self
                .loop_body(
                    plugins,
                    plugin_service,
                    props,
                    ctx,
                    &mut original_writer,
                    &mut is_original_writer_still_writer,
                    &mut need_delay,
                    &start,
                    &timeout_duration,
                )
                .await?
            {
                LoopResult::Connection(c, h) => return Ok((c, h)),
                LoopResult::Continue => (),
            }

            // All hosts failed. Keep trying until we hit the timeout.
            if start.elapsed() >= timeout_duration {
                break;
            }
        }
        Err(PluginError::Timeout("Failover reader timeout.".into()))
    }

    // Each parameter is a distinct piece of the reader-failover loop's state;
    // bundling them into a struct would only move the argument list elsewhere.
    #[allow(clippy::too_many_arguments)]
    // `HostSpec` has interior mutability (its availability is behind a lock), but
    // it is only read while used as a set key here, so the key hashes stay stable.
    #[allow(clippy::mutable_key_type)]
    async fn loop_body<D, P>(
        &self,
        plugins: &[ConnectionPluginEnum],
        plugin_service: &PluginServiceHolder<D>,
        props: &Properties,
        ctx: &PipelineContext<'_, D, P>,
        original_writer: &mut Option<HostSpec>,
        is_original_writer_still_writer: &mut bool,
        need_delay: &mut bool,
        start: &Instant,
        timeout_duration: &Duration,
    ) -> Result<LoopResult<D>, PluginError>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        if *need_delay {
            let sleep_duration = Duration::from_millis(100);
            tokio::time::sleep(sleep_duration).await;
        }
        *need_delay = true;
        // The roles in this list might not be accurate, depending on whether the new topology has become available yet.
        let hosts = plugin_service.hosts(&ctx.core_services);
        let mut reader_candidates: HashSet<HostSpec> = hosts
            .clone()
            .into_iter()
            .filter(|host_spec| host_spec.role == HostRole::Reader)
            .collect();

        if original_writer.is_none() {
            let new_original_writer = hosts
                .into_iter()
                .find(|host_spec| host_spec.role == HostRole::Writer);
            if new_original_writer.is_some()
                && (original_writer.is_none() || new_original_writer != *original_writer)
            {
                *original_writer = new_original_writer;
                *is_original_writer_still_writer = false;
            }
        }

        let failover_reader_host_selector_strategy = FAILOVER_READER_HOST_SELECTOR_STRATEGY
            .get_string(props)
            .ok_or_else(|| {
                PluginError::from("Failed to parse failover_reader_host_selector_strategy.")
            })?;

        // First, try all original readers
        let mut remaining_readers: HashSet<HostSpec> = reader_candidates.clone();
        while !remaining_readers.is_empty() && start.elapsed() < *timeout_duration {
            let mut reader_candidate: Option<HostSpec> = None;

            // No host found leaves `reader_candidate` as None.
            if let Ok(rc) = plugin_service.get_host_spec_by_strategy_from_hosts(
                plugins,
                &remaining_readers
                    .clone()
                    .into_iter()
                    .collect::<Vec<HostSpec>>()[..],
                Some(&HostRole::Reader),
                failover_reader_host_selector_strategy,
                ctx,
            ) {
                reader_candidate = Some(rc);
            }

            if reader_candidate.is_none() {
                // Try all readers assuming they all are available
                let all_available_readers: Vec<HostSpec> = remaining_readers
                    .clone()
                    .into_iter()
                    .map(|x| {
                        let builder = HostSpecBuilder::new();
                        builder
                            .copy_from(&x)
                            .availability(HostAvailability::Available)
                            .build()
                            .unwrap()
                    })
                    .collect();

                // No host found leaves `reader_candidate` as None.
                if let Ok(rc) = plugin_service.get_host_spec_by_strategy_from_hosts(
                    plugins,
                    &all_available_readers.into_iter().collect::<Vec<HostSpec>>()[..],
                    Some(&HostRole::Reader),
                    failover_reader_host_selector_strategy,
                    ctx,
                ) {
                    reader_candidate = Some(rc);
                }
            }

            match reader_candidate {
                None => {
                    /*
                    LOGGER.finest(
                        LogUtils.logTopology(new ArrayList<>(remainingReaders), Messages.get("Failover.readerCandidateNull")));
                    */
                    break;
                }
                Some(reader_candidate) => {
                    match self
                        .connect_to_reader_candidate(
                            plugins,
                            plugin_service,
                            ctx,
                            &mut reader_candidates,
                            &reader_candidate,
                            &mut remaining_readers,
                        )
                        .await
                    {
                        Ok(Some(loop_result)) => return Ok(loop_result),
                        Ok(None) => (),
                        Err(_) => {
                            remaining_readers.remove(&reader_candidate);
                        }
                    }
                }
            }
        }

        // We were not able to connect to any of the original readers. We will try connecting to the original writer,
        // which may have been demoted to a reader.
        if original_writer.is_none() || start.elapsed() > *timeout_duration {
            // No writer was found in the original topology, or we have timed out.
            return Ok(LoopResult::Continue);
        }

        if self.failover_mode() == FailoverMode::StrictReader && *is_original_writer_still_writer {
            // The original writer has been verified, so it is not valid when in STRICT_READER mode.
            return Ok(LoopResult::Continue);
        }

        match self
            .connect_to_original_writer(
                plugins,
                plugin_service,
                ctx,
                original_writer,
                is_original_writer_still_writer,
            )
            .await
        {
            Ok(Some(loop_result)) => return Ok(loop_result),
            Ok(None) => (),
            Err(_) => (),
        }
        Ok(LoopResult::Continue)
    }

    async fn connect_to_original_writer<D, P>(
        &self,
        plugins: &[ConnectionPluginEnum],
        plugin_service: &PluginServiceHolder<D>,
        ctx: &PipelineContext<'_, D, P>,
        original_writer: &mut Option<HostSpec>,
        is_original_writer_still_writer: &mut bool,
    ) -> Result<Option<LoopResult<D>>, PluginError>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        // Try the original writer, which may have been demoted to a reader.
        let mut candidate_conn = plugin_service
            .connect(
                plugins,
                original_writer.as_ref().unwrap(),
                ctx,
                Some(PluginType::Failover),
            )
            .await?;
        let role = plugin_service
            .get_host_role(&mut ctx.driver_dialect.query_executor(&mut candidate_conn))
            .await?;
        if role == HostRole::Reader || self.failover_mode() != FailoverMode::StrictReader {
            let builder = HostSpecBuilder::new();
            let updated_host_spec = builder
                .copy_from(original_writer.as_ref().unwrap())
                .role(role)
                .build()
                .unwrap();
            return Ok(Some(LoopResult::Connection(
                candidate_conn,
                updated_host_spec,
            )));
        }

        if role == HostRole::Writer {
            *is_original_writer_still_writer = true;
        } else {
            //LOGGER.fine(Messages.get("Failover.strictReaderUnknownHostRole", new Object[]{originalWriter.getUrl()}));
        }
        Ok(None)
    }

    // `HostSpec` has interior mutability (its availability is behind a lock), but
    // it is only read while used as a set key here, so the key hashes stay stable.
    #[allow(clippy::mutable_key_type)]
    async fn connect_to_reader_candidate<D, P>(
        &self,
        plugins: &[ConnectionPluginEnum],
        plugin_service: &PluginServiceHolder<D>,
        ctx: &PipelineContext<'_, D, P>,
        reader_candidates: &mut HashSet<HostSpec>,
        reader_candidate: &HostSpec,
        remaining_readers: &mut HashSet<HostSpec>,
    ) -> Result<Option<LoopResult<D>>, PluginError>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        let mut candidate_conn = plugin_service
            .connect(plugins, reader_candidate, ctx, Some(PluginType::Failover))
            .await?;
        // Since the roles in the host list might not be accurate, we execute a query to check the instance's role.
        let role = plugin_service
            .get_host_role(&mut ctx.driver_dialect.query_executor(&mut candidate_conn))
            .await?;
        if role == HostRole::Reader || self.failover_mode() != FailoverMode::StrictReader {
            let builder = HostSpecBuilder::new();
            let updated_host_spec = builder
                .copy_from(reader_candidate)
                .role(role)
                .build()
                .unwrap();
            return Ok(Some(LoopResult::Connection(
                candidate_conn,
                updated_host_spec,
            )));
        }
        // The role is WRITER or UNKNOWN, and we are in STRICT_READER mode, so the connection is not valid.
        remaining_readers.remove(reader_candidate);
        drop(candidate_conn);
        if role == HostRole::Writer {
            // The reader candidate is actually a writer, which is not valid when failoverMode is STRICT_READER.
            // We will remove it from the list of reader candidates to avoid retrying it in future iterations.
            reader_candidates.remove(reader_candidate);
        } else {
            /*
            LOGGER.fine(
                Messages.get("Failover.strictReaderUnknownHostRole", new Object[]{readerCandidate.getUrl()}));
            */
        }
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::connection_plugin_service::PluginService;
    use crate::connection_provider::ConnectionProviderManager;
    use crate::core_services_container::CoreServicesContainer;
    use crate::driver_dialect::DatabaseFamily;
    use crate::plugins::default_connection_plugin::DefaultConnectionPlugin;
    use crate::tests::mock::{MockParser, MockWrapper, ScriptedDialect};
    use rstest::rstest;
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::Arc;

    // HOST_AVAILABILITY_CACHE is global and keyed by host URL, and a topology refresh
    // re-applies whatever it holds, so these names are kept distinct from the ones other
    // plugin tests use.
    const WRITER_CLUSTER: &str = "fodb.cluster-abc123.us-east-1.rds.amazonaws.com";
    const GLOBAL_WRITER_CLUSTER: &str = "fo-global-db.global-abc123.global.rds.amazonaws.com";
    const WRITER_INSTANCE: &str = "fo-writer.abc123.us-east-1.rds.amazonaws.com";
    const READER_INSTANCE: &str = "fo-reader.abc123.us-east-1.rds.amazonaws.com";

    fn host(name: &str, role: HostRole) -> HostSpec {
        let host_id = name.split('.').next().unwrap_or(name).to_string();
        HostSpec::new(host_id, name.to_string(), 5432, role, 0)
    }

    /// Owns everything a [`PipelineContext`] borrows. Tests build one, then call
    /// [`Env::ctx`] to get a context pointing at it.
    struct Env {
        holder: PluginServiceHolder<ScriptedDialect>,
        dialect: ScriptedDialect,
        parser: MockParser,
        core: Arc<CoreServicesContainer>,
        providers: ConnectionProviderManager<ScriptedDialect>,
        plugins: Vec<ConnectionPluginEnum>,
        props: Properties,
    }

    impl Env {
        /// `roles` scripts the answers to the host-role query, one per verification:
        /// `true` reports a reader, `false` a writer.
        fn new(url_host: &str, roles: impl IntoIterator<Item = bool>) -> Self {
            let mut props = Properties::new();
            props.set("host", url_host);
            props.set("port", "5432");
            // Pin the dialect so resolution never depends on the shared endpoint cache.
            props.set("wrapper_dialect", "aurora-pg");

            let service = PluginService::<ScriptedDialect>::new(
                props.clone(),
                format!("mock://{url_host}:5432"),
                DatabaseFamily::Postgres,
                None,
            )
            .unwrap();
            let holder = PluginServiceHolder::Full(service);
            // The failover mode is derived from the initial host, so it has to be set
            // before open() runs.
            holder.set_initial_connection_host_spec(host(url_host, HostRole::Writer));

            Self {
                holder,
                dialect: ScriptedDialect::with_roles(roles),
                parser: MockParser,
                core: Arc::new(CoreServicesContainer::new()),
                providers: ConnectionProviderManager::new(),
                plugins: vec![ConnectionPluginEnum::DefaultConnectionPlugin(
                    DefaultConnectionPlugin::new(),
                )],
                props,
            }
        }

        fn topology(self, hosts: Vec<HostSpec>) -> Self {
            self.holder.set_hosts(hosts);
            self
        }

        fn prop(mut self, name: &str, value: &str) -> Self {
            self.props.set(name, value);
            self
        }

        fn ctx(&self) -> PipelineContext<'_, ScriptedDialect, MockParser> {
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

        /// How many scripted role answers are still unread. Zero means the connection's
        /// role was verified; a full script means it never was.
        fn unread_roles(&self) -> usize {
            self.dialect.query_bool_script.lock().unwrap().len()
        }
    }

    fn terminal() -> Box<OpenFunc<'static, ScriptedDialect>> {
        Box::new(|_host_spec: &HostSpec| {
            Box::pin(async { Ok(MockWrapper::new()) })
                as Pin<Box<dyn Future<Output = Result<MockWrapper, PluginError>> + Send>>
        })
    }

    #[tokio::test]
    async fn instance_endpoint_skips_the_role_verification() {
        let env = Env::new(WRITER_INSTANCE, [true])
            .topology(vec![host(WRITER_INSTANCE, HostRole::Writer)]);
        let ctx = env.ctx();

        let result = FailoverPlugin::new()
            .open(
                &env.plugins,
                &host(WRITER_INSTANCE, HostRole::Writer),
                &ctx,
                false,
                &*terminal(),
            )
            .await;

        assert!(result.is_ok());
        // The scripted answer is untouched: a non-cluster endpoint never asks.
        assert_eq!(env.unread_roles(), 1);
    }

    #[tokio::test]
    async fn writer_cluster_landing_on_the_writer_keeps_the_connection() {
        let env = Env::new(WRITER_CLUSTER, [false]).topology(vec![
            host(WRITER_INSTANCE, HostRole::Writer),
            host(READER_INSTANCE, HostRole::Reader),
        ]);
        let ctx = env.ctx();

        let result = FailoverPlugin::new()
            .open(
                &env.plugins,
                &host(WRITER_CLUSTER, HostRole::Writer),
                &ctx,
                false,
                &*terminal(),
            )
            .await;

        assert!(result.is_ok());
        assert_eq!(env.unread_roles(), 0);
    }

    #[tokio::test]
    async fn writer_cluster_landing_on_a_reader_redirects_to_the_writer() {
        let env = Env::new(WRITER_CLUSTER, [true]).topology(vec![
            host(WRITER_INSTANCE, HostRole::Writer),
            host(READER_INSTANCE, HostRole::Reader),
        ]);
        let ctx = env.ctx();

        let result = FailoverPlugin::new()
            .open(
                &env.plugins,
                &host(WRITER_CLUSTER, HostRole::Writer),
                &ctx,
                true,
                &*terminal(),
            )
            .await;

        // The reader connection is discarded and replaced by one to the writer instance.
        // Re-pointing the initial host at that instance only happens on the redirect, so
        // it is what separates this from simply handing back the connection as-is.
        assert!(result.is_ok());
        assert_eq!(env.unread_roles(), 0);
        assert_eq!(
            env.holder.initial_connection_host_spec().map(|h| h.host),
            Some(WRITER_INSTANCE.to_string())
        );
    }

    /// The redirect to the writer reconnects through the full chain, which re-enters this
    /// same failover plugin's `open`. That nested call must not wait on anything the outer
    /// call still holds.
    #[rstest]
    #[case::connect_failover_disabled("false")]
    #[case::connect_failover_enabled("true")]
    #[tokio::test]
    async fn stale_dns_redirect_through_the_chain_does_not_deadlock(
        #[case] connect_failover: &str,
    ) {
        let mut env = Env::new(WRITER_CLUSTER, [true])
            .prop(ENABLE_CONNECT_FAILOVER.name, connect_failover)
            .topology(vec![
                host(WRITER_INSTANCE, HostRole::Writer),
                host(READER_INSTANCE, HostRole::Reader),
            ]);
        env.plugins.insert(
            0,
            ConnectionPluginEnum::FailoverPlugin(FailoverPlugin::new()),
        );
        let ctx = env.ctx();

        let result = tokio::time::timeout(
            Duration::from_secs(5),
            env.plugins[0].open(
                &env.plugins,
                &host(WRITER_CLUSTER, HostRole::Writer),
                &ctx,
                true,
                &*terminal(),
            ),
        )
        .await
        .expect("open deadlocked while redirecting to the writer");

        assert!(result.is_ok());
        assert_eq!(env.unread_roles(), 0);
        assert_eq!(
            env.holder.initial_connection_host_spec().map(|h| h.host),
            Some(WRITER_INSTANCE.to_string())
        );
    }

    /// A writer cluster endpoint that resolves to a reader while topology still reports a
    /// cluster-shaped writer leaves nothing to redirect to. The connection is dropped and
    /// the condition surfaces as an error rather than a panic, on both connect paths.
    #[rstest]
    #[case::connect_failover_disabled("false")]
    #[case::connect_failover_enabled("true")]
    #[tokio::test]
    async fn stale_dns_without_an_instance_writer_is_reported(#[case] connect_failover: &str) {
        let env = Env::new(GLOBAL_WRITER_CLUSTER, [true])
            .prop(ENABLE_CONNECT_FAILOVER.name, connect_failover)
            .topology(vec![
                host(WRITER_CLUSTER, HostRole::Writer),
                host(READER_INSTANCE, HostRole::Reader),
            ]);
        let ctx = env.ctx();

        let result = FailoverPlugin::new()
            .open(
                &env.plugins,
                &host(GLOBAL_WRITER_CLUSTER, HostRole::Writer),
                &ctx,
                false,
                &*terminal(),
            )
            .await;

        let error = result.expect_err("expected stale DNS to be reported");
        assert!(matches!(error, PluginError::HostSelection(_)));
        assert!(error.to_string().contains("stale DNS"));
    }

    /// A timeout that is negative or not a number fails the connect, rather than the first
    /// failover.
    #[rstest]
    #[case::negative("-1")]
    #[case::not_a_number("abc")]
    #[tokio::test]
    async fn invalid_failover_timeout_fails_the_connect(#[case] timeout: &str) {
        let env = Env::new(WRITER_INSTANCE, [true]).prop(FAILOVER_TIMEOUT_MS.name, timeout);
        let ctx = env.ctx();

        let result = FailoverPlugin::new()
            .open(
                &env.plugins,
                &host(WRITER_INSTANCE, HostRole::Writer),
                &ctx,
                true,
                &*terminal(),
            )
            .await;

        let error = result.expect_err("expected the timeout to be rejected");
        assert!(matches!(error, PluginError::Configuration(_)));
        assert!(error.to_string().contains("failoverTimeoutMs"));
    }
}
