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
use tokio::{sync::Mutex as AsyncMutex, time::Duration};

use async_trait::async_trait;

use crate::{
    AnyResult, ClientWrapper, ConnectionStringParser, DriverDialect, HostAvailability, HostSpec,
    PipelineContext, PluginError, PluginServiceHolder, Properties, RdsUrlType, WrapperProperty,
    db_method::{self, DBMethod},
    error_handler::ErrorCategory,
    failover_error::FailoverError,
    host_list_provider::HostListProviderService,
    plugins::{
        ExecuteFunc, OpenFunc,
        connection_plugin::{ConnectionPlugin as ConnectionPluginEnum, PluginType},
        connection_plugin_trait::ConnectionPlugin,
        failover::failover_mode::FailoverMode,
        stale_dns::aurora_stale_dns_helper::AuroraStaleDnsHelper,
    },
    rds_utils, retry_util,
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

pub const ENABLE_CONNECT_FAILOVER: WrapperProperty = WrapperProperty::with_choices(
    "enableConnectFailover",
    Some("false"),
    "Enable/disable cluster-aware failover if the initial connection to the database fails due to a network exception. Note that this may result in a connection to a different instance in the cluster than was specified by the URL.",
    &["true", "false"],
);

pub const SKIP_FAILOVER_ON_INTERRUPTED_THREAD: WrapperProperty = WrapperProperty::with_choices(
    "skipFailoverOnInterruptedThread",
    Some("false"),
    "Enable to skip failover if the current thread is interrupted.",
    &["true", "false"],
);

/// Stub failover plugin.
///
/// Subscribes to all methods but performs no custom logic — delegates entirely
/// to the next plugin in the chain via the trait's default implementations.
/// Full enhanced failover is future work.

pub struct FailoverPlugin {
    subscribed_methods: HashSet<&'static str>,
    rds_url_type: Mutex<Option<RdsUrlType>>,
    failover_mode: Mutex<Option<FailoverMode>>,
    host_list_provider_service: Option<&'static dyn HostListProviderService>,
    stale_dns_helper: AsyncMutex<AuroraStaleDnsHelper>,
    closed_explicitly: Mutex<bool>,
    failover_timeout_ms_setting: u64,
    skip_failover_on_interrupted_thread: bool,
    is_in_transaction: Mutex<bool>,
}

impl std::fmt::Debug for FailoverPlugin {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FailoverPlugin")
            .field("rds_url_type", &self.rds_url_type.lock().unwrap())
            .field("failover_mode", &self.failover_mode)
            .field("closed_explicitly", &self.closed_explicitly.lock().unwrap())
            .field(
                "failover_timeout_ms_setting",
                &self.failover_timeout_ms_setting,
            )
            .field(
                "skip_failover_on_interrupted_thread",
                &self.skip_failover_on_interrupted_thread,
            )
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
        let props = &ctx.props;
        self.init_failover_mode(props)?;

        if !ENABLE_CONNECT_FAILOVER.get_bool(props) {
            let conn = self
                .stale_dns_helper
                .lock()
                .await
                .get_verified_connection(
                    is_initial_connection,
                    self.host_list_provider_service.unwrap(),
                    host_spec.clone(),
                    props,
                    plugins,
                    ctx,
                    open_func,
                )
                .await?;
            if let Some(_) = conn {
                return Ok(conn.unwrap());
            } else {
                return Err(PluginError::from(""));
                //throw new SQLException(Messages.get("Failover.unableToConnect"));
            }
        }

        let plugin_service = ctx.plugin_service;
        let hosts = plugin_service.hosts(&ctx.core_services);
        let host_spec_with_availability = hosts
            .iter()
            .filter(|x| x.host_and_port() == host_spec.host_and_port())
            .next();

        let mut conn: Option<D::Wrapper> = None;
        if host_spec_with_availability.is_none()
            || host_spec_with_availability.unwrap().availability() != HostAvailability::NotAvailable
        {
            match self
                .stale_dns_helper
                .lock()
                .await
                .get_verified_connection(
                    is_initial_connection,
                    self.host_list_provider_service.unwrap(),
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
                    if !self.should_err_trigger_connection_switch(&e, plugin_service) {
                        return Err(e);
                    }
                }
            }

            plugin_service.set_availability(plugins, host_spec, HostAvailability::NotAvailable);

            match self.failover(plugins, plugin_service, props, ctx).await {
                Ok(_) => {}
                Err(err) => match err {
                    PluginError::Failover(FailoverError::Success { .. }) => {
                        conn = plugin_service.take_client_wrapper()
                    }
                    e => return Err(e),
                },
            }
        } else {
            plugin_service.refresh_host_list(plugins, &props).await?;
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

        /*
        if conn.is_none() {
            // This should be unreachable, the above logic will either get a connection successfully or throw an exception.
            unreachable!("Unable to connect");
            //throw new SQLException(Messages.get("Failover.unableToConnect"));
        }
        */

        if is_initial_connection {
            plugin_service.refresh_host_list(plugins, props).await?;
        }

        Ok(conn.unwrap())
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
        let props = &ctx.props;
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

        match execute_func(wrapper).await {
            (w, Ok(out)) => (w, Ok(out)),
            (w, Err(err)) => (
                w,
                Err(self
                    .deal_with_original_error(plugins, plugin_service, props, ctx, err)
                    .await),
            ),
        }
    }

    fn init_host_provider(
        &mut self,
        _initial_url: &str,
        _props: &Properties,
        host_list_provider_service: &'static dyn HostListProviderService,
        init_host_provider_func: &dyn Fn() -> Result<(), PluginError>,
    ) -> Result<(), PluginError> {
        self.host_list_provider_service = Some(host_list_provider_service);
        init_host_provider_func()
    }
}

impl FailoverPlugin {
    pub fn new(props: &Properties) -> Self {
        Self {
            subscribed_methods: HashSet::from([
                db_method::OPEN,
                db_method::NOTIFY_NODE_LIST_CHANGED,
            ]),
            rds_url_type: None.into(),
            failover_mode: None.into(),
            host_list_provider_service: None,
            stale_dns_helper: AuroraStaleDnsHelper::new().into(),
            closed_explicitly: false.into(),
            failover_timeout_ms_setting: FAILOVER_TIMEOUT_MS.get_u64(props).unwrap_or(300000),
            skip_failover_on_interrupted_thread: SKIP_FAILOVER_ON_INTERRUPTED_THREAD
                .get_bool(props),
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
        if self.should_err_trigger_connection_switch(&err, plugin_service) {
            self.invalidate_current_connection(plugin_service);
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

    fn invalidate_current_connection<D>(&self, plugin_service: &PluginServiceHolder<D>)
    where
        D: DriverDialect + 'static,
    {
        let conn = plugin_service.take_client_wrapper();
        if let Some(conn) = conn {
            if plugin_service.is_in_transaction() {
                *self.is_in_transaction.lock().unwrap() = plugin_service.is_in_transaction();
                let _ = conn.rollback();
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

    /// Check whether the method provided can be executed directly without the failover functionality.
    /// * `method_name` - The name of the method that is being called
    /// Returns true if the method can be executed directly; false otherwise.
    fn can_direct_execute(&self, method_name: &str) -> bool {
        method_name == db_method::CONNECTION_CLOSE
            || method_name == db_method::CONNECTION_ISCLOSED
            || method_name == db_method::CONNECTION_ABORT
    }

    fn init_failover_mode(&self, props: &Properties) -> Result<(), PluginError> {
        if self.rds_url_type().is_none() {
            let mut failover_mode = self.failover_mode.lock().unwrap();
            *failover_mode = FAILOVER_MODE
                .get_string(props)
                .map(FailoverMode::try_from)
                .transpose()?;

            let mut rds_url_type = self.rds_url_type.lock().unwrap();
            let initial_host_spec = self
                .host_list_provider_service
                .unwrap()
                .initial_connection_host_spec();
            *rds_url_type = Some(rds_utils::identify_rds_type(
                &initial_host_spec.unwrap().host,
            ));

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

    fn is_strict_writer_failover_mode(&self) -> bool {
        *self.failover_mode.lock().unwrap().as_ref().unwrap() == FailoverMode::StrictWriter
    }

    fn should_err_trigger_connection_switch<D: DriverDialect + 'static>(
        &self,
        err: &PluginError,
        plugin_service: &PluginServiceHolder<D>,
    ) -> bool {
        if !self.is_failover_enabled(plugin_service) {
            //LOGGER.fine(() -> Messages.get("Failover.failoverDisabled"));
            return false;
        }

        if self.skip_failover_on_interrupted_thread {
            //LOGGER.fine(() -> Messages.get("Failover.skipFailoverOnInterruptedThread"));
            return false;
        }

        //TODO: SQLState check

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
        // Failover cannot be skipped (the current connection is broken) and cannot preserve an XA
        // branch. Fail fast so the transaction manager rolls the branch back.
        // TODO: add is_xa_transaction_active check
        /*
        if (this.pluginService.isXaTransactionActive()) {
            return Err(XaFailoverNotSupported);
        }
        */

        if *self.failover_mode.lock().unwrap().as_ref().unwrap() == FailoverMode::StrictWriter {
            self.failover_writer(plugins, plugin_service, props, ctx)
                .await
        } else {
            self.failover_reader().await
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
        if !plugin_service
            .force_refresh_host_list_with_timeout(
                plugins,
                props,
                true,
                self.failover_timeout_ms_setting,
            )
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

        // TODO: Verify if the skip should be Failover
        let _ = plugin_service.set_current_connection(
            plugins,
            conn,
            host_spec,
            Some(PluginType::Failover),
        );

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

        let timeout_duration = Duration::from_millis(self.failover_timeout_ms_setting);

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
            // "Transaction resolution unknown. Please re-configure session state if required and try
            // restarting transaction."
            //final String errorMessage = Messages.get("Failover.transactionResolutionUnknownError");
            //LOGGER.info(errorMessage);
            FailoverError::TransactionStateUnknown {
                cause: "transaction resolution unknown".into(),
                //TODO: What should this be? JDBC uses an empty constructor.
                new_host: "".into(),
            }
        } else {
            // "The active SQL connection has changed due to a connection failure. Please re-configure
            // session state if required. "
            //LOGGER.info(() -> Messages.get("Failover.connectionChangedError"));
            FailoverError::Success {
                cause: "connection changed".into(),
                //TODO: What should this be? JDBC uses an empty constructor.
                new_host: "".into(),
            }
        }
    }

    async fn failover_reader(&self) -> Result<(), PluginError> {
        Ok(())
    }
}
