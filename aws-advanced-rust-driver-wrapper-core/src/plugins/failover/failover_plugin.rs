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

use std::{collections::HashSet};
use tokio::time::{Duration, Instant};

use async_trait::async_trait;

use crate::{
    AnyResult, ConnectionStringParser, DriverDialect, HostAvailability, HostSpec, PipelineContext,
    PluginError, PluginServiceHolder, Properties, RdsUrlType, WrapperProperty,
    db_method::{self, DBMethod},
    error_handler::ErrorCategory,
    host_list_provider::HostListProviderService,
    plugins::{
        ExecuteFunc, OpenFunc, connection_plugin::ConnectionPlugin as ConnectionPluginEnum,
        connection_plugin_trait::ConnectionPlugin, failover::failover_mode::FailoverMode,
        stale_dns::aurora_stale_dns_helper::AuroraStaleDnsHelper,
    },
    property_definition::CLUSTER_TOPOLOGY_REFRESH_RATE_MS,
};

pub enum FailoverError {
    Failed,
    Success,
    TransactionStateUnknown,
}

pub const FAILOVER_TIMEOUT_MS: WrapperProperty = WrapperProperty::new(
    "failoverTimeoutMs",
    Some("300000"),
    "Maximum allowed time for the failover process."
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
    &["true", "false"]
);

pub const SKIP_FAILOVER_ON_INTERRUPTED_THREAD: WrapperProperty = WrapperProperty::with_choices(
    "skipFailoverOnInterruptedThread",
    Some("false"),
    "Enable to skip failover if the current thread is interrupted.",
    &["true", "false"]
);

/// Stub failover plugin.
///
/// Subscribes to all methods but performs no custom logic — delegates entirely
/// to the next plugin in the chain via the trait's default implementations.
/// Full enhanced failover is future work.

// #[derive(Debug, PartialEq, Eq)]
pub struct FailoverPlugin {
    subscribed_methods: HashSet<&'static str>,
    rds_url_type: Option<RdsUrlType>,
    failover_mode: Option<FailoverMode>,
    host_list_provider_service: Option<&'static dyn HostListProviderService>,
    stale_dns_helper: AuroraStaleDnsHelper,
    closed_explicitly: bool,
    failover_timeout_ms_setting: u64,
    skip_failover_on_interrupted_thread: bool,
    is_in_transaction: bool,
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
        let props = ctx.props;
        self.init_failover_mode(&props)?;

        if !ENABLE_CONNECT_FAILOVER.get_bool(&props) {
            let conn = self
                .stale_dns_helper
                .get_verified_connection(
                    is_initial_connection,
                    self.host_list_provider_service.unwrap(),
                    host_spec.clone(),
                    &props,
                    plugins,
                    ctx,
                    open_func,
                )
                .await?;
            if let Some(c) = conn {
                return Ok(conn.unwrap());
            } else {
                return Err(PluginError::from(""));
                //throw new SQLException(Messages.get("Failover.unableToConnect"));
            }
        }

        let plugin_service = ctx.plugin_service;
        let host_spec_with_availability = plugin_service
            .hosts(&ctx.core_services)
            .iter()
            .filter(|x| x.host_and_port() == host_spec.host_and_port())
            .next();

        let conn: D::Wrapper;
        if host_spec_with_availability.is_none()
            || host_spec_with_availability.unwrap().availability() != HostAvailability::NotAvailable
        {
            match self
                .stale_dns_helper
                .get_verified_connection(
                    is_initial_connection,
                    self.host_list_provider_service.unwrap(),
                    host_spec.clone(),
                    &props,
                    plugins,
                    ctx,
                    open_func,
                )
                .await
            {
                Ok(c) => conn = c.unwrap(),
                Err(e) => {
                    if !self.should_err_trigger_connection_switch(&e, plugin_service) {
                        return Err(e);
                    }
                }
            }

            plugin_service.set_availability(plugins, host_spec, HostAvailability::NotAvailable);

            match self.failover().await {
                Ok(_) => {}
                Err(FailoverSuccessError) => conn = plugin_service.take_client_wrapper().unwrap(),
                Err(err) => return Err(err),
            }
        } else {
            plugin_service.refresh_host_list(plugins, &props).await?;
            match self.failover().await {
                Ok(_) => {}
                Err(FailoverSuccessError) => conn = plugin_service.take_client_wrapper().unwrap(),
                Err(err) => return Err(err),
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
            plugin_service.refresh_host_list(plugins, &props).await?;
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
        let current_connection = plugin_service.take_client_wrapper();
        if plugin_service.take_client_wrapper().is_some()
            && !self.can_direct_execute(method.name())
            && !self.closed_explicitly
        {
            let res = self.pick_new_connection();
            match res {
                Ok(_) => {}
                Err(e) => return (wrapper, Err(e)),
            }
        }

        if self.can_direct_execute(method.name()) {
            if db_method::CONNECTION_CLOSE == method.name()
                || db_method::CONNECTION_ABORT == method.name()
            {
                self.closed_explicitly = true;
            }
            return execute_func(wrapper).await;
        }

        execute_func(wrapper).await
        /*
        } catch (final IllegalStateException e) {
          dealWithIllegalStateException(e, exceptionClass);
        } catch (final Exception e) {
          this.dealWithOriginalException(e, null, exceptionClass);
        }
        */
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
            rds_url_type: None,
            failover_mode: None,
            host_list_provider_service: None,
            stale_dns_helper: AuroraStaleDnsHelper::new(),
            closed_explicitly: false,
            failover_timeout_ms_setting: FAILOVER_TIMEOUT_MS.get_u64(props).unwrap_or(300000),
            skip_failover_on_interrupted_thread: SKIP_FAILOVER_ON_INTERRUPTED_THREAD.get_bool(props),
            is_in_transaction: false,
        }
    }

    fn pick_new_connection(&self) -> Result<(), PluginError> {
        if self.closed_explicitly {
            //LOGGER.fine(() -> Messages.get("Failover.connectionClosedExplicitly"));
            return Ok(());
        }

        self.failover()
    }

    /// Check whether the method provided can be executed directly without the failover functionality.
    /// * `method_name` - The name of the method that is being called
    /// Returns true if the method can be executed directly; false otherwise.
    fn can_direct_execute(&self, method_name: &str) -> bool {
        method_name == db_method::CONNECTION_CLOSE
            || method_name == db_method::CONNECTION_ISCLOSED
            || method_name == db_method::CONNECTION_ABORT
    }

    fn init_failover_mode(&mut self, props: &Properties) -> Result<(), PluginError> {
        if self.rds_url_type.is_none() {
            self.failover_mode = FAILOVER_MODE
                .get_string(props)
                .map(FailoverMode::try_from)
                .transpose()?;
        }
        Ok(())
    }

    fn is_failover_enabled<D: DriverDialect + 'static>(
        &self,
        plugin_service: &PluginServiceHolder<D>,
    ) -> bool {
        Some(RdsUrlType::RdsProxy) != self.rds_url_type
            && Some(RdsUrlType::RdsProxyEndpoint) != self.rds_url_type
            && !plugin_service.all_hosts().is_empty()
    }

    fn is_strict_writer_failover_mode(&self) -> bool {
        *self.failover_mode.as_ref().unwrap() == FailoverMode::StrictWriter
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

    async fn failover(&self) -> Result<(), PluginError> {
        // Failover cannot be skipped (the current connection is broken) and cannot preserve an XA
        // branch. Fail fast so the transaction manager rolls the branch back.
        // TODO: add is_xa_transaction_active check
        /*
        if (this.pluginService.isXaTransactionActive()) {
            return Err(XaFailoverNotSupported);
        }
        */

        if *self.failover_mode.as_ref().unwrap() == FailoverMode::StrictWriter {
            self.failover_writer().await
        } else {
            self.failover_reader().await
        }
    }

    async fn get_writer_connection(&self) -> Result<(), FailoverError> {
        //LOGGER.info(() -> Messages.get("Failover.startWriterFailover"));
        //this.servicesContainer.getImportantEventService().registerEvent(
        //    () -> Messages.get("Failover.startWriterFailover"));

        // It's expected that this method synchronously returns when topology is stabilized,
        // i.e. when cluster control plane has already chosen a new writer.
        if !plugin_service.force_refresh_host_list(true, self.failover_timeout_ms_setting) {
            /*
            if (this.failoverWriterFailedCounter != null) {
                this.failoverWriterFailedCounter.inc();
            }
            */
            //LOGGER.severe(Messages.get("Failover.unableToRefreshHostList"));
            Err(FailoverError::Failed)
        }

        results = retry_util::get_writer_connection(
            plugin_service,
            props,
            self,
            true,
            timeout_duration);

        /*
        if (results.getConnection() != null && results.getHostSpec() != null) {
            this.pluginService.setCurrentConnection(results.getConnection(), results.getHostSpec());
            results = null; // That prevents closing returned connection in the finally block.
        }
        */

        //LOGGER.fine(() -> Messages.get(
        //    "Failover.establishedConnection",
        //    new Object[]{this.pluginService.getCurrentHostSpec()}));
        Err(self.return_failover_success())
    }
    
    async fn failover_writer(&self) -> Result<(), PluginError> {
        /*
        TelemetryFactory telemetryFactory = this.pluginService.getTelemetryFactory();
        TelemetryContext telemetryContext = telemetryFactory.openTelemetryContext(
            TELEMETRY_WRITER_FAILOVER, TelemetryTraceLevel.NESTED);
        if (this.failoverWriterTriggeredCounter != null) {
          this.failoverWriterTriggeredCounter.inc();
        }
        */

        let failover_start_instant = Instant::now();
        let timeout_duration = Duration::from_millis(self.failover_timeout_ms_setting);

        RetryUtil.Results results = null;

        /*
    try {
        //LOGGER.info(() -> Messages.get("Failover.startWriterFailover"));
        //this.servicesContainer.getImportantEventService().registerEvent(
        //    () -> Messages.get("Failover.startWriterFailover"));

        // It's expected that this method synchronously returns when topology is stabilized,
        // i.e. when cluster control plane has already chosen a new writer.
        if !plugin_service.force_refresh_host_list(true, self.failover_timeout_ms_setting) {
            /*
            if (this.failoverWriterFailedCounter != null) {
                this.failoverWriterFailedCounter.inc();
            }
            */
            //LOGGER.severe(Messages.get("Failover.unableToRefreshHostList"));
            Err(FailoverError::Failed)
        }

        results = retry_util::get_writer_connection(
            plugin_service,
            props,
            self,
            true,
            timeout_duration).await?;

        if (results.getConnection() != null && results.getHostSpec() != null) {
            this.pluginService.setCurrentConnection(results.getConnection(), results.getHostSpec());
        results = null; // That prevents closing returned connection in the finally block.

        //LOGGER.fine(() -> Messages.get(
        //    "Failover.establishedConnection",
        //    new Object[]{this.pluginService.getCurrentHostSpec()}));
        self.return_failover_success()
      }

    } catch (FailoverSuccessSQLException ex) {
      if (this.failoverWriterSuccessCounter != null) {
        this.failoverWriterSuccessCounter.inc();
      }
      if (telemetryContext != null) {
        telemetryContext.setSuccess(true);
        telemetryContext.setException(ex);
      }
      throw ex;
    } catch (TimeoutException ex) {
      if (telemetryContext != null) {
        telemetryContext.setSuccess(false);
        telemetryContext.setException(ex);
      }
      if (this.failoverWriterFailedCounter != null) {
        this.failoverWriterFailedCounter.inc();
      }
      // Throwable.getMessage() is nullable. The timeout raised by RetryUtil always carries a
      // message, so the fallback below is unreachable on current paths.
      final String timeoutMessage = ex.getMessage();
      throw new FailoverFailedSQLException(timeoutMessage != null
          ? timeoutMessage
          : Messages.get("Failover.unableToConnectToWriter"));
    } catch (Exception ex) {
      if (telemetryContext != null) {
        telemetryContext.setSuccess(false);
        telemetryContext.setException(ex);
      }
      if (this.failoverWriterFailedCounter != null) {
        this.failoverWriterFailedCounter.inc();
      }
      throw ex;
    } finally {
      final long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - failoverStartTimeNano);
      LOGGER.finest(() -> Messages.get(
          "Failover.writerFailoverElapsed",
          new Object[]{elapsedMs}));
      this.servicesContainer.getImportantEventService().registerEvent(
          () -> Messages.get("Failover.writerFailoverElapsed", new Object[]{elapsedMs}));

      if (results != null
          && this.pluginService.getCurrentConnection() != results.getConnection()
          && results.getConnection() != null) {
        try {
          results.getConnection().close();
        } catch (SQLException ex) {
          // do nothing
        }
      }

      if (telemetryContext != null) {
        telemetryContext.closeContext();
        if (this.telemetryFailoverAdditionalTopTraceSetting) {
          telemetryFactory.postCopy(telemetryContext, TelemetryTraceLevel.FORCE_TOP_LEVEL);
        }
      }
    }
    */
    }

    fn return_failover_success<D>(&self, plugin_service: &PluginServiceHolder<D>) -> FailoverError {
        if self.is_in_transaction || plugin_service.is_in_transaction() {
            plugin_service.set_in_transaction(false);
            // "Transaction resolution unknown. Please re-configure session state if required and try
            // restarting transaction."
            //final String errorMessage = Messages.get("Failover.transactionResolutionUnknownError");
            //LOGGER.info(errorMessage);
            FailoverError::TransactionStateUnknown
        } else {
            // "The active SQL connection has changed due to a connection failure. Please re-configure
            // session state if required. "
            //LOGGER.info(() -> Messages.get("Failover.connectionChangedError"));
            FailoverError::Success
        }
    }

    fn failover_reader() {}
}
