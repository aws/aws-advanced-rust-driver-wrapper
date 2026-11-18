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

//! Factories for building a [`MonitorConnectFn`] from a `DriverDialect`.
//!
//! Works for all drivers by using `query_executor` + `query_rows` to execute
//! queries. The returned closures are type-erased (`MonitorConnectFn`) so the
//! monitor doesn't need to know the concrete driver type.
//!
//! Two ways to open the underlying connection are offered. [`MonitorConnectContext`]
//! opens through the plugin chain, so auth plugins inject credentials into monitor
//! connections just as they do for user connections. [`make_monitor_connect_fn`]
//! connects directly via the dialect, and is the fallback for callers that cannot
//! supply the owned handles a plugin chain needs.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use async_trait::async_trait;
use tokio::sync::Mutex;

#[cfg(feature = "iam")]
use crate::AwsCredentialsProviderHandler;
use crate::connection_plugin_service::{PartialPluginService, PluginServiceHolder};
use crate::connection_props::ConnectionStringParser;
use crate::connection_provider::ConnectionProviderManager;
use crate::core_services_container::CoreServicesContainer;
use crate::database_dialect::{BlueGreenInfo, DatabaseDialect};
use crate::driver_dialect::{DriverDialect, QueryExecutor, SqlValue};
use crate::errors::plugin_error::PluginError;
use crate::host_info::HostSpec;
use crate::host_list_provider::monitoring_connection_adapter::MonitoringConnectionAdapter;
use crate::host_list_provider::{MonitoringConnectFn, MonitoringConnection};
use crate::pipeline_context::PipelineContext;
use crate::plugin_manager::{build_plugin_chain, run_force_open};
use crate::plugins::blue_green_plugin::IAM_HOST_KEY;
use crate::profile::ConfigurationProfile;
use crate::properties::Properties;

use super::status::StatusRowData;
use super::traits::{MonitorConnectFn, MonitorConnection, StatusQueryError};

/// Substring of the Postgres error meaning the deployment has no metadata to return.
const METADATA_UNAVAILABLE_ERROR_FRAGMENT: &str =
    "retrieving the blue/green fast switchover metadata";

/// Classify a failed status query: a syntax-class
/// error (missing function/table) or the Postgres metadata-retrieval error means the
/// deployment metadata is absent, and the connection stays usable. Anything else is
/// treated as a broken connection.
fn classify_status_query_error(
    error: crate::errors::plugin_error::DriverError,
) -> StatusQueryError {
    let is_syntax_class = error
        .info
        .sql_state
        .as_deref()
        .is_some_and(|state| state.starts_with("42"));

    let mut message = error.to_string();
    let mut source: Option<&(dyn std::error::Error + 'static)> = Some(&*error.source);
    while let Some(err) = source {
        message.push_str("; ");
        message.push_str(&err.to_string());
        source = err.source();
    }

    let mentions_metadata = message.contains(METADATA_UNAVAILABLE_ERROR_FRAGMENT);

    if is_syntax_class || mentions_metadata {
        StatusQueryError::MetadataUnavailable(message)
    } else {
        StatusQueryError::ConnectionUnusable(message)
    }
}

/// The connection factories a blue/green provider needs: one for the status
/// queries the monitors run, one for their dedicated topology provider.
pub struct BlueGreenConnectFns {
    pub status: MonitorConnectFn,
    pub topology: MonitoringConnectFn,
}

/// Produces the blue/green connection factories once the dialect is confirmed.
///
/// The properties are the monitoring properties, and the dialect and
/// [`BlueGreenInfo`] are the confirmed ones, so the queries the monitors run match
/// the deployment they are pointed at.
pub type BlueGreenConnectFactory =
    Arc<dyn Fn(Properties, DatabaseDialect, BlueGreenInfo) -> BlueGreenConnectFns + Send + Sync>;

/// The owned handles needed to open a connection through the plugin chain.
///
/// A plugin only ever borrows these from its [`PipelineContext`], and the monitor's
/// factories outlive any single pipeline call, so they are gathered where the
/// handles are owned and reach the blue/green plugin through the plugin service.
pub struct MonitorConnectContext<D: DriverDialect, P> {
    dialect: Arc<D>,
    parser: Arc<P>,
    original_url: String,
    configuration_profile: Option<Arc<ConfigurationProfile<D>>>,
    core_services: Arc<CoreServicesContainer>,
    #[cfg(feature = "iam")]
    credentials_handler: Option<Arc<dyn AwsCredentialsProviderHandler>>,
}

impl<D, P> MonitorConnectContext<D, P>
where
    D: DriverDialect + 'static,
    P: ConnectionStringParser + 'static,
{
    pub fn new(
        dialect: Arc<D>,
        parser: Arc<P>,
        original_url: String,
        configuration_profile: Option<Arc<ConfigurationProfile<D>>>,
        core_services: Arc<CoreServicesContainer>,
        #[cfg(feature = "iam")] credentials_handler: Option<Arc<dyn AwsCredentialsProviderHandler>>,
    ) -> Self {
        Self {
            dialect,
            parser,
            original_url,
            configuration_profile,
            core_services,
            #[cfg(feature = "iam")]
            credentials_handler,
        }
    }

    /// Type-erase into a [`BlueGreenConnectFactory`], discarding the generic
    /// parameters so the non-generic monitoring infrastructure can hold it.
    pub fn into_factory(self) -> BlueGreenConnectFactory {
        let cx = Arc::new(self);
        Arc::new(move |props, db_dialect, bg_info| BlueGreenConnectFns {
            status: Arc::clone(&cx).status_connect_fn(props, db_dialect, bg_info),
            topology: Arc::clone(&cx).topology_connect_fn(db_dialect),
        })
    }

    /// Opens a monitor connection through the plugin chain.
    ///
    /// Uses the force-open pipeline rather than the open pipeline: the monitoring
    /// properties carry the blue/green routing-bypass flag, which `force_open`
    /// honours. Routing a monitor connection could suspend it while waiting on the
    /// very status that connection exists to collect.
    async fn open_through_chain(
        &self,
        db_dialect: DatabaseDialect,
        host: &HostSpec,
        props: Properties,
    ) -> Result<D::Wrapper, PluginError> {
        let partial =
            PartialPluginService::new(props.clone(), self.original_url.clone(), db_dialect);
        let holder = PluginServiceHolder::<D>::Partial(partial);

        let plugins = build_plugin_chain(
            &props,
            self.configuration_profile.as_deref(),
            self.dialect.network_bound_methods(),
        )?;
        let cpm = ConnectionProviderManager::<D>::new();

        let ctx = PipelineContext::new(
            props,
            &*self.dialect,
            &*self.parser,
            &holder,
            Arc::clone(&self.core_services),
            &cpm,
            #[cfg(feature = "iam")]
            self.credentials_handler.as_deref(),
        );

        run_force_open::<D, P>(&plugins, host, &ctx, None, true).await
    }

    /// The factory the monitors use for their status connections.
    fn status_connect_fn(
        self: Arc<Self>,
        props: Properties,
        db_dialect: DatabaseDialect,
        bg_info: BlueGreenInfo,
    ) -> MonitorConnectFn {
        Arc::new(move |host: &HostSpec, iam_host: Option<&str>| {
            let cx = Arc::clone(&self);
            let host = host.clone();
            let mut connect_props = props.clone();
            let status_query = bg_info.status_query.clone();
            let status_exists_query = bg_info.status_exists_query;

            connect_props.set("host", &host.host);
            connect_props.set("port", host.port.to_string());

            // Each call clones the base properties, so parallel attempts to different
            // addresses cannot overwrite one another's token host.
            if let Some(iam_host) = iam_host {
                connect_props.set(IAM_HOST_KEY, iam_host);
            }

            Box::pin(async move {
                let wrapper = cx
                    .open_through_chain(db_dialect, &host, connect_props)
                    .await
                    .map_err(|e| -> Box<dyn std::error::Error + Send + Sync> { Box::new(e) })?;

                Ok(Box::new(DialectMonitorConnection {
                    wrapper: Mutex::new(Some(wrapper)),
                    dialect: Arc::clone(&cx.dialect),
                    status_query,
                    status_exists_query,
                }) as Box<dyn MonitorConnection>)
            })
        })
    }

    /// The factory the monitors' dedicated topology provider uses.
    fn topology_connect_fn(self: Arc<Self>, db_dialect: DatabaseDialect) -> MonitoringConnectFn {
        Arc::new(move |host_spec: HostSpec, mut props: Properties| {
            let cx = Arc::clone(&self);
            Box::pin(async move {
                props.set("host", &host_spec.host);
                props.set("port", host_spec.port.to_string());
                let socket_timeout = crate::timeouts::socket_timeout(&props);

                let wrapper = cx.open_through_chain(db_dialect, &host_spec, props).await?;

                let conn: Box<dyn MonitoringConnection> =
                    Box::new(MonitoringConnectionAdapter::new(
                        wrapper,
                        Arc::clone(&cx.dialect),
                        socket_timeout,
                    ));
                Ok(conn)
            })
                as Pin<
                    Box<
                        dyn Future<Output = Result<Box<dyn MonitoringConnection>, PluginError>>
                            + Send,
                    >,
                >
        })
    }
}

/// Build a [`MonitorConnectFn`] closure that creates monitor connections using
/// the given `DriverDialect`.
///
/// Captures the dialect, base properties, and blue/green queries at creation time.
/// Each invocation opens a new connection to the specified host.
///
/// Connects directly, bypassing the plugin chain, so no auth plugin contributes
/// credentials. Prefer [`MonitorConnectContext`] where the handles for a plugin
/// chain are available.
///
/// The token host argument is ignored: nothing in this path generates a token, so
/// there is no consumer for it.
pub fn make_monitor_connect_fn<D: DriverDialect + 'static>(
    dialect: Arc<D>,
    props: Properties,
    bg_info: BlueGreenInfo,
) -> MonitorConnectFn {
    Arc::new(move |host: &HostSpec, _iam_host: Option<&str>| {
        let dialect = Arc::clone(&dialect);
        let mut connect_props = props.clone();
        let status_query = bg_info.status_query.clone();
        let status_exists_query = bg_info.status_exists_query;

        connect_props.set("host", &host.host);
        connect_props.set("port", host.port.to_string());

        Box::pin(async move {
            let wrapper = dialect
                .create_client_wrapper(&connect_props)
                .await
                .map_err(|e| -> Box<dyn std::error::Error + Send + Sync> { Box::new(e) })?;

            Ok(Box::new(DialectMonitorConnection {
                wrapper: Mutex::new(Some(wrapper)),
                dialect,
                status_query,
                status_exists_query,
            }) as Box<dyn MonitorConnection>)
        })
    })
}

/// A monitor connection backed by a `DriverDialect::Wrapper`.
///
/// Uses `tokio::sync::Mutex` so the guard can be held across await points
/// (its MutexGuard is Send).
struct DialectMonitorConnection<D: DriverDialect + 'static> {
    wrapper: Mutex<Option<D::Wrapper>>,
    dialect: Arc<D>,
    status_query: String,
    status_exists_query: &'static str,
}

#[async_trait]
impl<D: DriverDialect + 'static> MonitorConnection for DialectMonitorConnection<D> {
    async fn is_valid(&self) -> bool {
        let mut guard = self.wrapper.lock().await;
        let Some(ref mut wrapper) = *guard else {
            return false;
        };

        let mut executor = self.dialect.query_executor(wrapper);
        executor.check_exists("SELECT 1").await.unwrap_or(false)
    }

    async fn close(&mut self) {
        *self.wrapper.lock().await = None;
    }

    async fn is_status_available(&self) -> Result<bool, Box<dyn std::error::Error + Send + Sync>> {
        let mut guard = self.wrapper.lock().await;
        let wrapper =
            guard
                .as_mut()
                .ok_or_else(|| -> Box<dyn std::error::Error + Send + Sync> {
                    "connection closed".into()
                })?;

        let mut executor = self.dialect.query_executor(wrapper);
        // A failing probe means the metadata is absent, not that the connection is
        // broken: on Postgres the regproc cast raises when the function does not
        // exist, and on MySQL the table lookup can be rejected outright. Report
        // unavailable rather than surfacing an error, so the caller does not tear
        // down a healthy connection.
        match executor.check_exists(self.status_exists_query).await {
            Ok(exists) => Ok(exists),
            Err(e) => {
                log::debug!("Blue/Green status availability probe failed: {e}");
                Ok(false)
            }
        }
    }

    async fn query_status(&self) -> Result<Vec<StatusRowData>, StatusQueryError> {
        let mut guard = self.wrapper.lock().await;
        let wrapper = guard
            .as_mut()
            .ok_or_else(|| StatusQueryError::ConnectionUnusable("connection closed".to_string()))?;

        let mut executor = self.dialect.query_executor(wrapper);
        let rows = executor
            .query_rows(&self.status_query)
            .await
            .map_err(classify_status_query_error)?;

        let mut result = Vec::with_capacity(rows.len());
        for row in rows {
            // Expected columns: version, endpoint, port, status, role
            if row.len() < 5 {
                continue;
            }

            let version = match &row[0] {
                SqlValue::Text(s) => s.clone(),
                _ => continue,
            };
            let endpoint = match &row[1] {
                SqlValue::Text(s) => s.clone(),
                _ => continue,
            };
            let port = match &row[2] {
                SqlValue::Int(i) => *i as u16,
                _ => continue,
            };
            let phase = match &row[3] {
                SqlValue::Text(s) => s.clone(),
                _ => String::new(),
            };
            let role = match &row[4] {
                SqlValue::Text(s) => s.clone(),
                _ => continue,
            };

            result.push(StatusRowData {
                version,
                endpoint,
                port,
                phase,
                role,
            });
        }

        Ok(result)
    }
}
