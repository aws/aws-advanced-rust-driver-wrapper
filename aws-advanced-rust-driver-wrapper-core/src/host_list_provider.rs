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

//! Host list provider infrastructure — topology discovery strategies.

pub mod aurora_topology_utils;
pub mod cluster_topology_monitor;
pub mod cluster_topology_monitor_impl;
pub mod connection_string_host_list_provider;
pub mod host_list_provider_service;
pub mod monitoring_connection_adapter;
pub mod rds_host_list_provider;
pub mod topology_utils;
pub mod traits;

pub use aurora_topology_utils::AuroraTopologyUtils;
pub use cluster_topology_monitor::ClusterTopologyMonitor;
pub use cluster_topology_monitor_impl::{MonitoringConnectFn, MonitoringConnection};
pub use connection_string_host_list_provider::ConnectionStringHostListProvider;
pub use host_list_provider_service::HostListProviderService;
pub use rds_host_list_provider::RdsHostListProvider;
pub use topology_utils::TopologyUtils;
pub use traits::{DynamicHostListProvider, HostListProvider, StaticHostListProvider};

#[cfg(feature = "iam")]
use crate::AwsCredentialsProviderHandler;
use crate::connection_plugin_service::{PartialPluginService, PluginServiceHolder};
use crate::connection_props::ConnectionStringParser;
use crate::connection_provider::ConnectionProviderManager;
use crate::core_services_container::CoreServicesContainer;
use crate::database_dialect::{DatabaseDialect, HostListProviderType};
use crate::driver_dialect::DriverDialect;
use crate::errors::plugin_error::PluginError;
use crate::host_info::HostSpec;
use crate::pipeline_context::PipelineContext;
use crate::plugin_manager::{build_plugin_chain, run_force_open};
use crate::profile::ConfigurationProfile;
use crate::properties::Properties;
use monitoring_connection_adapter::MonitoringConnectionAdapter;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

/// Build a [`MonitoringConnectFn`] closure that opens monitoring connections
/// through the plugin chain.
///
/// The closure creates a [`PartialPluginService`], wraps it in a
/// [`PluginServiceHolder::Partial`], builds a plugin chain, and calls
/// [`run_force_open`]. Auth plugins (e.g., IAM) subscribe to `force_open` as well as
/// `open`, so credentials are still injected, while plugins that reshape the user's
/// initial connection — endpoint substitution and role verification — stay out of
/// the monitoring path. A monitor must reach the host it asked for.
///
/// This is the type-erasure boundary: the generic `D` and `P` are captured
/// inside the closure and never exposed to the non-generic monitoring
/// infrastructure.
pub fn build_monitoring_connect_fn<D, P>(
    driver_dialect: Arc<D>,
    parser: Arc<P>,
    original_url: String,
    db_dialect: DatabaseDialect,
    configuration_profile: Option<Arc<ConfigurationProfile<D>>>,
    core_services: Arc<CoreServicesContainer>,
    #[cfg(feature = "iam")] credentials_handler: Option<Arc<dyn AwsCredentialsProviderHandler>>,
) -> MonitoringConnectFn
where
    D: DriverDialect + 'static,
    P: ConnectionStringParser + 'static,
{
    Arc::new(move |host_spec: HostSpec, mut props: Properties| {
        let dialect = Arc::clone(&driver_dialect);
        let parser = Arc::clone(&parser);
        let original_url = original_url.clone();
        let db_dialect = db_dialect;
        let config_profile = configuration_profile.clone();
        let core_services = Arc::clone(&core_services);
        #[cfg(feature = "iam")]
        let creds_handler = credentials_handler.clone();

        Box::pin(async move {
            props.set("host", &host_spec.host);
            props.set("port", host_spec.port.to_string());

            let partial = PartialPluginService::new(props.clone(), original_url, db_dialect);
            let holder = PluginServiceHolder::<D>::Partial(partial);

            let plugins = build_plugin_chain(
                &props,
                config_profile.as_deref(),
                dialect.network_bound_methods(),
            )?;
            let cpm = ConnectionProviderManager::<D>::new();

            let ctx = PipelineContext::new(
                props,
                &*dialect,
                &*parser,
                &holder,
                Arc::clone(&core_services),
                &cpm,
                #[cfg(feature = "iam")]
                creds_handler.as_deref(),
            );

            let wrapper = run_force_open::<D, P>(&plugins, &host_spec, &ctx, None, true).await?;

            let conn: Box<dyn MonitoringConnection> =
                Box::new(MonitoringConnectionAdapter::new(wrapper, dialect));
            Ok(conn)
        })
            as Pin<
                Box<dyn Future<Output = Result<Box<dyn MonitoringConnection>, PluginError>> + Send>,
            >
    })
}

/// Create the host list provider based on the dialect's declared type.
///
/// If `connect_fn` is provided and the provider is an `RdsHostListProvider`,
/// it will be set on the provider so that the topology monitor can open
/// connections to cluster nodes.
pub fn create_host_list_provider(
    dialect: DatabaseDialect,
    props: &Properties,
    dialect_confirmed: Arc<AtomicBool>,
    connect_fn: Option<MonitoringConnectFn>,
    core_services: Arc<CoreServicesContainer>,
) -> Arc<dyn HostListProvider> {
    match dialect.host_list_provider_type() {
        HostListProviderType::Rds => {
            let provider =
                RdsHostListProvider::new(props.clone(), dialect_confirmed, dialect, core_services)
                    .expect("Failed to create RdsHostListProvider");

            if let Some(connect_fn) = connect_fn {
                provider.set_connect_fn(connect_fn);
            }

            Arc::new(provider)
        }
        HostListProviderType::ConnectionString => {
            let host = props.get("host").unwrap_or("localhost").to_string();
            let port = props
                .get("port")
                .and_then(|p| p.parse::<u16>().ok())
                .unwrap_or_else(|| dialect.default_port());

            Arc::new(ConnectionStringHostListProvider::from_host_port(host, port))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::host_info::HostRole;
    use crate::tests::mock::{MockParser, ScriptedDialect};

    const WRITER_CLUSTER: &str = "db.cluster-xyz.us-east-1.rds.amazonaws.com";

    /// A monitor must reach the host it asked for, without endpoint substitution or
    /// role verification. The empty role script fails any role query, so this only
    /// succeeds if the initial connection strategy plugin never runs.
    #[tokio::test]
    async fn monitoring_connections_bypass_the_initial_connection_strategy() {
        let mut props = Properties::new();
        props.set("wrapperPlugins", "initialConnection");

        let connect_fn = build_monitoring_connect_fn(
            Arc::new(ScriptedDialect::with_roles([])),
            Arc::new(MockParser),
            format!("mock://{WRITER_CLUSTER}:5432"),
            DatabaseDialect::from_code("aurora-pg").unwrap(),
            None,
            Arc::new(CoreServicesContainer::new()),
            #[cfg(feature = "iam")]
            None,
        );

        let host_spec = HostSpec::new(
            "db".to_string(),
            WRITER_CLUSTER.to_string(),
            5432,
            HostRole::Writer,
            0,
        );

        let result = connect_fn(host_spec, props).await;
        assert!(result.is_ok(), "unexpected error: {:?}", result.err());
    }
}
