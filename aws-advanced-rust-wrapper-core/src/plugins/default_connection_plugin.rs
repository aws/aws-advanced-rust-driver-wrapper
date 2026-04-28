//! DefaultConnectionPlugin — terminal plugin in the chain.
//!
//! Handles connection establishment (open) using the DriverDialect and DatabaseDialect,
//! including topology discovery and instance switching.
//! For execute, it calls the provided execute_func directly on the wrapper.
//! Subscribes to all methods ("*"), same as Java's DefaultConnectionPlugin.

use super::connection_plugin::{AnyResult, ConnectionPlugin, ExecuteFunc, OpenFunc, PluginError};
use crate::connection_props::{instance_host_pattern_from_cluster_host, ConnectionStringParser};
use crate::dialect::{AuroraPgDatabaseDialect, DriverDialect};
use crate::properties::Properties;
use crate::property_definition;
use async_trait::async_trait;
use std::sync::Arc;

/// Terminal plugin in the chain. Owns the driver dialect, database dialect,
/// and connection string parser needed to create connections and query topology.
#[derive(Debug)]
pub struct DefaultConnectionPlugin<D: DriverDialect> {
    driver_dialect: Arc<D>,
    database_dialect: Arc<AuroraPgDatabaseDialect>,
    parser: Arc<dyn ConnectionStringParser>,
}

impl<D: DriverDialect> DefaultConnectionPlugin<D> {
    pub fn new(
        driver_dialect: Arc<D>,
        database_dialect: Arc<AuroraPgDatabaseDialect>,
        parser: Arc<dyn ConnectionStringParser>,
    ) -> Self {
        Self {
            driver_dialect,
            database_dialect,
            parser,
        }
    }
}

#[async_trait]
impl<D> ConnectionPlugin<D> for DefaultConnectionPlugin<D>
where
    D: DriverDialect + std::fmt::Debug + 'static,
{
    fn subscribed_methods(&self) -> &[&str] {
        &["*"]
    }

    /// Terminal open: ignores open_func (like Java's DefaultConnectionPlugin ignores connectFunc).
    /// Creates the initial wrapper, queries topology, and switches to the instance host if found.
    async fn open(
        &self,
        props: &Properties,
        _open_func: &OpenFunc<'_, D>,
    ) -> Result<D::Wrapper, PluginError> {
        let host = property_definition::HOST.get_string(props).map(|s| s.to_string());
        let port = property_definition::PORT.get_i64(props).map(|p| p as u16);

        log::debug!(
            "DefaultConnectionPlugin::open: initial props host={:?} port={:?}",
            host,
            port
        );

        let mut wrapper = self
            .driver_dialect
            .create_client_wrapper(props)
            .await
            .map_err(|e| Box::new(e) as PluginError)?;

        let pattern = instance_host_pattern_from_cluster_host(host.as_deref());
        log::debug!(
            "DefaultConnectionPlugin::open: instance_host_pattern={:?}",
            pattern.as_deref()
        );

        if let Some(ref pattern) = pattern {
            let default_port = port.unwrap_or(5432);
            let host_spec = self
                .driver_dialect
                .query_topology_row(&mut wrapper, &*self.database_dialect, pattern, default_port)
                .await
                .map_err(|e| Box::new(e) as PluginError)?;

            log::debug!(
                "DefaultConnectionPlugin::open: topology returned host_spec={:?}",
                host_spec.as_ref().map(|h| (&h.host_id, &h.host, h.port))
            );

            if let Some(host_spec) = host_spec {
                let url = self.parser.build_url(props, &host_spec.host, host_spec.port);
                log::debug!(
                    "DefaultConnectionPlugin::open: switching to host={} port={} url={:?}",
                    host_spec.host,
                    host_spec.port,
                    url
                );

                let new_props = self.parser.parse(&url).map_err(|e| {
                    Box::new(std::io::Error::new(
                        std::io::ErrorKind::InvalidInput,
                        format!("failed to parse host-specific URL: {e}"),
                    )) as PluginError
                })?;

                let new_wrapper = self
                    .driver_dialect
                    .create_client_wrapper(&new_props)
                    .await
                    .map_err(|e| Box::new(e) as PluginError)?;

                log::info!(
                    "DefaultConnectionPlugin::open: switched to instance host {}",
                    host_spec.host
                );
                return Ok(new_wrapper);
            }
        }

        log::debug!("DefaultConnectionPlugin::open: keeping initial wrapper");
        Ok(wrapper)
    }

    /// Terminal execute: calls execute_func directly on the wrapper.
    async fn execute<'a>(
        &'a self,
        wrapper: &'a mut D::Wrapper,
        method_name: &str,
        execute_func: &ExecuteFunc<'a, D>,
    ) -> Result<AnyResult, PluginError> {
        log::debug!("DefaultConnectionPlugin::execute method={}", method_name);
        execute_func(wrapper).await
    }
}
