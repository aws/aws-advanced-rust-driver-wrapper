//! Connection plugin manager with Open and Execute pipelines.
//!
//! - Open pipeline: calls DriverDialect::create_client_wrapper(props); connection is opened inside the wrapper constructor.
//!   For the POC, we then call DriverDialect::query_topology_row using the initial wrapper, build a host-specific
//!   connection string from the returned HostSpec, and create a new wrapper for that host.
//! - Execute pipeline: runs lambda with inner connection via wrapper's inner_mut

use crate::client_wrapper::ClientWrapper;
use crate::connection_props::{instance_host_pattern_from_cluster_host, ConnectionProps};
use crate::dialect::{AuroraPgDatabaseDialect, DriverDialect};
use crate::host_info::{HostRole, HostSpec};
use std::sync::Arc;

/// Connection plugin manager. Generic over the driver dialect D.
/// Holds a DatabaseDialect (Aurora PG for POC) and a DriverDialect D for wrapper creation and topology execution.
#[derive(Debug)]
pub struct ConnectionPluginManager<D>
where
    D: DriverDialect,
{
    client_wrapper: Option<D::Wrapper>,
    driver_dialect: Arc<D>,
    database_dialect: Arc<AuroraPgDatabaseDialect>,
    current_host: Option<HostSpec>,
    props: D::Props,
}

impl<D> ConnectionPluginManager<D>
where
    D: DriverDialect,
{
    pub fn new(driver_dialect: Arc<D>, props: D::Props) -> Self {
        Self {
            client_wrapper: None,
            driver_dialect,
            database_dialect: Arc::new(AuroraPgDatabaseDialect::default()),
            current_host: None,
            props,
        }
    }

    /// Open pipeline: ask the dialect to create the ClientWrapper from props.
    /// The wrapper constructor opens the connection (no connection creation in AwsPgConnection/AwsClient).
    ///
    /// For the POC, after creating the initial wrapper we:
    /// - Run the topology query via DriverDialect::query_topology_row to obtain a HostSpec
    /// - Build a new connection string for that host using ConnectionProps::to_url_for_host
    /// - Parse it back into D::Props and create a new wrapper for the selected host
    /// - Store the new wrapper and HostSpec in the manager
    pub async fn open(&mut self) -> Result<(), D::Error> {
        let props = self.props.clone();

        log::debug!(
            "open: initial props host={:?} port={:?}",
            props.host(),
            props.port()
        );

        // Initial wrapper: uses whatever host/port is in the original props.
        let mut wrapper = self.driver_dialect.create_client_wrapper(props.clone()).await?;

        // Instance host pattern: derived from cluster host (e.g. x.cluster-... → ?.cluster-...).
        let pattern = instance_host_pattern_from_cluster_host(props.host());
        log::debug!(
            "open: instance_host_pattern_from_cluster_host({:?}) => {:?}",
            props.host(),
            pattern.as_deref()
        );

        if let Some(ref pattern) = pattern {
            let default_port = props.port().unwrap_or(5432);
            let host_spec = self
                .driver_dialect
                .query_topology_row(&mut wrapper, &*self.database_dialect, pattern, default_port)
                .await?;

            log::debug!(
                "open: topology query returned host_spec={:?} (server_id, constructed host, port)",
                host_spec.as_ref().map(|h| (&h.host_id, &h.host, h.port))
            );

            if let Some(host_spec) = host_spec {
                // Only switch if the constructed host looks valid (non-empty, FQDN-style).
                let host_ok = !host_spec.host.is_empty()
                    && host_spec.host.contains('.')
                    && !host_spec.host.starts_with('.');
                log::debug!(
                    "open: host_ok={} (host={:?}, is_empty={}, contains_dot={}, starts_with_dot={})",
                    host_ok,
                    host_spec.host,
                    host_spec.host.is_empty(),
                    host_spec.host.contains('.'),
                    host_spec.host.starts_with('.')
                );

                if host_ok {
                    self.current_host = Some(host_spec.clone());

                    let url = props.to_url_for_host(&host_spec.host, host_spec.port);
                    log::debug!(
                        "open: switching to instance host={} port={} url={:?}",
                        host_spec.host,
                        host_spec.port,
                        url
                    );

                    let new_props = match <D::Props as ConnectionProps>::from_url(&url) {
                        Ok(p) => p,
                        Err(e) => {
                            log::error!("open: from_url failed: url={:?} error={:?}", url, e);
                            panic!("failed to parse host-specific connection string in open(): {:?}", e)
                        }
                    };

                    let new_wrapper =
                        self.driver_dialect.create_client_wrapper(new_props.clone()).await?;
                    self.props = new_props;
                    self.client_wrapper = Some(new_wrapper);
                    log::info!("open: switched to instance host {}", host_spec.host);
                } else {
                    log::debug!("open: keeping initial wrapper (constructed host invalid)");
                    self.client_wrapper = Some(wrapper);
                }
            } else {
                log::debug!("open: keeping initial wrapper (topology query returned 0 rows)");
                self.client_wrapper = Some(wrapper);
            }
        } else {
            log::debug!("open: keeping initial wrapper (no instance host pattern)");
            self.client_wrapper = Some(wrapper);
        }

        Ok(())
    }

    /// Execute pipeline: run a lambda with the inner connection (via wrapper's inner_mut).
    pub fn execute_with<'a, F, Fut, R>(
        &'a mut self,
        f: F,
    ) -> impl std::future::Future<Output = Result<R, ExecuteError>> + 'a
    where
        F: FnOnce(&'a mut <D::Wrapper as ClientWrapper>::Inner) -> Fut + 'a,
        Fut: std::future::Future<Output = R> + 'a,
    {
        async move {
            let wrapper = self
                .client_wrapper
                .as_mut()
                .ok_or(ExecuteError::NotConnected)?;
            let inner = wrapper.inner_mut();
            let fut = f(inner);
            Ok(fut.await)
        }
    }

    /// Mutable reference to the client wrapper, for driver-specific access (e.g. unwrap).
    pub fn client_wrapper_mut(&mut self) -> Option<&mut D::Wrapper> {
        self.client_wrapper.as_mut()
    }

    /// Get the database dialect (e.g. for topology query string). For POC this is always AuroraPgDatabaseDialect.
    pub fn database_dialect(&self) -> &AuroraPgDatabaseDialect {
        &self.database_dialect
    }

    /// Get the driver dialect (wrapper creation, topology execution).
    pub fn driver_dialect(&self) -> &D {
        &self.driver_dialect
    }

    pub fn props(&self) -> &D::Props {
        &self.props
    }

    pub fn current_host(&self) -> Option<&HostSpec> {
        self.current_host.as_ref()
    }

    pub fn set_current_host(&mut self, host: HostSpec) {
        self.current_host = Some(host);
    }

    pub fn select_host_by_role<'a>(
        &self,
        hosts: &'a [HostSpec],
        role: HostRole,
    ) -> Option<&'a HostSpec> {
        match role {
            HostRole::Writer => hosts.iter().find(|h| h.is_writer()),
            HostRole::Reader => hosts
                .iter()
                .filter(|h| h.is_reader())
                .min_by_key(|h| h.weight)
                .or_else(|| hosts.iter().find(|h| h.is_reader())),
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ExecuteError {
    #[error("connection not established; call open first")]
    NotConnected,
}
