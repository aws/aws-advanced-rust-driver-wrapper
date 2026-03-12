//! Connection plugin manager with Open and Execute pipelines.
//!
//! - Open pipeline: calls DriverDialect::create_client_wrapper(props); connection is opened inside the wrapper constructor.
//! - Execute pipeline: runs lambda with inner connection via wrapper's inner_mut

use crate::client_wrapper::ClientWrapper;
use crate::dialect::DriverDialect;
use crate::host_info::{HostRole, HostSpec};
use std::sync::Arc;

/// Connection plugin manager. Generic over the driver dialect D.
/// Open pipeline uses D::create_client_wrapper(props); the wrapper opens the connection in its constructor.
#[derive(Debug)]
pub struct ConnectionPluginManager<D>
where
    D: DriverDialect,
{
    client_wrapper: Option<D::Wrapper>,
    dialect: Arc<D>,
    current_host: Option<HostSpec>,
    props: D::Props,
}

impl<D> ConnectionPluginManager<D>
where
    D: DriverDialect,
{
    pub fn new(dialect: Arc<D>, props: D::Props) -> Self {
        Self {
            client_wrapper: None,
            dialect,
            current_host: None,
            props,
        }
    }

    /// Open pipeline: ask the dialect to create the ClientWrapper from props.
    /// The wrapper constructor opens the connection (no connection creation in AwsPgConnection/AwsClient).
    pub async fn open(&mut self) -> Result<(), D::Error> {
        let props = self.props.clone();
        let wrapper = self.dialect.create_client_wrapper(props).await?;
        self.client_wrapper = Some(wrapper);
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

    /// Get the database dialect (e.g. for topology query string).
    pub fn database_dialect(&self) -> &D {
        &self.dialect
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
