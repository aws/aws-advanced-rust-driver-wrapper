//! Driver dialect — driver-specific connection creation and topology queries.
//!
//! Each Rust database driver (tokio-postgres, sqlx, etc.) implements DriverDialect
//! to create ClientWrapper instances and run topology queries.

use crate::client_wrapper::ClientWrapper;
use crate::database_dialect::Dialect;
use crate::host_info::HostSpec;
use crate::properties::Properties;
use std::future::Future;
use std::pin::Pin;

/// Future returned by `create_client_wrapper`. Boxed to allow async trait method.
pub type CreateWrapperFuture<'a, W, E> =
    Pin<Box<dyn Future<Output = Result<W, E>> + Send + 'a>>;

/// Future returned by `query_topology_row`. Boxed to allow async trait method.
pub type TopologyRowFuture<'a, E> =
    Pin<Box<dyn Future<Output = Result<Option<HostSpec>, E>> + Send + 'a>>;

pub trait DriverDialect: Send + Sync {
    /// The ClientWrapper type for this driver.
    type Wrapper: ClientWrapper + Send;

    /// Error type (wrapper creation, topology query, etc.).
    type Error: std::error::Error + Send + Sync + 'static;

    /// Create the ClientWrapper from connection properties.
    fn create_client_wrapper(
        &self,
        props: &Properties,
    ) -> CreateWrapperFuture<'_, Self::Wrapper, Self::Error>;

    /// Run the topology query and return the first row as HostSpec, or None.
    fn query_topology_row<'a>(
        &'a self,
        wrapper: &'a mut Self::Wrapper,
        dialect: &'a (impl Dialect + ?Sized),
        instance_host_pattern: &'a str,
        default_port: u16,
    ) -> TopologyRowFuture<'a, Self::Error>;
}
