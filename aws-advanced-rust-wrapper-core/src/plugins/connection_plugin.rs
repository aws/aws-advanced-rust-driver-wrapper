//! ConnectionPlugin trait — plugin chain interface for open and execute pipelines.
//!
//! Each plugin declares which methods it subscribes to via `subscribed_methods()`.
//! The plugin chain calls only subscribed plugins for a given method name.
//! Plugins receive a "next" callable to delegate downstream, enabling
//! pre/post hooks, short-circuiting, and error interception (like JDBC).

use crate::driver_dialect::DriverDialect;
use crate::host_info::HostSpec;
use crate::properties::Properties;
use async_trait::async_trait;
use std::any::Any;
use std::future::Future;
use std::pin::Pin;

/// Boxed error type used across the plugin chain.
pub type PluginError = Box<dyn std::error::Error + Send + Sync + 'static>;

/// Type-erased return value flowing through the execute pipeline.
pub type AnyResult = Box<dyn Any + Send>;

/// Next-callable for the open pipeline.
/// Receives the target host and connection properties; plugins call this to delegate downstream.
pub type OpenFunc<'a, D> =
    dyn Fn(&HostSpec, &Properties) -> Pin<Box<dyn Future<Output = Result<<D as DriverDialect>::Wrapper, PluginError>> + Send + 'a>>
        + Send
        + Sync
        + 'a;

/// Next-callable for the execute pipeline. Receives `&mut Wrapper`, returns type-erased result.
/// Plugins call this to delegate to the next plugin in the chain.
pub type ExecuteFunc<'a, D> =
    dyn Fn(&'a mut <D as DriverDialect>::Wrapper) -> Pin<Box<dyn Future<Output = Result<AnyResult, PluginError>> + Send + 'a>>
        + Send
        + Sync
        + 'a;

/// Plugin interface for the connection plugin chain.
///
/// Mirrors Java's `ConnectionPlugin` with two pipelines:
/// - `open`: creates a new `ClientWrapper` (connection establishment)
/// - `execute`: runs an operation on an existing `&mut ClientWrapper`
///
/// Default implementations pass through to the next callable (like Java's `AbstractConnectionPlugin`).
#[async_trait]
pub trait ConnectionPlugin<D: DriverDialect>: Send + Sync + std::fmt::Debug {
    /// Method names this plugin subscribes to. Use `"*"` to subscribe to all methods.
    fn subscribed_methods(&self) -> &[&str];

    /// Open pipeline: create a new connection (ClientWrapper) to the given host.
    /// Default: delegate to the next plugin via `open_func`.
    async fn open(
        &self,
        host_spec: &HostSpec,
        props: &Properties,
        open_func: &OpenFunc<'_, D>,
    ) -> Result<D::Wrapper, PluginError> {
        open_func(host_spec, props).await
    }

    /// Execute pipeline: run an operation on the existing connection.
    /// Returns a type-erased `AnyResult` so the chain can wrap any caller return type.
    /// Default: delegate to the next plugin via `execute_func`.
    async fn execute<'a>(
        &'a self,
        wrapper: &'a mut D::Wrapper,
        _method_name: &str,
        execute_func: &ExecuteFunc<'a, D>,
    ) -> Result<AnyResult, PluginError> {
        execute_func(wrapper).await
    }
}
