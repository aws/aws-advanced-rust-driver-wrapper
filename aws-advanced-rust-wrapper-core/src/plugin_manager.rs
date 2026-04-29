//! Connection plugin manager with Open and Execute pipelines.
//!
//! Owns the plugin chain only. Connection state lives in PluginService,
//! which is passed in by the caller. This avoids circular ownership:
//! plugins can hold a reference to PluginService independently.

use crate::connection_props::ConnectionStringParser;
use crate::host_info::HostSpec;
use crate::host_list_provider::HostListProviderService;
use crate::plugins::connection_plugin::{AnyResult, ConnectionPlugin, PluginError};
use crate::plugins::connection_plugin_chain_builder::ConnectionPluginChainBuilder;
use crate::properties::Properties;
use crate::plugin_service::{PluginService, SendPtr};
use crate::driver_dialect::DriverDialect;
use crate::plugin_service_trait::PluginServiceTrait;
use crate::property_definition;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};

/// Connection plugin manager. Generic over the driver dialect D.
/// Owns only the plugin chain. Connection state is in PluginService (owned by the caller).
pub struct ConnectionPluginManager<D>
where
    D: DriverDialect,
{
    plugins: Arc<Vec<Box<dyn ConnectionPlugin<D>>>>,
}

impl<D> std::fmt::Debug for ConnectionPluginManager<D>
where
    D: DriverDialect,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConnectionPluginManager")
            .field("plugin_count", &self.plugins.len())
            .finish()
    }
}

impl<D> ConnectionPluginManager<D>
where
    D: DriverDialect + std::fmt::Debug + 'static,
{
    pub fn new() -> Self {
        Self {
            plugins: Arc::new(Vec::new()),
        }
    }

    /// Build the plugin chain. Delegates to `ConnectionPluginChainBuilder` which
    /// reads `wrapperPlugins` from PluginService props, resolves plugin codes,
    /// sorts by weight, and appends DefaultConnectionPlugin as the terminal plugin.
    pub fn init_plugins(
        &mut self,
        driver_dialect: Arc<D>,
        parser: Arc<dyn ConnectionStringParser>,
        plugin_service: &PluginService<D>,
    ) -> Result<(), PluginError> {
        let props = plugin_service.props();
        let plugins = ConnectionPluginChainBuilder::get_plugins(&props, driver_dialect, parser, plugin_service)?;
        self.plugins = Arc::new(plugins);
        Ok(())
    }

    /// Open pipeline: resolves the target HostSpec from PluginService, then runs
    /// the plugin chain to create a connection. Returns the wrapper so the caller
    /// can set both the connection and current host atomically.
    ///
    /// The HostSpec comes from `initial_connection_host_spec` (set by the caller
    /// after topology refresh), falling back to HOST/PORT from properties.
    pub async fn open(&self, plugin_service: &PluginService<D>) -> Result<D::Wrapper, PluginError> {
        let props = plugin_service.props();

        let host_spec = plugin_service.initial_connection_host_spec()
            .unwrap_or_else(|| host_spec_from_props(&props));

        let plugins = Arc::clone(&self.plugins);
        run_open_chain::<D>(&plugins, &host_spec, &props).await
    }

    /// Execute pipeline: runs an async closure with `&mut D::Wrapper` through the plugin chain.
    ///
    /// The wrapper is taken out of PluginService before the chain runs,
    /// and put back after. This ensures the Mutex is never locked across .await
    /// points, allowing plugins to call back into PluginService freely.
    pub fn execute<'a, F, Fut, R>(
        &'a self,
        plugin_service: &'a PluginService<D>,
        method_name: &'a str,
        f: F,
    ) -> impl Future<Output = Result<R, ExecuteError>> + 'a
    where
        F: FnOnce(&'a mut D::Wrapper) -> Fut + Send + 'a,
        Fut: Future<Output = R> + Send + 'a,
        R: Send + 'static,
    {
        async move {
            let wrapper = plugin_service
                .take_client_wrapper()
                .ok_or(ExecuteError::NotConnected)?;

            let wrapper_box = Box::new(wrapper);
            let send_ptr = SendPtr(Box::into_raw(wrapper_box));
            let wrapper_ref: &'a mut D::Wrapper = unsafe { &mut *send_ptr.0 };

            let result = Self::execute_inner::<F, Fut, R>(
                &self.plugins, method_name, f, wrapper_ref,
            )
            .await;

            let wrapper = unsafe { *Box::from_raw(send_ptr.0) };
            plugin_service.set_client_wrapper(wrapper);

            result
        }
    }

    /// Inner execute logic, operating on a wrapper reference with lifetime 'a.
    async fn execute_inner<'a, F, Fut, R>(
        plugins: &'a [Box<dyn ConnectionPlugin<D>>],
        method_name: &'a str,
        f: F,
        wrapper: &'a mut D::Wrapper,
    ) -> Result<R, ExecuteError>
    where
        F: FnOnce(&'a mut D::Wrapper) -> Fut + Send + 'a,
        Fut: Future<Output = R> + Send + 'a,
        R: Send + 'static,
    {
        let subscribed: Vec<usize> = plugins
            .iter()
            .enumerate()
            .filter(|(_, p)| is_subscribed(p.subscribed_methods(), method_name))
            .map(|(i, _)| i)
            .collect();

        if subscribed.is_empty() {
            return Ok(f(wrapper).await);
        }

        let f_cell: FnOnceCell<D> = {
            let erased: Box<
                dyn FnOnce(*mut D::Wrapper) -> Pin<Box<dyn Future<Output = AnyResult> + Send>>
                    + Send
                    + 'a,
            > = Box::new(
                move |ptr: *mut D::Wrapper| -> Pin<Box<dyn Future<Output = AnyResult> + Send>> {
                    let w: &mut D::Wrapper = unsafe { &mut *ptr };
                    Box::pin(async move {
                        let result = f(w).await;
                        Box::new(result) as AnyResult
                    })
                },
            );
            let static_erased: Box<
                dyn FnOnce(*mut D::Wrapper) -> Pin<Box<dyn Future<Output = AnyResult> + Send>>
                    + Send
                    + 'static,
            > = unsafe { std::mem::transmute(erased) };
            Arc::new(Mutex::new(Some(static_erased)))
        };

        let any_result = call_execute_at::<D>(
            plugins,
            &subscribed,
            0,
            wrapper,
            method_name,
            &f_cell,
        )
        .await
        .map_err(ExecuteError::PluginError)?;

        any_result
            .downcast::<R>()
            .map(|b| *b)
            .map_err(|_| ExecuteError::DowncastFailed)
    }
}

/// Build a fallback HostSpec from HOST/PORT properties when no topology is available.
fn host_spec_from_props(props: &Properties) -> HostSpec {
    let host = property_definition::HOST
        .get_string(props)
        .unwrap_or("localhost")
        .to_string();
    let port = property_definition::PORT
        .get_i64(props)
        .map(|p| p as u16)
        .unwrap_or(5432);
    HostSpec::new(
        host.clone(),
        host,
        port,
        crate::host_info::HostRole::Writer,
        0,
    )
}

type FnOnceCell<D> = Arc<
    Mutex<
        Option<
            Box<
                dyn FnOnce(
                        *mut <D as DriverDialect>::Wrapper,
                    )
                        -> Pin<Box<dyn Future<Output = AnyResult> + Send>>
                    + Send,
            >,
        >,
    >,
>;

fn call_execute_at<'a, D>(
    plugins: &'a [Box<dyn ConnectionPlugin<D>>],
    subscribed: &'a [usize],
    pos: usize,
    wrapper: &'a mut D::Wrapper,
    method_name: &'a str,
    f_cell: &'a FnOnceCell<D>,
) -> Pin<Box<dyn Future<Output = Result<AnyResult, PluginError>> + Send + 'a>>
where
    D: DriverDialect + 'static,
{
    Box::pin(async move {
        if pos >= subscribed.len() {
            let f = f_cell
                .lock()
                .map_err(|_| -> PluginError { "execute chain: mutex poisoned".into() })?
                .take()
                .ok_or_else(|| -> PluginError {
                    "execute chain: terminal closure already consumed".into()
                })?;
            let ptr = wrapper as *mut D::Wrapper;
            let result = f(ptr).await;
            return Ok(result);
        }

        let plugin_idx = subscribed[pos];
        let plugin = &plugins[plugin_idx];

        let next_pos = pos + 1;
        let next_func =
            move |w: &'a mut D::Wrapper| -> Pin<Box<dyn Future<Output = Result<AnyResult, PluginError>> + Send + 'a>> {
                call_execute_at::<D>(plugins, subscribed, next_pos, w, method_name, f_cell)
            };

        plugin.execute(wrapper, method_name, &next_func).await
    })
}

fn run_open_chain<'a, D>(
    plugins: &'a [Box<dyn ConnectionPlugin<D>>],
    host_spec: &'a HostSpec,
    props: &'a Properties,
) -> Pin<Box<dyn Future<Output = Result<D::Wrapper, PluginError>> + Send + 'a>>
where
    D: DriverDialect + 'static,
{
    let subscribed: Vec<usize> = plugins
        .iter()
        .enumerate()
        .filter(|(_, p)| is_subscribed(p.subscribed_methods(), "open"))
        .map(|(i, _)| i)
        .collect();

    Box::pin(async move {
        if subscribed.is_empty() {
            return Err("no plugins subscribed to open".into());
        }
        call_open_at::<D>(plugins, &subscribed, 0, host_spec, props).await
    })
}

fn call_open_at<'a, D>(
    plugins: &'a [Box<dyn ConnectionPlugin<D>>],
    subscribed: &'a [usize],
    pos: usize,
    host_spec: &'a HostSpec,
    props: &'a Properties,
) -> Pin<Box<dyn Future<Output = Result<D::Wrapper, PluginError>> + Send + 'a>>
where
    D: DriverDialect + 'static,
{
    Box::pin(async move {
        if pos >= subscribed.len() {
            return Err("open chain exhausted without terminal plugin".into());
        }

        let plugin_idx = subscribed[pos];
        let plugin = &plugins[plugin_idx];

        let next_func = |h: &HostSpec, p: &Properties| -> Pin<Box<dyn Future<Output = Result<D::Wrapper, PluginError>> + Send + '_>> {
            let h_clone = h.clone();
            let p_clone = p.clone();
            Box::pin(async move {
                call_open_at::<D>(plugins, subscribed, pos + 1, &h_clone, &p_clone).await
            })
        };

        plugin.open(host_spec, props, &next_func).await
    })
}

fn is_subscribed(subscribed: &[&str], method_name: &str) -> bool {
    subscribed.iter().any(|&m| m == "*" || m == method_name)
}

#[derive(Debug, thiserror::Error)]
pub enum ExecuteError {
    #[error("connection not established; call open first")]
    NotConnected,
    #[error("plugin error: {0}")]
    PluginError(PluginError),
    #[error("execute chain: failed to downcast result to expected type")]
    DowncastFailed,
}
