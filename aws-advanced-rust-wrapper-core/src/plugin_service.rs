//! Pipeline state — shared connection state accessible to all plugins via Mutex.
//!
//! State is behind Mutex to allow re-entrant access in async contexts:
//! the plugin chain borrows &self while plugins can call back into state methods.
//! All locks are short-lived (never held across .await) to prevent deadlocks.

use crate::client_wrapper::{ClientWrapper, TransactionState};
use crate::database_dialect::dialect_provider::{DefaultDialectProvider, DialectProvider};
use crate::database_dialect::Dialect;
use crate::driver_dialect::DriverDialect;
use crate::host_info::{HostRole, HostSpec};
use crate::properties::Properties;
use std::future::Future;
use std::sync::{Arc, Mutex};

/// A raw pointer wrapper that is Send.
/// SAFETY: The pointer is only used within the same async task that created it,
/// and the pointed-to value is Send. We need this because raw pointers are !Send
/// but we need to hold one across .await points.
pub(crate) struct SendPtr<T>(pub(crate) *mut T);
unsafe impl<T: Send> Send for SendPtr<T> {}

/// Inner mutable state, behind Mutex in the pipeline.
pub struct PipelineState<D: DriverDialect> {
    pub(crate) client_wrapper: Option<D::Wrapper>,
    pub(crate) props: Properties,
    pub(crate) current_host: Option<HostSpec>,
    pub(crate) hosts: Vec<HostSpec>,
}

impl<D: DriverDialect> std::fmt::Debug for PipelineState<D> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PipelineState")
            .field("has_wrapper", &self.client_wrapper.is_some())
            .field("current_host", &self.current_host)
            .field("host_count", &self.hosts.len())
            .finish()
    }
}

/// Shared state store for the plugin chain, wrapped in Mutex.
/// All methods take &self — locks are acquired briefly and released
/// before returning, never held across plugin calls or .await points.
pub struct PluginService<D: DriverDialect> {
    state: Mutex<PipelineState<D>>,
    dialect_provider: Box<dyn DialectProvider>,
    dialect: Arc<dyn Dialect>,
}

impl<D: DriverDialect> std::fmt::Debug for PluginService<D> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if let Ok(state) = self.state.try_lock() {
            f.debug_struct("PluginService")
                .field("state", &*state)
                .field("dialect", &self.dialect)
                .finish()
        } else {
            f.debug_struct("PluginService")
                .field("state", &"<locked>")
                .field("dialect", &self.dialect)
                .finish()
        }
    }
}

impl<D: DriverDialect> PluginService<D> {
    pub fn new(props: Properties) -> Self {
        let dialect_provider = DefaultDialectProvider;
        let dialect = dialect_provider.get_dialect();

        // TODO: initialize ExceptionManager (classifies errors via dialect: network, login, read-only)
        // TODO: initialize ExceptionHandler from configuration profile if present
        // TODO: initialize SessionStateService (tracks autoCommit, readOnly, isolation, schema, etc.
        //       for transfer-on-switch and reset-on-close)

        Self {
            state: Mutex::new(PipelineState {
                client_wrapper: None,
                props,
                current_host: None,
                hosts: Vec::new(),
            }),
            dialect_provider: Box::new(dialect_provider),
            dialect,
        }
    }

    /// The resolved database dialect.
    pub fn dialect(&self) -> &Arc<dyn Dialect> {
        &self.dialect
    }

    // -- Connection state (short locks only) --

    /// Take the wrapper out of state. Used by execute to avoid holding 
    /// the Mutex lock across the async plugin chain.
    pub fn take_client_wrapper(&self) -> Option<D::Wrapper> {
        self.state.lock().unwrap().client_wrapper.take()
    }

    /// Put the wrapper back after execute completes.
    pub fn set_client_wrapper(&self, wrapper: D::Wrapper) {
        self.state.lock().unwrap().client_wrapper = Some(wrapper);
    }

    /// Check if a wrapper is present.
    pub fn has_client_wrapper(&self) -> bool {
        self.state.lock().unwrap().client_wrapper.is_some()
    }

    /// Run a closure with &mut D::Wrapper for sync-only paths (e.g. Drop).
    /// Takes the wrapper out, runs the closure, puts it back.
    pub fn with_client_wrapper_mut<F, R>(&self, f: F) -> Option<R>
    where
        F: FnOnce(&mut D::Wrapper) -> R,
    {
        let mut wrapper = self.take_client_wrapper()?;
        let result = f(&mut wrapper);
        self.set_client_wrapper(wrapper);
        Some(result)
    }

    /// Run an async closure with &mut D::Wrapper.
    /// Takes the wrapper out, awaits the future, puts it back.
    /// Used for operations like prepare_with that have non-'static lifetimes.
    pub async fn with_client_wrapper_async<'a, F, Fut, R>(&'a self, f: F) -> Option<R>
    where
        F: FnOnce(&'a mut D::Wrapper) -> Fut,
        Fut: Future<Output = R>,
    {
        let wrapper = self.take_client_wrapper()?;
        let wrapper_box = Box::new(wrapper);
        let send_ptr = SendPtr(Box::into_raw(wrapper_box));
        let wrapper_ref: &'a mut D::Wrapper = unsafe { &mut *send_ptr.0 };
        let result = f(wrapper_ref).await;
        let wrapper = unsafe { *Box::from_raw(send_ptr.0) };
        self.set_client_wrapper(wrapper);
        Some(result)
    }

    // -- Connection properties --

    pub fn props(&self) -> Properties {
        self.state.lock().unwrap().props.clone()
    }

    pub fn set_props(&self, props: Properties) {
        self.state.lock().unwrap().props = props;
    }

    // -- Host topology --

    pub fn current_host(&self) -> Option<HostSpec> {
        self.state.lock().unwrap().current_host.clone()
    }

    pub fn set_current_host(&self, host: HostSpec) {
        self.state.lock().unwrap().current_host = Some(host);
    }

    pub fn hosts(&self) -> Vec<HostSpec> {
        self.state.lock().unwrap().hosts.clone()
    }

    pub fn set_hosts(&self, hosts: Vec<HostSpec>) {
        self.state.lock().unwrap().hosts = hosts;
    }

    pub fn writer(&self) -> Option<HostSpec> {
        self.state
            .lock()
            .unwrap()
            .hosts
            .iter()
            .find(|h| h.role == HostRole::Writer)
            .cloned()
    }

    pub fn readers(&self) -> Vec<HostSpec> {
        self.state
            .lock()
            .unwrap()
            .hosts
            .iter()
            .filter(|h| h.role == HostRole::Reader)
            .cloned()
            .collect()
    }

    // -- Transaction state --

    pub fn transaction_state(&self) -> TransactionState {
        self.state
            .lock()
            .unwrap()
            .client_wrapper
            .as_ref()
            .map(|w| w.transaction_state())
            .unwrap_or(TransactionState::None)
    }

    pub fn is_in_transaction(&self) -> bool {
        self.transaction_state() == TransactionState::Active
    }
}
