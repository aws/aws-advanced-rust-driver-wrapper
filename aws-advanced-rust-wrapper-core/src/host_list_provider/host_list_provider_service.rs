    //! HostListProviderService trait — service interface for host list providers.
//!
//! Mirrors Java's HostListProviderService / C#'s IHostListProviderService.
//! Provides host list providers with access to connection state, dialect, and host info.

use crate::host_info::HostSpec;
use crate::host_list_provider::host_list_provider::HostListProvider;

pub trait HostListProviderService: Send + Sync {
    /// Check if the current host list provider is static (doesn't query the database).
    fn is_static_host_list_provider(&self) -> bool;

    /// Get the current host list provider.
    fn host_list_provider(&self) -> Option<&dyn HostListProvider>;

    /// Get the initial connection host spec (parsed from the connection string).
    fn initial_connection_host_spec(&self) -> Option<&HostSpec>;

    /// Set the initial connection host spec.
    fn set_initial_connection_host_spec(&mut self, host_spec: HostSpec);

    /// Get the current host spec (the host we're currently connected to).
    fn current_host_spec(&self) -> Option<&HostSpec>;
}
