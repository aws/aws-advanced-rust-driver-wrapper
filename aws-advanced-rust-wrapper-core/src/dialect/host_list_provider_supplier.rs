//! HostListProviderSupplier — factory for creating host list providers.
//!
//! Mirrors Java's HostListProviderSupplier @FunctionalInterface /
//! C#'s HostListProviderSupplier delegate.
//! Each dialect provides a supplier that creates the appropriate host list provider.

use crate::host_list_provider::host_list_provider::HostListProvider;
use std::collections::HashMap;

/// Factory function type for creating a HostListProvider.
///
/// Takes connection properties and the initial URL, returns a boxed provider.
/// Dialects return this from their configuration to wire up the correct provider.
pub type HostListProviderSupplier = Box<
    dyn Fn(
            &HashMap<String, String>,
            &str,
        ) -> Box<dyn HostListProvider>
        + Send
        + Sync,
>;
