//! Plugin infrastructure — plugin chain, plugin service, and built-in plugins.

pub mod connection_plugin;
pub mod default_connection_plugin;
pub mod connection_plugin_chain_builder;

pub use connection_plugin::{AnyResult, ConnectionPlugin, ExecuteFunc, OpenFunc, PluginError};
pub use default_connection_plugin::DefaultConnectionPlugin;
pub use crate::plugin_manager::{ConnectionPluginManager, ExecuteError};
pub use crate::plugin_service::PluginService;
