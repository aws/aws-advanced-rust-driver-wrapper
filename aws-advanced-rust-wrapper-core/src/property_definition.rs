//! Known wrapper property definitions — mirrors Java's `PropertyDefinition`.
//!
//! Each constant is a `WrapperProperty` that plugins and the wrapper read from
//! a `Properties` bag using typed accessors.

use crate::properties::WrapperProperty;

pub const PLUGINS: WrapperProperty = WrapperProperty::new(
    "wrapperPlugins",
    None,
    "Comma separated list of connection plugin codes",
);

pub const AUTO_SORT_PLUGIN_ORDER: WrapperProperty = WrapperProperty::new(
    "autoSortWrapperPluginOrder",
    Some("true"),
    "Automatically adjust plugin order to prevent misconfiguration",
);

pub const PROFILE_NAME: WrapperProperty = WrapperProperty::new(
    "wrapperProfileName",
    None,
    "Driver configuration profile name",
);

pub const USER: WrapperProperty = WrapperProperty::new(
    "user",
    None,
    "Database user name",
);

pub const PASSWORD: WrapperProperty = WrapperProperty::new(
    "password",
    None,
    "Database password",
);

pub const DATABASE: WrapperProperty = WrapperProperty::new(
    "database",
    None,
    "Database name",
);

pub const HOST: WrapperProperty = WrapperProperty::new(
    "host",
    None,
    "Database host",
);

pub const PORT: WrapperProperty = WrapperProperty::new(
    "port",
    None,
    "Database port",
);

pub const LOGIN_TIMEOUT: WrapperProperty = WrapperProperty::new(
    "loginTimeout",
    None,
    "Login timeout in msec",
);

pub const CONNECT_TIMEOUT: WrapperProperty = WrapperProperty::new(
    "connectTimeout",
    None,
    "Socket connect timeout in msec",
);

pub const SOCKET_TIMEOUT: WrapperProperty = WrapperProperty::new(
    "socketTimeout",
    None,
    "Socket timeout in msec",
);

pub const TCP_KEEP_ALIVE: WrapperProperty = WrapperProperty::with_choices(
    "tcpKeepAlive",
    Some("false"),
    "Enable or disable TCP keep-alive probe",
    &["true", "false"],
);

pub const TRANSFER_SESSION_STATE_ON_SWITCH: WrapperProperty = WrapperProperty::with_choices(
    "transferSessionStateOnSwitch",
    Some("true"),
    "Enables session state transfer to a new connection",
    &["true", "false"],
);

pub const RESET_SESSION_STATE_ON_CLOSE: WrapperProperty = WrapperProperty::with_choices(
    "resetSessionStateOnClose",
    Some("true"),
    "Enables resetting connection session state before closing",
    &["true", "false"],
);

pub const ROLLBACK_ON_SWITCH: WrapperProperty = WrapperProperty::with_choices(
    "rollbackOnSwitch",
    Some("true"),
    "Enables rollback of in-progress transaction when switching connections",
    &["true", "false"],
);
