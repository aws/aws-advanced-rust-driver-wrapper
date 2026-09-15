// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License").
// You may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

mod config;
mod dns;
mod interval_map;
mod monitor;
pub mod monitor_connection;
mod monitor_utils;
pub(crate) mod status;
pub mod status_provider;
mod topology;
pub mod traits;

pub mod error;
pub mod types;

pub use config::BlueGreenMonitorConfig;
pub use error::BlueGreenMonitorError;
pub use interval_map::StatusCheckIntervalMap;
pub use monitor::BlueGreenStatusMonitor;
pub use monitor_connection::{
    BlueGreenConnectFactory, BlueGreenConnectFns, MonitorConnectContext, make_monitor_connect_fn,
};
pub use status::StatusRowData;
pub(crate) use status_provider::build_monitoring_properties;
pub use status_provider::{
    BG_DROP_BLUE_CONNECTIONS, BG_INTERVAL_BASELINE_MS, BG_INTERVAL_HIGH_MS,
    BG_INTERVAL_INCREASED_MS, BG_SWITCHOVER_TIMEOUT_MS, BlueGreenStatusProvider,
    get_or_create_provider,
};
pub use traits::{
    DnsResolver, MonitorConnectFn, MonitorConnection, StatusProvider, StatusQueryError,
    TokioDnsResolver,
};
pub use types::{
    BlueGreenPhase, BlueGreenRole, BlueGreenSummaryStatus, ConnectAction, ConnectRoutingRule,
    ExecuteAction, ExecuteRoutingRule, IamHostPlan, InterimBlueGreenStatus, IntervalRate,
    StatusInfo,
};

/// Monitor lifecycle tests, and the fixtures the sibling test modules share.
#[cfg(test)]
pub(crate) mod tests;
