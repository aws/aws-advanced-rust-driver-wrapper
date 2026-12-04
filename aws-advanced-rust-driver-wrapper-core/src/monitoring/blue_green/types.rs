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

use std::collections::{HashMap, HashSet};
use std::net::IpAddr;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum IntervalRate {
    Baseline = 0,
    Increased = 1,
    High = 2,
}

impl TryFrom<u8> for IntervalRate {
    type Error = u8;

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        match value {
            0 => Ok(Self::Baseline),
            1 => Ok(Self::Increased),
            2 => Ok(Self::High),
            other => Err(other),
        }
    }
}

#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[repr(u8)]
pub enum BlueGreenPhase {
    Unknown = 0,
    NotCreated = 1,
    Created = 2,
    Preparation = 3,
    Switchover = 4,
    Post = 5,
    Completed = 6,
}

impl BlueGreenPhase {
    pub fn status_name(self) -> &'static str {
        match self {
            BlueGreenPhase::Unknown => "UNKNOWN",
            BlueGreenPhase::NotCreated => "NOT_CREATED",
            BlueGreenPhase::Created => "CREATED",
            BlueGreenPhase::Preparation => "PREPARATION",
            BlueGreenPhase::Switchover => "IN_PROGRESS",
            BlueGreenPhase::Post => "POST",
            BlueGreenPhase::Completed => "COMPLETED",
        }
    }

    pub fn is_active_switchover_or_completed(self) -> bool {
        matches!(
            self,
            BlueGreenPhase::Preparation
                | BlueGreenPhase::Switchover
                | BlueGreenPhase::Post
                | BlueGreenPhase::Completed
        )
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BlueGreenRole {
    Source,
    Target,
}

#[derive(Debug, Clone)]
pub struct StatusInfo {
    pub version: String,
    pub endpoint: String,
    pub port: u16,
    pub phase: BlueGreenPhase,
    pub role: BlueGreenRole,
}

#[derive(Debug, Clone)]
pub struct InterimBlueGreenStatus {
    pub phase: BlueGreenPhase,
    pub version: String,
    pub port: u16,
    pub baseline_topology: HashSet<String>,
    pub current_topology: HashSet<String>,
    pub baseline_ip_map: HashMap<String, IpAddr>,
    pub current_ip_map: HashMap<String, Option<IpAddr>>,
    pub tracked_hostnames: HashSet<String>,
    pub all_start_topology_ip_changed: bool,
    pub all_start_topology_endpoints_removed: bool,
    pub all_topology_changed: bool,
    /// The writer host from the baseline topology (if known).
    /// Used to separate writer from reader instances in corresponding node mapping.
    pub writer_host: Option<String>,
}

/// Which token hosts to try for a substituted connection, and whether a success is
/// worth reporting back to the provider.
///
/// A substitution targets a name, but during a rename that name is not always the one
/// the node authenticates under, so the plan lists the token hosts to try, in order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IamHostPlan {
    /// Token hosts in the order they should be attempted. Never empty.
    pub candidates: Vec<String>,
    /// Green host to record a winning candidate under, or `None` to never record one.
    ///
    /// `None` where a success carries no information about a node changing name —
    /// a blue node reached by its own name, or an endpoint that is not a single
    /// instance and so has no name of its own to change.
    pub report_as: Option<String>,
}

/// Routing action for connect requests during blue/green switchover.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConnectAction {
    /// Suspend the connection until the status changes.
    Suspend,
    /// Redirect the connection to a different host. The target is a name, since TLS
    /// server-identity verification cannot be satisfied by an address. `iam_hosts`
    /// names the hosts to generate a token for, in case the target is being renamed.
    Substitute {
        target_host: String,
        iam_hosts: IamHostPlan,
    },
    /// Suspend until the corresponding node is found.
    SuspendUntilCorrespondingNodeFound,
    /// Reject the connection entirely.
    Reject,
}

/// Routing action for execute (query) requests during blue/green switchover.
///
/// Absence of a matching rule already means "proceed normally", so there is no
/// variant for it.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExecuteAction {
    /// Suspend execution until the status changes.
    Suspend,
}

/// A per-host connect routing rule.
/// The plugin checks rules in order and applies the first match.
///
/// Rules do not discriminate on port. A `HostSpec` always carries a port, so a rule
/// keyed on the hostname alone covers every connection to that host, whichever port
/// the caller asked for.
#[derive(Debug, Clone)]
pub struct ConnectRoutingRule {
    /// Host or IP to match (lowercased). None means match any host of the given role.
    pub host_match: Option<String>,
    /// Role to match. None means match any role.
    pub role_match: Option<BlueGreenRole>,
    /// The action to take.
    pub action: ConnectAction,
}

/// A per-host execute routing rule.
#[derive(Debug, Clone)]
pub struct ExecuteRoutingRule {
    /// Host or IP to match (lowercased). None means match any host of the given role.
    pub host_match: Option<String>,
    /// Role to match. None means match any role.
    pub role_match: Option<BlueGreenRole>,
    /// The action to take.
    pub action: ExecuteAction,
}

/// Summary status representing the current routing rules.
/// Published by the status provider, consumed by the plugin.
#[derive(Debug, Clone)]
pub struct BlueGreenSummaryStatus {
    pub phase: BlueGreenPhase,
    pub role_by_host: HashMap<String, BlueGreenRole>,
    pub corresponding_nodes: HashMap<String, (String, Option<String>)>,
    pub connect_routing: Vec<ConnectRoutingRule>,
    pub execute_routing: Vec<ExecuteRoutingRule>,
}
