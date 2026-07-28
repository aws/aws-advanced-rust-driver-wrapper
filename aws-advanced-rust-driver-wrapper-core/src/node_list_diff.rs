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

//! Node list diff utilities — shared between PluginService and PartialPluginService.
//!
//! Called after a topology refresh to:
//! 1. Apply cached availability to newly-discovered hosts.
//! 2. Compute a diff between old and new topology and notify plugins of changes.

use crate::host_availability_cache::CACHE as HOST_AVAILABILITY_CACHE;
use crate::host_info::{HostAvailability, HostRole, HostSpec};
use crate::node_change_options::NodeChangeOptions;
use enumset::EnumSet;
use std::collections::HashMap;

/// Apply cached availability status to hosts in the updated list.
pub fn update_host_availability(hosts: &[HostSpec]) {
    for host in hosts {
        if let Some(availability) = HOST_AVAILABILITY_CACHE.get(&host.url()) {
            host.set_availability(availability);
        }
    }
}

/// Compare two host specs and produce a set of change flags.
pub(crate) fn compare(old: &HostSpec, new: &HostSpec) -> EnumSet<NodeChangeOptions> {
    let mut changes = EnumSet::empty();

    if old.host != new.host || old.port != new.port {
        changes.insert(NodeChangeOptions::Hostname);
    }

    if old.role != new.role {
        match new.role {
            HostRole::Writer => changes.insert(NodeChangeOptions::PromotedToWriter),
            HostRole::Reader => changes.insert(NodeChangeOptions::PromotedToReader),
            _ => false,
        };
    }

    if old.availability() != new.availability() {
        match new.availability() {
            HostAvailability::Available => changes.insert(NodeChangeOptions::WentUp),
            HostAvailability::NotAvailable => changes.insert(NodeChangeOptions::WentDown),
        };
    }

    if !changes.is_empty() {
        changes.insert(NodeChangeOptions::NodeChanged);
    }

    changes
}

/// Compare an old/new connection pair for a connection switch.
pub(crate) fn compare_connection(
    connection_object_changed: bool,
    old_host: &HostSpec,
    new_host: &HostSpec,
) -> EnumSet<NodeChangeOptions> {
    let mut changes = compare(old_host, new_host);
    if connection_object_changed {
        changes.insert(NodeChangeOptions::ConnectionObjectChanged);
    }
    changes
}

/// Compute the diff between old and new host lists and return the change map.
/// Returns `None` if there are no changes; otherwise returns the changes map
/// keyed by host URL.
pub fn compute_node_list_changes(
    old_hosts: &[HostSpec],
    new_hosts: &[HostSpec],
) -> Option<HashMap<String, EnumSet<NodeChangeOptions>>> {
    let old_map: HashMap<String, &HostSpec> = old_hosts.iter().map(|h| (h.url(), h)).collect();
    let new_map: HashMap<String, &HostSpec> = new_hosts.iter().map(|h| (h.url(), h)).collect();

    let mut changes: HashMap<String, EnumSet<NodeChangeOptions>> = HashMap::new();

    for (url, old_host) in &old_map {
        match new_map.get(url) {
            None => {
                changes.insert(url.clone(), NodeChangeOptions::NodeDeleted.into());
            }
            Some(new_host) => {
                let host_changes = compare(old_host, new_host);
                if !host_changes.is_empty() {
                    changes.insert(url.clone(), host_changes);
                }
            }
        }
    }

    for url in new_map.keys() {
        if !old_map.contains_key(url) {
            changes.insert(url.clone(), NodeChangeOptions::NodeAdded.into());
        }
    }

    if changes.is_empty() {
        None
    } else {
        Some(changes)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::host_availability_cache::DEFAULT_EXPIRE;
    use crate::host_info::{HostAvailability, HostRole, HostSpec, NO_PORT};
    use crate::node_change_options::NodeChangeOptions;

    fn host(name: &str, role: HostRole) -> HostSpec {
        HostSpec::new(name.to_string(), name.to_string(), NO_PORT, role, 0)
    }

    fn host_with_port(name: &str, port: u16, role: HostRole) -> HostSpec {
        HostSpec::new(name.to_string(), name.to_string(), port, role, 0)
    }

    fn host_full(name: &str, port: u16, role: HostRole, avail: HostAvailability) -> HostSpec {
        let h = HostSpec::new(name.to_string(), name.to_string(), port, role, 0);
        h.set_availability(avail);
        h
    }

    // -- compare_connection tests (ported from JDBC PluginServiceImplTests) --

    // JDBC: testChangesNewConnectionNewHostNewPortNewRoleNewAvailability
    #[test]
    fn compare_connection_new_host_port_role_availability() {
        let old = host_full(
            "old-host",
            1000,
            HostRole::Writer,
            HostAvailability::Available,
        );
        let new = host_full(
            "new-host",
            2000,
            HostRole::Reader,
            HostAvailability::NotAvailable,
        );

        let changes = compare_connection(true, &old, &new);

        assert!(changes.contains(NodeChangeOptions::NodeChanged));
        assert!(!changes.contains(NodeChangeOptions::NodeAdded));
        assert!(!changes.contains(NodeChangeOptions::NodeDeleted));
        assert!(changes.contains(NodeChangeOptions::ConnectionObjectChanged));
        assert!(changes.contains(NodeChangeOptions::Hostname));
        assert!(changes.contains(NodeChangeOptions::PromotedToReader));
        assert!(!changes.contains(NodeChangeOptions::PromotedToWriter));
        assert!(changes.contains(NodeChangeOptions::WentDown));
        assert!(!changes.contains(NodeChangeOptions::WentUp));
    }

    // JDBC: testChangesNewConnectionNewRoleNewAvailability
    #[test]
    fn compare_connection_new_role_availability() {
        let old = host_full(
            "old-host",
            1000,
            HostRole::Reader,
            HostAvailability::NotAvailable,
        );
        let new = host_full(
            "old-host",
            1000,
            HostRole::Writer,
            HostAvailability::Available,
        );

        let changes = compare_connection(true, &old, &new);

        assert!(changes.contains(NodeChangeOptions::NodeChanged));
        assert!(!changes.contains(NodeChangeOptions::NodeAdded));
        assert!(!changes.contains(NodeChangeOptions::NodeDeleted));
        assert!(changes.contains(NodeChangeOptions::ConnectionObjectChanged));
        assert!(!changes.contains(NodeChangeOptions::Hostname));
        assert!(!changes.contains(NodeChangeOptions::PromotedToReader));
        assert!(changes.contains(NodeChangeOptions::PromotedToWriter));
        assert!(!changes.contains(NodeChangeOptions::WentDown));
        assert!(changes.contains(NodeChangeOptions::WentUp));
    }

    // JDBC: testChangesNewConnection — only the connection object differs.
    #[test]
    fn compare_connection_only_connection_changed() {
        let old = host_full(
            "old-host",
            1000,
            HostRole::Reader,
            HostAvailability::Available,
        );
        let new = host_full(
            "old-host",
            1000,
            HostRole::Reader,
            HostAvailability::Available,
        );

        let changes = compare_connection(true, &old, &new);

        assert!(!changes.contains(NodeChangeOptions::NodeChanged));
        assert!(!changes.contains(NodeChangeOptions::NodeAdded));
        assert!(!changes.contains(NodeChangeOptions::NodeDeleted));
        assert!(changes.contains(NodeChangeOptions::ConnectionObjectChanged));
        assert!(!changes.contains(NodeChangeOptions::Hostname));
        assert!(!changes.contains(NodeChangeOptions::PromotedToReader));
        assert!(!changes.contains(NodeChangeOptions::PromotedToWriter));
        assert!(!changes.contains(NodeChangeOptions::WentDown));
        assert!(!changes.contains(NodeChangeOptions::WentUp));
    }

    // JDBC: testChangesNoChanges — same connection object and same host means
    // an empty change set.
    #[test]
    fn compare_connection_no_changes() {
        let old = host_full(
            "old-host",
            1000,
            HostRole::Reader,
            HostAvailability::Available,
        );
        let new = host_full(
            "old-host",
            1000,
            HostRole::Reader,
            HostAvailability::Available,
        );

        let changes = compare_connection(false, &old, &new);

        assert!(changes.is_empty());
    }

    // -- compute_node_list_changes tests --

    #[test]
    fn node_added() {
        let old: Vec<HostSpec> = vec![];
        let new = vec![host("hostA", HostRole::Writer)];

        let changes = compute_node_list_changes(&old, &new).unwrap();

        assert!(changes.contains_key("hostA/"));
        let host_a = &changes["hostA/"];
        assert_eq!(host_a.len(), 1);
        assert!(host_a.contains(NodeChangeOptions::NodeAdded));
    }

    #[test]
    fn node_deleted() {
        let old = vec![
            host("hostA", HostRole::Writer),
            host("hostB", HostRole::Reader),
        ];
        let new = vec![host("hostB", HostRole::Reader)];

        let changes = compute_node_list_changes(&old, &new).unwrap();

        assert!(changes.contains_key("hostA/"));
        let host_a = &changes["hostA/"];
        assert_eq!(host_a.len(), 1);
        assert!(host_a.contains(NodeChangeOptions::NodeDeleted));
    }

    #[test]
    fn node_promoted_to_reader() {
        let old = vec![host("hostA", HostRole::Writer)];
        let new = vec![host("hostA", HostRole::Reader)];

        let changes = compute_node_list_changes(&old, &new).unwrap();

        assert!(changes.contains_key("hostA/"));
        let host_a = &changes["hostA/"];
        assert!(host_a.contains(NodeChangeOptions::NodeChanged));
        assert!(host_a.contains(NodeChangeOptions::PromotedToReader));
        assert!(!host_a.contains(NodeChangeOptions::PromotedToWriter));
    }

    #[test]
    fn node_promoted_to_writer() {
        let old = vec![host("hostA", HostRole::Reader)];
        let new = vec![host("hostA", HostRole::Writer)];

        let changes = compute_node_list_changes(&old, &new).unwrap();

        assert!(changes.contains_key("hostA/"));
        let host_a = &changes["hostA/"];
        assert!(host_a.contains(NodeChangeOptions::NodeChanged));
        assert!(host_a.contains(NodeChangeOptions::PromotedToWriter));
        assert!(!host_a.contains(NodeChangeOptions::PromotedToReader));
    }

    #[test]
    fn node_hostname_changed() {
        let old = vec![host_with_port("hostA", 5432, HostRole::Writer)];
        let new = vec![host_with_port("hostA", 3306, HostRole::Writer)];

        let changes = compute_node_list_changes(&old, &new);

        // Different port means different url() → shows as add + delete, not a "change"
        // because the key (url) is different.
        let changes = changes.unwrap();
        assert!(changes.contains_key("hostA:5432/"));
        assert!(changes["hostA:5432/"].contains(NodeChangeOptions::NodeDeleted));
        assert!(changes.contains_key("hostA:3306/"));
        assert!(changes["hostA:3306/"].contains(NodeChangeOptions::NodeAdded));
    }

    #[test]
    fn no_changes_returns_none() {
        let old = vec![host("hostA", HostRole::Reader)];
        let new = vec![host("hostA", HostRole::Reader)];

        let changes = compute_node_list_changes(&old, &new);
        assert!(changes.is_none());
    }

    #[test]
    fn empty_lists_returns_none() {
        let changes = compute_node_list_changes(&[], &[]);
        assert!(changes.is_none());
    }

    #[test]
    fn availability_went_down() {
        let old = vec![host("hostA", HostRole::Writer)];
        let new_host = host("hostA", HostRole::Writer);
        new_host.set_availability(HostAvailability::NotAvailable);
        let new = vec![new_host];

        let changes = compute_node_list_changes(&old, &new).unwrap();

        let host_a = &changes["hostA/"];
        assert!(host_a.contains(NodeChangeOptions::NodeChanged));
        assert!(host_a.contains(NodeChangeOptions::WentDown));
        assert!(!host_a.contains(NodeChangeOptions::WentUp));
    }

    #[test]
    fn availability_went_up() {
        let old_host = host("hostA", HostRole::Writer);
        old_host.set_availability(HostAvailability::NotAvailable);
        let old = vec![old_host];
        let new = vec![host("hostA", HostRole::Writer)];

        let changes = compute_node_list_changes(&old, &new).unwrap();

        let host_a = &changes["hostA/"];
        assert!(host_a.contains(NodeChangeOptions::NodeChanged));
        assert!(host_a.contains(NodeChangeOptions::WentUp));
        assert!(!host_a.contains(NodeChangeOptions::WentDown));
    }

    #[test]
    fn multiple_changes_combined() {
        let old_host = host("hostA", HostRole::Writer);
        old_host.set_availability(HostAvailability::NotAvailable);
        let old = vec![old_host];
        let new = vec![host("hostA", HostRole::Reader)];

        let changes = compute_node_list_changes(&old, &new).unwrap();

        let host_a = &changes["hostA/"];
        assert!(host_a.contains(NodeChangeOptions::NodeChanged));
        assert!(host_a.contains(NodeChangeOptions::PromotedToReader));
        assert!(host_a.contains(NodeChangeOptions::WentUp));
    }

    // -- update_host_availability tests --

    #[test]
    fn update_host_availability_applies_cached_values() {
        let h = host("cached-host", HostRole::Reader);
        HOST_AVAILABILITY_CACHE.put(h.url(), HostAvailability::NotAvailable, DEFAULT_EXPIRE);

        let hosts = vec![h.clone()];
        update_host_availability(&hosts);

        assert_eq!(hosts[0].availability(), HostAvailability::NotAvailable);

        // Cleanup
        HOST_AVAILABILITY_CACHE.clear();
    }

    #[test]
    fn update_host_availability_no_cache_entry_leaves_default() {
        HOST_AVAILABILITY_CACHE.clear();
        let h = host("uncached-host", HostRole::Reader);

        let hosts = vec![h.clone()];
        update_host_availability(&hosts);

        assert_eq!(hosts[0].availability(), HostAvailability::Available);
    }
}
