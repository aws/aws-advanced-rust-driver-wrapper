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

//! [`AllowedAndBlockedHosts`] — restricts which cluster hosts are visible.
//!
//! Stored in the [`StorageService`](crate::storage::StorageService) keyed by the
//! initial connection URL and consumed by `PluginService::get_hosts()` to filter
//! the full topology. Used by the custom endpoint plugin to restrict connections
//! to the members of a custom cluster.

use crate::host_info::{HostRole, HostSpec};
use std::collections::HashSet;

/// Allowed and blocked host IDs, plus an optional required role, for filtering
/// the cluster topology.
///
/// Empty allow/block sets are normalized to `None` so callers can treat "no
/// restriction" uniformly.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AllowedAndBlockedHosts {
    allowed_host_ids: Option<HashSet<String>>,
    blocked_host_ids: Option<HashSet<String>>,
    required_role: Option<HostRole>,
}

impl AllowedAndBlockedHosts {
    /// Create a new instance.
    ///
    /// * `allowed_host_ids` — if empty/`None`, all host IDs not in
    ///   `blocked_host_ids` are allowed.
    /// * `blocked_host_ids` — if empty/`None`, all host IDs in
    ///   `allowed_host_ids` are allowed. If `allowed_host_ids` is also
    ///   empty/`None`, there are no restrictions.
    /// * `required_role` — required role of hosts. Only applied when an allow or
    ///   block list is present.
    pub fn new(
        allowed_host_ids: Option<HashSet<String>>,
        blocked_host_ids: Option<HashSet<String>>,
        required_role: Option<HostRole>,
    ) -> Self {
        Self {
            allowed_host_ids: allowed_host_ids.filter(|s| !s.is_empty()),
            blocked_host_ids: blocked_host_ids.filter(|s| !s.is_empty()),
            required_role,
        }
    }

    /// The set of allowed host IDs, or `None` if unrestricted.
    pub fn allowed_host_ids(&self) -> Option<&HashSet<String>> {
        self.allowed_host_ids.as_ref()
    }

    /// The set of blocked host IDs, or `None` if unrestricted.
    pub fn blocked_host_ids(&self) -> Option<&HashSet<String>> {
        self.blocked_host_ids.as_ref()
    }

    /// The required host role, or `None` if there is no role requirement.
    pub fn required_role(&self) -> Option<HostRole> {
        self.required_role
    }

    /// Filter `all_hosts` down to the hosts permitted by these restrictions.
    ///
    /// Applies the allow list (if present) then the block list (if present).
    /// The required-role filter is applied within each list block — matching the
    /// reference behavior where an empty allow and block list means no role
    /// filtering occurs.
    pub fn filter(&self, all_hosts: &[HostSpec]) -> Vec<HostSpec> {
        let role_matches = |host: &HostSpec| match self.required_role {
            None => true,
            Some(role) => host.role == role,
        };

        let mut hosts: Vec<HostSpec> = all_hosts.to_vec();

        if let Some(allowed) = &self.allowed_host_ids {
            hosts = hosts
                .into_iter()
                .filter(|host| !host.host_id.is_empty() && allowed.contains(&host.host_id))
                .filter(&role_matches)
                .collect();
        }

        if let Some(blocked) = &self.blocked_host_ids {
            hosts = hosts
                .into_iter()
                .filter(|host| host.host_id.is_empty() || !blocked.contains(&host.host_id))
                .filter(&role_matches)
                .collect();
        }

        hosts
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rstest::rstest;

    fn host(host_id: &str, role: HostRole) -> HostSpec {
        HostSpec::new(
            host_id.to_string(),
            format!("{host_id}.example.com"),
            5432,
            role,
            100,
        )
    }

    fn topology() -> Vec<HostSpec> {
        vec![
            host("writer-1", HostRole::Writer),
            host("reader-1", HostRole::Reader),
            host("reader-2", HostRole::Reader),
        ]
    }

    fn ids(hosts: &[HostSpec]) -> Vec<String> {
        hosts.iter().map(|h| h.host_id.clone()).collect()
    }

    #[rstest]
    fn empty_allow_and_block_normalize_to_none() {
        let permissions =
            AllowedAndBlockedHosts::new(Some(HashSet::new()), Some(HashSet::new()), None);
        assert!(permissions.allowed_host_ids().is_none());
        assert!(permissions.blocked_host_ids().is_none());
    }

    #[rstest]
    fn no_restrictions_returns_all_hosts() {
        let permissions = AllowedAndBlockedHosts::new(None, None, None);
        assert_eq!(permissions.filter(&topology()), topology());
    }

    #[rstest]
    fn allow_list_keeps_only_allowed_ids() {
        let allowed = HashSet::from(["writer-1".to_string(), "reader-1".to_string()]);
        let permissions = AllowedAndBlockedHosts::new(Some(allowed), None, None);
        assert_eq!(
            ids(&permissions.filter(&topology())),
            ["writer-1", "reader-1"]
        );
    }

    #[rstest]
    fn block_list_removes_blocked_ids() {
        let blocked = HashSet::from(["reader-2".to_string()]);
        let permissions = AllowedAndBlockedHosts::new(None, Some(blocked), None);
        assert_eq!(
            ids(&permissions.filter(&topology())),
            ["writer-1", "reader-1"]
        );
    }

    #[rstest]
    fn allow_list_with_required_role_filters_by_role() {
        let allowed = HashSet::from([
            "writer-1".to_string(),
            "reader-1".to_string(),
            "reader-2".to_string(),
        ]);
        let permissions = AllowedAndBlockedHosts::new(Some(allowed), None, Some(HostRole::Reader));
        assert_eq!(
            ids(&permissions.filter(&topology())),
            ["reader-1", "reader-2"]
        );
    }

    #[rstest]
    fn block_list_with_required_role_filters_by_role() {
        let blocked = HashSet::from(["reader-1".to_string()]);
        let permissions = AllowedAndBlockedHosts::new(None, Some(blocked), Some(HostRole::Reader));
        // Block removes reader-1; required role Reader removes writer-1.
        assert_eq!(ids(&permissions.filter(&topology())), ["reader-2"]);
    }

    #[rstest]
    fn required_role_ignored_when_no_allow_or_block_list() {
        // Matches the reference: role filtering only runs inside an allow/block block.
        let permissions = AllowedAndBlockedHosts::new(None, None, Some(HostRole::Reader));
        assert_eq!(permissions.filter(&topology()), topology());
    }

    #[rstest]
    fn allow_then_block_applied_in_sequence() {
        let allowed = HashSet::from([
            "writer-1".to_string(),
            "reader-1".to_string(),
            "reader-2".to_string(),
        ]);
        let blocked = HashSet::from(["reader-1".to_string()]);
        let permissions = AllowedAndBlockedHosts::new(Some(allowed), Some(blocked), None);
        assert_eq!(
            ids(&permissions.filter(&topology())),
            ["writer-1", "reader-2"]
        );
    }

    #[rstest]
    fn allow_list_excludes_hosts_with_empty_id() {
        let mut hosts = topology();
        hosts.push(host("", HostRole::Reader));
        let allowed = HashSet::from(["writer-1".to_string()]);
        let permissions = AllowedAndBlockedHosts::new(Some(allowed), None, None);
        // Empty host_id is never in the allow list, so it's dropped.
        assert_eq!(ids(&permissions.filter(&hosts)), ["writer-1"]);
    }

    #[rstest]
    fn block_list_keeps_hosts_with_empty_id() {
        let mut hosts = topology();
        hosts.push(host("", HostRole::Reader));
        let blocked = HashSet::from(["reader-1".to_string()]);
        let permissions = AllowedAndBlockedHosts::new(None, Some(blocked), None);
        // Empty host_id is treated as "not blocked" and retained.
        assert_eq!(
            ids(&permissions.filter(&hosts)),
            ["writer-1", "reader-2", ""]
        );
    }
}
