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

//! Topology discovery for Aurora Global Database clusters.
//!
//! Builds on [`RdsHostListProvider`] — caching, refresh rates, monitor lifecycle, and the
//! `HostListProvider` contract are all its behavior. What this provider adds is region
//! awareness: it resolves `globalClusterInstanceHostPatterns` into a region-to-template map
//! and installs a topology-utils factory on the inner provider, so the shared topology
//! monitor reads the four-column cross-region view and builds each host's endpoint from its
//! own region's DNS template.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use async_trait::async_trait;

use crate::core_services_container::CoreServicesContainer;
use crate::database_dialect::DatabaseDialect;
use crate::driver_dialect::query_executor::QueryExecutor;
use crate::errors::plugin_error::PluginError;
use crate::host_info::HostSpec;
use crate::properties::Properties;
use crate::property_definition;
use crate::rds_utils;

use super::cluster_topology_monitor_impl::MonitoringConnectFn;
use super::global_aurora_topology_utils::GlobalAuroraTopologyUtils;
use super::rds_host_list_provider::RdsHostListProvider;
use super::topology_utils::TopologyUtils;
use super::traits::{DynamicHostListProvider, HostListProvider};

/// Stands in for an instance name when testing whether a template's region survives
/// substitution. Any non-empty id works — only the resulting domain matters.
const REGION_PROBE_INSTANCE_ID: &str = "instance";

pub struct GlobalAuroraHostListProvider {
    inner: RdsHostListProvider,
    /// The only utils that can read the four-column cross-region view. Held here as well
    /// as installed on `inner` so this provider never depends on a caller supplying them.
    topology_utils: Arc<dyn TopologyUtils>,
    /// Regions the application can reach, lowercased. `None` places no restriction.
    accessible_regions: Option<Arc<HashSet<String>>>,
    /// Set once the "nothing reachable" warning has been reported. The condition is a
    /// standing configuration error, so without this it would repeat on every read.
    no_reachable_host_reported: AtomicBool,
}

impl GlobalAuroraHostListProvider {
    /// Create a provider for a global cluster.
    ///
    /// # Errors
    ///
    /// Fails when `globalClusterInstanceHostPatterns` is missing or malformed, when the
    /// dialect is not a Global Aurora dialect, or when `gdbAccessibleRegions` is paired
    /// with patterns whose endpoints hide their region. All are configuration errors that
    /// would otherwise surface later as unreachable instance endpoints.
    pub fn new(
        props: Properties,
        dialect_confirmed: Arc<AtomicBool>,
        dialect: DatabaseDialect,
        core_services: Arc<CoreServicesContainer>,
    ) -> Result<Self, PluginError> {
        let instance_templates_by_region = Arc::new(Self::init_settings(&props)?);

        // Taken rather than tested: the provider needs the queries themselves, not just the
        // global/regional answer.
        let global_topology_info = dialect.global_topology_info().ok_or_else(|| {
            PluginError::configuration(format!(
                "Dialect '{}' does not support Aurora Global Database topology. \
                 Set 'wrapperDialect' to 'global-aurora-pg' or 'global-aurora-mysql'.",
                dialect.code()
            ))
        })?;

        let inner = RdsHostListProvider::new(props, dialect_confirmed, dialect, core_services)?;

        // Resolved by the inner provider, which reads the property for a global dialect.
        // Taken from there rather than parsed again so the two layers cannot disagree.
        let accessible_regions = inner.accessible_regions();

        Self::validate_regions_are_readable(
            &instance_templates_by_region,
            accessible_regions.as_deref(),
        )?;

        // Redirect the shared topology monitor onto the cross-region view. This must happen
        // before the monitor is created, which the inner provider defers until first use.
        let topology_utils: Arc<dyn TopologyUtils> = Arc::new(GlobalAuroraTopologyUtils::new(
            global_topology_info,
            instance_templates_by_region,
        ));
        inner.set_topology_utils(Arc::clone(&topology_utils));

        Ok(Self {
            inner,
            topology_utils,
            accessible_regions,
            no_reachable_host_reported: AtomicBool::new(false),
        })
    }

    /// Drop hosts the application is known not to be able to reach.
    ///
    /// Topology monitoring already avoids connecting to them, but the list this provider
    /// returns is what the plugin chain and the host selectors see. Without this, a reader
    /// in an excluded region stays a selection candidate and every attempt to use it can
    /// only time out.
    ///
    /// Only a host whose region can be read *and* is absent from the list is dropped. A
    /// host with an unreadable region is kept, which is deliberately more lenient than the
    /// predicate node monitoring applies: this list includes the initial-host fallback
    /// `refresh` returns before the dialect is confirmed, and for a global cluster that is
    /// the global endpoint, whose hostname carries no region.
    ///
    /// An empty result is returned as such. Keeping hosts the restriction excluded would
    /// leave failover and host selection with candidates that can only time out, and the
    /// connect path already falls back to the connection string host on its own.
    fn retain_reachable(&self, hosts: Vec<HostSpec>) -> Vec<HostSpec> {
        let Some(regions) = self.accessible_regions.as_deref() else {
            return hosts;
        };

        let total = hosts.len();
        let reachable: Vec<HostSpec> = hosts
            .into_iter()
            .filter(|host| !rds_utils::is_region_known_inaccessible(&host.host, Some(regions)))
            .collect();

        if reachable.is_empty()
            && total > 0
            && !self
                .no_reachable_host_reported
                .swap(true, Ordering::Relaxed)
        {
            log::warn!(
                "[GlobalAuroraHostListProvider] all {total} known host(s) are in regions that \
                 'gdbAccessibleRegions' does not list, leaving no host to select; check that \
                 it names a region this global cluster actually spans"
            );
        }

        reachable
    }

    /// Reject a region restriction that no node could ever satisfy.
    ///
    /// Node monitoring reads a node's region back off the endpoint it built, so a template
    /// whose domain does not carry the region hides it from the very check that gates
    /// monitoring. Every node built from such a template is treated as unreachable, which
    /// leaves the monitor with nothing to monitor and no way to recover on its own. The
    /// bracketed region prefix that let the template parse does not help here: it names the
    /// region for the template map, not for the endpoints the map produces.
    fn validate_regions_are_readable(
        instance_templates_by_region: &HashMap<String, HostSpec>,
        accessible_regions: Option<&HashSet<String>>,
    ) -> Result<(), PluginError> {
        let Some(regions) = accessible_regions else {
            return Ok(());
        };

        let mut unreadable: Vec<&str> = instance_templates_by_region
            .values()
            .filter(|template| {
                let endpoint = template.host.replace('?', REGION_PROBE_INSTANCE_ID);
                rds_utils::get_rds_region(&endpoint).is_none()
            })
            .map(|template| template.host.as_str())
            .collect();

        if unreadable.is_empty() {
            return Ok(());
        }

        unreadable.sort_unstable();
        let mut listed: Vec<&str> = regions.iter().map(String::as_str).collect();
        listed.sort_unstable();

        Err(PluginError::configuration(format!(
            "'{restriction}' is set to [{listed}], but these '{patterns}' entries produce \
             endpoints whose region cannot be read from the hostname: [{unreadable}]. \
             Topology monitoring determines a node's region from its hostname, so every \
             node built from them would be treated as unreachable and no node monitors \
             could start. Either unset '{restriction}' or use host patterns whose region \
             is part of the hostname.",
            restriction = property_definition::GDB_ACCESSIBLE_REGIONS.name,
            patterns = property_definition::GLOBAL_CLUSTER_INSTANCE_HOST_PATTERNS.name,
            listed = listed.join(", "),
            unreadable = unreadable.join(", "),
        )))
    }

    /// Resolve the region-to-template map from connection properties.
    ///
    /// Unlike a single-region cluster, there is no fallback: a template cannot be derived
    /// from the connected endpoint because each member cluster has its own DNS token, so the
    /// patterns must be supplied.
    fn init_settings(props: &Properties) -> Result<HashMap<String, HostSpec>, PluginError> {
        let patterns = property_definition::GLOBAL_CLUSTER_INSTANCE_HOST_PATTERNS
            .get_string(props)
            .unwrap_or_default();
        GlobalAuroraTopologyUtils::parse_instance_templates(patterns)
    }

    pub fn set_connect_fn(&self, connect_fn: MonitoringConnectFn) {
        self.inner.set_connect_fn(connect_fn);
    }
}

impl DynamicHostListProvider for GlobalAuroraHostListProvider {}

#[async_trait]
impl HostListProvider for GlobalAuroraHostListProvider {
    async fn refresh(&self, props: &Properties) -> Result<Vec<HostSpec>, PluginError> {
        let hosts = self.inner.refresh(props).await?;
        Ok(self.retain_reachable(hosts))
    }

    async fn force_refresh(&self, props: &Properties) -> Result<Vec<HostSpec>, PluginError> {
        let hosts = self.inner.force_refresh(props).await?;
        Ok(self.retain_reachable(hosts))
    }

    async fn force_refresh_with_timeout(
        &self,
        props: &Properties,
        verify_writer: bool,
        timeout_ms: u64,
    ) -> Result<Option<Vec<HostSpec>>, PluginError> {
        let hosts = self
            .inner
            .force_refresh_with_timeout(props, verify_writer, timeout_ms)
            .await?;
        Ok(hosts.map(|hosts| self.retain_reachable(hosts)))
    }

    fn cluster_id(&self) -> &str {
        self.inner.cluster_id()
    }

    async fn get_current_topology(
        &self,
        executor: &mut dyn QueryExecutor,
        _topology_utils: &dyn TopologyUtils,
    ) -> Result<Vec<HostSpec>, PluginError> {
        // The caller's utils are ignored on purpose: only the cross-region utils this
        // provider was built with can read the four-column global view, and handing the
        // single-region parser that view would misread the region column as a number.
        let hosts = self
            .inner
            .get_current_topology(executor, self.topology_utils.as_ref())
            .await?;
        Ok(self.retain_reachable(hosts))
    }

    fn stop_monitor(&self) {
        self.inner.stop_monitor();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::database_dialect::aurora_pg_dialect::AuroraPgDialect;
    use crate::database_dialect::global_aurora_pg_dialect::GlobalAuroraPgDialect;
    use crate::host_info::HostRole;
    use rstest::rstest;
    use std::sync::atomic::{AtomicU64, Ordering};

    const GLOBAL_HOST: &str = "my-global-db.global-xyz.global.rds.amazonaws.com";
    const PATTERNS: &str = "us-east-1:?.abc123.us-east-1.rds.amazonaws.com,eu-west-1:?.def456.eu-west-1.rds.amazonaws.com";

    /// Tests share the global storage service, so each needs its own cluster id.
    fn unique_cluster_id() -> String {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        format!(
            "gdb-test-cluster-{}",
            COUNTER.fetch_add(1, Ordering::Relaxed)
        )
    }

    fn props_with(patterns: Option<&str>) -> Properties {
        let mut props = Properties::new();
        props.set("host", GLOBAL_HOST);
        props.set("port", "5432");
        props.set("clusterId", unique_cluster_id());
        if let Some(patterns) = patterns {
            props.set("globalClusterInstanceHostPatterns", patterns);
        }
        props
    }

    fn global_dialect() -> DatabaseDialect {
        DatabaseDialect::GlobalAuroraPg(GlobalAuroraPgDialect)
    }

    fn make_provider(patterns: Option<&str>) -> Result<GlobalAuroraHostListProvider, PluginError> {
        GlobalAuroraHostListProvider::new(
            props_with(patterns),
            Arc::new(AtomicBool::new(false)),
            global_dialect(),
            Arc::new(CoreServicesContainer::new()),
        )
    }

    /// The property is what supplies every region's DNS token, so the map it resolves to is
    /// the provider's contract with the topology layer.
    #[test]
    fn builds_a_template_per_region() {
        let templates =
            GlobalAuroraHostListProvider::init_settings(&props_with(Some(PATTERNS))).unwrap();

        assert_eq!(templates.len(), 2);
        assert_eq!(
            templates.get("us-east-1").unwrap().host,
            "?.abc123.us-east-1.rds.amazonaws.com"
        );
        assert_eq!(
            templates.get("eu-west-1").unwrap().host,
            "?.def456.eu-west-1.rds.amazonaws.com"
        );
        assert!(!templates.contains_key("ap-south-1"));
    }

    /// A global endpoint gives no way to derive the other regions' DNS tokens, so the
    /// patterns are mandatory rather than defaulted.
    #[rstest]
    #[case::absent(None)]
    #[case::empty(Some(""))]
    #[case::no_placeholder(Some("us-east-1:no-placeholder.us-east-1.rds.amazonaws.com"))]
    #[case::region_undeterminable(Some("?.custom-host.example.com"))]
    #[case::unsupported_endpoint_type(Some(
        "us-east-1:?.proxy-abc123.us-east-1.rds.amazonaws.com"
    ))]
    #[case::repeated_region(Some(
        "us-east-1:?.first.us-east-1.rds.amazonaws.com,us-east-1:?.second.us-east-1.rds.amazonaws.com"
    ))]
    fn rejects_unusable_patterns(#[case] patterns: Option<&str>) {
        assert!(make_provider(patterns).is_err());
    }

    /// The provider needs the cross-region queries, which only a global dialect supplies.
    #[test]
    fn rejects_a_regional_dialect() {
        let result = GlobalAuroraHostListProvider::new(
            props_with(Some(PATTERNS)),
            Arc::new(AtomicBool::new(false)),
            DatabaseDialect::AuroraPg(AuroraPgDialect),
            Arc::new(CoreServicesContainer::new()),
        );
        assert!(result.is_err());
    }

    #[test]
    fn cluster_id_comes_from_the_inner_provider() {
        let props = props_with(Some(PATTERNS));
        let expected = props.get("clusterId").unwrap().to_string();

        let provider = GlobalAuroraHostListProvider::new(
            props,
            Arc::new(AtomicBool::new(false)),
            global_dialect(),
            Arc::new(CoreServicesContainer::new()),
        )
        .unwrap();

        assert_eq!(provider.cluster_id(), expected);
    }

    /// Before the dialect is confirmed there is no topology to query, so the initial host
    /// stands in for it.
    #[tokio::test]
    async fn refresh_falls_back_to_the_initial_host_before_confirmation() {
        let provider = make_provider(Some(PATTERNS)).unwrap();

        let hosts = provider.refresh(&Properties::new()).await.unwrap();

        assert_eq!(hosts.len(), 1);
        assert_eq!(hosts[0].host, GLOBAL_HOST);
    }

    // ─── Accessible region filtering ────────────────────────────────────────────

    fn host_in(region: &str, instance_id: &str) -> HostSpec {
        HostSpec::new(
            instance_id.into(),
            format!("{instance_id}.123456789012.{region}.rds.amazonaws.com"),
            5432,
            HostRole::Reader,
            0,
        )
    }

    fn provider_with_regions(regions: Option<&str>) -> GlobalAuroraHostListProvider {
        let mut props = props_with(Some(PATTERNS));
        if let Some(regions) = regions {
            props.set("gdbAccessibleRegions", regions);
        }
        GlobalAuroraHostListProvider::new(
            props,
            Arc::new(AtomicBool::new(false)),
            global_dialect(),
            Arc::new(CoreServicesContainer::new()),
        )
        .unwrap()
    }

    /// The host list this provider returns is what failover and host selection draw from,
    /// so a node in an excluded region must not reach them.
    #[test]
    fn hosts_outside_the_accessible_regions_are_withheld() {
        let provider = provider_with_regions(Some("us-east-1"));
        let hosts = vec![host_in("us-east-1", "a"), host_in("eu-west-1", "b")];

        let reachable = provider.retain_reachable(hosts);

        let ids: Vec<&str> = reachable.iter().map(|h| h.host_id.as_str()).collect();
        assert_eq!(ids, vec!["a"]);
    }

    #[test]
    fn every_host_is_kept_without_a_region_restriction() {
        let provider = provider_with_regions(None);
        let hosts = vec![host_in("us-east-1", "a"), host_in("eu-west-1", "b")];

        assert_eq!(provider.retain_reachable(hosts.clone()), hosts);
    }

    /// A global endpoint carries no region, so it cannot be shown to be unreachable. This
    /// is the host `refresh` falls back to before the dialect is confirmed, and filtering
    /// it away would make the property unusable on the deployment it exists for.
    #[test]
    fn a_host_whose_region_cannot_be_read_is_kept() {
        let provider = provider_with_regions(Some("us-east-1"));
        let hosts = vec![HostSpec::new(
            "my-global-db".into(),
            GLOBAL_HOST.into(),
            5432,
            HostRole::Writer,
            0,
        )];

        assert_eq!(provider.retain_reachable(hosts.clone()), hosts);
    }

    /// Returning hosts the restriction excluded would leave failover and host selection
    /// with candidates that can only time out, so the empty result stands.
    #[test]
    fn a_filter_that_empties_the_list_returns_no_hosts() {
        let provider = provider_with_regions(Some("ap-south-1"));
        let hosts = vec![host_in("us-east-1", "a"), host_in("eu-west-1", "b")];

        assert!(provider.retain_reachable(hosts).is_empty());
    }

    #[test]
    fn an_empty_host_list_stays_empty() {
        let provider = provider_with_regions(Some("ap-south-1"));

        assert!(provider.retain_reachable(vec![]).is_empty());
    }

    /// Node monitoring reads a node's region off its hostname, so pairing a region
    /// restriction with a custom domain leaves every node unreachable. The monitor records
    /// that as a fatal error it cannot recover from, so it is rejected up front where the
    /// message can name both properties.
    #[test]
    fn a_region_restriction_with_an_unreadable_template_is_rejected() {
        let mut props = props_with(Some("[us-east-1]?.custom-host.example.com"));
        props.set("gdbAccessibleRegions", "us-east-1");

        let result = GlobalAuroraHostListProvider::new(
            props,
            Arc::new(AtomicBool::new(false)),
            global_dialect(),
            Arc::new(CoreServicesContainer::new()),
        );

        let message = result.err().expect("construction fails").to_string();
        assert!(message.contains("gdbAccessibleRegions"));
        assert!(message.contains("globalClusterInstanceHostPatterns"));
        assert!(message.contains("?.custom-host.example.com"));
    }

    /// Without a region restriction nothing reads a node's region back, so a custom domain
    /// stays a supported way to reach a global cluster.
    #[test]
    fn an_unreadable_template_is_accepted_without_a_region_restriction() {
        assert!(make_provider(Some("[us-east-1]?.custom-host.example.com")).is_ok());
    }

    /// Only the unreadable entries are reported, so a mixed configuration points at the
    /// one that needs changing.
    #[test]
    fn a_readable_template_alongside_a_region_restriction_is_accepted() {
        let mut props = props_with(Some(PATTERNS));
        props.set("gdbAccessibleRegions", "us-east-1,eu-west-1");

        let result = GlobalAuroraHostListProvider::new(
            props,
            Arc::new(AtomicBool::new(false)),
            global_dialect(),
            Arc::new(CoreServicesContainer::new()),
        );

        assert!(result.is_ok());
    }
}
