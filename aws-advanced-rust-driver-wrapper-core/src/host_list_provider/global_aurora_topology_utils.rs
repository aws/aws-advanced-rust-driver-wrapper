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

//! Cross-region topology utilities for Aurora Global Databases.
//!
//! [`GlobalAuroraTopologyUtils`] implements [`TopologyUtils`] against the four-column
//! global topology view, which reports every instance in every region the global cluster
//! spans along with that instance's AWS region.
//!
//! The region is what makes this layer necessary. A topology row carries an instance id,
//! not a hostname, so the hostname has to be built from a DNS template — and each member
//! cluster has its own DNS token, so there is one template per region. The map from region
//! to template is supplied by the caller and cannot be derived from the endpoint that was
//! connected to.

use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use jiff::Timestamp;

use crate::PluginError;
use crate::connection_url_parser;
use crate::database_dialect::GlobalTopologyInfo;
use crate::driver_dialect::query_executor::{QueryExecutor, SqlValue};
use crate::host_info::{HostRole, HostSpec, HostSpecBuilder};
use crate::rds_utils::{self, RdsUrlType};

use super::topology_utils::{TopologyUtils, verify_writer};

/// Number of columns the global topology query is expected to return.
const EXPECTED_COLUMN_COUNT: usize = 4;

/// Scale applied to replication lag when deriving a host's selection weight.
const LAG_WEIGHT_SCALE: i64 = 100;

/// Cross-region topology utils for Aurora Global Databases.
pub struct GlobalAuroraTopologyUtils {
    topology_info: GlobalTopologyInfo,
    /// Region (lowercased) to the DNS template used to build instance endpoints there.
    instance_templates_by_region: Arc<HashMap<String, HostSpec>>,
}

impl GlobalAuroraTopologyUtils {
    /// Create utils backed by the given queries and region-to-template map.
    pub fn new(
        topology_info: GlobalTopologyInfo,
        instance_templates_by_region: Arc<HashMap<String, HostSpec>>,
    ) -> Self {
        Self {
            topology_info,
            instance_templates_by_region,
        }
    }

    /// Parse the `globalClusterInstanceHostPatterns` value into a region-to-template map.
    ///
    /// Each comma-separated entry names one region's DNS template. Two spellings are
    /// accepted:
    ///
    /// - `[us-east-1]?.abc123.us-east-1.rds.amazonaws.com:5432` — an explicit bracketed
    ///   region prefix. Required for custom domains, where the region cannot be read off
    ///   the hostname.
    /// - `us-east-1:?.abc123.us-east-1.rds.amazonaws.com` — a leading `region:` prefix.
    ///
    /// An entry with neither prefix is accepted when the region can be read from the RDS
    /// hostname itself.
    ///
    /// Region keys are lowercased so lookups are insensitive to how the server spells the
    /// region in its topology rows. A region listed more than once is rejected rather than
    /// silently resolved to one of its entries.
    pub(crate) fn parse_instance_templates(
        templates: &str,
    ) -> Result<HashMap<String, HostSpec>, PluginError> {
        if templates.trim().is_empty() {
            return Err(PluginError::configuration(
                "'globalClusterInstanceHostPatterns' is required for Aurora Global Databases \
                 and must list one instance host pattern per region",
            ));
        }

        let mut parsed = HashMap::new();
        for entry in templates.split(',') {
            let entry = entry.trim();
            if entry.is_empty() {
                continue;
            }

            let (region, template) = Self::parse_instance_template(entry)?;

            if !rds_utils::is_dns_pattern_valid(&template.host) {
                return Err(PluginError::configuration(format!(
                    "Invalid instance host pattern '{}' for region '{}'. \
                     Must contain a '?' placeholder for the instance name.",
                    template.host, region
                )));
            }

            // A proxy or custom cluster endpoint fans out to instances of its own choosing,
            // so substituting an instance id into one yields a hostname that does not exist.
            let pattern_type = rds_utils::identify_rds_type(&template.host);
            if matches!(
                pattern_type,
                RdsUrlType::RdsProxy | RdsUrlType::RdsProxyEndpoint | RdsUrlType::RdsCustomCluster
            ) {
                return Err(PluginError::configuration(format!(
                    "Instance host pattern '{}' for region '{}' resolves to unsupported \
                     type: {:?}. Instance endpoints cannot be built from a proxy or custom \
                     cluster endpoint.",
                    template.host, region, pattern_type
                )));
            }

            if let Some(previous) = parsed.insert(region.clone(), template) {
                return Err(PluginError::configuration(format!(
                    "'globalClusterInstanceHostPatterns' lists region '{region}' more than \
                     once ('{}' and the entry that replaced it). Give each region exactly \
                     one instance host pattern.",
                    previous.host
                )));
            }
        }

        if parsed.is_empty() {
            return Err(PluginError::configuration(
                "'globalClusterInstanceHostPatterns' did not yield any region templates",
            ));
        }

        Ok(parsed)
    }

    /// Reject a written-out region prefix that names no AWS region.
    fn check_region(region: &str, entry: &str) -> Result<(), PluginError> {
        if rds_utils::is_valid_region(region) {
            return Ok(());
        }
        Err(PluginError::configuration(format!(
            "'globalClusterInstanceHostPatterns': '{region}' in entry '{entry}' is not an AWS \
             region this build recognizes. Check the spelling, or update the wrapper if the \
             region launched recently."
        )))
    }

    /// Parse a single entry into its region and template.
    fn parse_instance_template(entry: &str) -> Result<(String, HostSpec), PluginError> {
        match Self::split_region_prefix(entry) {
            // A `region:template` entry. The split keeps everything after the first colon,
            // so a port in the template survives.
            Some((region, template)) if !entry.starts_with('[') => {
                let region = region.trim().to_lowercase();
                Self::check_region(&region, entry)?;
                Ok((
                    region,
                    connection_url_parser::parse_host_port_pair(template.trim()),
                ))
            }
            // A bracketed prefix, or no prefix at all, is handled by the shared
            // region-prefix parser, which falls back to reading the region off an RDS
            // hostname.
            _ => {
                let (region, template) =
                    connection_url_parser::parse_host_port_pair_with_region_prefix(entry).map_err(
                        |e| {
                            PluginError::configuration(format!(
                                "Cannot determine the AWS region for instance host pattern \
                                 '{entry}'. Prefix it with the region, as in \
                                 '[us-east-1]{entry}': {e}"
                            ))
                        },
                    )?;
                let region = region.to_lowercase();
                // Only a written-out prefix can be misspelled; a region read off an RDS
                // hostname exists by construction.
                if entry.starts_with('[') {
                    Self::check_region(&region, entry)?;
                }
                Ok((region, template))
            }
        }
    }

    /// The region and template of a `region:template` entry, or `None` when the entry
    /// carries no such prefix.
    ///
    /// The text before the first colon is a region only if it could not be a host
    /// template: an AWS region name contains neither a dot nor the `?` placeholder, and a
    /// valid template always contains at least one of them.
    fn split_region_prefix(entry: &str) -> Option<(&str, &str)> {
        let (region, template) = entry.split_once(':')?;
        (!region.is_empty()
            && !template.trim().is_empty()
            && !region.contains('.')
            && !region.contains('?'))
        .then_some((region, template))
    }

    /// The DNS template for a region, or `None` when that region was not configured.
    fn instance_template(&self, region: &str) -> Option<&HostSpec> {
        self.instance_templates_by_region
            .get(&region.to_lowercase())
    }

    /// Build a host from one topology row, or `None` if the row cannot be used.
    fn build_host(&self, row: &[SqlValue], initial_host_spec: &HostSpec) -> Option<HostSpec> {
        if row.len() < EXPECTED_COLUMN_COUNT {
            // Logged below warning because the monitor retries at the refresh rate: a
            // condition that persists would emit a line per row per cycle.
            log::info!(
                "[GlobalAuroraTopologyUtils] topology row has {} columns, expected at least {}",
                row.len(),
                EXPECTED_COLUMN_COUNT
            );
            return None;
        }

        let instance_id = row[0].as_str().filter(|id| !id.is_empty())?;
        let is_writer = row[1].as_bool().unwrap_or(false);
        // The query rounds and casts the lag, so it arrives as a whole millisecond count.
        let lag_ms = row[2].as_int().unwrap_or(0);
        let region = row[3].as_str().filter(|r| !r.is_empty())?;

        let template = self.instance_template(region)?;

        let port = if template.is_port_specified() {
            template.port
        } else {
            initial_host_spec.port
        };

        let host_spec = HostSpecBuilder::new()
            .host(template.host.replace('?', instance_id))
            .host_id(instance_id)
            .port(port)
            .role(if is_writer {
                HostRole::Writer
            } else {
                HostRole::Reader
            })
            .weight(lag_ms.saturating_mul(LAG_WEIGHT_SCALE))
            // The global view carries no update timestamp, so each host is stamped when
            // its row is read.
            .last_update_time(Timestamp::now())
            .build()
            .expect("host is always set");

        Some(host_spec)
    }
}

#[async_trait]
impl TopologyUtils for GlobalAuroraTopologyUtils {
    /// Query the cross-region topology.
    ///
    /// `_instance_template` is ignored: a global cluster needs one template per region, and
    /// those come from the map this struct was built with.
    async fn query_for_topology(
        &self,
        executor: &mut dyn QueryExecutor,
        initial_host_spec: &HostSpec,
        _instance_template: &HostSpec,
    ) -> Result<Option<Vec<HostSpec>>, PluginError> {
        let rows = executor
            .query_rows(self.topology_info.topology_query)
            .await?;
        if rows.is_empty() {
            return Ok(None);
        }

        // The view carries no ordering guarantee and no update timestamp, so a repeated
        // endpoint keeps whichever row arrived last.
        let mut hosts_by_endpoint: HashMap<String, HostSpec> = HashMap::new();
        for row in &rows {
            match self.build_host(row, initial_host_spec) {
                Some(host) => {
                    hosts_by_endpoint.insert(host.host.clone(), host);
                }
                // One unusable row makes the whole snapshot untrustworthy — a host built
                // from a region with no configured template would be unreachable, and
                // silently dropping it would present as a shrunken cluster.
                // Logged below warning because the monitor retries at the refresh rate,
                // so a persistent cause emits a line every cycle for as long as it lasts.
                None => {
                    log::info!(
                        "[GlobalAuroraTopologyUtils] discarding the topology snapshot because a \
                         row could not be resolved to a reachable host; check that \
                         'globalClusterInstanceHostPatterns' covers every region of the global \
                         cluster"
                    );
                    return Ok(None);
                }
            }
        }

        Ok(verify_writer(hosts_by_endpoint.into_values().collect()))
    }

    async fn is_writer_instance(
        &self,
        executor: &mut dyn QueryExecutor,
    ) -> Result<bool, PluginError> {
        Ok(executor
            .check_exists(self.topology_info.writer_id_query)
            .await?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::driver_dialect::query_executor::MockQueryExecutor;
    use rstest::rstest;

    const US_EAST_1_TEMPLATE: &str = "?.abc123.us-east-1.rds.amazonaws.com";
    const EU_WEST_1_TEMPLATE: &str = "?.def456.eu-west-1.rds.amazonaws.com";

    fn topology_info() -> GlobalTopologyInfo {
        GlobalTopologyInfo {
            topology_query: "SELECT topology",
            writer_id_query: "SELECT writer",
        }
    }

    /// Utils covering us-east-1 and eu-west-1 with portless templates.
    fn two_region_utils() -> GlobalAuroraTopologyUtils {
        let templates = GlobalAuroraTopologyUtils::parse_instance_templates(&format!(
            "us-east-1:{US_EAST_1_TEMPLATE},eu-west-1:{EU_WEST_1_TEMPLATE}"
        ))
        .unwrap();
        GlobalAuroraTopologyUtils::new(topology_info(), Arc::new(templates))
    }

    fn initial_host_spec() -> HostSpec {
        HostSpec::new(
            "my-global-db".into(),
            "my-global-db.global-xyz.global.rds.amazonaws.com".into(),
            5432,
            HostRole::Writer,
            0,
        )
    }

    /// One topology row: instance id, writer flag, lag in ms, region.
    fn row(instance_id: &str, is_writer: bool, lag_ms: i64, region: &str) -> Vec<SqlValue> {
        vec![
            SqlValue::Text(instance_id.to_string()),
            SqlValue::Bool(is_writer),
            SqlValue::Int(lag_ms),
            SqlValue::Text(region.to_string()),
        ]
    }

    fn executor_returning(rows: Vec<Vec<SqlValue>>) -> MockQueryExecutor {
        let mut mock = MockQueryExecutor::new();
        mock.expect_query_rows()
            .returning(move |_| Ok(rows.clone()));
        mock
    }

    // ─── Template parsing ───────────────────────────────────────────────────────

    #[test]
    fn parses_region_colon_template_entries() {
        let templates = GlobalAuroraTopologyUtils::parse_instance_templates(
            "us-east-1:?.us-east-1.rds.amazonaws.com,eu-west-1:?.eu-west-1.rds.amazonaws.com",
        )
        .unwrap();

        assert_eq!(templates.len(), 2);
        assert_eq!(
            templates.get("us-east-1").unwrap().host,
            "?.us-east-1.rds.amazonaws.com"
        );
        assert_eq!(
            templates.get("eu-west-1").unwrap().host,
            "?.eu-west-1.rds.amazonaws.com"
        );
    }

    #[test]
    fn parses_bracketed_region_entries() {
        let templates = GlobalAuroraTopologyUtils::parse_instance_templates(
            "[us-east-2]?.xyz1.us-east-2.rds.amazonaws.com,[us-west-2]?.xyz2.us-west-2.rds.amazonaws.com",
        )
        .unwrap();

        assert_eq!(templates.len(), 2);
        assert!(templates.contains_key("us-east-2"));
        assert!(templates.contains_key("us-west-2"));
    }

    #[test]
    fn infers_region_from_rds_hostname_when_unprefixed() {
        let templates = GlobalAuroraTopologyUtils::parse_instance_templates(
            "?.xyz1.us-east-2.rds.amazonaws.com",
        )
        .unwrap();

        assert_eq!(templates.len(), 1);
        assert!(templates.contains_key("us-east-2"));
    }

    /// A port belongs to the template, so the split must not consume it as the region
    /// separator.
    #[rstest]
    #[case::colon_form("us-west-2:?.custom-host.example.com:9999")]
    #[case::bracket_form("[us-west-2]?.custom-host.example.com:9999")]
    fn preserves_a_port_on_the_template(#[case] entry: &str) {
        let templates = GlobalAuroraTopologyUtils::parse_instance_templates(entry).unwrap();
        let template = templates.get("us-west-2").unwrap();

        assert_eq!(template.host, "?.custom-host.example.com");
        assert_eq!(template.port, 9999);
    }

    #[test]
    fn trims_whitespace_around_entries() {
        let templates = GlobalAuroraTopologyUtils::parse_instance_templates(
            "  us-east-1 : ?.abc.us-east-1.rds.amazonaws.com , eu-west-1:?.def.eu-west-1.rds.amazonaws.com  ",
        )
        .unwrap();

        assert_eq!(templates.len(), 2);
        assert!(templates.contains_key("us-east-1"));
        assert!(templates.contains_key("eu-west-1"));
    }

    #[test]
    fn region_keys_are_lowercased() {
        let templates = GlobalAuroraTopologyUtils::parse_instance_templates(
            "US-EAST-1:?.abc.us-east-1.rds.amazonaws.com",
        )
        .unwrap();

        assert!(templates.contains_key("us-east-1"));
    }

    /// A region listed twice is a configuration mistake: picking one entry would leave that
    /// region's instances built from the wrong DNS token, which only surfaces later as a
    /// discarded topology snapshot.
    #[rstest]
    #[case::same_spelling(
        "us-east-1:?.first.us-east-1.rds.amazonaws.com,us-east-1:?.second.us-east-1.rds.amazonaws.com"
    )]
    #[case::different_case(
        "us-east-1:?.first.us-east-1.rds.amazonaws.com,US-EAST-1:?.second.us-east-1.rds.amazonaws.com"
    )]
    fn rejects_a_repeated_region(#[case] entry: &str) {
        assert!(GlobalAuroraTopologyUtils::parse_instance_templates(entry).is_err());
    }

    #[rstest]
    #[case::empty("")]
    #[case::whitespace_only("   ")]
    #[case::separators_only(",,")]
    fn rejects_an_empty_pattern_list(#[case] entry: &str) {
        assert!(GlobalAuroraTopologyUtils::parse_instance_templates(entry).is_err());
    }

    /// Without a placeholder there is nothing to substitute the instance id into, so every
    /// region would resolve to the same hostname.
    #[test]
    fn rejects_a_template_without_a_placeholder() {
        let result = GlobalAuroraTopologyUtils::parse_instance_templates(
            "us-east-1:no-placeholder.us-east-1.rds.amazonaws.com",
        );
        assert!(result.is_err());
    }

    /// A proxy or custom cluster endpoint fans out to instances of its own choosing, so
    /// substituting an instance id into one yields a hostname that does not exist.
    #[rstest]
    #[case::proxy("us-east-1:?.proxy-abc123.us-east-1.rds.amazonaws.com")]
    #[case::proxy_endpoint("us-east-1:?.endpoint.proxy-abc123.us-east-1.rds.amazonaws.com")]
    #[case::custom_cluster("us-east-1:?.cluster-custom-abc123.us-east-1.rds.amazonaws.com")]
    fn rejects_an_unsupported_endpoint_type(#[case] entry: &str) {
        assert!(GlobalAuroraTopologyUtils::parse_instance_templates(entry).is_err());
    }

    /// A custom domain carries no region, so omitting the prefix leaves the region unknown.
    #[test]
    fn rejects_a_custom_domain_with_no_region_prefix() {
        let result =
            GlobalAuroraTopologyUtils::parse_instance_templates("?.custom-host.example.com");
        assert!(result.is_err());
    }

    /// A misspelled prefix matches no node's region, which would otherwise surface only as
    /// every instance in that template being treated as unreachable.
    #[rstest]
    #[case::colon_form("us-esat-1:?.custom-host.example.com")]
    #[case::bracket_form("[us-esat-1]?.custom-host.example.com")]
    fn rejects_an_unrecognized_region_prefix(#[case] entry: &str) {
        let err = GlobalAuroraTopologyUtils::parse_instance_templates(entry)
            .expect_err("a typo cannot be honoured")
            .to_string();

        assert!(err.contains("us-esat-1"), "{err}");
    }

    /// A region read off an RDS hostname exists by construction, so it is taken as given
    /// and a region newer than this build still works.
    #[test]
    fn accepts_an_unrecognized_region_read_from_a_hostname() {
        let templates = GlobalAuroraTopologyUtils::parse_instance_templates(
            "?.xyz1.us-fake-9.rds.amazonaws.com",
        )
        .unwrap();

        assert!(templates.contains_key("us-fake-9"));
    }

    // ─── Template lookup ────────────────────────────────────────────────────────

    #[rstest]
    #[case::exact("us-east-1", true)]
    #[case::uppercase("US-EAST-1", true)]
    #[case::unconfigured("ap-south-1", false)]
    fn instance_template_lookup(#[case] region: &str, #[case] expected: bool) {
        let utils = two_region_utils();
        assert_eq!(utils.instance_template(region).is_some(), expected);
    }

    // ─── Topology parsing ───────────────────────────────────────────────────────

    #[tokio::test]
    async fn builds_hosts_across_regions_from_their_own_templates() {
        let utils = two_region_utils();
        let mut executor = executor_returning(vec![
            row("instance-a", true, 0, "us-east-1"),
            row("instance-b", false, 0, "eu-west-1"),
        ]);

        let hosts = utils
            .query_for_topology(&mut executor, &initial_host_spec(), &initial_host_spec())
            .await
            .unwrap()
            .unwrap();

        assert_eq!(hosts.len(), 2);
        let writer = hosts.iter().find(|h| h.role == HostRole::Writer).unwrap();
        let reader = hosts.iter().find(|h| h.role == HostRole::Reader).unwrap();

        assert_eq!(writer.host, "instance-a.abc123.us-east-1.rds.amazonaws.com");
        assert_eq!(writer.host_id, "instance-a");
        assert_eq!(reader.host, "instance-b.def456.eu-west-1.rds.amazonaws.com");
        assert_eq!(reader.host_id, "instance-b");
    }

    /// `verify_writer` places the single writer last so callers can find it by position.
    #[tokio::test]
    async fn places_the_writer_last() {
        let utils = two_region_utils();
        let mut executor = executor_returning(vec![
            row("writer-1", true, 0, "us-east-1"),
            row("reader-1", false, 0, "us-east-1"),
            row("reader-2", false, 0, "eu-west-1"),
        ]);

        let hosts = utils
            .query_for_topology(&mut executor, &initial_host_spec(), &initial_host_spec())
            .await
            .unwrap()
            .unwrap();

        assert_eq!(hosts.len(), 3);
        assert_eq!(hosts.last().unwrap().role, HostRole::Writer);
        assert_eq!(hosts.last().unwrap().host_id, "writer-1");
    }

    /// The global view has no port column, so the port comes from the template when it
    /// specifies one and from the initial connection otherwise.
    #[tokio::test]
    async fn port_falls_back_to_the_initial_host_when_the_template_has_none() {
        let utils = two_region_utils();
        let mut executor = executor_returning(vec![row("instance-a", true, 0, "us-east-1")]);

        let hosts = utils
            .query_for_topology(&mut executor, &initial_host_spec(), &initial_host_spec())
            .await
            .unwrap()
            .unwrap();

        assert_eq!(hosts[0].port, 5432);
    }

    #[tokio::test]
    async fn port_comes_from_the_template_when_specified() {
        let templates = GlobalAuroraTopologyUtils::parse_instance_templates(
            "us-east-1:?.abc123.us-east-1.rds.amazonaws.com:6543",
        )
        .unwrap();
        let utils = GlobalAuroraTopologyUtils::new(topology_info(), Arc::new(templates));
        let mut executor = executor_returning(vec![row("instance-a", true, 0, "us-east-1")]);

        let hosts = utils
            .query_for_topology(&mut executor, &initial_host_spec(), &initial_host_spec())
            .await
            .unwrap()
            .unwrap();

        assert_eq!(hosts[0].port, 6543);
    }

    /// MySQL reports the writer flag as an integer rather than a boolean.
    #[tokio::test]
    async fn accepts_an_integer_writer_flag() {
        let utils = two_region_utils();
        let mut executor = executor_returning(vec![vec![
            SqlValue::Text("instance-a".to_string()),
            SqlValue::Int(1),
            SqlValue::Int(0),
            SqlValue::Text("us-east-1".to_string()),
        ]]);

        let hosts = utils
            .query_for_topology(&mut executor, &initial_host_spec(), &initial_host_spec())
            .await
            .unwrap()
            .unwrap();

        assert_eq!(hosts[0].role, HostRole::Writer);
    }

    #[tokio::test]
    async fn deduplicates_repeated_endpoints() {
        let utils = two_region_utils();
        let mut executor = executor_returning(vec![
            row("instance-a", false, 0, "us-east-1"),
            row("instance-a", true, 0, "us-east-1"),
        ]);

        let hosts = utils
            .query_for_topology(&mut executor, &initial_host_spec(), &initial_host_spec())
            .await
            .unwrap()
            .unwrap();

        // The later row supersedes the earlier one, so the endpoint appears once as writer.
        assert_eq!(hosts.len(), 1);
        assert_eq!(hosts[0].role, HostRole::Writer);
    }

    /// A region with no template would produce an unreachable hostname, so the snapshot is
    /// discarded rather than silently shrunk.
    #[tokio::test]
    async fn discards_the_snapshot_when_a_region_has_no_template() {
        let utils = two_region_utils();
        let mut executor = executor_returning(vec![
            row("instance-a", true, 0, "us-east-1"),
            row("instance-z", false, 0, "ap-south-1"),
        ]);

        let result = utils
            .query_for_topology(&mut executor, &initial_host_spec(), &initial_host_spec())
            .await
            .unwrap();

        assert!(result.is_none());
    }

    #[rstest]
    #[case::too_few_columns(vec![SqlValue::Text("instance-a".into()), SqlValue::Bool(true)])]
    #[case::null_instance_id(vec![
        SqlValue::Null,
        SqlValue::Bool(true),
        SqlValue::Int(0),
        SqlValue::Text("us-east-1".into()),
    ])]
    #[case::empty_region(vec![
        SqlValue::Text("instance-a".into()),
        SqlValue::Bool(true),
        SqlValue::Int(0),
        SqlValue::Text(String::new()),
    ])]
    #[tokio::test]
    async fn discards_the_snapshot_on_an_unusable_row(#[case] bad_row: Vec<SqlValue>) {
        let utils = two_region_utils();
        let mut executor = executor_returning(vec![bad_row]);

        let result = utils
            .query_for_topology(&mut executor, &initial_host_spec(), &initial_host_spec())
            .await
            .unwrap();

        assert!(result.is_none());
    }

    #[tokio::test]
    async fn returns_none_for_an_empty_result_set() {
        let utils = two_region_utils();
        let mut executor = executor_returning(vec![]);

        let result = utils
            .query_for_topology(&mut executor, &initial_host_spec(), &initial_host_spec())
            .await
            .unwrap();

        assert!(result.is_none());
    }

    /// A topology with no writer is not a usable snapshot.
    #[tokio::test]
    async fn returns_none_when_no_row_is_a_writer() {
        let utils = two_region_utils();
        let mut executor = executor_returning(vec![
            row("reader-1", false, 0, "us-east-1"),
            row("reader-2", false, 0, "eu-west-1"),
        ]);

        let result = utils
            .query_for_topology(&mut executor, &initial_host_spec(), &initial_host_spec())
            .await
            .unwrap();

        assert!(result.is_none());
    }

    // ─── Weight ─────────────────────────────────────────────────────────────────

    #[rstest]
    #[case::no_lag(0, 0)]
    #[case::small_lag(7, 700)]
    #[case::large_lag(1_500, 150_000)]
    #[tokio::test]
    async fn weight_scales_with_replication_lag(#[case] lag_ms: i64, #[case] expected_weight: i64) {
        let utils = two_region_utils();
        let mut executor = executor_returning(vec![row("instance-a", true, lag_ms, "us-east-1")]);

        let hosts = utils
            .query_for_topology(&mut executor, &initial_host_spec(), &initial_host_spec())
            .await
            .unwrap()
            .unwrap();

        assert_eq!(hosts[0].weight, expected_weight);
    }

    /// A NULL lag is treated as no lag rather than failing the row.
    #[tokio::test]
    async fn a_null_lag_weighs_as_zero() {
        let utils = two_region_utils();
        let mut executor = executor_returning(vec![vec![
            SqlValue::Text("instance-a".to_string()),
            SqlValue::Bool(true),
            SqlValue::Null,
            SqlValue::Text("us-east-1".to_string()),
        ]]);

        let hosts = utils
            .query_for_topology(&mut executor, &initial_host_spec(), &initial_host_spec())
            .await
            .unwrap()
            .unwrap();

        assert_eq!(hosts[0].weight, 0);
    }

    // ─── Writer probe ───────────────────────────────────────────────────────────

    #[rstest]
    #[case::is_writer(true)]
    #[case::is_not_writer(false)]
    #[tokio::test]
    async fn is_writer_instance_delegates_to_the_writer_id_query(#[case] exists: bool) {
        let utils = two_region_utils();
        let mut mock = MockQueryExecutor::new();
        mock.expect_check_exists()
            .withf(|sql| sql == "SELECT writer")
            .returning(move |_| Ok(exists));

        assert_eq!(utils.is_writer_instance(&mut mock).await.unwrap(), exists);
    }
}
