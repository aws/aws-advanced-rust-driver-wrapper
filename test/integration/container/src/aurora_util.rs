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

//! RDS SDK test utility for failover integration tests.
//!
//! Triggers a real cluster failover, identifies the writer and readers, and
//! waits on cluster state through the AWS RDS API.
//! [`AuroraTestUtility::crash_instance`] picks between that and the
//! Toxiproxy-based outages in [`crate::toxiproxy`] by deployment.

use std::time::Duration;

use aws_config::BehaviorVersion;
use aws_sdk_rds::Client as RdsClient;

use crate::toxiproxy::ProxyRegistry;
use crate::{BoxError, DatabaseEngineDeployment, GdbRegion, TestEnvironmentInfo};

/// Writer-change wait. Five minutes, because the RDS API can lag the actual
/// election by minutes.
const WRITER_CHANGE_TIMEOUT: Duration = Duration::from_secs(300);
/// Poll interval while waiting for the RDS API to report a new writer.
const WRITER_CHANGE_POLL: Duration = Duration::from_secs(5);
/// Budget for the RDS API to agree with where a connection actually landed.
/// Shorter than [`WRITER_CHANGE_TIMEOUT`] because the connection has already
/// reattached, so only the describe lag is left to absorb.
const LANDING_SETTLE_TIMEOUT: Duration = Duration::from_secs(60);
/// Poll interval while waiting for a landing's region and role to settle.
const LANDING_SETTLE_POLL: Duration = Duration::from_secs(5);
/// Cluster-state wait budget. Fifteen minutes covers a cluster still settling
/// after a failover, including instances rebooting.
const CLUSTER_STATE_TIMEOUT: Duration = Duration::from_secs(900);
/// Poll interval while waiting for the cluster to reach `available`.
const CLUSTER_STATE_POLL: Duration = Duration::from_secs(1);
/// Attempts to get the RDS API to accept a failover request, for transient
/// control-plane errors.
const FAILOVER_REQUEST_ATTEMPTS: usize = 10;
/// Times the whole failover request is re-issued when the API accepted it but
/// the writer never actually moved.
const FAILOVER_ATTEMPTS: usize = 3;
/// Temporary-outage window for the multi-az-cluster crash path.
const TEMP_FAILURE_DURATION: Duration = Duration::from_secs(5);
/// Extra settle time on top of the delay
/// [`ProxyRegistry::simulate_temporary_failure`] already waits, so the link is
/// down before the caller issues the query that must fail.
const TEMP_FAILURE_SETTLE: Duration = Duration::from_millis(1000);

/// Build an RDS client from the environment info, using the host-supplied
/// credentials when present and falling back to the default provider chain.
pub async fn build_rds_client(info: &TestEnvironmentInfo) -> RdsClient {
    let region = info.region.as_deref().unwrap_or("us-east-1");
    build_rds_client_in_region(info, region).await
}

/// As [`build_rds_client`], but for an explicitly named region. A global
/// database needs this: `DescribeDBClusters` is regional, so a primary-region
/// client reports a secondary-region instance as not found.
pub async fn build_rds_client_in_region(info: &TestEnvironmentInfo, region: &str) -> RdsClient {
    let mut config_loader = aws_config::defaults(BehaviorVersion::latest())
        .region(aws_config::Region::new(region.to_string()));

    if let (Some(key), Some(secret)) = (
        info.aws_access_key_id.as_deref(),
        info.aws_secret_access_key.as_deref(),
    ) {
        let creds = if let Some(token) = info.aws_session_token.as_deref() {
            aws_sdk_rds::config::Credentials::new(
                key,
                secret,
                Some(token.to_string()),
                None,
                "test-env",
            )
        } else {
            aws_sdk_rds::config::Credentials::new(key, secret, None, None, "test-env")
        };
        config_loader = config_loader.credentials_provider(creds);
    }

    let sdk_config = config_loader.load().await;
    RdsClient::new(&sdk_config)
}

/// Poll `predicate` until it returns true or `timeout` elapses. Returns whether
/// it became true.
pub async fn retry_until<F, Fut>(timeout: Duration, delay: Duration, mut predicate: F) -> bool
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if predicate().await {
            return true;
        }
        if tokio::time::Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(delay).await;
    }
}

/// Poll until the RDS API reports `instance_id` in the expected role. Polled
/// rather than checked once, because the API can lag the election by minutes.
async fn verify_role(util: &AuroraTestUtility, instance_id: &str, want_writer: bool) -> bool {
    retry_until(WRITER_CHANGE_TIMEOUT, WRITER_CHANGE_POLL, || async {
        matches!(
            util.is_instance_writer(instance_id).await,
            Ok(is_writer) if is_writer == want_writer
        )
    })
    .await
}

/// Wait until the RDS API reports `instance_id` as the cluster writer.
pub async fn verify_writer(util: &AuroraTestUtility, instance_id: &str) -> bool {
    verify_role(util, instance_id, true).await
}

/// Wait until the RDS API reports `instance_id` as a reader.
pub async fn verify_reader(util: &AuroraTestUtility, instance_id: &str) -> bool {
    verify_role(util, instance_id, false).await
}

/// RDS-API test helper bound to one provisioned cluster.
pub struct AuroraTestUtility {
    rds: RdsClient,
    cluster_id: String,
    deployment: DatabaseEngineDeployment,
}

impl AuroraTestUtility {
    /// Build a utility for the cluster described by `info`. Errors if the host
    /// did not provide `rdsDbName` (the `DBClusterIdentifier`).
    pub async fn new(info: &TestEnvironmentInfo) -> Result<Self, BoxError> {
        let cluster_id = info
            .rds_db_name
            .clone()
            .ok_or("rdsDbName missing from TEST_ENV_INFO_JSON (no cluster to drive)")?;
        Ok(Self {
            rds: build_rds_client(info).await,
            cluster_id,
            deployment: info.request.deployment,
        })
    }

    /// Build a utility for a named cluster in a named region: the member
    /// clusters of a global database, which the fields `new` reads do not cover.
    pub async fn for_cluster_in_region(
        info: &TestEnvironmentInfo,
        cluster_id: &str,
        region: &str,
    ) -> Self {
        Self {
            rds: build_rds_client_in_region(info, region).await,
            cluster_id: cluster_id.to_string(),
            deployment: info.request.deployment,
        }
    }

    /// The cluster this utility is bound to.
    pub fn cluster_id(&self) -> &str {
        &self.cluster_id
    }

    /// Whether `instance_id` is a member of this utility's cluster, asked of
    /// live membership because membership and roles drift after any failover.
    pub async fn contains_instance(&self, instance_id: &str) -> bool {
        self.cluster_members().await.is_ok_and(|members| {
            members
                .iter()
                .any(|(id, _)| id.eq_ignore_ascii_case(instance_id))
        })
    }

    /// The cluster members as `(instance_id, is_writer)` pairs.
    async fn cluster_members(&self) -> Result<Vec<(String, bool)>, BoxError> {
        let output = self
            .rds
            .describe_db_clusters()
            .db_cluster_identifier(&self.cluster_id)
            .send()
            .await?;
        let cluster = output
            .db_clusters()
            .first()
            .ok_or_else(|| format!("cluster '{}' not found", self.cluster_id))?;
        Ok(cluster
            .db_cluster_members()
            .iter()
            .filter_map(|m| {
                m.db_instance_identifier()
                    .map(|id| (id.to_string(), m.is_cluster_writer().unwrap_or(false)))
            })
            .collect())
    }

    /// The current writer instance id per the RDS API.
    pub async fn writer_instance_id(&self) -> Result<String, BoxError> {
        self.cluster_members()
            .await?
            .into_iter()
            .find(|(_, is_writer)| *is_writer)
            .map(|(id, _)| id)
            .ok_or_else(|| format!("no writer in cluster '{}'", self.cluster_id).into())
    }

    /// A reader instance id (the first non-writer member), as a failover target.
    pub async fn random_reader_instance_id(&self) -> Result<String, BoxError> {
        self.cluster_members()
            .await?
            .into_iter()
            .find(|(_, is_writer)| !*is_writer)
            .map(|(id, _)| id)
            .ok_or_else(|| format!("no reader in cluster '{}'", self.cluster_id).into())
    }

    /// Whether `instance_id` is currently the cluster writer per the RDS API.
    pub async fn is_instance_writer(&self, instance_id: &str) -> Result<bool, BoxError> {
        self.cluster_members()
            .await?
            .into_iter()
            .find(|(id, _)| id.eq_ignore_ascii_case(instance_id))
            .map(|(_, is_writer)| is_writer)
            .ok_or_else(|| format!("instance '{instance_id}' not in cluster").into())
    }

    /// Wait until the cluster reports `available`. Best-effort: logs the final
    /// status rather than failing on timeout.
    pub async fn wait_until_cluster_available(&self) {
        let deadline = tokio::time::Instant::now() + CLUSTER_STATE_TIMEOUT;
        loop {
            let status = self
                .rds
                .describe_db_clusters()
                .db_cluster_identifier(&self.cluster_id)
                .send()
                .await
                .ok()
                .and_then(|o| {
                    o.db_clusters()
                        .first()
                        .and_then(|c| c.status())
                        .map(String::from)
                });
            if status
                .as_deref()
                .is_some_and(|s| s.eq_ignore_ascii_case("available"))
            {
                return;
            }
            if tokio::time::Instant::now() >= deadline {
                log::warn!(
                    "[aurora] cluster '{}' not available after {}s (last status: {:?})",
                    self.cluster_id,
                    CLUSTER_STATE_TIMEOUT.as_secs(),
                    status
                );
                return;
            }
            tokio::time::sleep(CLUSTER_STATE_POLL).await;
        }
    }

    /// Request a cluster failover, optionally to a specific target instance.
    /// Retried a bounded number of times for transient control-plane errors.
    pub async fn failover_cluster_to_target(&self, target: Option<&str>) -> Result<(), BoxError> {
        self.wait_until_cluster_available().await;
        let mut last_err: Option<String> = None;
        for _ in 0..FAILOVER_REQUEST_ATTEMPTS {
            let result = self
                .rds
                .failover_db_cluster()
                .db_cluster_identifier(&self.cluster_id)
                .set_target_db_instance_identifier(target.map(String::from))
                .send()
                .await;
            match result {
                Ok(_) => return Ok(()),
                Err(e) => {
                    last_err = Some(e.to_string());
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
            }
        }
        Err(format!(
            "failed to request cluster failover after {FAILOVER_REQUEST_ATTEMPTS} attempts: {}",
            last_err.unwrap_or_default()
        )
        .into())
    }

    /// Trigger a cluster failover to a reader and wait until the RDS API reports
    /// a new writer, returning its id. Re-issued up to [`FAILOVER_ATTEMPTS`]
    /// times: Aurora occasionally accepts `FailoverDBCluster`, reports success,
    /// and then never moves the writer.
    pub async fn failover_and_wait_until_writer_changed(&self) -> Result<String, BoxError> {
        let initial_writer = self.writer_instance_id().await?;

        for attempt in 1..=FAILOVER_ATTEMPTS {
            let target = self.random_reader_instance_id().await?;
            self.failover_cluster_to_target(Some(&target)).await?;

            if let Some(writer) = self.wait_for_writer_change(&initial_writer).await {
                return Ok(writer);
            }
            log::warn!(
                "[aurora] failover request {attempt}/{FAILOVER_ATTEMPTS} was accepted but the \
                 writer is still '{initial_writer}' after {}s; re-issuing",
                WRITER_CHANGE_TIMEOUT.as_secs()
            );
        }

        Err(format!(
            "writer did not change from '{initial_writer}' after {FAILOVER_ATTEMPTS} failover \
             requests of {}s each",
            WRITER_CHANGE_TIMEOUT.as_secs()
        )
        .into())
    }

    /// Poll until the cluster writer is someone other than `initial_writer`,
    /// returning the new writer, or `None` once the budget elapses.
    async fn wait_for_writer_change(&self, initial_writer: &str) -> Option<String> {
        let deadline = tokio::time::Instant::now() + WRITER_CHANGE_TIMEOUT;
        loop {
            if let Ok(writer) = self.writer_instance_id().await
                && !writer.eq_ignore_ascii_case(initial_writer)
            {
                return Some(writer);
            }
            if tokio::time::Instant::now() >= deadline {
                return None;
            }
            tokio::time::sleep(WRITER_CHANGE_POLL).await;
        }
    }

    /// Take an instance down, choosing the mechanism by deployment. Aurora gets
    /// a real RDS failover, waited out so the next query on the stale connection
    /// triggers wrapper failover.
    pub async fn crash_instance(
        &self,
        registry: &ProxyRegistry,
        instance_id: &str,
    ) -> Result<(), BoxError> {
        match self.deployment {
            DatabaseEngineDeployment::Aurora => {
                self.failover_and_wait_until_writer_changed().await?;
                Ok(())
            }
            // A bounded Toxiproxy outage: a multi-az old writer takes too long to
            // return via the API, and a global failover moves the writer instead.
            DatabaseEngineDeployment::RdsMultiAzCluster
            | DatabaseEngineDeployment::AuroraGlobal => {
                registry
                    .simulate_temporary_failure(
                        instance_id,
                        Duration::ZERO,
                        TEMP_FAILURE_DURATION,
                        true,
                    )
                    .await;
                // The outage is in place; let it settle before the caller queries.
                tokio::time::sleep(TEMP_FAILURE_SETTLE).await;
                Ok(())
            }
            other => Err(format!("crash_instance unsupported for deployment {other:?}").into()),
        }
    }

    /// Poll the RDS API until every listed instance reports `available`, or the
    /// timeout elapses. Errors listing any instance still not up.
    pub async fn make_sure_instances_up(
        &self,
        instance_ids: &[String],
        timeout: Duration,
    ) -> Result<(), BoxError> {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let mut down = Vec::new();
            for id in instance_ids {
                let available = self
                    .rds
                    .describe_db_instances()
                    .db_instance_identifier(id)
                    .send()
                    .await
                    .ok()
                    .and_then(|o| {
                        o.db_instances()
                            .first()
                            .and_then(|i| i.db_instance_status())
                            .map(|s| s.eq_ignore_ascii_case("available"))
                    })
                    .unwrap_or(false);
                if !available {
                    down.push(id.clone());
                }
            }
            if down.is_empty() {
                return Ok(());
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(format!("instances still down: {}", down.join(", ")).into());
            }
            tokio::time::sleep(Duration::from_secs(5)).await;
        }
    }
}

// ===== Global database (two-region) =====

/// A switchover waits for the target region to catch up before swapping roles,
/// so the duration depends on cross-continent replication lag. Fifteen minutes,
/// because a tighter budget fails runs for being slow rather than wrong.
const GLOBAL_TRANSITION_TIMEOUT: Duration = Duration::from_secs(900);
/// Poll interval while waiting for a transition. Coarse, because the transition
/// takes minutes.
const GLOBAL_TRANSITION_POLL: Duration = Duration::from_secs(15);
/// How long to keep re-requesting a switchover that RDS refuses to start.
const SWITCHOVER_REQUEST_TIMEOUT: Duration = Duration::from_secs(900);
/// Gap between switchover requests while RDS refuses.
const SWITCHOVER_REQUEST_RETRY: Duration = Duration::from_secs(15);

/// The role an instance currently holds in its own regional cluster.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InstanceRole {
    Writer,
    Reader,
}

/// RDS-API helper for a two-region Aurora global database. Holds one
/// [`AuroraTestUtility`] per region, because `DescribeDBClusters` is regional
/// and answers "not found" for a cluster in another region.
pub struct GlobalAuroraTestUtility {
    /// Primary-region client, also used for every global-cluster call.
    rds: RdsClient,
    primary: AuroraTestUtility,
    secondary: AuroraTestUtility,
    global_cluster_id: String,
}

impl GlobalAuroraTestUtility {
    /// Build the utility from the environment info. Errors when the host did not
    /// publish the global fields; gate on [`crate::require_global_database`].
    pub async fn new(info: &TestEnvironmentInfo) -> Result<Self, BoxError> {
        let primary_region = crate::gdb_region_name(info, GdbRegion::Primary)?;
        let secondary_region = crate::gdb_region_name(info, GdbRegion::Secondary)?;
        let global_cluster_id = info
            .global_cluster_identifier
            .clone()
            .ok_or("globalClusterIdentifier missing from TEST_ENV_INFO_JSON")?;
        let primary_cluster_id = info
            .rds_db_name
            .clone()
            .ok_or("rdsDbName missing from TEST_ENV_INFO_JSON")?;
        let secondary_cluster_id = info
            .secondary_cluster_identifier
            .clone()
            .ok_or("secondaryClusterIdentifier missing from TEST_ENV_INFO_JSON")?;

        Ok(Self {
            rds: build_rds_client_in_region(info, primary_region).await,
            primary: AuroraTestUtility::for_cluster_in_region(
                info,
                &primary_cluster_id,
                primary_region,
            )
            .await,
            secondary: AuroraTestUtility::for_cluster_in_region(
                info,
                &secondary_cluster_id,
                secondary_region,
            )
            .await,
            global_cluster_id,
        })
    }

    /// The per-region utility.
    pub fn region(&self, region: GdbRegion) -> &AuroraTestUtility {
        match region {
            GdbRegion::Primary => &self.primary,
            GdbRegion::Secondary => &self.secondary,
        }
    }

    /// The regional cluster identifier for one region.
    pub fn cluster_id(&self, region: GdbRegion) -> &str {
        self.region(region).cluster_id()
    }

    /// Which region a landed instance is in, by live cluster membership rather
    /// than the provisioning-time list, which would misreport silently after a
    /// failover. `None` when it belongs to neither.
    pub async fn region_of_instance(&self, instance_id: &str) -> Option<GdbRegion> {
        if self.primary.contains_instance(instance_id).await {
            return Some(GdbRegion::Primary);
        }
        if self.secondary.contains_instance(instance_id).await {
            return Some(GdbRegion::Secondary);
        }
        None
    }

    /// The region and role of a landed instance, which together are what a
    /// failover-mode assertion compares against. Resolves the region itself so a
    /// caller cannot classify an instance against the wrong cluster.
    pub async fn locate_instance(
        &self,
        instance_id: &str,
    ) -> Result<(GdbRegion, InstanceRole), BoxError> {
        let region = self
            .region_of_instance(instance_id)
            .await
            .ok_or_else(|| format!("instance '{instance_id}' is in neither regional cluster"))?;
        let is_writer = self.region(region).is_instance_writer(instance_id).await?;
        Ok((
            region,
            if is_writer {
                InstanceRole::Writer
            } else {
                InstanceRole::Reader
            },
        ))
    }

    /// Wait until the RDS API reports `instance_id` in one of `allowed`, and
    /// return the last classification seen. `DescribeDBClusters` can report
    /// pre-election roles for a while, so the one-shot [`Self::locate_instance`]
    /// can classify a correct landing with a stale role. Errors are retried too.
    pub async fn locate_instance_settled(
        &self,
        instance_id: &str,
        allowed: &[(GdbRegion, InstanceRole)],
    ) -> Result<(GdbRegion, InstanceRole), BoxError> {
        let deadline = tokio::time::Instant::now() + LANDING_SETTLE_TIMEOUT;
        loop {
            let seen = self.locate_instance(instance_id).await;
            let settled = matches!(&seen, Ok(pair) if allowed.contains(pair));
            if settled || tokio::time::Instant::now() >= deadline {
                return seen;
            }
            tokio::time::sleep(LANDING_SETTLE_POLL).await;
        }
    }

    /// Whether a landed instance is its cluster's writer or one of its readers.
    pub async fn instance_role(&self, instance_id: &str) -> Result<InstanceRole, BoxError> {
        Ok(self.locate_instance(instance_id).await?.1)
    }

    /// Resolve a regional cluster identifier to its ARN, using that region's
    /// client.
    async fn cluster_arn(&self, region: GdbRegion) -> Result<String, BoxError> {
        let util = self.region(region);
        let output = util
            .rds
            .describe_db_clusters()
            .db_cluster_identifier(util.cluster_id())
            .send()
            .await?;
        output
            .db_clusters()
            .first()
            .and_then(|c| c.db_cluster_arn())
            .map(String::from)
            .ok_or_else(|| format!("no ARN for cluster '{}'", util.cluster_id()).into())
    }

    /// The ARN of the global cluster's current writer member, or `None` when the
    /// global cluster reports no writer yet.
    async fn writer_member_arn(&self) -> Result<Option<String>, BoxError> {
        let output = self
            .rds
            .describe_global_clusters()
            .global_cluster_identifier(&self.global_cluster_id)
            .send()
            .await?;
        Ok(output
            .global_clusters()
            .first()
            .and_then(|gc| {
                gc.global_cluster_members()
                    .iter()
                    .find(|m| m.is_writer() == Some(true))
            })
            .and_then(|m| m.db_cluster_arn())
            .map(String::from))
    }

    /// Which region currently holds the global writer, per the control plane.
    /// Flips as soon as RDS records the role swap, while the member clusters are
    /// still settling, so the new primary may not be serving a writer yet.
    pub async fn global_primary_region(&self) -> Result<Option<GdbRegion>, BoxError> {
        let Some(writer_arn) = self.writer_member_arn().await? else {
            return Ok(None);
        };
        for region in GdbRegion::ALL {
            if arns_match(&writer_arn, &self.cluster_arn(region).await?) {
                return Ok(Some(region));
            }
        }
        Ok(None)
    }

    /// Wait until `region` holds the global writer.
    pub async fn wait_until_primary_region(
        &self,
        region: GdbRegion,
        timeout: Duration,
    ) -> Result<(), BoxError> {
        let target_arn = self.cluster_arn(region).await?;
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            if let Some(writer_arn) = self.writer_member_arn().await?
                && arns_match(&writer_arn, &target_arn)
            {
                return Ok(());
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(format!(
                    "the {region:?} region did not become the global primary within {}s",
                    timeout.as_secs()
                )
                .into());
            }
            tokio::time::sleep(GLOBAL_TRANSITION_POLL).await;
        }
    }

    /// Perform a planned switchover of the global writer to `region` and wait
    /// until the control plane reports it there. Planned, because an unplanned
    /// `FailoverGlobalCluster` detaches the old primary. Retried while RDS
    /// refuses: a member cluster still `modifying` rejects a second switchover.
    pub async fn switchover_to(&self, region: GdbRegion) -> Result<(), BoxError> {
        let target_arn = self.cluster_arn(region).await?;
        let deadline = tokio::time::Instant::now() + SWITCHOVER_REQUEST_TIMEOUT;

        loop {
            // Already there: a previous attempt may have been applied even
            // though its response never arrived.
            if self.global_primary_region().await? == Some(region) {
                return self
                    .wait_until_primary_region(region, GLOBAL_TRANSITION_TIMEOUT)
                    .await;
            }

            log::info!(
                "[aurora] switching global cluster '{}' over to the {region:?} region",
                self.global_cluster_id
            );
            let refusal = match self
                .rds
                .switchover_global_cluster()
                .global_cluster_identifier(&self.global_cluster_id)
                .target_db_cluster_identifier(&target_arn)
                .send()
                .await
            {
                Ok(_) => {
                    return self
                        .wait_until_primary_region(region, GLOBAL_TRANSITION_TIMEOUT)
                        .await;
                }
                Err(e) => e.to_string(),
            };
            log::info!("[aurora] switchover to {region:?} not possible yet: {refusal}");

            if tokio::time::Instant::now() >= deadline {
                return Err(format!(
                    "could not switch global cluster '{}' over to the {region:?} region within \
                     {}s; last refusal: {refusal}",
                    self.global_cluster_id,
                    SWITCHOVER_REQUEST_TIMEOUT.as_secs()
                )
                .into());
            }
            tokio::time::sleep(SWITCHOVER_REQUEST_RETRY).await;
        }
    }
}

/// Compare two cluster ARNs, case-insensitively: RDS lower-cases the cluster
/// identifier on creation and a caller may hold the casing it requested.
fn arns_match(left: &str, right: &str) -> bool {
    left.eq_ignore_ascii_case(right)
}
