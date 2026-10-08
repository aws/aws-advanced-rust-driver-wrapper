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
//! waits on cluster state through the AWS RDS API. Toxiproxy-based outages live
//! in [`crate::toxiproxy`]; this module wires the two together in
//! [`AuroraTestUtility::crash_instance`], which picks the failure mechanism by
//! deployment.

use std::time::Duration;

use aws_config::BehaviorVersion;
use aws_sdk_rds::Client as RdsClient;

use crate::toxiproxy::ProxyRegistry;
use crate::{BoxError, DatabaseEngineDeployment, TestEnvironmentInfo};

/// Writer-change wait. Five minutes, because the RDS API can lag the actual
/// election by minutes.
const WRITER_CHANGE_TIMEOUT: Duration = Duration::from_secs(300);
/// Poll interval while waiting for the RDS API to report a new writer.
const WRITER_CHANGE_POLL: Duration = Duration::from_secs(5);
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
/// Extra settle time once the outage is established, on top of the delay
/// [`ProxyRegistry::simulate_temporary_failure`] already waits, so the link is
/// firmly down before the caller issues the query that must fail.
const TEMP_FAILURE_SETTLE: Duration = Duration::from_millis(1000);

/// Build an RDS client from the environment info, using the host-supplied
/// credentials when present and falling back to the default provider chain.
pub async fn build_rds_client(info: &TestEnvironmentInfo) -> RdsClient {
    let region = info.region.as_deref().unwrap_or("us-east-1");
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
/// it became true. Both the budget and the poll interval are caller-supplied —
/// see [`WRITER_CHANGE_TIMEOUT`] and [`WRITER_CHANGE_POLL`].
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

/// Wait (up to the reference 5-minute budget) until the RDS API reports
/// `instance_id` in the expected role.
///
/// Every post-failover role assertion goes through this rather than a single
/// `is_instance_writer` call: the API lags the actual election, so a one-shot
/// check can race it and fail a test for a role that is about to be correct.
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
    /// status rather than failing on timeout, since a slow cluster is not by
    /// itself the thing under test.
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
    /// Retries the request a bounded number of times, to tolerate transient
    /// control-plane errors.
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
    /// a new writer. Returns the new writer id.
    ///
    /// The whole request is re-issued up to [`FAILOVER_ATTEMPTS`] times. Aurora
    /// occasionally accepts `FailoverDBCluster` and then does not act on it, or
    /// reverts, which the API reports as success — a writer that never moves. A
    /// request that was silently dropped is indistinguishable from one that was
    /// never sent, so it is retried rather than failing after a single long wait.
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

    /// Take an instance down, choosing the mechanism by deployment:
    /// - Aurora: a real cluster failover via the RDS API (waits for the writer
    ///   to change, so the next query on the stale connection triggers wrapper
    ///   failover).
    /// - RDS multi-az-cluster: a bounded Toxiproxy outage of the instance and
    ///   the cluster/reader endpoints, started in the background (old multi-az
    ///   writers take far too long to come back via the API).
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
            DatabaseEngineDeployment::RdsMultiAzCluster => {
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
