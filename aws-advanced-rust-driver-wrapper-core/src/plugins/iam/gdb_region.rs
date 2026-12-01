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

//! Signing-region resolution for the IAM-token authentication plugins.
//!
//! An Aurora Global Database writer endpoint carries no region, so when
//! `iamRegion` is not set the region of the current writer cluster is looked up
//! with `rds:DescribeGlobalClusters`. The token must be signed for that region,
//! because the global endpoint resolves to the writer cluster.

use std::sync::LazyLock;

use aws_credential_types::provider::SharedCredentialsProvider;
use regex::Regex;

use crate::errors::plugin_error::PluginError;
use crate::plugins::iam::iam_auth_utils;
use crate::plugins::iam::properties::IAM_REGION;
use crate::rds_utils;

/// Region of an RDS cluster ARN in any `aws` partition.
static CLUSTER_ARN_PATTERN: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^arn:aws(-[a-z]+)*:rds:(?P<region>[^:\n]+):[^:\n]*:([^:/\n]*[:/])?(.*)$")
        .expect("valid cluster ARN regex")
});

/// Looks up the writer member of an Aurora Global Database.
pub(crate) trait GlobalClusterLookup: Send + Sync {
    /// The ARN of the writer cluster of `global_cluster_id`, or `None` when the
    /// global cluster has no writer member.
    fn writer_cluster_arn(
        &self,
        global_cluster_id: &str,
        credentials: SharedCredentialsProvider,
    ) -> impl Future<Output = Result<Option<String>, PluginError>> + Send;
}

/// Looks up the writer with `DescribeGlobalClusters`. Without the `gdb-auth`
/// feature it reports that the feature is needed.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct RdsGlobalClusterLookup;

#[cfg(feature = "gdb-auth")]
impl GlobalClusterLookup for RdsGlobalClusterLookup {
    async fn writer_cluster_arn(
        &self,
        global_cluster_id: &str,
        credentials: SharedCredentialsProvider,
    ) -> Result<Option<String>, PluginError> {
        use aws_config::BehaviorVersion;
        use aws_sdk_rds::error::DisplayErrorContext;

        // The region comes from the SDK default chain (`AWS_REGION`, the shared
        // config, IMDS). `awsProfile` only selects credentials.
        let sdk_config = aws_config::defaults(BehaviorVersion::latest())
            .credentials_provider(credentials)
            .load()
            .await;
        if sdk_config.region().is_none() {
            return Err(PluginError::configuration(format!(
                "Cannot look up the region of Aurora Global Database '{global_cluster_id}': no \
                 AWS region is configured for the RDS client. Set the '{}' property, or set \
                 AWS_REGION.",
                IAM_REGION.name
            )));
        }

        let output = aws_sdk_rds::Client::new(&sdk_config)
            .describe_global_clusters()
            .global_cluster_identifier(global_cluster_id)
            .send()
            .await
            .map_err(|e| {
                let message = format!(
                    "DescribeGlobalClusters failed for '{global_cluster_id}': {}. The IAM \
                     principal needs the 'rds:DescribeGlobalClusters' permission, or set the \
                     '{}' property.",
                    DisplayErrorContext(&e),
                    IAM_REGION.name
                );
                if is_timeout(&e) {
                    PluginError::timeout(message)
                } else {
                    PluginError::configuration(message)
                }
            })?;

        Ok(writer_arn(output.global_clusters()))
    }
}

#[cfg(not(feature = "gdb-auth"))]
impl GlobalClusterLookup for RdsGlobalClusterLookup {
    async fn writer_cluster_arn(
        &self,
        global_cluster_id: &str,
        _credentials: SharedCredentialsProvider,
    ) -> Result<Option<String>, PluginError> {
        Err(gdb_auth_required(global_cluster_id))
    }
}

/// The error for a global writer endpoint when the `gdb-auth` feature is off.
fn gdb_auth_required(target: &str) -> PluginError {
    PluginError::configuration(format!(
        "'{target}' is an Aurora Global Database writer endpoint, which carries no region. Set \
         the '{}' property, or enable the `gdb-auth` feature to look the region up with \
         rds:DescribeGlobalClusters.",
        IAM_REGION.name
    ))
}

/// Whether an SDK call failed because it ran out of time.
///
/// A connector timeout arrives as a dispatch failure, not as `TimeoutError`.
/// Other dispatch failures are not timeouts: the SDK also reports credential,
/// endpoint and signing failures that way.
#[cfg(feature = "gdb-auth")]
fn is_timeout<E, R>(error: &aws_sdk_rds::error::SdkError<E, R>) -> bool {
    use aws_sdk_rds::error::SdkError;
    match error {
        SdkError::TimeoutError(_) => true,
        SdkError::DispatchFailure(failure) => failure.is_timeout(),
        _ => false,
    }
}

/// The ARN of the first writer member across `clusters`.
///
/// A member with no writer flag counts as not the writer.
#[cfg(feature = "gdb-auth")]
fn writer_arn(clusters: &[aws_sdk_rds::types::GlobalCluster]) -> Option<String> {
    clusters
        .iter()
        .flat_map(|cluster| cluster.global_cluster_members())
        .find(|member| member.is_writer() == Some(true))
        .and_then(|member| member.db_cluster_arn())
        .map(str::to_string)
}

/// Region embedded in an RDS cluster ARN, or `None`.
pub(crate) fn region_from_cluster_arn(arn: &str) -> Option<&str> {
    CLUSTER_ARN_PATTERN
        .captures(arn)
        .and_then(|captures| captures.name("region"))
        .map(|region| region.as_str())
}

/// The region of the writer cluster behind a global writer endpoint, and the
/// credentials used to look it up.
///
/// Callers check `iamRegion` first and call this only for a global writer
/// endpoint without one. The credentials are returned so a caller that had to
/// assume a role to get them can sign the token with them as well.
pub(crate) async fn get_global_writer_region<F, Fut>(
    host: &str,
    lookup: &impl GlobalClusterLookup,
    credentials: F,
) -> Result<(String, SharedCredentialsProvider), PluginError>
where
    F: FnOnce() -> Fut + Send,
    Fut: Future<Output = Result<SharedCredentialsProvider, PluginError>> + Send,
{
    // Fail before `credentials` runs: without `gdb-auth` the region cannot be
    // looked up, and an IdP login or role assumption made only to be discarded
    // costs a round trip and can count against IdP rate limits.
    if !cfg!(feature = "gdb-auth") {
        return Err(gdb_auth_required(host));
    }
    let global_cluster_id = rds_utils::get_rds_cluster_id(host)
        .ok_or_else(|| iam_auth_utils::region_not_found(host))?;
    let provider = credentials().await?;
    let writer_arn = lookup
        .writer_cluster_arn(&global_cluster_id, provider.clone())
        .await?;
    let region = writer_arn
        .as_deref()
        .and_then(region_from_cluster_arn)
        .ok_or_else(|| iam_auth_utils::region_not_found(host))?;
    log::debug!(
        "[gdb_region] Resolved the writer region of global database '{global_cluster_id}' as \
         {region}"
    );
    Ok((region.to_string(), provider))
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use aws_credential_types::Credentials;
    use rstest::rstest;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU32, Ordering};

    const GLOBAL_HOST: &str = "my-global-db.global-abc123.global.rds.amazonaws.com";
    #[cfg(feature = "gdb-auth")]
    const WRITER_ARN: &str = "arn:aws:rds:eu-west-2:123456789012:cluster:my-writer";

    /// A lookup that returns a fixed result and counts its calls.
    pub(crate) struct FakeLookup {
        result: Result<Option<String>, String>,
        pub calls: Arc<AtomicU32>,
        pub last_id: parking_lot::Mutex<Option<String>>,
    }

    impl FakeLookup {
        pub(crate) fn returning(arn: Option<&str>) -> Self {
            Self {
                result: Ok(arn.map(str::to_string)),
                calls: Arc::new(AtomicU32::new(0)),
                last_id: parking_lot::Mutex::new(None),
            }
        }

        pub(crate) fn writer_in(region: &str) -> Self {
            Self::returning(Some(&format!(
                "arn:aws:rds:{region}:123456789012:cluster:my-writer"
            )))
        }

        #[cfg(feature = "gdb-auth")]
        fn failing(message: &str) -> Self {
            Self {
                result: Err(message.to_string()),
                ..Self::returning(None)
            }
        }
    }

    impl GlobalClusterLookup for FakeLookup {
        async fn writer_cluster_arn(
            &self,
            global_cluster_id: &str,
            _credentials: SharedCredentialsProvider,
        ) -> Result<Option<String>, PluginError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            *self.last_id.lock() = Some(global_cluster_id.to_string());
            self.result.clone().map_err(PluginError::configuration)
        }
    }

    fn provider() -> SharedCredentialsProvider {
        SharedCredentialsProvider::new(Credentials::new("AKID", "SECRET", None, None, "test"))
    }

    #[cfg(feature = "gdb-auth")]
    async fn resolve(
        host: &str,
        lookup: &FakeLookup,
        credentials: Result<(), &str>,
    ) -> (
        Result<(String, SharedCredentialsProvider), PluginError>,
        u32,
    ) {
        let credential_calls = AtomicU32::new(0);
        let result = get_global_writer_region(host, lookup, || async {
            credential_calls.fetch_add(1, Ordering::SeqCst);
            credentials
                .map(|()| provider())
                .map_err(PluginError::configuration)
        })
        .await;
        (result, credential_calls.load(Ordering::SeqCst))
    }

    // ─── region_from_cluster_arn ────────────────────────────────────────────

    #[rstest]
    #[case::aws("arn:aws:rds:us-east-1:123456789012:cluster:db", Some("us-east-1"))]
    #[case::gov(
        "arn:aws-us-gov:rds:us-gov-west-1:123456789012:cluster:db",
        Some("us-gov-west-1")
    )]
    #[case::iso_b(
        "arn:aws-iso-b:rds:us-isob-east-1:123456789012:cluster:db",
        Some("us-isob-east-1")
    )]
    #[case::lookalike_partition("arn:awsx:rds:us-east-1:123456789012:cluster:db", None)]
    #[case::other_service("arn:aws:secretsmanager:us-east-1:123456789012:secret:s", None)]
    #[case::empty_region("arn:aws:rds::123456789012:cluster:db", None)]
    #[case::malformed("not-an-arn", None)]
    #[case::empty("", None)]
    fn region_is_read_from_a_cluster_arn(#[case] arn: &str, #[case] expected: Option<&str>) {
        assert_eq!(region_from_cluster_arn(arn), expected);
    }

    // ─── get_global_writer_region ───────────────────────────────────────────

    #[cfg(feature = "gdb-auth")]
    #[tokio::test]
    async fn a_global_host_resolves_to_the_writer_region() {
        let lookup = FakeLookup::returning(Some(WRITER_ARN));
        let (result, credential_calls) = resolve(GLOBAL_HOST, &lookup, Ok(())).await;

        let (region, _) = result.unwrap();
        assert_eq!(region, "eu-west-2");
        assert_eq!(lookup.calls.load(Ordering::SeqCst), 1);
        assert_eq!(lookup.last_id.lock().as_deref(), Some("my-global-db"));
        assert_eq!(credential_calls, 1);
    }

    #[cfg(feature = "gdb-auth")]
    #[rstest]
    #[case::no_writer(None)]
    #[case::unparseable_arn(Some("not-an-arn"))]
    #[tokio::test]
    async fn a_global_host_without_a_usable_writer_is_an_error(#[case] arn: Option<&str>) {
        let lookup = FakeLookup::returning(arn);
        let (result, _) = resolve(GLOBAL_HOST, &lookup, Ok(())).await;

        let message = result.err().unwrap().to_string();
        assert!(message.contains("Unable to determine the connection region"));
        assert!(message.contains("iamRegion"));
    }

    #[cfg(feature = "gdb-auth")]
    #[tokio::test]
    async fn a_lookup_error_is_propagated() {
        let lookup = FakeLookup::failing("access denied");
        let (result, _) = resolve(GLOBAL_HOST, &lookup, Ok(())).await;

        assert!(result.err().unwrap().to_string().contains("access denied"));
    }

    #[cfg(feature = "gdb-auth")]
    #[tokio::test]
    async fn a_credentials_error_is_propagated_before_the_lookup() {
        let lookup = FakeLookup::writer_in("eu-west-2");
        let (result, _) = resolve(GLOBAL_HOST, &lookup, Err("no credentials")).await;

        assert!(result.err().unwrap().to_string().contains("no credentials"));
        assert_eq!(lookup.calls.load(Ordering::SeqCst), 0);
    }

    // ─── RdsGlobalClusterLookup ─────────────────────────────────────────────

    #[cfg(not(feature = "gdb-auth"))]
    #[tokio::test]
    async fn without_the_feature_the_lookup_names_it() {
        let message = RdsGlobalClusterLookup
            .writer_cluster_arn("my-global-db", provider())
            .await
            .err()
            .unwrap()
            .to_string();

        assert!(message.contains("gdb-auth"));
        assert!(message.contains("iamRegion"));
    }

    #[cfg(not(feature = "gdb-auth"))]
    #[tokio::test]
    async fn without_the_feature_credentials_are_not_fetched() {
        let credential_calls = AtomicU32::new(0);
        let result = get_global_writer_region(GLOBAL_HOST, &RdsGlobalClusterLookup, || async {
            credential_calls.fetch_add(1, Ordering::SeqCst);
            Ok(provider())
        })
        .await;

        assert!(result.err().unwrap().to_string().contains("gdb-auth"));
        assert_eq!(credential_calls.load(Ordering::SeqCst), 0);
    }

    #[cfg(feature = "gdb-auth")]
    mod timeout_classification {
        use super::super::is_timeout;
        use aws_sdk_rds::error::{ConnectorError, SdkError};

        type Error = SdkError<(), ()>;

        #[test]
        fn a_timeout_error_is_a_timeout() {
            assert!(is_timeout(&Error::timeout_error("operation timed out")));
        }

        #[test]
        fn a_connector_timeout_is_a_timeout() {
            let error =
                Error::dispatch_failure(ConnectorError::timeout("connect timed out".into()));
            assert!(is_timeout(&error));
        }

        #[test]
        fn other_dispatch_failures_are_not_timeouts() {
            let io = Error::dispatch_failure(ConnectorError::io("connection refused".into()));
            let other =
                Error::dispatch_failure(ConnectorError::other("no credentials".into(), None));
            assert!(!is_timeout(&io));
            assert!(!is_timeout(&other));
        }
    }

    #[cfg(feature = "gdb-auth")]
    mod writer_selection {
        use super::super::writer_arn;
        use aws_sdk_rds::types::{GlobalCluster, GlobalClusterMember};

        fn member(arn: &str, is_writer: Option<bool>) -> GlobalClusterMember {
            GlobalClusterMember::builder()
                .db_cluster_arn(arn)
                .set_is_writer(is_writer)
                .build()
        }

        fn cluster(members: Vec<GlobalClusterMember>) -> GlobalCluster {
            GlobalCluster::builder()
                .set_global_cluster_members(Some(members))
                .build()
        }

        #[test]
        fn the_writer_is_found_in_any_position() {
            let first = cluster(vec![member("w", Some(true)), member("r", Some(false))]);
            let second = cluster(vec![member("r", Some(false)), member("w", Some(true))]);

            assert_eq!(writer_arn(&[first]).as_deref(), Some("w"));
            assert_eq!(writer_arn(&[second]).as_deref(), Some("w"));
        }

        #[test]
        fn the_writer_is_found_in_a_later_cluster() {
            let clusters = [
                cluster(vec![member("r1", Some(false))]),
                cluster(vec![member("w", Some(true))]),
            ];

            assert_eq!(writer_arn(&clusters).as_deref(), Some("w"));
        }

        #[test]
        fn a_missing_writer_flag_is_not_the_writer() {
            let clusters = [cluster(vec![
                member("unknown", None),
                member("r", Some(false)),
            ])];

            assert_eq!(writer_arn(&clusters), None);
        }

        #[test]
        fn no_clusters_means_no_writer() {
            assert_eq!(writer_arn(&[]), None);
            assert_eq!(writer_arn(&[cluster(vec![])]), None);
        }
    }
}
