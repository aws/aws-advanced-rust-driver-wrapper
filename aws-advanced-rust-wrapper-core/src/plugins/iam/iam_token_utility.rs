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

//! Utility for generating RDS IAM authentication tokens.
//!
//! The token is a SigV4-presigned URL (with the `https://` scheme stripped)
//! that RDS/Aurora accepts as a short-lived password for IAM-authenticated
//! database connections. Tokens are valid for up to 15 minutes.

use aws_credential_types::provider::ProvideCredentials;
use aws_credential_types::provider::SharedCredentialsProvider;
use aws_sigv4::http_request::{
    SignableBody, SignableRequest, SignatureLocation, SigningSettings, sign,
};
use aws_sigv4::sign::v4;
use std::time::{Duration, SystemTime};

/// Generates an RDS IAM authentication token.
///
/// The returned token is used as the password when connecting to an
/// RDS or Aurora instance with IAM database authentication enabled.
///
/// # Arguments
///
/// * `credentials_provider` - The AWS credentials provider to use for signing.
/// * `region` - The AWS region of the RDS instance (e.g., `"us-east-1"`).
/// * `hostname` - The RDS endpoint hostname.
/// * `port` - The port the database is listening on (e.g., 3306 for MySQL, 5432 for PostgreSQL).
/// * `username` - The database username to authenticate as.
///
/// # Errors
///
/// Returns an error if credentials cannot be resolved or if the signing process fails.
///
/// # Example
///
/// ```ignore
/// use aws_credential_types::provider::SharedCredentialsProvider;
///
/// let token = generate_rds_iam_token(
///     &credentials_provider,
///     "us-east-1",
///     "mydb.cluster-abc123.us-east-1.rds.amazonaws.com",
///     3306,
///     "iam_user",
/// )
/// .await?;
/// ```
pub async fn generate_rds_iam_token(
    credentials_provider: &SharedCredentialsProvider,
    region: &str,
    hostname: &str,
    port: u16,
    username: &str,
) -> Result<String, Box<dyn std::error::Error>> {
    let credentials = credentials_provider.provide_credentials().await?;
    let identity = credentials.into();

    let mut signing_settings = SigningSettings::default();
    signing_settings.expires_in = Some(Duration::from_secs(900));
    signing_settings.signature_location = SignatureLocation::QueryParams;

    let signing_params = v4::SigningParams::builder()
        .identity(&identity)
        .region(region)
        .name("rds-db")
        .time(SystemTime::now())
        .settings(signing_settings)
        .build()?;

    let url = format!(
        "https://{hostname}:{port}/?Action=connect&DBUser={username}",
        hostname = hostname,
        port = port,
        username = username,
    );

    let signable_request =
        SignableRequest::new("GET", &url, std::iter::empty(), SignableBody::Bytes(&[]))
            .expect("signable request");

    let (signing_instructions, _signature) =
        sign(signable_request, &signing_params.into())?.into_parts();

    let mut signed_url = url::Url::parse(&url)?;
    for (name, value) in signing_instructions.params() {
        signed_url.query_pairs_mut().append_pair(name, value);
    }

    // The token is the full URL with the "https://" scheme stripped.
    let token = signed_url.to_string().split_off("https://".len());

    Ok(token)
}
