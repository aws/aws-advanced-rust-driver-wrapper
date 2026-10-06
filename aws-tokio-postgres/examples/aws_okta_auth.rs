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

//! Okta Authentication Plugin example.
//!
//! Run with: cargo run -p aws-tokio-postgres --features okta --example aws_okta_auth
//!
//! That is the in-repo invocation. In your own project the plugin is a Cargo
//! feature on the wrapper crate you already depend on — you never build or edit
//! the wrapper's own manifest:
//!
//! ```toml
//! [dependencies]
//! aws-tokio-postgres = { version = "...", features = ["okta"] }
//! ```
//!
//! Without the feature the plugin code still resolves: the connection fails with
//! an error naming the feature to enable, rather than reporting an unknown code.

use aws_tokio_postgres::{App, AwsGenericClient, PluginError, connect};
use rustls::{ClientConfig, RootCertStore};
use tokio_postgres_rustls::MakeRustlsConnect;

/// Replace the endpoint and every placeholder below with your own values.
///
/// This is the libpq `key=value` form, whose values are whitespace-delimited:
/// single-quote a real `idpPassword` that contains a space, and backslash-escape any
/// `'` or `\` inside it. No percent-encoding here — unlike the URL form, this one is
/// not decoded.
const CONNECTION_STRING: &str = concat!(
    "host=db-identifier.cluster-XYZ.us-east-2.rds.amazonaws.com port=5432 dbname=postgres ",
    "sslmode=require ",
    "wrapperPlugins=okta idpEndpoint=123456789.okta.com appId=abc12345678 iamRoleArn=arn:aws:iam::123456789012:role/OktaAccessRole iamIdpArn=arn:aws:iam::123456789012:saml-provider/OktaSAMLIdp iamRegion=us-east-2 idpUsername=user@example.com idpPassword=somePassword dbUser=someIamUser",
);

/// The instance serving this connection, and whether it is the writer.
const INSTANCE_QUERY: &str = concat!(
    "SELECT pg_catalog.aurora_db_instance_identifier(), ",
    "CASE WHEN pg_catalog.pg_is_in_recovery() THEN 'reader' ELSE 'writer' END",
);

/// The RDS certificate bundle shipped alongside this example.
const RDS_CA_BUNDLE: &[u8] = include_bytes!("global-bundle.pem");

/// Trust the RDS certificate authorities in addition to the public ones.
fn tls() -> Result<MakeRustlsConnect, Box<dyn std::error::Error + Send + Sync>> {
    let mut roots = RootCertStore {
        roots: webpki_roots::TLS_SERVER_ROOTS.to_vec(),
    };
    for cert in rustls_pemfile::certs(&mut &RDS_CA_BUNDLE[..]) {
        roots.add(cert?)?;
    }

    let config = ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth();
    Ok(MakeRustlsConnect::new(config))
}

#[tokio::main]
async fn main() -> Result<(), PluginError> {
    rustls::crypto::ring::default_provider()
        .install_default()
        .expect("failed to install the default CryptoProvider");
    env_logger::Builder::from_default_env()
        .filter_level(log::LevelFilter::Debug)
        .init();

    let app = App::new();
    let mut client = connect(&app, CONNECTION_STRING, tls().map_err(PluginError::from)?).await?;

    let row = client.query_one(INSTANCE_QUERY, &[]).await?;
    let instance: String = row.get(0);
    let role: String = row.get(1);
    println!("connected to {instance} ({role})");

    Ok(())
}
