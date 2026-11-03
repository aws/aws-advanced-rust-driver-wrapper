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

use std::net::IpAddr;

use async_trait::async_trait;

use super::status::StatusRowData;
use super::types::{BlueGreenRole, InterimBlueGreenStatus};
use crate::host_info::HostSpec;
use std::sync::Arc;

#[async_trait]
pub trait StatusProvider: Send + Sync {
    async fn prepare_status(
        &self,
        role: BlueGreenRole,
        status: &InterimBlueGreenStatus,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>>;
}

#[async_trait]
pub trait DnsResolver: Send + Sync {
    async fn resolve(
        &self,
        host: &str,
    ) -> Result<Vec<IpAddr>, Box<dyn std::error::Error + Send + Sync>>;
}

/// Outcome of a failed blue/green status query, classified at the driver boundary
/// where the concrete error (and its SQL state) is still available.
#[non_exhaustive]
#[derive(Debug)]
pub enum StatusQueryError {
    /// The deployment metadata could not be retrieved, but the connection itself is
    /// healthy. Treated as "no deployment" without tearing the connection down.
    MetadataUnavailable(String),
    /// The connection is no longer usable and must be reopened.
    ConnectionUnusable(String),
}

impl std::fmt::Display for StatusQueryError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            StatusQueryError::MetadataUnavailable(msg) => {
                write!(f, "blue/green metadata unavailable: {msg}")
            }
            StatusQueryError::ConnectionUnusable(msg) => {
                write!(f, "monitor connection unusable: {msg}")
            }
        }
    }
}

impl std::error::Error for StatusQueryError {}

#[async_trait]
pub trait MonitorConnection: Send + Sync {
    async fn is_valid(&self) -> bool;
    async fn close(&mut self);
    async fn is_status_available(&self) -> Result<bool, Box<dyn std::error::Error + Send + Sync>>;
    async fn query_status(&self) -> Result<Vec<StatusRowData>, StatusQueryError>;
}

/// Type-erased async connection factory for the blue/green monitor.
///
/// Produces a [`MonitorConnection`] for a given host. Constructed where
/// `D: DriverDialect` is concrete (see [`make_monitor_connect_fn`]), then
/// stored as an `Arc` so it can be shared across monitors.
///
/// The second argument names the host an authentication token should be generated
/// for. An address cannot be the name a token is signed for, so a caller dialing one
/// supplies the endpoint hostname it resolved from; `None` leaves the choice to the
/// auth plugin, which falls back to the host being dialed.
pub type MonitorConnectFn = Arc<
    dyn Fn(
            &HostSpec,
            Option<&str>,
        ) -> std::pin::Pin<
            Box<
                dyn std::future::Future<
                        Output = Result<
                            Box<dyn MonitorConnection>,
                            Box<dyn std::error::Error + Send + Sync>,
                        >,
                    > + Send,
            >,
        > + Send
        + Sync,
>;

pub struct TokioDnsResolver;

#[async_trait]
impl DnsResolver for TokioDnsResolver {
    async fn resolve(
        &self,
        host: &str,
    ) -> Result<Vec<IpAddr>, Box<dyn std::error::Error + Send + Sync>> {
        let addrs: Vec<IpAddr> = tokio::net::lookup_host((host, 0))
            .await?
            .map(|socket_addr| socket_addr.ip())
            .collect();
        Ok(addrs)
    }
}
