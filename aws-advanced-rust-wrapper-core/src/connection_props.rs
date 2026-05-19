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

//! Connection string parser trait — driver-specific URL parsing and building.
//!
//! Each driver (postgres, mysql, etc.) implements this to convert between
//! its connection string format and the driver-agnostic `Properties` bag.

use crate::properties::Properties;

/// Derive Aurora instance host pattern from a cluster host.
#[deprecated(
    since = "0.2.0",
    note = "Use RdsUtils::get_rds_instance_host_pattern instead"
)]
pub fn instance_host_pattern_from_cluster_host(host: Option<&str>) -> Option<String> {
    let host = host?;
    let suffix = host.split(".cluster-").nth(1)?;
    Some(format!("?.{suffix}"))
}

/// Driver-specific connection string parsing and URL building.
///
/// Each driver crate implements this for its URL format (postgres://, mysql://, etc.).
/// The parser converts between driver-specific connection strings and the shared
/// `Properties` key-value bag.
pub trait ConnectionStringParser: Send + Sync + std::fmt::Debug {
    /// Parse a driver-specific connection string into Properties.
    fn parse(&self, url: &str) -> Result<Properties, Box<dyn std::error::Error + Send + Sync>>;

    /// Build a driver-specific connection string for a given host/port,
    /// preserving all other properties from the bag.
    fn build_url(&self, props: &Properties, host: &str, port: u16) -> String;
}
