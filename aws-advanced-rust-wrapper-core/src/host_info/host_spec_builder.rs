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

//! [`HostSpecBuilder`] — fluent builder for constructing [`HostSpec`] instances.

use jiff::Timestamp;
use std::sync::{Arc, Mutex};

use super::host_availability::{HostAvailability, HostAvailabilityStrategy};
use super::host_spec::{AvailabilityState, HostRole, HostSpec};
use super::{DEFAULT_WEIGHT, NO_PORT};
use crate::properties::Properties;
use crate::property_definition;

/// Builder for constructing [`HostSpec`] instances.
///
/// The `host` field is required; all others have sensible defaults.
///
/// # Example
/// ```
/// use aws_advanced_rust_wrapper_core::host_info::{
///     HostSpecBuilder, HostRole, HostAvailabilityStrategy,
/// };
///
/// let spec = HostSpecBuilder::new()
///     .host("my-instance.cluster-abc.us-east-1.rds.amazonaws.com")
///     .port(5432)
///     .host_id("my-instance")
///     .role(HostRole::Writer)
///     .build()
///     .unwrap();
/// ```
pub struct HostSpecBuilder {
    host: Option<String>,
    host_id: Option<String>,
    port: u16,
    availability: HostAvailability,
    role: HostRole,
    weight: i64,
    last_update_time: Option<Timestamp>,
    availability_strategy: HostAvailabilityStrategy,
}

impl HostSpecBuilder {
    /// Create a new builder with default values.
    pub fn new() -> Self {
        Self {
            host: None,
            host_id: None,
            port: NO_PORT,
            availability: HostAvailability::Available,
            role: HostRole::Writer,
            weight: DEFAULT_WEIGHT,
            last_update_time: None,
            availability_strategy: HostAvailabilityStrategy::Simple,
        }
    }

    /// Create a builder pre-populated with HOST and PORT from connection properties.
    ///
    /// Defaults to `"localhost"` when the host property is absent. Leaves the port at
    /// [`NO_PORT`] when the port property is absent or outside the TCP range, because
    /// the default depends on the engine; apply it with [`Self::port_or_default`].
    /// Role defaults to `Writer` and can be overridden with `.role()`.
    pub fn from_properties(props: &Properties) -> Self {
        let host = property_definition::HOST
            .get_string(props)
            .unwrap_or("localhost")
            .to_string();
        let port = property_definition::PORT.get_port(props).unwrap_or(NO_PORT);
        Self::new().host(host).port(port)
    }

    /// Copy all fields from an existing `HostSpec`.
    ///
    /// Note: this reads the current availability from the source (snapshot),
    /// and creates independent availability state for the new HostSpec.
    pub fn copy_from(mut self, spec: &HostSpec) -> Self {
        self.host = Some(spec.host.clone());
        self.host_id = Some(spec.host_id.clone());
        self.port = spec.port;
        self.availability = spec.raw_availability();
        self.role = spec.role;
        self.weight = spec.weight;
        self.last_update_time = Some(spec.last_update_time);
        self
    }

    pub fn host(mut self, host: impl Into<String>) -> Self {
        self.host = Some(host.into());
        self
    }

    pub fn port(mut self, port: u16) -> Self {
        self.port = port;
        self
    }

    /// Set the port only when none has been set yet. The port a `HostSpec` carries is
    /// the port a connection is opened on, so an unspecified one needs the default of
    /// the engine the caller targets: 3306 for MySQL, 5432 for PostgreSQL.
    pub fn port_or_default(mut self, default_port: u16) -> Self {
        if self.port == NO_PORT {
            self.port = default_port;
        }
        self
    }

    pub fn host_id(mut self, host_id: impl Into<String>) -> Self {
        self.host_id = Some(host_id.into());
        self
    }

    pub fn availability(mut self, availability: HostAvailability) -> Self {
        self.availability = availability;
        self
    }

    pub fn role(mut self, role: HostRole) -> Self {
        self.role = role;
        self
    }

    pub fn weight(mut self, weight: i64) -> Self {
        self.weight = weight;
        self
    }

    pub fn last_update_time(mut self, time: Timestamp) -> Self {
        self.last_update_time = Some(time);
        self
    }

    pub fn availability_strategy(mut self, strategy: HostAvailabilityStrategy) -> Self {
        self.availability_strategy = strategy;
        self
    }

    /// Build the [`HostSpec`]. Returns an error if `host` was not set.
    pub fn build(self) -> Result<HostSpec, &'static str> {
        let host = self.host.ok_or("host parameter must be set")?;
        Ok(HostSpec {
            host_id: self.host_id.unwrap_or_default(),
            host,
            port: self.port,
            role: self.role,
            availability_state: Arc::new(Mutex::new(AvailabilityState {
                availability: self.availability,
                strategy: self.availability_strategy,
            })),
            weight: self.weight,
            last_update_time: self.last_update_time.unwrap_or_else(Timestamp::now),
        })
    }
}

impl Default for HostSpecBuilder {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::super::{DEFAULT_WEIGHT, HostAvailability, HostAvailabilityStrategy, NO_PORT};
    use super::*;

    #[test]
    fn requires_host() {
        let result = HostSpecBuilder::new().build();
        assert!(result.is_err());
        assert_eq!(result.unwrap_err(), "host parameter must be set");
    }

    #[test]
    fn with_defaults() {
        let spec = HostSpecBuilder::new().host("my-host.com").build().unwrap();

        assert_eq!(spec.host, "my-host.com");
        assert_eq!(spec.port, NO_PORT);
        assert_eq!(spec.role, HostRole::Writer);
        assert_eq!(spec.availability(), HostAvailability::Available);
        assert_eq!(spec.weight, DEFAULT_WEIGHT);
        assert_eq!(spec.host_id, "");
    }

    #[test]
    fn full_configuration() {
        let spec = HostSpecBuilder::new()
            .host("my-host.com")
            .port(3306)
            .host_id("my-instance")
            .role(HostRole::Reader)
            .availability(HostAvailability::NotAvailable)
            .weight(50)
            .build()
            .unwrap();

        assert_eq!(spec.host, "my-host.com");
        assert_eq!(spec.port, 3306);
        assert_eq!(spec.host_id, "my-instance");
        assert_eq!(spec.role, HostRole::Reader);
        assert_eq!(spec.raw_availability(), HostAvailability::NotAvailable);
        assert_eq!(spec.weight, 50);
    }

    #[test]
    fn copy_from_creates_independent_state() {
        let original = HostSpec::new("id".into(), "host.com".into(), 5432, HostRole::Writer, 0);
        original.set_availability(HostAvailability::NotAvailable);

        let copy = HostSpecBuilder::new().copy_from(&original).build().unwrap();

        assert_eq!(copy.raw_availability(), HostAvailability::NotAvailable);

        // Changing original doesn't affect the builder-created copy
        original.set_availability(HostAvailability::Available);
        assert_eq!(copy.raw_availability(), HostAvailability::NotAvailable);
    }

    #[test]
    fn copy_from_allows_overrides() {
        let original = HostSpec::new(
            "orig-id".into(),
            "orig.com".into(),
            5432,
            HostRole::Writer,
            42,
        );

        let copy = HostSpecBuilder::new()
            .copy_from(&original)
            .role(HostRole::Reader)
            .build()
            .unwrap();

        assert_eq!(copy.host, "orig.com");
        assert_eq!(copy.port, 5432);
        assert_eq!(copy.host_id, "orig-id");
        assert_eq!(copy.role, HostRole::Reader);
        assert_eq!(copy.weight, 42);
    }

    #[test]
    fn from_properties_reads_host_and_port() {
        let mut props = Properties::new();
        props.set("host", "my-host.com");
        props.set("port", "3306");

        let spec = HostSpecBuilder::from_properties(&props).build().unwrap();

        assert_eq!(spec.host, "my-host.com");
        assert_eq!(spec.port, 3306);
        assert_eq!(spec.role, HostRole::Writer);
    }

    #[test]
    fn from_properties_defaults_the_host_when_absent() {
        let props = Properties::new();

        let spec = HostSpecBuilder::from_properties(&props).build().unwrap();

        assert_eq!(spec.host, "localhost");
        assert_eq!(spec.port, NO_PORT);
    }

    /// A port outside the TCP range must not wrap around: 70000 truncated to `u16`
    /// is 4464, which would silently dial a port nobody asked for.
    #[test]
    fn from_properties_leaves_a_port_outside_the_tcp_range_unspecified() {
        for value in ["70000", "65536", "-1", "0", "not_a_number"] {
            let mut props = Properties::new();
            props.set("host", "my-host.com");
            props.set("port", value);

            let spec = HostSpecBuilder::from_properties(&props).build().unwrap();

            assert_eq!(spec.port, NO_PORT, "port={value}");
            assert!(!spec.is_port_specified(), "port={value}");
        }
    }

    /// A MySQL connection string with no port has to reach 3306, not the PostgreSQL
    /// default, and the port a host spec carries is the port that is dialed.
    #[test]
    fn port_or_default_fills_an_unspecified_port() {
        let mut props = Properties::new();
        props.set("host", "my-host.com");

        let spec = HostSpecBuilder::from_properties(&props)
            .port_or_default(3306)
            .build()
            .unwrap();

        assert_eq!(spec.port, 3306);
    }

    #[test]
    fn port_or_default_keeps_a_port_the_properties_set() {
        let mut props = Properties::new();
        props.set("host", "my-host.com");
        props.set("port", "13306");

        let spec = HostSpecBuilder::from_properties(&props)
            .port_or_default(3306)
            .build()
            .unwrap();

        assert_eq!(spec.port, 13306);
    }

    #[test]
    fn with_exponential_backoff() {
        let strategy = HostAvailabilityStrategy::exponential_backoff(5, 30).unwrap();
        let spec = HostSpecBuilder::new()
            .host("host.com")
            .port(5432)
            .availability_strategy(strategy)
            .build()
            .unwrap();

        spec.set_availability(HostAvailability::NotAvailable);
        assert_eq!(spec.availability(), HostAvailability::NotAvailable);
    }
}
