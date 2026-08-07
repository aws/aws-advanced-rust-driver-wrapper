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

//! [`HostSpec`] — represents a single database instance in the cluster topology.

use jiff::Timestamp;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::sync::{Arc, Mutex};

use super::NO_PORT;
use super::host_availability::{HostAvailability, HostAvailabilityStrategy};

/// Role of a host in the cluster.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum HostRole {
    /// Role has not yet been determined.
    Unknown,
    /// Primary/writer instance.
    Writer,
    /// Read replica.
    Reader,
}

impl fmt::Display for HostRole {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            HostRole::Unknown => write!(f, "unknown"),
            HostRole::Writer => write!(f, "writer"),
            HostRole::Reader => write!(f, "reader"),
        }
    }
}

impl HostRole {
    /// Parse a role from a string (case-insensitive). Returns `None` for unrecognized values.
    pub fn from_str_opt(s: &str) -> Option<Self> {
        match s.to_lowercase().as_str() {
            "writer" => Some(HostRole::Writer),
            "reader" => Some(HostRole::Reader),
            _ => None,
        }
    }
}

/// Mutable availability state shared across clones of the same `HostSpec`.
#[derive(Debug, Clone)]
pub(super) struct AvailabilityState {
    pub(super) availability: HostAvailability,
    pub(super) strategy: HostAvailabilityStrategy,
}

/// Specification for a cluster host (instance).
///
/// Represents a single node in the database cluster topology. Contains identity
/// (host, port, host_id), role, and shared availability state.
///
/// # Cloning and sharing
///
/// Cloning a `HostSpec` produces a new instance that **shares** the same
/// availability state via `Arc`. This mirrors Java's behavior where multiple
/// threads holding references to the same `HostSpec` see updates from monitors
/// immediately. Immutable fields (host, port, role, weight, etc.) are cloned
/// independently.
///
/// # Equality and hashing
///
/// Equality (`PartialEq`) and hashing (`Hash`) use only `host`, `port`, and `role`
/// — matching Java's `hashCode()`. Availability is mutable shared state and is
/// intentionally excluded from identity comparisons.
pub struct HostSpec {
    /// Unique identifier for this host (e.g., instance name or DB identifier).
    pub host_id: String,
    /// Full hostname or IP address.
    pub host: String,
    /// Port number. [`NO_PORT`] (0) indicates no port specified.
    pub port: u16,
    /// Role of this host in the cluster.
    pub role: HostRole,
    /// Shared mutable availability state.
    pub(super) availability_state: Arc<Mutex<AvailabilityState>>,
    /// Weight for host selection. Lower values indicate healthier nodes.
    pub weight: i64,
    /// Timestamp of the last topology update for this host.
    pub last_update_time: Timestamp,
}

impl HostSpec {
    /// Create a new `HostSpec` with basic fields and default availability.
    ///
    /// Uses [`HostAvailabilityStrategy::Simple`] by default.
    /// For full control, use [`HostSpecBuilder`](super::HostSpecBuilder).
    pub fn new(host_id: String, host: String, port: u16, role: HostRole, weight: i64) -> Self {
        Self {
            host_id,
            host,
            port,
            role,
            availability_state: Arc::new(Mutex::new(AvailabilityState {
                availability: HostAvailability::Available,
                strategy: HostAvailabilityStrategy::Simple,
            })),
            weight,
            last_update_time: Timestamp::now(),
        }
    }

    /// Returns whether a specific port was provided.
    pub fn is_port_specified(&self) -> bool {
        self.port != NO_PORT
    }

    /// Returns the effective availability, as computed by the availability strategy.
    ///
    /// This locks the shared state briefly to read.
    pub fn availability(&self) -> HostAvailability {
        let state = self.availability_state.lock().unwrap();
        state.strategy.get_host_availability(state.availability)
    }

    /// Returns the raw availability without strategy processing.
    pub fn raw_availability(&self) -> HostAvailability {
        self.availability_state.lock().unwrap().availability
    }

    /// Set the availability and notify the strategy.
    ///
    /// This update is visible to all clones of this `HostSpec` (shared via Arc).
    pub fn set_availability(&self, availability: HostAvailability) {
        let mut state = self.availability_state.lock().unwrap();
        state.availability = availability;
        state.strategy.set_host_availability(availability);
    }

    /// Replace the availability strategy.
    pub fn set_availability_strategy(&self, strategy: HostAvailabilityStrategy) {
        self.availability_state.lock().unwrap().strategy = strategy;
    }

    /// Returns host:port as a string. If no port is specified, returns just the host.
    pub fn host_and_port(&self) -> String {
        if self.is_port_specified() {
            format!("{}:{}", self.host, self.port)
        } else {
            self.host.clone()
        }
    }

    /// Returns a URL-style string: `host:port/`
    pub fn url(&self) -> String {
        format!("{}/", self.host_and_port())
    }
}

impl Clone for HostSpec {
    /// Clones the `HostSpec`, sharing the same availability state.
    ///
    /// After cloning, both instances point to the same `Arc<Mutex<AvailabilityState>>`.
    /// Calling `set_availability` on either will be visible to the other.
    fn clone(&self) -> Self {
        Self {
            host_id: self.host_id.clone(),
            host: self.host.clone(),
            port: self.port,
            role: self.role,
            availability_state: Arc::clone(&self.availability_state),
            weight: self.weight,
            last_update_time: self.last_update_time,
        }
    }
}

impl PartialEq for HostSpec {
    /// Equality based on host, port, and role — matching Java's `hashCode` fields.
    fn eq(&self, other: &Self) -> bool {
        self.host == other.host && self.port == other.port && self.role == other.role
    }
}

impl Eq for HostSpec {}

impl Hash for HostSpec {
    /// Hash based on host, port, and role — matching Java's `hashCode`.
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.host.hash(state);
        self.port.hash(state);
        self.role.hash(state);
    }
}

impl fmt::Debug for HostSpec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let avail = self
            .availability_state
            .try_lock()
            .map(|s| format!("{:?}", s.availability))
            .unwrap_or_else(|_| "<locked>".to_string());

        f.debug_struct("HostSpec")
            .field("host_id", &self.host_id)
            .field("host", &self.host)
            .field("port", &self.port)
            .field("role", &self.role)
            .field("availability", &avail)
            .field("weight", &self.weight)
            .field("last_update_time", &self.last_update_time)
            .finish()
    }
}

impl fmt::Display for HostSpec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let avail = self
            .availability_state
            .try_lock()
            .map(|s| format!("{:?}", s.availability))
            .unwrap_or_else(|_| "<locked>".to_string());

        write!(
            f,
            "HostSpec [hostId={}, host={}, port={}, {}, {}, weight={}, {}]",
            self.host_id,
            self.host,
            self.port,
            self.role,
            avail,
            self.weight,
            self.last_update_time
        )
    }
}

#[cfg(test)]
mod tests {
    use super::super::{HostAvailability, HostAvailabilityStrategy, NO_PORT};
    use super::*;
    use rstest::*;

    #[fixture]
    fn writer_spec() -> HostSpec {
        HostSpec::new("id".into(), "host.com".into(), 5432, HostRole::Writer, 0)
    }

    #[rstest]
    fn new_host_spec_has_correct_defaults() {
        let spec = HostSpec::new(
            "inst-1".to_string(),
            "inst-1.cluster-abc.us-east-1.rds.amazonaws.com".to_string(),
            5432,
            HostRole::Writer,
            0,
        );
        assert_eq!(spec.availability(), HostAvailability::Available);
        assert_eq!(spec.role, HostRole::Writer);
        assert!(spec.is_port_specified());
    }

    #[rstest]
    #[case::no_port(NO_PORT, false, "host.com")]
    #[case::with_port(5432, true, "host.com:5432")]
    fn host_spec_port_behavior(
        #[case] port: u16,
        #[case] specified: bool,
        #[case] expected_host_and_port: &str,
    ) {
        let spec = HostSpec::new("id".into(), "host.com".into(), port, HostRole::Reader, 0);
        assert_eq!(spec.is_port_specified(), specified);
        assert_eq!(spec.host_and_port(), expected_host_and_port);
    }

    #[rstest]
    fn host_spec_url_includes_trailing_slash() {
        let spec = HostSpec::new("id".into(), "host.com".into(), 5432, HostRole::Reader, 0);
        assert_eq!(spec.url(), "host.com:5432/");
    }

    #[rstest]
    fn clone_has_copied_fields() {
        let original = HostSpec::new(
            "orig-id".into(),
            "orig.com".into(),
            5432,
            HostRole::Writer,
            42,
        );
        let clone = original.clone();

        assert_eq!(clone.host_id, "orig-id");
        assert_eq!(clone.host, "orig.com");
        assert_eq!(clone.port, 5432);
        assert_eq!(clone.role, HostRole::Writer);
        assert_eq!(clone.weight, 42);
        assert_eq!(clone.last_update_time, original.last_update_time);
    }

    #[rstest]
    fn set_availability_visible_to_clones(writer_spec: HostSpec) {
        let clone = writer_spec.clone();

        assert_eq!(writer_spec.availability(), HostAvailability::Available);
        assert_eq!(clone.availability(), HostAvailability::Available);

        writer_spec.set_availability(HostAvailability::NotAvailable);
        assert_eq!(
            writer_spec.raw_availability(),
            HostAvailability::NotAvailable
        );
        assert_eq!(clone.raw_availability(), HostAvailability::NotAvailable);
    }

    #[rstest]
    fn set_availability_from_clone_visible_to_original(writer_spec: HostSpec) {
        let clone = writer_spec.clone();

        clone.set_availability(HostAvailability::NotAvailable);
        assert_eq!(
            writer_spec.raw_availability(),
            HostAvailability::NotAvailable
        );
    }

    #[rstest]
    fn equality_uses_host_port_role() {
        let a = HostSpec::new(
            "id-a".into(),
            "host.com".into(),
            5432,
            HostRole::Writer,
            100,
        );
        let b = HostSpec::new("id-b".into(), "host.com".into(), 5432, HostRole::Writer, 50);
        assert_eq!(a, b);

        let c = HostSpec::new(
            "id-a".into(),
            "host.com".into(),
            5432,
            HostRole::Reader,
            100,
        );
        assert_ne!(a, c);
    }

    #[rstest]
    fn hash_uses_host_port_role() {
        use std::collections::hash_map::DefaultHasher;

        let a = HostSpec::new(
            "id-a".into(),
            "host.com".into(),
            5432,
            HostRole::Writer,
            100,
        );
        let b = HostSpec::new("id-b".into(), "host.com".into(), 5432, HostRole::Writer, 50);

        let hash_a = {
            let mut h = DefaultHasher::new();
            a.hash(&mut h);
            h.finish()
        };
        let hash_b = {
            let mut h = DefaultHasher::new();
            b.hash(&mut h);
            h.finish()
        };
        assert_eq!(hash_a, hash_b);
    }

    #[rstest]
    #[case::writer(HostRole::Writer, "writer")]
    #[case::reader(HostRole::Reader, "reader")]
    #[case::unknown(HostRole::Unknown, "unknown")]
    fn host_role_display(#[case] role: HostRole, #[case] expected: &str) {
        assert_eq!(format!("{}", role), expected);
    }

    #[rstest]
    #[case::lowercase_writer("writer", Some(HostRole::Writer))]
    #[case::uppercase_reader("READER", Some(HostRole::Reader))]
    #[case::mixed_case_writer("Writer", Some(HostRole::Writer))]
    #[case::unknown_returns_none("unknown", None)]
    #[case::invalid_returns_none("invalid", None)]
    fn host_role_from_str(#[case] input: &str, #[case] expected: Option<HostRole>) {
        assert_eq!(HostRole::from_str_opt(input), expected);
    }

    #[rstest]
    fn send_and_sync() {
        fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<HostSpec>();
    }

    #[rstest]
    fn set_availability_strategy(writer_spec: HostSpec) {
        let strategy = HostAvailabilityStrategy::exponential_backoff(5, 30).unwrap();
        writer_spec.set_availability_strategy(strategy);

        writer_spec.set_availability(HostAvailability::NotAvailable);
        // Backoff hasn't elapsed, so still NotAvailable
        assert_eq!(writer_spec.availability(), HostAvailability::NotAvailable);
    }

    // -- Display and Debug coverage --

    #[rstest]
    fn display_includes_all_fields(writer_spec: HostSpec) {
        let display = format!("{}", writer_spec);
        assert!(display.contains("hostId=id"));
        assert!(display.contains("host=host.com"));
        assert!(display.contains("port=5432"));
        assert!(display.contains("writer"));
        assert!(display.contains("Available"));
        assert!(display.contains("weight=0"));
    }

    #[rstest]
    fn display_shows_not_available(writer_spec: HostSpec) {
        writer_spec.set_availability(HostAvailability::NotAvailable);
        let display = format!("{}", writer_spec);
        assert!(display.contains("NotAvailable"));
    }

    #[rstest]
    fn debug_includes_all_fields(writer_spec: HostSpec) {
        let debug = format!("{:?}", writer_spec);
        assert!(debug.contains("HostSpec"));
        assert!(debug.contains("host_id"));
        assert!(debug.contains("host"));
        assert!(debug.contains("port"));
        assert!(debug.contains("role"));
        assert!(debug.contains("availability"));
        assert!(debug.contains("weight"));
        assert!(debug.contains("last_update_time"));
    }

    #[rstest]
    fn debug_shows_locked_when_mutex_held(writer_spec: HostSpec) {
        // Hold the lock while formatting to exercise the "<locked>" path
        let _guard = writer_spec.availability_state.lock().unwrap();
        let debug = format!("{:?}", writer_spec);
        assert!(debug.contains("<locked>"));
    }

    #[rstest]
    fn display_shows_locked_when_mutex_held(writer_spec: HostSpec) {
        let _guard = writer_spec.availability_state.lock().unwrap();
        let display = format!("{}", writer_spec);
        assert!(display.contains("<locked>"));
    }

    // -- url() without port --

    #[rstest]
    fn url_without_port_has_no_colon() {
        let spec = HostSpec::new("id".into(), "host.com".into(), NO_PORT, HostRole::Reader, 0);
        assert_eq!(spec.url(), "host.com/");
    }

    // -- Equality edge cases --

    #[rstest]
    fn equality_different_host_not_equal() {
        let a = HostSpec::new("id".into(), "a.com".into(), 5432, HostRole::Writer, 0);
        let b = HostSpec::new("id".into(), "b.com".into(), 5432, HostRole::Writer, 0);
        assert_ne!(a, b);
    }

    #[rstest]
    fn equality_different_port_not_equal() {
        let a = HostSpec::new("id".into(), "host.com".into(), 5432, HostRole::Writer, 0);
        let b = HostSpec::new("id".into(), "host.com".into(), 3306, HostRole::Writer, 0);
        assert_ne!(a, b);
    }

    #[rstest]
    fn hash_different_role_produces_different_hash() {
        use std::collections::hash_map::DefaultHasher;

        let a = HostSpec::new("id".into(), "host.com".into(), 5432, HostRole::Writer, 0);
        let b = HostSpec::new("id".into(), "host.com".into(), 5432, HostRole::Reader, 0);

        let hash_a = {
            let mut h = DefaultHasher::new();
            a.hash(&mut h);
            h.finish()
        };
        let hash_b = {
            let mut h = DefaultHasher::new();
            b.hash(&mut h);
            h.finish()
        };
        assert_ne!(hash_a, hash_b);
    }

    // -- HostSpec can be used in a HashSet --

    #[rstest]
    fn host_spec_works_in_hashset() {
        use std::collections::HashSet;

        let a = HostSpec::new("id-a".into(), "host.com".into(), 5432, HostRole::Writer, 0);
        let b = HostSpec::new("id-b".into(), "host.com".into(), 5432, HostRole::Writer, 50);
        let c = HostSpec::new("id-c".into(), "other.com".into(), 5432, HostRole::Writer, 0);

        #[allow(clippy::mutable_key_type)]
        let mut set = HashSet::new();
        set.insert(a);
        set.insert(b); // same host/port/role as a — should not increase size
        set.insert(c);

        assert_eq!(set.len(), 2);
    }

    #[rstest]
    #[case::empty_string("", None)]
    #[case::whitespace(" ", None)]
    #[case::reader_mixed("ReAdEr", Some(HostRole::Reader))]
    #[case::writer_upper("WRITER", Some(HostRole::Writer))]
    fn host_role_from_str_edge_cases(#[case] input: &str, #[case] expected: Option<HostRole>) {
        assert_eq!(HostRole::from_str_opt(input), expected);
    }
}
