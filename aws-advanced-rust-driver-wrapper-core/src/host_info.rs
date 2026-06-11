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

//! Host information for cluster topology.
//!
//! Provides [`HostSpec`] representing a database instance in the cluster,
//! [`HostRole`] for writer/reader classification, [`HostSpecBuilder`]
//! for ergonomic construction, and [`HostAvailabilityStrategy`] for
//! determining effective host availability.
//!
//! # Shared availability state
//!
//! Availability is stored behind `Arc<Mutex<>>` so that cloning a `HostSpec`
//! shares the same availability state — matching Java's behavior where multiple
//! threads holding references to the same `HostSpec` see availability updates
//! from monitoring threads immediately.

pub mod host_availability;
pub mod host_spec;
pub mod host_spec_builder;

pub use host_availability::{HostAvailability, HostAvailabilityStrategy};
pub use host_spec::{HostRole, HostSpec};
pub use host_spec_builder::HostSpecBuilder;

/// Sentinel value indicating no port was specified.
pub const NO_PORT: u16 = 0;

/// Default weight for a host (lower = healthier).
pub const DEFAULT_WEIGHT: i64 = 100;
