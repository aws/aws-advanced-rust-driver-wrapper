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

//! Host availability tracking and strategy.
//!
//! Provides [`HostAvailability`] (whether a host is reachable) and
//! [`HostAvailabilityStrategy`] (logic for computing effective availability,
//! e.g., exponential backoff before retrying a failed host).

use std::time::Instant;

use crate::properties::{Properties, WrapperProperty};

/// Whether a host is considered available for connections.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum HostAvailability {
    Available,
    NotAvailable,
}

// ---------------------------------------------------------------------------
// Property definitions
// ---------------------------------------------------------------------------

/// Property key to override the default host availability strategy.
pub const DEFAULT_HOST_AVAILABILITY_STRATEGY: WrapperProperty = WrapperProperty::new(
    "defaultHostAvailabilityStrategy",
    Some(""),
    "An override for specifying the default host availability change strategy.",
);

/// Property key for the maximum number of retries before a host is permanently unavailable.
pub const HOST_AVAILABILITY_STRATEGY_MAX_RETRIES: WrapperProperty = WrapperProperty::new(
    "hostAvailabilityStrategyMaxRetries",
    Some("5"),
    "Max number of retries for checking a host's availability.",
);

/// Property key for the initial backoff time in seconds.
pub const HOST_AVAILABILITY_STRATEGY_INITIAL_BACKOFF_TIME: WrapperProperty = WrapperProperty::new(
    "hostAvailabilityStrategyInitialBackoffTime",
    Some("30"),
    "The initial backoff time in seconds.",
);

/// Well-known name for the exponential backoff strategy (used in property configuration).
const EXPONENTIAL_BACKOFF_STRATEGY_NAME: &str = "exponentialBackoff";

// ---------------------------------------------------------------------------
// HostAvailabilityStrategy
// ---------------------------------------------------------------------------

/// Strategy for determining effective host availability.
///
/// Variants:
/// - [`Simple`](HostAvailabilityStrategy::Simple) — pass-through, returns raw availability unchanged.
/// - [`ExponentialBackoff`](HostAvailabilityStrategy::ExponentialBackoff) — tracks consecutive
///   failures and applies exponential backoff before allowing retry.
#[derive(Debug, Clone)]
pub enum HostAvailabilityStrategy {
    /// Pass-through: effective availability equals raw availability.
    Simple,

    /// Exponential backoff: after marking a host `NotAvailable`, waits
    /// `2^count * initial_backoff_time_seconds` before reporting it as `Available`
    /// again. After `max_retries` consecutive failures, the host stays
    /// `NotAvailable` until explicitly reset.
    ExponentialBackoff {
        max_retries: u32,
        initial_backoff_time_seconds: u32,
        not_available_count: u32,
        last_changed: Instant,
    },
}

impl HostAvailabilityStrategy {
    /// Create a simple pass-through strategy.
    pub fn simple() -> Self {
        Self::Simple
    }

    /// Create an exponential backoff strategy with explicit parameters.
    pub fn exponential_backoff(
        max_retries: u32,
        initial_backoff_time_seconds: u32,
    ) -> Result<Self, String> {
        if max_retries < 1 {
            return Err(format!(
                "hostAvailabilityStrategyMaxRetries must be >= 1, got {}",
                max_retries
            ));
        }
        if initial_backoff_time_seconds < 1 {
            return Err(format!(
                "hostAvailabilityStrategyInitialBackoffTime must be >= 1, got {}",
                initial_backoff_time_seconds
            ));
        }
        Ok(Self::ExponentialBackoff {
            max_retries,
            initial_backoff_time_seconds,
            not_available_count: 0,
            last_changed: Instant::now(),
        })
    }

    /// Create a strategy from a [`Properties`] bag.
    ///
    /// If `defaultHostAvailabilityStrategy` is set to `"exponentialBackoff"`, creates
    /// an exponential backoff strategy reading `hostAvailabilityStrategyMaxRetries` and
    /// `hostAvailabilityStrategyInitialBackoffTime`. Otherwise returns `Simple`.
    pub fn from_properties(props: &Properties) -> Result<Self, String> {
        let strategy_name = DEFAULT_HOST_AVAILABILITY_STRATEGY
            .get_string(props)
            .unwrap_or("");

        if strategy_name.eq_ignore_ascii_case(EXPONENTIAL_BACKOFF_STRATEGY_NAME) {
            let max_retries = HOST_AVAILABILITY_STRATEGY_MAX_RETRIES
                .get_i64(props)
                .unwrap_or(5) as u32;
            let initial_backoff = HOST_AVAILABILITY_STRATEGY_INITIAL_BACKOFF_TIME
                .get_i64(props)
                .unwrap_or(30) as u32;
            Self::exponential_backoff(max_retries, initial_backoff)
        } else {
            Ok(Self::Simple)
        }
    }

    /// Record a change in host availability.
    pub fn set_host_availability(&mut self, availability: HostAvailability) {
        match self {
            Self::Simple => {} // no-op
            Self::ExponentialBackoff {
                not_available_count,
                last_changed,
                ..
            } => {
                *last_changed = Instant::now();
                match availability {
                    HostAvailability::Available => *not_available_count = 0,
                    HostAvailability::NotAvailable => *not_available_count += 1,
                }
            }
        }
    }

    /// Compute the effective availability given the raw (last-set) availability.
    pub fn get_host_availability(&self, raw_availability: HostAvailability) -> HostAvailability {
        match self {
            Self::Simple => raw_availability,
            Self::ExponentialBackoff {
                max_retries,
                initial_backoff_time_seconds,
                not_available_count,
                last_changed,
            } => {
                if raw_availability == HostAvailability::Available {
                    return HostAvailability::Available;
                }

                if *not_available_count >= *max_retries {
                    return HostAvailability::NotAvailable;
                }

                let retry_delay_ms =
                    2u64.pow(*not_available_count) * (*initial_backoff_time_seconds as u64) * 1000;
                let elapsed_ms = last_changed.elapsed().as_millis() as u64;

                if elapsed_ms >= retry_delay_ms {
                    HostAvailability::Available
                } else {
                    HostAvailability::NotAvailable
                }
            }
        }
    }
}

impl Default for HostAvailabilityStrategy {
    fn default() -> Self {
        Self::Simple
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // -- Simple --

    #[test]
    fn simple_passes_through_available() {
        let strategy = HostAvailabilityStrategy::simple();
        assert_eq!(
            strategy.get_host_availability(HostAvailability::Available),
            HostAvailability::Available
        );
    }

    #[test]
    fn simple_passes_through_not_available() {
        let strategy = HostAvailabilityStrategy::simple();
        assert_eq!(
            strategy.get_host_availability(HostAvailability::NotAvailable),
            HostAvailability::NotAvailable
        );
    }

    // -- ExponentialBackoff --

    #[test]
    fn backoff_resets_count_on_available() {
        let mut strategy = HostAvailabilityStrategy::exponential_backoff(5, 1).unwrap();
        strategy.set_host_availability(HostAvailability::NotAvailable);
        strategy.set_host_availability(HostAvailability::NotAvailable);

        if let HostAvailabilityStrategy::ExponentialBackoff {
            not_available_count,
            ..
        } = &strategy
        {
            assert_eq!(*not_available_count, 2);
        }

        strategy.set_host_availability(HostAvailability::Available);

        if let HostAvailabilityStrategy::ExponentialBackoff {
            not_available_count,
            ..
        } = &strategy
        {
            assert_eq!(*not_available_count, 0);
        }
    }

    #[test]
    fn backoff_returns_not_available_after_max_retries() {
        let mut strategy = HostAvailabilityStrategy::exponential_backoff(3, 30).unwrap();
        for _ in 0..3 {
            strategy.set_host_availability(HostAvailability::NotAvailable);
        }
        assert_eq!(
            strategy.get_host_availability(HostAvailability::NotAvailable),
            HostAvailability::NotAvailable
        );
    }

    #[test]
    fn backoff_available_raw_always_returns_available() {
        let mut strategy = HostAvailabilityStrategy::exponential_backoff(5, 1).unwrap();
        strategy.set_host_availability(HostAvailability::NotAvailable);
        assert_eq!(
            strategy.get_host_availability(HostAvailability::Available),
            HostAvailability::Available
        );
    }

    #[test]
    fn backoff_not_available_within_window() {
        let mut strategy = HostAvailabilityStrategy::exponential_backoff(5, 1).unwrap();
        strategy.set_host_availability(HostAvailability::NotAvailable);

        // Immediately: delay = 2^1 * 1s = 2s — not elapsed
        assert_eq!(
            strategy.get_host_availability(HostAvailability::NotAvailable),
            HostAvailability::NotAvailable
        );
    }

    #[test]
    fn backoff_invalid_max_retries() {
        assert!(HostAvailabilityStrategy::exponential_backoff(0, 30).is_err());
    }

    #[test]
    fn backoff_invalid_initial_backoff() {
        assert!(HostAvailabilityStrategy::exponential_backoff(5, 0).is_err());
    }

    // -- from_properties --

    #[test]
    fn from_properties_returns_simple_by_default() {
        let props = Properties::new();
        let strategy = HostAvailabilityStrategy::from_properties(&props).unwrap();
        assert!(matches!(strategy, HostAvailabilityStrategy::Simple));
    }

    #[test]
    fn from_properties_creates_exponential_backoff() {
        let mut props = Properties::new();
        props.set("defaultHostAvailabilityStrategy", "exponentialBackoff");
        props.set("hostAvailabilityStrategyMaxRetries", "3");
        props.set("hostAvailabilityStrategyInitialBackoffTime", "10");

        let strategy = HostAvailabilityStrategy::from_properties(&props).unwrap();
        if let HostAvailabilityStrategy::ExponentialBackoff {
            max_retries,
            initial_backoff_time_seconds,
            ..
        } = strategy
        {
            assert_eq!(max_retries, 3);
            assert_eq!(initial_backoff_time_seconds, 10);
        } else {
            panic!("Expected ExponentialBackoff variant");
        }
    }

    #[test]
    fn from_properties_unknown_name_returns_simple() {
        let mut props = Properties::new();
        props.set("defaultHostAvailabilityStrategy", "unknownStrategy");

        let strategy = HostAvailabilityStrategy::from_properties(&props).unwrap();
        assert!(matches!(strategy, HostAvailabilityStrategy::Simple));
    }
}
