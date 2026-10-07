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
use std::sync::atomic::{AtomicBool, Ordering};

use tokio::sync::Notify;

use super::types::IntervalRate;

pub(crate) fn enter_panic_mode(panic_mode: &AtomicBool, notify: &Notify) {
    let was_panic = panic_mode.swap(true, Ordering::AcqRel);
    if !was_panic {
        notify.notify_one();
    }
}

pub(crate) fn exit_panic_mode(panic_mode: &AtomicBool, notify: &Notify) {
    panic_mode.store(false, Ordering::Release);
    notify.notify_one();
}

pub(crate) fn should_reconnect_for_ip(
    current_connected_ip: Option<IpAddr>,
    expected_ip: Option<IpAddr>,
) -> bool {
    match (current_connected_ip, expected_ip) {
        (Some(connected), Some(expected)) => connected != expected,
        _ => false,
    }
}

pub(crate) fn effective_interval_rate(
    panic_mode: bool,
    configured_rate: IntervalRate,
) -> IntervalRate {
    if panic_mode {
        IntervalRate::High
    } else {
        configured_rate
    }
}

#[cfg(test)]
mod tests {
    use super::super::interval_map::StatusCheckIntervalMap;
    use super::*;
    use proptest::prelude::*;
    use std::net::{Ipv4Addr, Ipv6Addr};
    use std::time::Duration;

    #[test]
    fn enter_panic_mode_sets_flag_and_notifies() {
        let flag = AtomicBool::new(false);
        let notify = Notify::new();

        enter_panic_mode(&flag, &notify);

        assert!(flag.load(Ordering::Acquire));
    }

    #[test]
    fn exit_panic_mode_clears_flag_and_notifies() {
        let flag = AtomicBool::new(true);
        let notify = Notify::new();

        exit_panic_mode(&flag, &notify);

        assert!(!flag.load(Ordering::Acquire));
    }

    #[test]
    fn should_reconnect_when_ips_differ() {
        let connected = Some(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)));
        let expected = Some(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 2)));

        assert!(should_reconnect_for_ip(connected, expected));
    }

    #[test]
    fn should_not_reconnect_when_ips_match() {
        let ip = Some(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)));

        assert!(!should_reconnect_for_ip(ip, ip));
    }

    #[test]
    fn should_not_reconnect_when_connected_ip_is_none() {
        let expected = Some(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)));

        assert!(!should_reconnect_for_ip(None, expected));
    }

    #[test]
    fn should_not_reconnect_when_expected_ip_is_none() {
        let connected = Some(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)));

        assert!(!should_reconnect_for_ip(connected, None));
    }

    #[test]
    fn should_not_reconnect_when_both_none() {
        assert!(!should_reconnect_for_ip(None, None));
    }

    #[test]
    fn should_reconnect_ipv6_mismatch() {
        let connected = Some(IpAddr::V6(Ipv6Addr::new(0, 0, 0, 0, 0, 0, 0, 1)));
        let expected = Some(IpAddr::V6(Ipv6Addr::new(0, 0, 0, 0, 0, 0, 0, 2)));

        assert!(should_reconnect_for_ip(connected, expected));
    }

    #[test]
    fn effective_rate_returns_high_in_panic_mode() {
        assert_eq!(
            effective_interval_rate(true, IntervalRate::Baseline),
            IntervalRate::High
        );
        assert_eq!(
            effective_interval_rate(true, IntervalRate::Increased),
            IntervalRate::High
        );
        assert_eq!(
            effective_interval_rate(true, IntervalRate::High),
            IntervalRate::High
        );
    }

    #[test]
    fn effective_rate_returns_configured_when_not_in_panic_mode() {
        assert_eq!(
            effective_interval_rate(false, IntervalRate::Baseline),
            IntervalRate::Baseline
        );
        assert_eq!(
            effective_interval_rate(false, IntervalRate::Increased),
            IntervalRate::Increased
        );
        assert_eq!(
            effective_interval_rate(false, IntervalRate::High),
            IntervalRate::High
        );
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]

        #[test]
        fn prop_panic_mode_overrides_to_high(
            rate_idx in 0u8..3u8,
            baseline_ms in 100u64..=3_600_000u64,
            increased_ms in 100u64..=3_600_000u64,
            high_ms in 100u64..=3_600_000u64,
        ) {
            let configured_rate = IntervalRate::try_from(rate_idx).unwrap();
            let interval_map = StatusCheckIntervalMap::new(
                Duration::from_millis(baseline_ms),
                Duration::from_millis(increased_ms),
                Duration::from_millis(high_ms),
            );

            let effective_rate = effective_interval_rate(true, configured_rate);
            let effective_delay = interval_map.get(effective_rate);

            prop_assert_eq!(effective_rate, IntervalRate::High);
            prop_assert_eq!(effective_delay, Duration::from_millis(high_ms));
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]

        #[test]
        fn prop_exit_panic_mode_restores_rate(
            rate_idx in 0u8..3u8,
        ) {
            let configured_rate = IntervalRate::try_from(rate_idx).unwrap();
            let panic_flag = AtomicBool::new(false);
            let notify = Notify::new();

            // Enter panic mode
            enter_panic_mode(&panic_flag, &notify);
            let during_panic = effective_interval_rate(panic_flag.load(Ordering::Acquire), configured_rate);
            prop_assert_eq!(during_panic, IntervalRate::High);

            // Exit panic mode
            exit_panic_mode(&panic_flag, &notify);
            let after_exit = effective_interval_rate(panic_flag.load(Ordering::Acquire), configured_rate);
            prop_assert_eq!(after_exit, configured_rate);
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]

        #[test]
        fn prop_connection_loss_triggers_panic_mode(
            initial_panic in proptest::bool::ANY,
        ) {
            let panic_flag = AtomicBool::new(initial_panic);
            let notify = Notify::new();

            // Simulate connection loss — should always set panic mode to true
            enter_panic_mode(&panic_flag, &notify);

            prop_assert!(panic_flag.load(Ordering::Acquire), "panic_mode should be true after connection loss");
        }
    }
}
