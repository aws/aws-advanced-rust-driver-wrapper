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

use std::time::Duration;

use super::types::IntervalRate;

#[derive(Debug, Clone)]
pub struct StatusCheckIntervalMap {
    baseline: Duration,
    increased: Duration,
    high: Duration,
}

impl StatusCheckIntervalMap {
    pub fn new(baseline: Duration, increased: Duration, high: Duration) -> Self {
        Self {
            baseline,
            increased,
            high,
        }
    }

    pub fn get(&self, rate: IntervalRate) -> Duration {
        match rate {
            IntervalRate::Baseline => self.baseline,
            IntervalRate::Increased => self.increased,
            IntervalRate::High => self.high,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]

        #[test]
        fn prop_get_returns_correct_duration(
            baseline_ms in 1u64..=10_000_000u64,
            increased_ms in 1u64..=10_000_000u64,
            high_ms in 1u64..=10_000_000u64,
            rate_idx in 0u8..3u8,
        ) {
            let baseline = Duration::from_millis(baseline_ms);
            let increased = Duration::from_millis(increased_ms);
            let high = Duration::from_millis(high_ms);
            let map = StatusCheckIntervalMap::new(baseline, increased, high);
            let rate = IntervalRate::try_from(rate_idx).unwrap();

            let expected = match rate {
                IntervalRate::Baseline => baseline,
                IntervalRate::Increased => increased,
                IntervalRate::High => high,
            };

            prop_assert_eq!(map.get(rate), expected);
        }
    }
}
