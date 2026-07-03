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

use crate::host_info::HostSpec;
use crate::plugins::PluginError;
use crate::properties::Properties;

use super::traits::Strategy;

/// Returns the host with the maximum weight value.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct HighestWeightSelector;

impl Strategy for HighestWeightSelector {
    fn select(
        &self,
        eligible: &[HostSpec],
        _props: &Properties,
    ) -> Result<HostSpec, PluginError> {
        eligible
            .iter()
            .max_by_key(|h| h.weight)
            .cloned()
            .ok_or_else(|| PluginError::HostSelection("No eligible hosts".into()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::host_info::HostRole;
    use rstest::*;

    fn make_host(host_id: &str, host: &str, port: u16, role: HostRole, weight: i64) -> HostSpec {
        HostSpec::new(host_id.into(), host.into(), port, role, weight)
    }

    #[rstest]
    fn highest_weight_returns_max() {
        let hosts = vec![
            make_host("h1", "host1.com", 5432, HostRole::Reader, 10),
            make_host("h2", "host2.com", 5432, HostRole::Reader, 50),
            make_host("h3", "host3.com", 5432, HostRole::Reader, 30),
        ];
        let props = Properties::new();
        let result = HighestWeightSelector.select(&hosts, &props).unwrap();
        assert_eq!(result.weight, 50);
    }

    #[rstest]
    fn highest_weight_tie() {
        let hosts = vec![
            make_host("h1", "host1.com", 5432, HostRole::Reader, 50),
            make_host("h2", "host2.com", 5432, HostRole::Reader, 50),
        ];
        let props = Properties::new();
        let result = HighestWeightSelector.select(&hosts, &props).unwrap();
        assert_eq!(result.weight, 50);
    }
}
