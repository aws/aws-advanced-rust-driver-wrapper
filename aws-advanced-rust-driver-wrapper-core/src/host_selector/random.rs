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

use rand::seq::IndexedRandom;

use crate::host_info::HostSpec;
use crate::plugins::PluginError;
use crate::properties::Properties;

use super::traits::Strategy;

/// Selects one host uniformly at random from the eligible set.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct RandomSelector;

impl Strategy for RandomSelector {
    fn select(
        &self,
        eligible: &[HostSpec],
        _props: &Properties,
    ) -> Result<HostSpec, PluginError> {
        let mut rng = rand::rng();
        eligible
            .choose(&mut rng)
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
    fn random_single_host() {
        let hosts = vec![make_host("h1", "host1.com", 5432, HostRole::Reader, 10)];
        let props = Properties::new();
        let result = RandomSelector.select(&hosts, &props).unwrap();
        assert_eq!(result.host_id, "h1");
    }
}
