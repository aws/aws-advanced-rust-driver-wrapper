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

//! Plugin weight map — assigns sort weights to plugin codes for chain ordering.
//!
//! The [`PluginWeightMap`] maps plugin codes to integer weights used by
//! [`ConnectionPluginChainBuilder`](super::connection_plugin_chain_builder::ConnectionPluginChainBuilder)
//! when `autoSortWrapperPluginOrder` is enabled. Lower weight values indicate
//! earlier positions in the plugin chain.

use std::collections::HashMap;

/// Maps plugin codes to their sort weights.
///
/// Used by the chain builder to determine plugin ordering when auto-sort is
/// enabled. Each built-in plugin has a default weight; user-registered plugins
/// without an entry are treated as relative to their predecessor.
///
/// # Default Weights
///
/// | Plugin Code          | Weight |
/// |---------------------|--------|
/// | `initialConnection` | 500    |
/// | `failover`          | 900    |
/// | `iam`               | 1800   |
/// | `federatedAuth`     | 2000   |
/// | `okta`              | 2000   |
pub struct PluginWeightMap {
    weights: HashMap<&'static str, i32>,
}

impl PluginWeightMap {
    /// Create the default weight map with built-in plugin weights.
    ///
    /// The default weights match the Java reference implementation.
    pub fn new() -> Self {
        let mut weights = HashMap::new();
        weights.insert("initialConnection", 500);
        weights.insert("failover", 900);
        weights.insert("iam", 1800);
        weights.insert("federatedAuth", 2000);
        weights.insert("okta", 2000);
        Self { weights }
    }

    /// Get the weight for a plugin code, or `None` if the code is not in the map.
    pub fn get(&self, code: &str) -> Option<i32> {
        self.weights.get(code).copied()
    }
}

impl Default for PluginWeightMap {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rstest::*;

    #[rstest]
    #[case::initial_connection("initialConnection", Some(500))]
    #[case::failover("failover", Some(900))]
    #[case::iam("iam", Some(1800))]
    #[case::federated_auth("federatedAuth", Some(2000))]
    #[case::okta("okta", Some(2000))]
    #[case::nonexistent("nonexistent", None)]
    #[case::empty("", None)]
    fn test_weight_lookup(#[case] code: &str, #[case] expected: Option<i32>) {
        let map = PluginWeightMap::new();
        assert_eq!(map.get(code), expected);
    }
}
