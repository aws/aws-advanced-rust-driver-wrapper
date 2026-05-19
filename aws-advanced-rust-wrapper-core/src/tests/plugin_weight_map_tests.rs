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

use crate::plugins::plugin_weight_map::{PluginWeightMap, WEIGHT_RELATIVE_TO_PRIOR_PLUGIN};

#[test]
fn test_default_weights() {
    let map = PluginWeightMap::new();
    assert_eq!(map.get("initialConnection"), Some(500));
    assert_eq!(map.get("failover"), Some(900));
}

#[test]
fn test_unknown_code_returns_none() {
    let map = PluginWeightMap::new();
    assert_eq!(map.get("nonexistent"), None);
    assert_eq!(map.get(""), None);
    assert_eq!(map.get("iam"), None);
}

#[test]
fn test_weight_relative_to_prior_plugin_constant() {
    assert_eq!(WEIGHT_RELATIVE_TO_PRIOR_PLUGIN, -1);
}
