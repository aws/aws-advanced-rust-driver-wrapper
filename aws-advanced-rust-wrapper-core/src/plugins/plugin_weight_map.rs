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
//! when `auto_sort_wrapper_plugin_order` is enabled. Lower weight values indicate
//! earlier positions in the plugin chain.

use crate::plugins::connection_plugin::ConnectionPlugin;
#[cfg(feature = "kms")]
use crate::plugins::kms_encryption_plugin::KMS_ENCRYPTION_PLUGIN_CODE;
use crate::plugins::read_write_splitting::auto_rw_plugin::AUTO_READ_WRITE_SPLITTING_CODE;
use crate::plugins::sql_parser_plugin::SQL_PARSER_PLUGIN_CODE;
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
/// |----------------------|--------|
/// | `connection_lifetime` | 50     |
/// | `bg`                 | 200    |
/// | `initial_connection`  | 500    |
/// | `failover`           | 900    |
/// | `gdb_failover`        | 1000   |
/// | `sql_parser`          | 1050   |
/// | `kms_encryption`      | 1100   |
/// | `auto_read_write_splitting` | 1150 |
/// | `iam`                | 1800   |
/// | `aws_secrets_manager`  | 1900   |
/// | `federated_auth`      | 2000   |
/// | `okta`               | 2000   |
pub(crate) struct PluginWeightMap {
    weights: HashMap<&'static str, i32>,
}

impl PluginWeightMap {
    /// Create the default weight map with built-in plugin weights.
    ///
    /// Default weights; a lower weight places the plugin earlier in the chain:
    /// - `connection_lifetime` → 50 (outermost, so its action runs before any other
    ///   plugin sees the call)
    /// - `bg` → 200 (blue/green deployment routing, ahead of host selection)
    /// - `initial_connection` → 500 (Aurora initial connection strategy)
    /// - `failover` → 900 (enhanced failover)
    /// - `gdb_failover` → 1000 (global database failover, replaces `failover`)
    /// - `sql_parser` → 1050 (SQL statement parsing)
    /// - `iam` → 1800 (IAM authentication)
    /// - `aws_secrets_manager` → 1900 (AWS Secrets Manager credentials)
    /// - `federated_auth` → 2000 (ADFS)
    /// - `okta` → 2000 (Okta)
    pub fn new() -> Self {
        let mut weights = HashMap::new();
        weights.insert(ConnectionPlugin::CONNECTION_LIFETIME_CODE, 50);
        weights.insert(ConnectionPlugin::BLUE_GREEN_CODE, 200);
        weights.insert(ConnectionPlugin::INITIAL_CONNECTION_CODE, 500);
        weights.insert(ConnectionPlugin::FAILOVER_CODE, 900);
        weights.insert(ConnectionPlugin::GDB_FAILOVER_CODE, 1000);
        weights.insert(SQL_PARSER_PLUGIN_CODE, 1050);
        #[cfg(feature = "kms")]
        weights.insert(KMS_ENCRYPTION_PLUGIN_CODE, 1100);
        weights.insert(AUTO_READ_WRITE_SPLITTING_CODE, 1150);
        #[cfg(feature = "iam")]
        weights.insert(ConnectionPlugin::IAM_CODE, 1800);
        #[cfg(feature = "aws-secrets-manager")]
        weights.insert(ConnectionPlugin::AWS_SECRETS_MANAGER_CODE, 1900);
        weights.insert(ConnectionPlugin::FEDERATED_AUTH_CODE, 2000);
        weights.insert(ConnectionPlugin::OKTA_CODE, 2000);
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
    #[case::connection_lifetime(ConnectionPlugin::CONNECTION_LIFETIME_CODE, Some(50))]
    #[case::blue_green(ConnectionPlugin::BLUE_GREEN_CODE, Some(200))]
    #[case::initial_connection(ConnectionPlugin::INITIAL_CONNECTION_CODE, Some(500))]
    #[case::failover(ConnectionPlugin::FAILOVER_CODE, Some(900))]
    #[case::sql_parser(SQL_PARSER_PLUGIN_CODE, Some(1050))]
    #[case::auto_read_write_splitting(AUTO_READ_WRITE_SPLITTING_CODE, Some(1150))]
    #[case::federated_auth("federated_auth", Some(2000))]
    #[case::okta("okta", Some(2000))]
    #[case::nonexistent("nonexistent", None)]
    #[case::empty("", None)]
    fn test_weight_lookup(#[case] code: &str, #[case] expected: Option<i32>) {
        let map = PluginWeightMap::new();
        assert_eq!(map.get(code), expected);
    }

    #[test]
    fn test_connection_lifetime_has_the_lowest_weight_of_all() {
        let map = PluginWeightMap::new();
        let lifetime = map.get(ConnectionPlugin::CONNECTION_LIFETIME_CODE).unwrap();

        for (code, weight) in &map.weights {
            if *code != ConnectionPlugin::CONNECTION_LIFETIME_CODE {
                assert!(lifetime < *weight, "{code} has weight {weight}");
            }
        }
    }

    #[cfg(feature = "kms")]
    #[test]
    fn test_weight_lookup_kms_is_above_sql_parser() {
        let map = PluginWeightMap::new();
        assert_eq!(map.get(KMS_ENCRYPTION_PLUGIN_CODE), Some(1100));
        // The KMS weight must exceed sql_parser so auto-sort places the parser first.
        assert!(map.get(KMS_ENCRYPTION_PLUGIN_CODE) > map.get(SQL_PARSER_PLUGIN_CODE));
    }

    #[cfg(feature = "iam")]
    #[test]
    fn test_weight_lookup_iam() {
        let map = PluginWeightMap::new();
        assert_eq!(map.get(ConnectionPlugin::IAM_CODE), Some(1800));
    }

    #[cfg(feature = "aws-secrets-manager")]
    #[test]
    fn test_weight_lookup_aws_secrets_manager() {
        let map = PluginWeightMap::new();
        assert_eq!(
            map.get(ConnectionPlugin::AWS_SECRETS_MANAGER_CODE),
            Some(1900)
        );
    }
}
