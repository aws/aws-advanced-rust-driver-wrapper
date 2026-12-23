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

//! Plugin chain builder — resolves plugin codes to plugin instances and sorts by weight.
//!
//! Reads `wrapper_plugins` from Properties, resolves plugin codes to factories
//! via the [`PluginRegistry`], optionally sorts by
//! weight using [`PluginWeightMap`], and always appends [`DefaultConnectionPlugin`] as
//! the terminal plugin.

use crate::errors::Error;
use crate::plugins::connection_plugin::ConnectionPlugin;
use crate::plugins::default_connection_plugin::DefaultConnectionPlugin;
use crate::plugins::plugin_registry::PluginRegistry;
use crate::plugins::plugin_weight_map::PluginWeightMap;
use crate::properties::Properties;
use crate::property_definition;

/// Owns the [`PluginRegistry`] and [`PluginWeightMap`], removing the need to pass
/// the registry as a parameter through the call chain.
#[derive(Default)]
pub(crate) struct ConnectionPluginChainBuilder {
    registry: PluginRegistry,
    weight_map: PluginWeightMap,
}

impl ConnectionPluginChainBuilder {
    /// Default plugin codes used when `wrapper_plugins` is not specified.
    pub const DEFAULT_PLUGINS: &'static str = "initial_connection,failover";

    /// Create a new chain builder with the default registry and weight map.
    pub fn new() -> Self {
        Self {
            registry: PluginRegistry::new(),
            weight_map: PluginWeightMap::new(),
        }
    }

    /// Build the plugin chain from configuration.
    ///
    /// Reads plugin codes from properties, optionally sorts by weight, resolves
    /// each code against the registry, instantiates plugins, and appends
    /// `DefaultConnectionPlugin` as the terminal element.
    ///
    /// Plugins receive only the target driver's network-bound method names at
    /// construction, so their subscription is complete from the start. All
    /// services are available at call time through `PipelineContext`.
    pub fn get_plugins(
        &self,
        props: &Properties,
        network_bound_methods: &[&'static str],
    ) -> Result<Vec<ConnectionPlugin>, Error> {
        let mut codes = Self::get_plugin_codes(props);
        Self::reject_conflicting_codes(&codes)?;

        if property_definition::AUTO_SORT_PLUGIN_ORDER.get_bool(props) {
            codes = self.sort_plugin_codes(codes);
        }

        let mut plugins: Vec<ConnectionPlugin> = Vec::with_capacity(codes.len() + 1);

        for code in &codes {
            let factory = self.registry.get(code).ok_or_else(|| {
                // Sorted because the registry is a HashMap, whose key order varies
                // between runs.
                let mut valid = self.registry.codes();
                valid.sort_unstable();
                format!(
                    "Unknown plugin code \"{}\". Valid codes: {}",
                    code,
                    valid.join(", ")
                )
            })?;

            let plugin = factory(network_bound_methods)
                .map_err(|e| format!("Failed to create plugin \"{}\": {}", code, e))?;

            plugins.push(plugin);
        }

        plugins.push(ConnectionPlugin::DefaultConnectionPlugin(
            DefaultConnectionPlugin::new(),
        ));

        enforce_plugin_ordering(&plugins)?;

        Ok(plugins)
    }

    /// Reject combinations of plugins that cannot work together.
    ///
    /// The two failover plugins are mutually exclusive: both subscribe to every
    /// method and both react to a connection failure, so a chain holding both
    /// would have two plugins racing to replace the same connection.
    fn reject_conflicting_codes(codes: &[String]) -> Result<(), Error> {
        let has = |code: &str| codes.iter().any(|c| c == code);

        if has(ConnectionPlugin::FAILOVER_CODE) && has(ConnectionPlugin::GDB_FAILOVER_CODE) {
            return Err(Error::configuration(format!(
                "The '{}' and '{}' plugins cannot be used together: both react to a connection \
                 failure, so they would compete to replace the connection. Use '{}' for an \
                 Aurora Global Database and '{}' for a single-region cluster.",
                ConnectionPlugin::FAILOVER_CODE,
                ConnectionPlugin::GDB_FAILOVER_CODE,
                ConnectionPlugin::GDB_FAILOVER_CODE,
                ConnectionPlugin::FAILOVER_CODE,
            )));
        }

        Ok(())
    }

    /// Parse plugin codes from the `wrapper_plugins` property.
    ///
    /// - If the property is **not set**, falls back to [`DEFAULT_PLUGINS`].
    /// - If the property is set to an **empty string** (or whitespace only),
    ///   returns an empty list — meaning no plugins will be loaded (only
    ///   `DefaultConnectionPlugin` is appended by the caller).
    /// - Otherwise, splits by comma and trims each code.
    pub(crate) fn get_plugin_codes(props: &Properties) -> Vec<String> {
        let raw = props.get(property_definition::PLUGINS.name);

        match raw {
            None => {
                // Property not set → use default plugins
                Self::DEFAULT_PLUGINS
                    .split(',')
                    .map(|s| s.trim().to_string())
                    .collect()
            }
            Some(s) if s.trim().is_empty() => {
                // Explicitly set to empty → no plugins
                Vec::new()
            }
            Some(s) => {
                // Explicit plugin list
                s.split(',').map(|s| s.trim().to_string()).collect()
            }
        }
    }

    /// Sort plugin codes by weight (stable sort, ascending).
    pub(crate) fn sort_plugin_codes(&self, codes: Vec<String>) -> Vec<String> {
        let mut last_weight: i32 = 0;
        let mut weighted: Vec<(String, i32)> = Vec::with_capacity(codes.len());

        for code in codes {
            let assigned = match self.weight_map.get(&code) {
                Some(w) => {
                    last_weight = w;
                    w
                }
                None => {
                    last_weight += 1;
                    last_weight
                }
            };
            weighted.push((code, assigned));
        }

        weighted.sort_by_key(|(_, w)| *w);
        weighted.into_iter().map(|(code, _)| code).collect()
    }

    /// Sort built plugin instances by weight (stable sort, ascending).
    pub(crate) fn sort_plugins(&self, plugins: Vec<ConnectionPlugin>) -> Vec<ConnectionPlugin> {
        let mut last_weight: i32 = 0;
        let mut weighted: Vec<(ConnectionPlugin, i32)> = Vec::with_capacity(plugins.len());

        for plugin in plugins {
            let assigned = match plugin
                .plugin_code()
                .and_then(|code| self.weight_map.get(code))
            {
                Some(w) => {
                    last_weight = w;
                    w
                }
                None => {
                    last_weight += 1;
                    last_weight
                }
            };
            weighted.push((plugin, assigned));
        }

        weighted.sort_by_key(|(_, w)| *w);
        weighted.into_iter().map(|(plugin, _)| plugin).collect()
    }
}

/// Verify that plugins which consume another plugin's output run after it.
///
/// Both the KMS encryption plugin and the auto read/write splitting plugin consume
/// the SQL parser's analysis (the `SqlContext`), so when the chain contains either
/// of them the parser must be present and positioned ahead of it. Auto-sort already
/// orders them this way via the weight map; this guards the cases where auto-sort is
/// off, the chain comes from a configuration profile, or the parser was never
/// configured. The parser is not added automatically — a misconfiguration fails with
/// a configuration error naming both plugin codes.
pub(crate) fn enforce_plugin_ordering(plugins: &[ConnectionPlugin]) -> Result<(), Error> {
    use crate::plugins::read_write_splitting::auto_rw_plugin::AUTO_READ_WRITE_SPLITTING_CODE;
    use crate::plugins::sql_parser_plugin::SQL_PARSER_PLUGIN_CODE;

    #[cfg(feature = "kms")]
    {
        use crate::plugins::kms_encryption::kms_encryption_plugin::KMS_ENCRYPTION_PLUGIN_CODE;
        require_ahead(plugins, KMS_ENCRYPTION_PLUGIN_CODE, SQL_PARSER_PLUGIN_CODE)?;
    }
    require_ahead(
        plugins,
        AUTO_READ_WRITE_SPLITTING_CODE,
        SQL_PARSER_PLUGIN_CODE,
    )?;
    Ok(())
}

/// Require that, if the `dependent` plugin is in the chain, the `dependency` plugin is
/// also present and ordered ahead of it. A chain without `dependent` always passes.
fn require_ahead(
    plugins: &[ConnectionPlugin],
    dependent: &str,
    dependency: &str,
) -> Result<(), Error> {
    let position = |code: &str| plugins.iter().position(|p| p.plugin_code() == Some(code));

    let Some(dependent_pos) = position(dependent) else {
        return Ok(());
    };

    match position(dependency) {
        Some(dependency_pos) if dependency_pos < dependent_pos => Ok(()),
        _ => Err(Error::configuration(format!(
            "{dependent} requires {dependency} to be present and ordered ahead of it in the \
             plugin chain"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_default_plugins_constant() {
        assert_eq!(
            ConnectionPluginChainBuilder::DEFAULT_PLUGINS,
            "initial_connection,failover"
        );
    }

    #[test]
    fn test_get_plugin_codes_uses_default_when_absent() {
        let props = Properties::new();
        let codes = ConnectionPluginChainBuilder::get_plugin_codes(&props);
        assert_eq!(codes, vec!["initial_connection", "failover"]);
    }

    #[test]
    fn test_get_plugin_codes_returns_empty_when_explicitly_empty() {
        let mut props = Properties::new();
        props.set("wrapper_plugins", "");
        let codes = ConnectionPluginChainBuilder::get_plugin_codes(&props);
        assert!(codes.is_empty(), "Empty string should mean no plugins");

        // Also test whitespace-only
        props.set("wrapper_plugins", "   ");
        let codes = ConnectionPluginChainBuilder::get_plugin_codes(&props);
        assert!(codes.is_empty(), "Whitespace-only should mean no plugins");
    }

    #[test]
    fn test_get_plugin_codes_splits_and_trims() {
        let mut props = Properties::new();
        props.set("wrapper_plugins", " failover , initial_connection ");
        let codes = ConnectionPluginChainBuilder::get_plugin_codes(&props);
        assert_eq!(codes, vec!["failover", "initial_connection"]);
    }

    #[test]
    fn test_sort_plugin_codes_ascending() {
        let codes = vec!["failover".to_string(), "initial_connection".to_string()];
        let builder = ConnectionPluginChainBuilder::new();
        let sorted = builder.sort_plugin_codes(codes);
        // initial_connection=500, failover=900 → initial_connection first
        assert_eq!(sorted, vec!["initial_connection", "failover"]);
    }

    #[test]
    fn test_sort_plugins_ascending() {
        use crate::plugins::failover::failover_plugin::FailoverPlugin;
        use crate::plugins::initial_connection_plugin::InitialConnectionPlugin;

        // failover=900, initial_connection=500 → initial_connection first after sort
        let plugins = vec![
            ConnectionPlugin::FailoverPlugin(FailoverPlugin::new()),
            ConnectionPlugin::InitialConnectionPlugin(InitialConnectionPlugin::new()),
        ];
        let builder = ConnectionPluginChainBuilder::new();
        let sorted = builder.sort_plugins(plugins);

        assert_eq!(sorted[0].plugin_code(), Some("initial_connection"));
        assert_eq!(sorted[1].plugin_code(), Some("failover"));
    }

    #[test]
    fn test_sort_preserves_order_for_unknown_codes() {
        let codes = vec![
            "failover".to_string(),
            "unknownA".to_string(),
            "unknownB".to_string(),
        ];
        let builder = ConnectionPluginChainBuilder::new();
        let sorted = builder.sort_plugin_codes(codes);
        // failover=900, unknownA=901, unknownB=902
        assert_eq!(sorted, vec!["failover", "unknownA", "unknownB"]);
    }

    #[test]
    fn test_get_plugins_returns_correct_chain_length() {
        let props = Properties::new();
        let builder = ConnectionPluginChainBuilder::new();

        let plugins = builder.get_plugins(&props, &[]).unwrap();

        // initial_connection + failover + DefaultConnectionPlugin = 3
        assert_eq!(plugins.len(), 3);
    }

    #[test]
    fn test_the_two_failover_plugins_cannot_be_combined() {
        // Both subscribe to every method and both react to a failure, so a chain
        // holding both would have two plugins replacing the same connection.
        let mut props = Properties::new();
        props.set(
            "wrapper_plugins",
            "initial_connection,failover,gdb_failover",
        );
        let builder = ConnectionPluginChainBuilder::new();

        let err = builder
            .get_plugins(&props, &[])
            .expect_err("the combination is rejected")
            .to_string();

        assert!(err.contains("failover"), "{err}");
        assert!(err.contains("gdb_failover"), "{err}");
    }

    #[test]
    fn test_either_failover_plugin_alone_is_accepted() {
        let builder = ConnectionPluginChainBuilder::new();

        for code in ["failover", "gdb_failover"] {
            let mut props = Properties::new();
            props.set("wrapper_plugins", format!("initial_connection,{code}"));
            assert!(builder.get_plugins(&props, &[]).is_ok(), "{code}");
        }
    }

    #[test]
    fn test_gdb_failover_sorts_after_single_region_failover() {
        // gdb_failover replaces failover rather than joining it, but its weight
        // still has to place it correctly relative to the rest of the chain.
        let codes = vec!["sql_parser".to_string(), "gdb_failover".to_string()];
        let builder = ConnectionPluginChainBuilder::new();

        // gdb_failover=1000, sql_parser=1050
        assert_eq!(
            builder.sort_plugin_codes(codes),
            vec!["gdb_failover", "sql_parser"]
        );
    }

    #[test]
    fn test_connection_lifetime_sorts_ahead_of_every_other_plugin() {
        let mut props = Properties::new();
        props.set(
            "wrapper_plugins",
            "initial_connection,bg,failover,sql_parser,connection_lifetime",
        );
        let builder = ConnectionPluginChainBuilder::new();

        let plugins = builder.get_plugins(&props, &[]).unwrap();

        assert!(matches!(
            plugins[0],
            ConnectionPlugin::ConnectionLifetimePlugin(_)
        ));
        assert!(matches!(
            plugins.last(),
            Some(ConnectionPlugin::DefaultConnectionPlugin(_))
        ));
    }

    #[test]
    fn test_get_plugins_unknown_code_returns_error() {
        let mut props = Properties::new();
        props.set("wrapper_plugins", "nonexistent");
        let builder = ConnectionPluginChainBuilder::new();

        let result = builder.get_plugins(&props, &[]);

        assert!(result.is_err());
        let err_msg = result.unwrap_err().to_string();
        assert!(
            err_msg.contains("Unknown plugin code"),
            "Error message was: {}",
            err_msg
        );
    }

    /// The listed codes must be the complete set, in a stable order, whatever
    /// features this build enables. Otherwise a correct code looks like a typo.
    #[test]
    fn test_unknown_code_lists_every_code_in_sorted_order() {
        let mut props = Properties::new();
        props.set("wrapper_plugins", "nonexistent");
        let builder = ConnectionPluginChainBuilder::new();

        let err_msg = builder
            .get_plugins(&props, &[])
            .expect_err("code is not registered")
            .to_string();
        let listed = err_msg
            .split("Valid codes: ")
            .nth(1)
            .expect("message lists the codes")
            .to_string();

        for code in [
            ConnectionPlugin::IAM_CODE,
            ConnectionPlugin::AWS_SECRETS_MANAGER_CODE,
            ConnectionPlugin::KMS_ENCRYPTION_CODE,
            ConnectionPlugin::FEDERATED_AUTH_CODE,
            ConnectionPlugin::OKTA_CODE,
        ] {
            assert!(listed.split(", ").any(|c| c == code), "{code}: {listed}");
        }

        let codes: Vec<&str> = listed.split(", ").collect();
        let mut sorted = codes.clone();
        sorted.sort_unstable();
        assert_eq!(codes, sorted, "{listed}");
    }

    /// A plugin whose Cargo feature is off must not look like a typo: the builder
    /// names the feature to enable instead of reporting an unknown code.
    #[cfg(not(feature = "iam"))]
    #[test]
    fn test_feature_gated_code_names_its_feature() {
        let mut props = Properties::new();
        props.set("wrapper_plugins", ConnectionPlugin::IAM_CODE);
        let builder = ConnectionPluginChainBuilder::new();

        let err_msg = builder
            .get_plugins(&props, &[])
            .expect_err("iam is not in this build")
            .to_string();

        assert!(!err_msg.contains("Unknown plugin code"), "{err_msg}");
        assert!(err_msg.contains("'iam' feature"), "{err_msg}");
    }

    #[test]
    fn test_sql_parser_plugin_included_and_ordered_before_terminal() {
        let mut props = Properties::new();
        // sql_parser (1050) sorts after failover (900); DefaultConnectionPlugin is
        // always appended last as the terminal.
        props.set("wrapper_plugins", "failover,sql_parser");
        let builder = ConnectionPluginChainBuilder::new();

        let plugins = builder.get_plugins(&props, &[]).unwrap();

        // failover, sql_parser, default
        assert_eq!(plugins.len(), 3);
        assert!(matches!(plugins[1], ConnectionPlugin::SqlParserPlugin(_)));
        // The producer must precede the terminal so its analysis is available to
        // any consumer between it and the terminal.
        assert!(matches!(
            plugins[2],
            ConnectionPlugin::DefaultConnectionPlugin(_)
        ));
    }

    #[test]
    fn test_auto_read_write_splitting_sorts_after_sql_parser_before_terminal() {
        let mut props = Properties::new();
        // Supplied out of weight order to prove the sort places them correctly:
        // sql_parser (1050) must precede auto_read_write_splitting (1150), which consumes
        // the SqlContext the parser produces; DefaultConnectionPlugin is appended last.
        props.set("wrapper_plugins", "auto_read_write_splitting,sql_parser");
        let builder = ConnectionPluginChainBuilder::new();

        let plugins = builder.get_plugins(&props, &[]).unwrap();

        // sql_parser, auto_read_write_splitting, default
        assert_eq!(plugins.len(), 3);
        assert!(matches!(plugins[0], ConnectionPlugin::SqlParserPlugin(_)));
        assert!(matches!(
            plugins[1],
            ConnectionPlugin::AutoReadWriteSplittingPlugin(_)
        ));
        assert!(matches!(
            plugins[2],
            ConnectionPlugin::DefaultConnectionPlugin(_)
        ));
    }

    #[test]
    fn test_get_plugins_auto_sort_disabled_preserves_order() {
        let mut props = Properties::new();
        props.set("wrapper_plugins", "failover,initial_connection");
        props.set("auto_sort_wrapper_plugin_order", "false");
        let builder = ConnectionPluginChainBuilder::new();

        let plugins = builder.get_plugins(&props, &[]).unwrap();

        // With auto-sort disabled, order should be: failover, initial_connection, default
        assert_eq!(plugins.len(), 3);
        let debug_str = format!("{:?}", plugins[0]);
        assert!(
            debug_str.contains("FailoverPlugin"),
            "First plugin should be FailoverPlugin, got: {}",
            debug_str
        );
        let debug_str = format!("{:?}", plugins[1]);
        assert!(
            debug_str.contains("InitialConnectionPlugin"),
            "Second plugin should be InitialConnectionPlugin, got: {}",
            debug_str
        );
    }

    mod rw_split_ordering {
        use super::*;
        use crate::plugins::read_write_splitting::auto_rw_plugin::AUTO_READ_WRITE_SPLITTING_CODE;
        use crate::plugins::sql_parser_plugin::SQL_PARSER_PLUGIN_CODE;

        fn error_message(result: Result<Vec<ConnectionPlugin>, Error>) -> String {
            let err = result.expect_err("chain build should fail");
            assert!(
                matches!(err, Error::Configuration(_)),
                "expected a configuration error, got: {err:?}"
            );
            err.to_string()
        }

        #[test]
        fn fails_when_sql_parser_is_absent() {
            let mut props = Properties::new();
            props.set("wrapper_plugins", "auto_read_write_splitting");
            let builder = ConnectionPluginChainBuilder::new();

            let message = error_message(builder.get_plugins(&props, &[]));
            assert!(
                message.contains(AUTO_READ_WRITE_SPLITTING_CODE),
                "{message}"
            );
            assert!(message.contains(SQL_PARSER_PLUGIN_CODE), "{message}");
        }

        #[test]
        fn fails_when_rw_split_is_ordered_before_sql_parser_with_auto_sort_off() {
            let mut props = Properties::new();
            props.set("wrapper_plugins", "auto_read_write_splitting,sql_parser");
            props.set("auto_sort_wrapper_plugin_order", "false");
            let builder = ConnectionPluginChainBuilder::new();

            let message = error_message(builder.get_plugins(&props, &[]));
            assert!(
                message.contains(AUTO_READ_WRITE_SPLITTING_CODE),
                "{message}"
            );
            assert!(message.contains(SQL_PARSER_PLUGIN_CODE), "{message}");
        }

        #[test]
        fn succeeds_when_sql_parser_is_ahead_with_auto_sort_off() {
            let mut props = Properties::new();
            props.set("wrapper_plugins", "sql_parser,auto_read_write_splitting");
            props.set("auto_sort_wrapper_plugin_order", "false");
            let builder = ConnectionPluginChainBuilder::new();

            let plugins = builder
                .get_plugins(&props, &[])
                .expect("chain builds with the parser ahead");
            assert!(matches!(plugins[0], ConnectionPlugin::SqlParserPlugin(_)));
            assert!(matches!(
                plugins[1],
                ConnectionPlugin::AutoReadWriteSplittingPlugin(_)
            ));
        }

        #[test]
        fn require_ahead_passes_when_the_dependent_is_absent() {
            let plugins = vec![ConnectionPlugin::DefaultConnectionPlugin(
                DefaultConnectionPlugin::new(),
            )];
            assert!(
                require_ahead(
                    &plugins,
                    AUTO_READ_WRITE_SPLITTING_CODE,
                    SQL_PARSER_PLUGIN_CODE
                )
                .is_ok()
            );
        }
    }

    #[cfg(feature = "kms")]
    mod kms_ordering {
        use super::*;
        use crate::plugins::kms_encryption::kms_encryption_plugin::KMS_ENCRYPTION_PLUGIN_CODE;
        use crate::plugins::sql_parser_plugin::SQL_PARSER_PLUGIN_CODE;

        fn error_message(result: Result<Vec<ConnectionPlugin>, Error>) -> String {
            let err = result.expect_err("chain build should fail");
            assert!(
                matches!(err, Error::Configuration(_)),
                "expected a configuration error, got: {err:?}"
            );
            err.to_string()
        }

        #[test]
        fn fails_when_sql_parser_is_absent() {
            let mut props = Properties::new();
            props.set("wrapper_plugins", "kms_encryption");
            let builder = ConnectionPluginChainBuilder::new();

            let message = error_message(builder.get_plugins(&props, &[]));
            assert!(message.contains(KMS_ENCRYPTION_PLUGIN_CODE));
            assert!(message.contains(SQL_PARSER_PLUGIN_CODE));
        }

        #[test]
        fn fails_when_kms_is_ordered_before_sql_parser_with_auto_sort_off() {
            let mut props = Properties::new();
            props.set("wrapper_plugins", "kms_encryption,sql_parser");
            props.set("auto_sort_wrapper_plugin_order", "false");
            let builder = ConnectionPluginChainBuilder::new();

            let message = error_message(builder.get_plugins(&props, &[]));
            assert!(message.contains(KMS_ENCRYPTION_PLUGIN_CODE));
            assert!(message.contains(SQL_PARSER_PLUGIN_CODE));
        }

        #[test]
        fn succeeds_when_sql_parser_is_ahead_with_auto_sort_off() {
            let mut props = Properties::new();
            props.set("wrapper_plugins", "sql_parser,kms_encryption");
            props.set("auto_sort_wrapper_plugin_order", "false");
            let builder = ConnectionPluginChainBuilder::new();

            let plugins = builder
                .get_plugins(&props, &[])
                .expect("chain builds with the parser ahead");
            let parser_pos = plugins
                .iter()
                .position(|p| p.plugin_code() == Some(SQL_PARSER_PLUGIN_CODE))
                .expect("parser present");
            let kms_pos = plugins
                .iter()
                .position(|p| p.plugin_code() == Some(KMS_ENCRYPTION_PLUGIN_CODE))
                .expect("kms present");
            assert!(parser_pos < kms_pos);
        }

        #[test]
        fn auto_sort_places_sql_parser_ahead_of_kms() {
            let mut props = Properties::new();
            // Declared KMS-first, but auto-sort (parser 1050 < kms 1100) reorders.
            props.set("wrapper_plugins", "kms_encryption,sql_parser");
            let builder = ConnectionPluginChainBuilder::new();

            let plugins = builder
                .get_plugins(&props, &[])
                .expect("auto-sort orders the parser ahead");
            let parser_pos = plugins
                .iter()
                .position(|p| p.plugin_code() == Some(SQL_PARSER_PLUGIN_CODE))
                .expect("parser present");
            let kms_pos = plugins
                .iter()
                .position(|p| p.plugin_code() == Some(KMS_ENCRYPTION_PLUGIN_CODE))
                .expect("kms present");
            assert!(parser_pos < kms_pos);
        }
    }
}
