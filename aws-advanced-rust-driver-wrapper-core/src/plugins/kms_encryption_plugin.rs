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

//! Client-side column encryption plugin.
//!
//! Consumes the SQL analysis produced by the SQL parser plugin and encrypts the
//! bound parameters of a write before the statement reaches the database. It
//! must run after the SQL parser so the analysis it reads is already in the
//! shared [`SqlContext`](crate::parser::SqlContext); the chain builder enforces
//! that ordering and this plugin keeps a backstop that refuses to run a SQL
//! statement whose analysis is absent.
//!
//! The write-side encryption is layered on top in a later change; for now
//! `execute` initializes once and passes through after the backstop.

use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, Ordering};

use async_trait::async_trait;

use crate::connection_props::ConnectionStringParser;
use crate::db_method;
use crate::db_method::DBMethod;
use crate::driver_dialect::DriverDialect;
use crate::encryption::config::EncryptionConfig;
use crate::errors::plugin_error::PluginError;
use crate::pipeline_context::PipelineContext;
use crate::plugins::connection_plugin::{AnyResult, ExecuteFunc};
use crate::plugins::connection_plugin_trait::ConnectionPlugin;
use crate::plugins::sql_parser_plugin::SQL_PARSER_PLUGIN_CODE;

/// Plugin code used in `wrapperPlugins` to enable client-side column encryption.
pub const KMS_ENCRYPTION_PLUGIN_CODE: &str = "kmsEncryption";

/// Consumer plugin that encrypts write parameters using the shared SQL analysis.
///
/// Subscribes to every method so it observes each statement, and reads the
/// analysis the SQL parser recorded in the pipeline `SqlContext`. One-time
/// initialization is tracked with an atomic so the first statement triggers it
/// and later statements skip it. The plugin chain is built per connection, so a
/// plugin instance is per connection.
pub struct KmsEncryptionPlugin {
    subscribed_methods: HashSet<&'static str>,
    config: EncryptionConfig,
    initialized: AtomicBool,
}

impl KmsEncryptionPlugin {
    /// A plugin for the given resolved encryption configuration.
    pub fn new(config: EncryptionConfig) -> Self {
        Self {
            subscribed_methods: HashSet::from([db_method::ALL]),
            config,
            initialized: AtomicBool::new(false),
        }
    }

    /// Run one-time setup on the first statement and skip it thereafter.
    ///
    /// The atomic is flipped exactly once; the first caller to win the exchange
    /// performs the setup. Schema validation and metadata loading are wired when
    /// the plugin owns its services, so for now the first call only flips the
    /// flag and never fails.
    fn ensure_initialized<D, P>(&self, _ctx: &PipelineContext<'_, D, P>) -> Result<(), PluginError>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        if self
            .initialized
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            // First statement on this connection: schema validation and metadata
            // load are added when the plugin owns its services.
        }
        Ok(())
    }
}

/// Whether `execute` must refuse the statement because its SQL analysis is
/// missing. A statement carrying SQL needs the parser's analysis ahead of it; a
/// parser that ran always records `statement_types`, so its absence is the
/// signal that the parser never ran. A call with no SQL needs no analysis.
fn needs_analysis_backstop(sql: Option<&str>, analysis_present: bool) -> bool {
    sql.is_some() && !analysis_present
}

/// The error returned when a statement reaches this plugin without the SQL
/// parser's analysis ahead of it. Names both plugin codes so the misconfiguration
/// is actionable.
fn missing_analysis_error() -> PluginError {
    PluginError::configuration(format!(
        "{KMS_ENCRYPTION_PLUGIN_CODE} requires {SQL_PARSER_PLUGIN_CODE} ahead of it in the plugin \
         chain, but the statement carried no SQL analysis"
    ))
}

/// The config is identity for comparison via its stable scalar fields; the
/// atomic is runtime state and the subscription is fixed, so compare the region,
/// metadata schema, and flags that distinguish one configuration from another.
impl PartialEq for KmsEncryptionPlugin {
    fn eq(&self, other: &Self) -> bool {
        self.subscribed_methods == other.subscribed_methods
            && self.config.kms_region == other.config.kms_region
            && self.config.encryption_metadata_schema == other.config.encryption_metadata_schema
            && self.config.auto_create_schema == other.config.auto_create_schema
            && self.config.metadata_cache_enabled == other.config.metadata_cache_enabled
            && self.config.data_key_cache_enabled == other.config.data_key_cache_enabled
            && self.config.audit_logging_enabled == other.config.audit_logging_enabled
            && self.config.write_mapping == other.config.write_mapping
            && self.config.return_unverified_data == other.config.return_unverified_data
    }
}

impl Eq for KmsEncryptionPlugin {}

impl std::fmt::Debug for KmsEncryptionPlugin {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KmsEncryptionPlugin")
            .field("subscribed_methods", &self.subscribed_methods)
            .field("initialized", &self.initialized.load(Ordering::Acquire))
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl ConnectionPlugin for KmsEncryptionPlugin {
    fn subscribed_methods(&self) -> &HashSet<&'static str> {
        &self.subscribed_methods
    }

    /// Initialize once, refuse a SQL statement whose analysis is missing, then
    /// pass through. The write-side encryption is layered on in a later change.
    async fn execute<'a, D, P>(
        &'a self,
        wrapper: D::Wrapper,
        _method: &DBMethod,
        ctx: &PipelineContext<'_, D, P>,
        execute_func: ExecuteFunc<'a, D>,
    ) -> (D::Wrapper, Result<AnyResult, PluginError>)
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
        D::Wrapper: 'a,
    {
        if let Err(e) = self.ensure_initialized(ctx) {
            return (wrapper, Err(e));
        }

        let analysis_present = ctx.sql_context().statement_types.is_some();
        if needs_analysis_backstop(ctx.sql, analysis_present) {
            return (wrapper, Err(missing_analysis_error()));
        }

        execute_func(wrapper).await
    }
}

#[cfg(all(test, feature = "kms"))]
mod tests {
    use super::*;
    use crate::properties::Properties;

    /// A placeholder config built from empty properties with a fixed region, so
    /// tests exercise the plugin without touching process environment.
    fn test_config() -> EncryptionConfig {
        EncryptionConfig::from_properties(&Properties::new(), |_| Some("us-east-1".to_string()))
            .expect("placeholder config builds")
    }

    #[test]
    fn subscribes_to_all_methods() {
        let plugin = KmsEncryptionPlugin::new(test_config());
        assert!(plugin.subscribed_methods().contains(db_method::ALL));
    }

    #[test]
    fn plugin_code_is_kms_encryption() {
        assert_eq!(KMS_ENCRYPTION_PLUGIN_CODE, "kmsEncryption");
    }

    #[test]
    fn plugins_with_the_same_config_are_equal() {
        let a = KmsEncryptionPlugin::new(test_config());
        let b = KmsEncryptionPlugin::new(test_config());
        assert_eq!(a, b);
    }

    #[test]
    fn the_atomic_is_not_part_of_identity() {
        let a = KmsEncryptionPlugin::new(test_config());
        let b = KmsEncryptionPlugin::new(test_config());
        a.initialized.store(true, Ordering::Release);
        assert_eq!(a, b);
    }

    #[test]
    fn plugins_with_different_regions_differ() {
        let a = KmsEncryptionPlugin::new(test_config());
        let other = EncryptionConfig::from_properties(&Properties::new(), |_| {
            Some("eu-west-1".to_string())
        })
        .expect("config builds");
        let b = KmsEncryptionPlugin::new(other);
        assert_ne!(a, b);
    }

    #[test]
    fn debug_omits_the_config() {
        let plugin = KmsEncryptionPlugin::new(test_config());
        let rendered = format!("{plugin:?}");
        assert!(rendered.contains("KmsEncryptionPlugin"));
        assert!(rendered.contains("subscribed_methods"));
        assert!(rendered.contains("initialized"));
        // The region is config state and must not leak into the debug output.
        assert!(!rendered.contains("us-east-1"));
    }

    #[rstest::rstest]
    // A statement with SQL and no analysis must be refused.
    #[case::sql_without_analysis(Some("SELECT 1"), false, true)]
    // A statement with SQL and analysis present passes through.
    #[case::sql_with_analysis(Some("SELECT 1"), true, false)]
    // A call with no SQL needs no analysis.
    #[case::no_sql(None, false, false)]
    #[case::no_sql_with_analysis(None, true, false)]
    fn backstop_decision(
        #[case] sql: Option<&str>,
        #[case] analysis_present: bool,
        #[case] expected: bool,
    ) {
        assert_eq!(needs_analysis_backstop(sql, analysis_present), expected);
    }

    #[test]
    fn missing_analysis_error_names_both_codes() {
        let message = missing_analysis_error().to_string();
        assert!(message.contains(KMS_ENCRYPTION_PLUGIN_CODE));
        assert!(message.contains(SQL_PARSER_PLUGIN_CODE));
    }
}
