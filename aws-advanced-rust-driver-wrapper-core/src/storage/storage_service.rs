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

use crate::allowed_blocked_hosts::AllowedAndBlockedHosts;
use crate::events::{DataClass, EventPublisher};
use crate::host_list_provider::cluster_topology_monitor::ClusterTopology;
use crate::monitoring::blue_green::BlueGreenStatusProvider;

// These imports will be needed as item types are implemented and the
// `define_cache_ops!` macro invocations are uncommented.
#[allow(unused_imports)]
use crate::events::{DataAccessEvent, Event};
#[cfg(feature = "aws-secrets-manager")]
use crate::plugins::secrets_manager::Secret;
use crate::plugins::token_info::TokenInfo;
#[allow(unused_imports)]
use crate::storage::CacheMap;
#[allow(unused_imports)]
use crate::storage::SlidingExpirationCache;
#[allow(unused_imports)]
use paste::paste;
#[allow(unused_imports)]
use std::time::Duration;
// ─── Diagnostic snapshot ────────────────────────────────────────────────────

/// A diagnostic snapshot: list of (item_class, key, debug_string) entries.
/// Values are rendered to their `Debug` representation at snapshot time.
pub type StateSnapshot = Vec<(DataClass, String, String)>;

// ─── Accessor macros ────────────────────────────────────────────────────────

/// Generates typed accessor methods for a `CacheMap`-backed field.
///
/// Produces: `get_<name>`, `set_<name>`, `remove_<name>`, `clear_<name>`, `size_<name>`.
#[allow(unused_macros)]
macro_rules! define_cache_ops {
    (map: $name:ident, $type:ty, $class:expr) => {
        paste! {
            pub fn [<get_ $name>](&self, key: &str, register_data_access: bool) -> Option<$type> {
                let value = self.$name.get(&key.to_owned())?;
                if register_data_access {
                    self.publisher.publish(DataAccessEvent::new($class, key));
                }
                Some(value)
            }

            pub fn [<set_ $name>](&self, key: String, value: $type, ttl: Duration) {
                self.$name.put(key, value, ttl);
            }

            pub fn [<remove_ $name>](&self, key: &str) {
                self.$name.remove(&key.to_owned());
            }

            pub fn [<clear_ $name>](&self) {
                self.$name.clear();
            }

            pub fn [<size_ $name>](&self) -> usize {
                self.$name.size()
            }
        }
    };
    (sliding: $name:ident, $type:ty, $class:expr) => {
        paste! {
            pub fn [<get_ $name>](&self, key: &str, sliding_ttl: Duration, register_data_access: bool) -> Option<$type> {
                let value = self.$name.get(&key.to_owned(), sliding_ttl)?;
                if register_data_access {
                    self.publisher.publish(DataAccessEvent::new($class, key));
                }
                Some(value)
            }

            pub fn [<set_ $name>](&self, key: String, value: $type, ttl: Duration) {
                self.$name.put(key, value, ttl);
            }

            pub fn [<remove_ $name>](&self, key: &str) {
                self.$name.remove(&key.to_owned());
            }

            pub fn [<clear_ $name>](&self) {
                self.$name.clear();
            }

            pub fn [<size_ $name>](&self) -> usize {
                self.$name.size()
            }
        }
    };
}

fn mask_token_cache_key(key: &str) -> String {
    const KEPT_SAML_SEGMENTS: usize = 4; // plugin, region, host, port
    const SAML_PLUGIN_CODES: [&str; 2] = [
        crate::plugins::connection_plugin::ConnectionPlugin::FEDERATED_AUTH_CODE,
        crate::plugins::connection_plugin::ConnectionPlugin::OKTA_CODE,
    ];

    if SAML_PLUGIN_CODES
        .iter()
        .any(|code| key.starts_with(&format!("{code}|")))
    {
        let kept: Vec<&str> = key.split('|').take(KEPT_SAML_SEGMENTS).collect();
        return format!("{}|***", kept.join("|"));
    }

    // The IAM plugin's format: host:port then the identity.
    match key.split_once('/') {
        Some((target, _)) if !target.contains('|') => format!("{target}/***"),
        _ => "***".to_string(),
    }
}

/// Render a diagnostic string for a cached [`Secret`] with the username and
/// password redacted. The credentials themselves must never appear in a
/// snapshot, so both fields are replaced with `***`; only the non-sensitive
/// expiration is shown for diagnostics.
#[cfg(feature = "aws-secrets-manager")]
fn mask_secret(secret: &Secret) -> String {
    format!(
        "Secret {{ username: ***, password: ***, expiration: {:?} }}",
        secret.expiration()
    )
}

// ─── StorageService ─────────────────────────────────────────────────────────

/// Typed key-value cache with TTL, shared across connections.
///
/// Each item class has its own cache field. Access is through generated
/// per-type methods (`get_topology`, `set_topology`, etc.) which handle
/// event publishing for data access tracking.
pub struct StorageService {
    cluster_topology: CacheMap<String, ClusterTopology>,
    allowed_and_blocked_hosts: CacheMap<String, AllowedAndBlockedHosts>,
    token_info: CacheMap<String, TokenInfo>,
    blue_green_providers: parking_lot::Mutex<
        std::collections::HashMap<String, std::sync::Arc<BlueGreenStatusProvider>>,
    >,
    #[cfg(feature = "aws-secrets-manager")]
    secrets: CacheMap<String, Secret>,
    // limitless_routers: SlidingExpirationCache<String, LimitlessRouters>,
    // response_times: SlidingExpirationCache<String, ResponseTimeHolder>,
    #[allow(dead_code)]
    publisher: EventPublisher,
}

impl StorageService {
    pub fn new(publisher: EventPublisher) -> Self {
        Self {
            cluster_topology: CacheMap::new(),
            allowed_and_blocked_hosts: CacheMap::new(),
            token_info: CacheMap::new(),
            blue_green_providers: parking_lot::Mutex::new(std::collections::HashMap::new()),
            #[cfg(feature = "aws-secrets-manager")]
            secrets: CacheMap::new(),
            // limitless_routers: SlidingExpirationCache::new(),
            // response_times: SlidingExpirationCache::new(),
            publisher,
        }
    }

    define_cache_ops!(map: cluster_topology, ClusterTopology, DataClass::ClusterTopology);
    define_cache_ops!(map: allowed_and_blocked_hosts, AllowedAndBlockedHosts, DataClass::AllowedAndBlockedHosts);
    // Blue/Green routing status is deliberately not a cache class. The plugin must
    // observe both the status and the fact that it changed, so the provider
    // publishes it on a watch channel where the value and its change notification
    // are one primitive. A TTL cache cannot serve as that notification channel,
    // because reads return clones with no identity to wait on.
    #[cfg(feature = "aws-secrets-manager")]
    define_cache_ops!(map: secrets, Secret, DataClass::Secret);
    define_cache_ops!(map: token_info, TokenInfo, DataClass::TokenInfo);
    // define_cache_ops!(map: blue_green_status, BlueGreenStatus, DataClass::BlueGreenStatus);
    // define_cache_ops!(sliding: limitless_routers, LimitlessRouters, DataClass::LimitlessRouters);
    // define_cache_ops!(sliding: response_times, ResponseTimeHolder, DataClass::ResponseTimeHolder);

    /// Get or create a BlueGreenStatusProvider for the given bgd_id.
    pub fn get_or_create_blue_green_provider(
        &self,
        bgd_id: &str,
        create: impl FnOnce() -> std::sync::Arc<BlueGreenStatusProvider>,
    ) -> std::sync::Arc<BlueGreenStatusProvider> {
        let mut map = self.blue_green_providers.lock();
        map.entry(bgd_id.to_string()).or_insert_with(create).clone()
    }

    /// Get an existing BlueGreenStatusProvider by bgd_id.
    pub fn get_blue_green_provider(
        &self,
        bgd_id: &str,
    ) -> Option<std::sync::Arc<BlueGreenStatusProvider>> {
        self.blue_green_providers.lock().get(bgd_id).cloned()
    }

    /// Remove all items from all classes.
    pub fn clear_all(&self) {
        self.cluster_topology.clear();
        self.allowed_and_blocked_hosts.clear();
        self.blue_green_providers.lock().clear();
        #[cfg(feature = "aws-secrets-manager")]
        self.secrets.clear();
        self.token_info.clear();
        // self.blue_green_status.clear();
        // self.limitless_routers.clear();
        // self.response_times.clear();
    }

    /// Return a diagnostic snapshot of all cached entries across all classes.
    /// Cached authentication tokens are masked.
    /// Values are rendered to their `Debug` string representation.
    pub fn snapshot_state(&self) -> StateSnapshot {
        // Will be populated as item types are implemented:
        // for (key, value) in self.cluster_topology.get_entries() {
        //     state.push((DataClass::ClusterTopology, key, format!("{:?}", value)));
        // }
        // ...
        let mut state = Vec::new();

        for (key, value) in self.cluster_topology.get_entries() {
            state.push((DataClass::ClusterTopology, key, format!("{:?}", value)));
        }

        for (key, value) in self.allowed_and_blocked_hosts.get_entries() {
            state.push((
                DataClass::AllowedAndBlockedHosts,
                key,
                format!("{:?}", value),
            ));
        }

        for (key, value) in self.token_info.get_entries() {
            state.push((
                DataClass::TokenInfo,
                mask_token_cache_key(&key),
                format!("{:?}", value),
            ));
        }

        #[cfg(feature = "aws-secrets-manager")]
        for (key, value) in self.secrets.get_entries() {
            state.push((DataClass::Secret, key, mask_secret(&value)));
        }

        for (bgd_id, provider) in self.blue_green_providers.lock().iter() {
            let status = provider.status_receiver().borrow().clone();
            state.push((
                DataClass::BlueGreenStatus,
                bgd_id.clone(),
                format!("{status:?}"),
            ));
        }

        state
    }
}

impl Default for StorageService {
    fn default() -> Self {
        Self::new(EventPublisher::new())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core_services_container::CoreServicesContainer;
    use crate::database_dialect::DatabaseDialect;
    use crate::host_info::HostSpecBuilder;
    use crate::monitoring::blue_green::get_or_create_provider;
    use crate::monitoring::blue_green::tests::{noop_connect_fn, noop_monitoring_connect_fn};
    use crate::properties::Properties;
    use jiff::{Span, Timestamp};
    use rstest::*;
    use std::sync::Arc;
    use std::time::Duration;

    fn register_provider(storage: &StorageService, bgd_id: &str) {
        let initial_host = HostSpecBuilder::new()
            .host("bg.cluster-cx422ywmsto6.us-east-2.rds.amazonaws.com")
            .port(5432)
            .build()
            .unwrap();

        get_or_create_provider(
            storage,
            bgd_id,
            initial_host,
            Properties::new(),
            noop_connect_fn(),
            noop_monitoring_connect_fn(),
            DatabaseDialect::Unknown,
            Arc::new(CoreServicesContainer::new()),
        );
    }

    fn blue_green_entries(storage: &StorageService) -> Vec<(String, String)> {
        storage
            .snapshot_state()
            .into_iter()
            .filter(|(class, _, _)| *class == DataClass::BlueGreenStatus)
            .map(|(_, key, value)| (key, value))
            .collect()
    }

    // Blue/Green routing status is not a cache class, so `snapshot_state` has to reach
    // for it explicitly. Nothing in the type system ties the two together, which is
    // what this asserts.
    #[tokio::test]
    async fn snapshot_state_reports_registered_blue_green_providers() {
        let storage = StorageService::default();
        register_provider(&storage, "bgd-1");

        let entries = blue_green_entries(&storage);
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].0, "bgd-1");
    }

    // A provider that exists but has not published yet is the interesting case: the
    // monitors are up and no status has landed. That must still produce an entry.
    #[tokio::test]
    async fn snapshot_state_reports_a_provider_that_has_not_published() {
        let storage = StorageService::default();
        register_provider(&storage, "bgd-1");

        let entries = blue_green_entries(&storage);
        assert_eq!(entries[0].1, "None");
    }

    #[tokio::test]
    async fn snapshot_state_keys_each_provider_by_its_bgd_id() {
        let storage = StorageService::default();
        register_provider(&storage, "bgd-1");
        register_provider(&storage, "bgd-2");

        let mut keys: Vec<String> = blue_green_entries(&storage)
            .into_iter()
            .map(|(key, _)| key)
            .collect();
        keys.sort();
        assert_eq!(keys, vec!["bgd-1", "bgd-2"]);
    }

    #[tokio::test]
    async fn snapshot_state_omits_blue_green_when_no_provider_is_registered() {
        let storage = StorageService::default();
        assert!(blue_green_entries(&storage).is_empty());
    }

    #[tokio::test]
    async fn clear_all_removes_providers_from_the_snapshot() {
        let storage = StorageService::default();
        register_provider(&storage, "bgd-1");
        assert_eq!(blue_green_entries(&storage).len(), 1);

        storage.clear_all();
        assert!(blue_green_entries(&storage).is_empty());
    }

    /// A SAML cache key: plugin code, then length-prefixed segments. Everything
    /// after the port identifies the federated principal.
    const SAML_KEY: &str = "federatedAuth|S9:us-east-1|S41:db.cluster-abc.us-east-1.rds.amazonaws.com\
         |S4:5432|S7:dbadmin|S20:idp.example.com|S24:federated@example.com|N|N|S4:adfs";

    /// The IAM plugin's format, `host:port/username/region`.
    const IAM_KEY: &str = "db.us-east-1.rds.amazonaws.com:5432/dbadmin/us-east-1";

    // ─── mask_token_cache_key ───────────────────────────────────────────────

    /// The target is kept because it is the diagnostic; the principal is not.
    #[rstest]
    fn a_saml_key_keeps_the_target_and_drops_the_principal() {
        let masked = mask_token_cache_key(SAML_KEY);
        assert_eq!(
            masked,
            "federatedAuth|S9:us-east-1|S41:db.cluster-abc.us-east-1.rds.amazonaws.com|S4:5432|***"
        );
        assert!(!masked.contains("dbadmin"), "{masked}");
        assert!(!masked.contains("federated@example.com"), "{masked}");
        assert!(!masked.contains("idp.example.com"), "{masked}");
    }

    #[rstest]
    fn an_okta_key_is_masked_too() {
        let masked = mask_token_cache_key("okta|S9:us-east-1|S3:h|S4:3306|S7:dbadmin|S6:0oa123");
        assert_eq!(masked, "okta|S9:us-east-1|S3:h|S4:3306|***");
        assert!(!masked.contains("0oa123"), "{masked}");
    }

    /// The IAM branch: `host:port` is the target, the rest is the identity.
    #[rstest]
    fn an_iam_key_keeps_the_target_and_drops_the_identity() {
        let masked = mask_token_cache_key(IAM_KEY);
        assert_eq!(masked, "db.us-east-1.rds.amazonaws.com:5432/***");
        assert!(!masked.contains("dbadmin"), "{masked}");
    }

    /// A SAML key contains `/` inside a host segment, so it must be matched on its
    /// plugin-code prefix before the IAM `split_once('/')` branch is reached — or the
    /// principal would survive in the "target".
    #[rstest]
    fn a_saml_key_with_a_slash_does_not_take_the_iam_branch() {
        let key = "federatedAuth|S9:us-east-1|S5:h/x/y|S4:5432|S7:dbadmin";
        let masked = mask_token_cache_key(key);
        assert!(!masked.contains("dbadmin"), "{masked}");
        assert!(masked.ends_with("|***"), "{masked}");
    }

    /// Anything the two known shapes do not cover is dropped whole. Failing closed
    /// is the point: an unrecognised key may be entirely identity.
    #[rstest]
    #[case::no_delimiter("opaque-key")]
    #[case::empty("")]
    #[case::pipes_but_unknown_plugin("someOtherPlugin|a|b|c|d")]
    #[case::pipe_before_slash("a|b/c")]
    fn an_unrecognised_key_is_dropped_whole(#[case] key: &str) {
        assert_eq!(mask_token_cache_key(key), "***");
    }

    /// A SAML key shorter than the kept prefix must not gain segments or panic.
    #[rstest]
    #[case::code_only("federatedAuth|")]
    #[case::two("federatedAuth|S9:us-east-1")]
    fn a_short_saml_key_is_handled(#[case] key: &str) {
        let masked = mask_token_cache_key(key);
        assert!(masked.ends_with("|***"), "{masked}");
    }

    // ─── snapshot_state, the only caller ────────────────────────────────────

    /// `snapshot_state` is the production path the masking exists for, so it is
    /// asserted end to end: neither the key's principal nor the token value may
    /// appear in a diagnostic snapshot.
    #[rstest]
    fn snapshot_state_masks_both_the_key_and_the_token() {
        let storage = StorageService::default();
        storage.set_token_info(
            SAML_KEY.to_string(),
            TokenInfo::new(
                "super-secret-token-value",
                Timestamp::now()
                    .checked_add(Span::new().seconds(870))
                    .unwrap(),
            ),
            Duration::from_secs(870),
        );

        let snapshot = storage.snapshot_state();
        let entry = snapshot
            .iter()
            .find(|(class, _, _)| *class == DataClass::TokenInfo)
            .expect("the token entry should be in the snapshot");

        assert!(!entry.1.contains("dbadmin"), "key leaked: {}", entry.1);
        assert!(
            !entry.1.contains("federated@example.com"),
            "key leaked: {}",
            entry.1
        );
        assert!(
            !entry.2.contains("super-secret-token-value"),
            "token leaked: {}",
            entry.2
        );
        assert!(
            entry
                .1
                .contains("db.cluster-abc.us-east-1.rds.amazonaws.com"),
            "the target should survive for diagnostics: {}",
            entry.1
        );
    }

    #[rstest]
    fn snapshot_state_is_empty_when_nothing_is_cached() {
        assert!(StorageService::default().snapshot_state().is_empty());
    }

    // ─── snapshot_state: secrets masking ────────────────────────────────────

    /// A cached secret must appear in the snapshot for diagnostics, but its
    /// username and password must be redacted — mirroring how the token value is
    /// masked. The non-sensitive key and expiration are allowed to show.
    #[cfg(feature = "aws-secrets-manager")]
    #[rstest]
    fn snapshot_state_masks_the_secret_username_and_password() {
        use crate::plugins::secrets_manager::Secret;

        let storage = StorageService::default();
        storage.set_secrets(
            "my-secret/us-east-1".to_string(),
            Secret::new(
                "secret-admin",
                "super-secret-password",
                Timestamp::now()
                    .checked_add(Span::new().seconds(870))
                    .unwrap(),
            ),
            Duration::from_secs(870),
        );

        let snapshot = storage.snapshot_state();
        let entry = snapshot
            .iter()
            .find(|(class, _, _)| *class == DataClass::Secret)
            .expect("the secret entry should be in the snapshot");

        assert!(
            !entry.2.contains("secret-admin"),
            "username leaked: {}",
            entry.2
        );
        assert!(
            !entry.2.contains("super-secret-password"),
            "password leaked: {}",
            entry.2
        );
        // The (non-sensitive) cache key survives for diagnostics.
        assert_eq!(entry.1, "my-secret/us-east-1");
    }
}
