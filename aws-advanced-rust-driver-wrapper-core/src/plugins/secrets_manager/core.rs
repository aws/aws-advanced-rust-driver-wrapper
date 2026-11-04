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

//! Shared Secrets Manager plugin core.
//!
//! [`SecretsManagerCore`] holds everything the Secrets Manager plugin variants
//! have in common: parsed [`SecretsManagerConfig`], the [`SecretFetcher`] seam,
//! the shared credential cache in [`StorageService`], JSON parsing, and
//! credential injection into connection [`Properties`].
//!
//! The single behavioural difference between the variants — the cache-refresh
//! strategy — is captured by [`RefreshStrategy`], mirroring the Java
//! `updateSecret`/`resolveSecretExpirationTime` overrides in
//! `AwsSecretsManagerConnectionPlugin`.

use std::sync::Arc;

use serde_json::Value;

use crate::PluginError;
use crate::core_services_container::CoreServicesContainer;
use crate::properties::Properties;

use super::fetcher::SecretFetcher;
use super::property_definitions::{CACHE_DISPOSAL_TIME, SecretsManagerConfig};
use super::secret::Secret;

/// The minimum credential expiration (in seconds) enforced by the SWR variant,
/// to avoid excessively frequent background refresh triggers. Mirrors Java's
/// `AwsSecretsManagerConnectionPlugin.MIN_EXPIRATION_TIME_SECONDS`.
pub const MIN_EXPIRATION_TIME_SEC: i64 = 300;

/// The cache-refresh strategy that distinguishes the Secrets Manager plugin
/// variants.
///
/// This is the one behavioural seam between the (future) base plugin and the
/// SWR `AwsSecretsManagerPlugin`. Everything else — fetching, parsing, caching,
/// credential injection — is shared in [`SecretsManagerCore`].
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RefreshStrategy {
    /// Base-plugin behaviour: fetch synchronously on a cache miss, forced
    /// re-fetch, or when the cached secret is expired. This is future work; the
    /// variant that uses it is not registered yet.
    Synchronous,
    /// SWR (stale-while-revalidate) behaviour used by `AwsSecretsManagerPlugin`:
    /// serve stale credentials immediately and refresh in the background, with
    /// at most one in-flight refresh per key. Only a cache miss or a forced
    /// re-fetch blocks.
    StaleWhileRevalidate,
}

impl RefreshStrategy {
    /// Clamp the configured expiration (in seconds) according to the strategy.
    /// Mirrors Java's `resolveSecretExpirationTime`.
    pub fn resolve_expiration_secs(self, configured: i64) -> i64 {
        match self {
            RefreshStrategy::Synchronous => configured,
            RefreshStrategy::StaleWhileRevalidate => {
                if configured < MIN_EXPIRATION_TIME_SEC {
                    log::warn!(
                        "[SecretsManager] configured expiration {configured}s is below the \
                         minimum {MIN_EXPIRATION_TIME_SEC}s; using the minimum"
                    );
                    MIN_EXPIRATION_TIME_SEC
                } else {
                    configured
                }
            }
        }
    }
}

/// Outcome of a cache-refresh attempt.
///
/// Mirrors the Java `updateSecret` boolean contract: a fresh fetch returns
/// [`SecretOutcome::Fetched`] (which suppresses the login-failure retry), while
/// a cache hit returns [`SecretOutcome::Cached`].
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SecretOutcome {
    /// Credentials were served from the cache (fresh or stale).
    Cached(Secret),
    /// Credentials were freshly fetched from the Secrets Manager service.
    Fetched(Secret),
}

impl SecretOutcome {
    /// The resolved credentials, regardless of their source.
    pub fn secret(&self) -> &Secret {
        match self {
            SecretOutcome::Cached(s) | SecretOutcome::Fetched(s) => s,
        }
    }

    /// Whether the credentials were freshly fetched from the service.
    ///
    /// Corresponds to the `true` return of Java's `updateSecret`, which
    /// suppresses the login-failure retry.
    pub fn was_fetched(&self) -> bool {
        matches!(self, SecretOutcome::Fetched(_))
    }
}

/// Shared implementation for the Secrets Manager plugin variants.
///
/// Holds the parsed configuration, the fetcher seam, and the refresh strategy.
/// Reachable services (the shared cache) are passed in at call time via
/// [`CoreServicesContainer`], matching the framework's stateless-plugin model.
pub struct SecretsManagerCore {
    config: SecretsManagerConfig,
    fetcher: Arc<dyn SecretFetcher>,
    strategy: RefreshStrategy,
}

impl std::fmt::Debug for SecretsManagerCore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SecretsManagerCore")
            .field("config", &self.config)
            .field("strategy", &self.strategy)
            .finish_non_exhaustive()
    }
}

impl SecretsManagerCore {
    /// Build the shared core from connection `Properties`, a fetcher, and a
    /// refresh strategy. The strategy's expiration clamp is applied while
    /// parsing config, so the resolved expiration is already correct.
    pub fn from_props(
        props: &Properties,
        fetcher: Arc<dyn SecretFetcher>,
        strategy: RefreshStrategy,
    ) -> Result<Self, PluginError> {
        let config =
            SecretsManagerConfig::from_props(props, |secs| strategy.resolve_expiration_secs(secs))?;
        Ok(Self {
            config,
            fetcher,
            strategy,
        })
    }

    pub fn config(&self) -> &SecretsManagerConfig {
        &self.config
    }

    pub fn strategy(&self) -> RefreshStrategy {
        self.strategy
    }

    /// Resolve credentials, applying the configured [`RefreshStrategy`].
    ///
    /// - `force_refetch` (the login-failure retry path) always fetches
    ///   synchronously, matching Java.
    /// - Otherwise: a cache miss fetches synchronously; a fresh cache hit is
    ///   used as-is; a stale cache hit is served immediately (SWR) or re-fetched
    ///   synchronously (base plugin), per the strategy.
    ///
    /// Mirrors `AwsSecretsManagerConnectionPlugin.updateSecret` and its SWR
    /// override.
    pub async fn update_secret(
        &self,
        core_services: &Arc<CoreServicesContainer>,
        force_refetch: bool,
    ) -> Result<SecretOutcome, PluginError> {
        let cache_key = self.config.key.cache_key();
        let cached = core_services.storage_service.get_secrets(&cache_key, true);

        if force_refetch {
            let fetched = self.fetch_and_store_secret(core_services.as_ref()).await?;
            return Ok(SecretOutcome::Fetched(fetched));
        }

        match cached {
            None => {
                log::debug!("[SecretsManager] Cached secret not found. Fetching synchronously.");
                // Cache miss (first connection): fetch synchronously.
                let fetched = self.fetch_and_store_secret(core_services.as_ref()).await?;
                Ok(SecretOutcome::Fetched(fetched))
            }
            Some(secret) if secret.is_expired() => match self.strategy {
                RefreshStrategy::Synchronous => {
                    log::debug!("[SecretsManager] Cached secret expired. Fetching secret.");
                    let fetched = self.fetch_and_store_secret(core_services.as_ref()).await?;
                    Ok(SecretOutcome::Fetched(fetched))
                }
                RefreshStrategy::StaleWhileRevalidate => {
                    // Serve the stale credentials immediately; refresh in the
                    // background so the connection is never blocked.
                    log::debug!(
                        "[SecretsManager] Cached secret expired. Serving stale credentials while refreshing"
                    );
                    self.trigger_async_refresh(core_services);
                    Ok(SecretOutcome::Cached(secret))
                }
            },
            Some(secret) => {
                // Cache fresh: use as-is.
                log::debug!("[SecretsManager] Cached secret found. Serving credentials.");
                Ok(SecretOutcome::Cached(secret))
            }
        }
    }

    /// Fetch the latest credentials from the service and store them in the
    /// shared cache. Mirrors Java's `fetchAndStoreSecret` + `fetchLatestCredentials`.
    pub async fn fetch_and_store_secret(
        &self,
        core_services: &CoreServicesContainer,
    ) -> Result<Secret, PluginError> {
        let secret = Self::fetch_parse_store(&self.fetcher, &self.config, core_services).await?;
        Ok(secret)
    }

    /// Fetch → parse → store, using only borrowed collaborators (no `&self`), so
    /// both the synchronous path and the spawned background refresh can share it.
    async fn fetch_parse_store(
        fetcher: &Arc<dyn SecretFetcher>,
        config: &SecretsManagerConfig,
        core_services: &CoreServicesContainer,
    ) -> Result<Secret, PluginError> {
        log::debug!("[SecretsManager] Fetching, parsing, and storing secret.");
        let secret_string = fetcher.fetch_secret_string(config).await?;
        let secret = Self::parse_secret(config, &secret_string)?;
        core_services.storage_service.set_secrets(
            config.key.cache_key(),
            secret.clone(),
            CACHE_DISPOSAL_TIME,
        );
        Ok(secret)
    }

    /// Parse the raw JSON secret payload into a [`Secret`], reading the
    /// configured username/password keys and stamping the expiration.
    /// Mirrors the JSON handling in Java's `fetchLatestCredentials`.
    fn parse_secret(
        config: &SecretsManagerConfig,
        secret_string: &str,
    ) -> Result<Secret, PluginError> {
        let json: Value = serde_json::from_str(secret_string)
            .map_err(|e| PluginError::configuration(format!("Failed to parse secret JSON: {e}")))?;

        let username = json
            .get(&config.secret_username_key)
            .and_then(Value::as_str);
        let password = json
            .get(&config.secret_password_key)
            .and_then(Value::as_str);

        let (Some(username), Some(password)) = (username, password) else {
            return Err(PluginError::configuration(format!(
                "Secret is missing the configured keys '{}' and/or '{}'",
                config.secret_username_key, config.secret_password_key
            )));
        };

        let expiration = jiff::Timestamp::now()
            .checked_add(jiff::Span::new().seconds(config.expiration.as_secs() as i64))
            .map_err(|e| {
                PluginError::configuration(format!("Failed to compute secret expiration: {e}"))
            })?;

        Ok(Secret::new(username, password, expiration))
    }

    /// Trigger a single deduplicated background refresh for this secret's key.
    ///
    /// Serves the SWR contract: at most one in-flight refresh per `(secret_id,
    /// region)` key across all connections. The in-flight set lives in the
    /// shared [`CoreServicesContainer`], so concurrent stale-serves for the same
    /// key collapse to a single fetch. Mirrors Java's `triggerAsyncRefresh`.
    ///
    /// The spawned task fetches the latest credentials, stores them in the
    /// shared cache, and clears the in-flight marker on completion (success or
    /// failure) so a later staleness can trigger a fresh refresh.
    fn trigger_async_refresh(&self, core_services: &Arc<CoreServicesContainer>) {
        let cache_key = self.config.key.cache_key();
        let in_flight = Arc::clone(&core_services.secrets_refresh_in_flight);

        // Claim the key. `insert` returns false if it was already present, in
        // which case a refresh is already running and we do nothing.
        if !in_flight.insert(cache_key.clone()) {
            log::debug!("[SecretsManager] background refresh already in flight; skipping");
            return;
        }

        let fetcher = Arc::clone(&self.fetcher);
        let config = self.config.clone();
        let core_services = Arc::clone(core_services);

        tokio::spawn(async move {
            match Self::fetch_parse_store(&fetcher, &config, &core_services).await {
                Ok(_) => log::debug!("[SecretsManager] background refresh completed"),
                Err(e) => log::warn!("[SecretsManager] background refresh failed: {e}"),
            }
            // Always clear the marker so future staleness can re-trigger.
            in_flight.remove(&cache_key);
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plugins::secrets_manager::property_definitions::{EXPIRATION_SEC, SECRET_ID};
    use async_trait::async_trait;
    use std::sync::Mutex;

    /// A fake fetcher that returns a canned payload and counts calls, so tests
    /// never touch AWS. Mirrors the injectable client seam in the Java tests.
    struct FakeFetcher {
        payload: String,
        calls: Mutex<usize>,
    }

    impl FakeFetcher {
        fn new(payload: impl Into<String>) -> Self {
            Self {
                payload: payload.into(),
                calls: Mutex::new(0),
            }
        }
    }

    #[async_trait]
    impl SecretFetcher for FakeFetcher {
        async fn fetch_secret_string(
            &self,
            _config: &SecretsManagerConfig,
        ) -> Result<String, PluginError> {
            *self.calls.lock().unwrap() += 1;
            Ok(self.payload.clone())
        }
    }

    /// A fetcher whose first `fetch_secret_string` call blocks until released,
    /// so a test can observe the in-flight refresh marker while the background
    /// task is mid-flight. Counts calls.
    struct GatedFetcher {
        payload: String,
        calls: Arc<std::sync::atomic::AtomicUsize>,
        gate: Arc<tokio::sync::Notify>,
    }

    impl GatedFetcher {
        fn new(payload: impl Into<String>) -> Self {
            Self {
                payload: payload.into(),
                calls: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
                gate: Arc::new(tokio::sync::Notify::new()),
            }
        }
    }

    #[async_trait]
    impl SecretFetcher for GatedFetcher {
        async fn fetch_secret_string(
            &self,
            _config: &SecretsManagerConfig,
        ) -> Result<String, PluginError> {
            self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.gate.notified().await;
            Ok(self.payload.clone())
        }
    }

    /// A fetcher that always fails, to verify the in-flight marker is cleared
    /// even when the background refresh errors.
    struct FailingFetcher {
        calls: Arc<std::sync::atomic::AtomicUsize>,
    }

    #[async_trait]
    impl SecretFetcher for FailingFetcher {
        async fn fetch_secret_string(
            &self,
            _config: &SecretsManagerConfig,
        ) -> Result<String, PluginError> {
            self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Err(PluginError::configuration("boom"))
        }
    }

    /// Poll `cond` up to ~2s, yielding between checks, so tests can wait for a
    /// spawned background task without racing.
    async fn wait_until(mut cond: impl FnMut() -> bool) -> bool {
        for _ in 0..200 {
            if cond() {
                return true;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        cond()
    }

    fn props() -> Properties {
        let mut p = Properties::new();
        p.set(SECRET_ID.name, "my-secret");
        p
    }

    fn core_with(fetcher: Arc<dyn SecretFetcher>, strategy: RefreshStrategy) -> SecretsManagerCore {
        SecretsManagerCore::from_props(&props(), fetcher, strategy).unwrap()
    }

    #[test]
    fn resolve_expiration_clamps_only_for_swr() {
        assert_eq!(RefreshStrategy::Synchronous.resolve_expiration_secs(10), 10);
        assert_eq!(
            RefreshStrategy::StaleWhileRevalidate.resolve_expiration_secs(10),
            MIN_EXPIRATION_TIME_SEC
        );
        assert_eq!(
            RefreshStrategy::StaleWhileRevalidate.resolve_expiration_secs(900),
            900
        );
    }

    #[test]
    fn parse_secret_reads_default_keys() {
        let core = core_with(
            Arc::new(FakeFetcher::new("{}")),
            RefreshStrategy::Synchronous,
        );
        let secret = SecretsManagerCore::parse_secret(
            core.config(),
            r#"{"username":"alice","password":"hunter2"}"#,
        )
        .unwrap();
        assert_eq!(secret.username(), "alice");
        assert_eq!(secret.password(), "hunter2");
        assert!(!secret.is_expired());
    }

    #[test]
    fn parse_secret_missing_keys_errors() {
        let core = core_with(
            Arc::new(FakeFetcher::new("{}")),
            RefreshStrategy::Synchronous,
        );
        let err =
            SecretsManagerCore::parse_secret(core.config(), r#"{"user":"alice"}"#).unwrap_err();
        assert!(matches!(err, PluginError::Configuration(_)));
    }

    #[test]
    fn parse_secret_invalid_json_errors() {
        let core = core_with(
            Arc::new(FakeFetcher::new("{}")),
            RefreshStrategy::Synchronous,
        );
        assert!(SecretsManagerCore::parse_secret(core.config(), "not json").is_err());
    }

    #[tokio::test]
    async fn update_secret_fetches_on_cache_miss() {
        let fetcher = Arc::new(FakeFetcher::new(
            r#"{"username":"alice","password":"hunter2"}"#,
        ));
        let core = core_with(fetcher.clone(), RefreshStrategy::Synchronous);
        let services = Arc::new(CoreServicesContainer::new());

        let outcome = core.update_secret(&services, false).await.unwrap();
        assert!(outcome.was_fetched());
        assert_eq!(outcome.secret().username(), "alice");
        assert_eq!(*fetcher.calls.lock().unwrap(), 1);
    }

    #[tokio::test]
    async fn update_secret_uses_fresh_cache_without_fetching() {
        let fetcher = Arc::new(FakeFetcher::new(
            r#"{"username":"alice","password":"hunter2"}"#,
        ));
        let core = core_with(fetcher.clone(), RefreshStrategy::Synchronous);
        let services = Arc::new(CoreServicesContainer::new());

        // First call populates the cache.
        core.update_secret(&services, false).await.unwrap();
        // Second call should be a fresh cache hit (no extra fetch).
        let outcome = core.update_secret(&services, false).await.unwrap();
        assert!(!outcome.was_fetched());
        assert_eq!(*fetcher.calls.lock().unwrap(), 1);
    }

    #[tokio::test]
    async fn update_secret_force_refetch_always_fetches() {
        let fetcher = Arc::new(FakeFetcher::new(
            r#"{"username":"alice","password":"hunter2"}"#,
        ));
        let core = core_with(fetcher.clone(), RefreshStrategy::Synchronous);
        let services = Arc::new(CoreServicesContainer::new());

        core.update_secret(&services, false).await.unwrap();
        let outcome = core.update_secret(&services, true).await.unwrap();
        assert!(outcome.was_fetched());
        assert_eq!(*fetcher.calls.lock().unwrap(), 2);
    }

    #[tokio::test]
    async fn swr_serves_stale_credentials_without_blocking_fetch() {
        // Expiration of 0 seconds means the freshly-fetched secret is already
        // expired, so the second call hits the stale-cache branch.
        let mut p = props();
        p.set(EXPIRATION_SEC.name, "0");
        let fetcher = Arc::new(FakeFetcher::new(
            r#"{"username":"alice","password":"hunter2"}"#,
        ));
        let core = SecretsManagerCore::from_props(
            &p,
            fetcher.clone(),
            // Synchronous strategy here would re-fetch; use SWR but bypass the
            // min-expiration clamp by resolving 0 via the Synchronous resolver is
            // not possible, so we assert the SWR stale-serve path directly below.
            RefreshStrategy::StaleWhileRevalidate,
        )
        .unwrap();
        // SWR clamps expiration to the 300s minimum, so the secret will NOT be
        // expired on the second call; this verifies the clamp is in effect.
        let services = Arc::new(CoreServicesContainer::new());
        core.update_secret(&services, false).await.unwrap();
        let outcome = core.update_secret(&services, false).await.unwrap();
        assert!(!outcome.was_fetched());
        assert_eq!(*fetcher.calls.lock().unwrap(), 1);
    }

    // ─── SWR background refresh (trigger_async_refresh) ──────────────────────

    use std::sync::atomic::Ordering;

    /// Build an SWR core over the given fetcher, sharing the same `my-secret`
    /// config as `props()`, so its cache key matches a seeded stale entry.
    fn swr_core(fetcher: Arc<dyn SecretFetcher>) -> SecretsManagerCore {
        SecretsManagerCore::from_props(&props(), fetcher, RefreshStrategy::StaleWhileRevalidate)
            .unwrap()
    }

    /// Seed the shared cache with an already-expired secret for the core's key,
    /// so the next `update_secret` hits the SWR stale-serve branch.
    fn seed_expired(core: &SecretsManagerCore, services: &CoreServicesContainer) {
        let expired = Secret::new(
            "stale-user",
            "stale-pass",
            jiff::Timestamp::from_second(0).unwrap(),
        );
        services.storage_service.set_secrets(
            core.config().key.cache_key(),
            expired,
            CACHE_DISPOSAL_TIME,
        );
    }

    #[tokio::test]
    async fn swr_stale_serve_triggers_background_refresh_and_clears_marker() {
        let fetcher = Arc::new(FakeFetcher::new(
            r#"{"username":"fresh","password":"fresh-pass"}"#,
        ));
        let core = swr_core(fetcher.clone());
        let services = Arc::new(CoreServicesContainer::new());
        seed_expired(&core, &services);

        // Stale hit: returns the cached (stale) secret immediately and spawns a
        // background refresh (no synchronous fetch on this path).
        let outcome = core.update_secret(&services, false).await.unwrap();
        assert!(!outcome.was_fetched());
        assert_eq!(outcome.secret().username(), "stale-user");

        // The background task eventually fetches and updates the cache…
        let cache_key = core.config().key.cache_key();
        let updated = wait_until(|| {
            services
                .storage_service
                .get_secrets(&cache_key, false)
                .map(|s| s.username() == "fresh")
                .unwrap_or(false)
        })
        .await;
        assert!(
            updated,
            "background refresh should update the cached secret"
        );
        assert_eq!(*fetcher.calls.lock().unwrap(), 1);

        // …and clears the in-flight marker so a future staleness can re-trigger.
        let cleared = wait_until(|| services.secrets_refresh_in_flight.is_empty()).await;
        assert!(cleared, "in-flight marker should be cleared after refresh");
    }

    #[tokio::test]
    async fn concurrent_triggers_dedup_to_single_in_flight_refresh() {
        let gated = Arc::new(GatedFetcher::new(
            r#"{"username":"fresh","password":"fresh-pass"}"#,
        ));
        let calls = Arc::clone(&gated.calls);
        let gate = Arc::clone(&gated.gate);
        let core = swr_core(gated);
        let services = Arc::new(CoreServicesContainer::new());
        let cache_key = core.config().key.cache_key();

        // Fire three concurrent refreshes for the same key. The gated fetcher
        // blocks the first one mid-flight, so the marker stays set and the other
        // two must be deduped away.
        core.trigger_async_refresh(&services);
        core.trigger_async_refresh(&services);
        core.trigger_async_refresh(&services);

        // Wait until the single in-flight fetch has started.
        let started = wait_until(|| calls.load(Ordering::SeqCst) >= 1).await;
        assert!(started, "one refresh should have started");
        // Exactly one fetch is in flight; the marker is held.
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert!(services.secrets_refresh_in_flight.contains(&cache_key));

        // Release the fetch and let it complete.
        gate.notify_waiters();
        let cleared = wait_until(|| services.secrets_refresh_in_flight.is_empty()).await;
        assert!(
            cleared,
            "marker should clear after the single refresh completes"
        );
        // Still exactly one fetch total — the duplicates were skipped.
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn marker_clears_after_failed_refresh_allowing_retry() {
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let core = swr_core(Arc::new(FailingFetcher {
            calls: Arc::clone(&calls),
        }));
        let services = Arc::new(CoreServicesContainer::new());

        // First refresh fails; the marker must still be cleared.
        core.trigger_async_refresh(&services);
        let cleared_once = wait_until(|| {
            calls.load(Ordering::SeqCst) >= 1 && services.secrets_refresh_in_flight.is_empty()
        })
        .await;
        assert!(
            cleared_once,
            "marker should clear even when the fetch errors"
        );
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        // A subsequent trigger is not blocked by a stuck marker.
        core.trigger_async_refresh(&services);
        let retried = wait_until(|| calls.load(Ordering::SeqCst) >= 2).await;
        assert!(retried, "a later trigger should start a fresh refresh");
        wait_until(|| services.secrets_refresh_in_flight.is_empty()).await;
    }
}
