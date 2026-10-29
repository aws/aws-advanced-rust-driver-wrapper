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

//! Minimal Toxiproxy control-API client + proxy registry for the
//! network-outage (proxied) integration tests.
//!
//! Hand-rolled on `reqwest` rather than pulling an unmaintained crate — the
//! suite needs only a handful of operations. The wire format matches
//! Toxiproxy's own client (`Shopify/toxiproxy/client/toxic.go`):
//!
//! ```json
//! { "name": "DOWN-STREAM", "type": "bandwidth", "stream": "downstream",
//!   "toxicity": 1.0, "attributes": { "rate": 0 } }
//! ```
//!
//! Control API endpoints used (all JSON, daemon on the control port, default 8474):
//! - `GET    /proxies`                        — list proxies
//! - `GET    /proxies/{name}/toxics`          — list toxics on a proxy
//! - `POST   /proxies/{name}/toxics`          — add a toxic
//! - `DELETE /proxies/{name}/toxics/{toxic}`  — remove a toxic

use std::collections::HashMap;
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::{BoxError, TestEnvironmentInfo};

/// Names of the toxics this registry creates and removes.
const DOWN_STREAM: &str = "DOWN-STREAM";
const UP_STREAM: &str = "UP-STREAM";

/// How long [`ProxyRegistry::simulate_temporary_failure`] waits after spawning
/// the outage task before returning. Without it the caller can issue the query
/// that is supposed to fail before connectivity is actually cut, and the query
/// succeeds instead.
const OUTAGE_START_UP_DELAY: Duration = Duration::from_millis(500);

/// A Toxiproxy toxic, matching Toxiproxy's `client.Toxic` JSON shape.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Toxic {
    pub name: String,
    #[serde(rename = "type")]
    pub toxic_type: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub stream: String,
    pub toxicity: f32,
    #[serde(default)]
    pub attributes: HashMap<String, serde_json::Value>,
}

/// A Toxiproxy proxy, as returned by `GET /proxies`.
#[derive(Debug, Clone, Deserialize)]
pub struct Proxy {
    pub name: String,
    pub listen: String,
    pub upstream: String,
    #[serde(default)]
    pub enabled: bool,
}

/// Client for a single Toxiproxy control endpoint (`http://{control_host}:{control_port}`).
#[derive(Debug, Clone)]
pub struct ToxiproxyClient {
    base_url: String,
    http: reqwest::Client,
}

impl ToxiproxyClient {
    /// Create a client targeting the control API at `control_host:control_port`.
    pub fn new(control_host: &str, control_port: u16) -> Self {
        Self {
            base_url: format!("http://{control_host}:{control_port}"),
            http: reqwest::Client::new(),
        }
    }

    /// `GET /proxies` — all proxies on this daemon, keyed by proxy name.
    pub async fn list_proxies(&self) -> Result<HashMap<String, Proxy>, BoxError> {
        let url = format!("{}/proxies", self.base_url);
        let resp = self.http.get(&url).send().await?.error_for_status()?;
        Ok(resp.json().await?)
    }

    /// Find the proxy whose upstream matches `host:port`, mirroring how the host
    /// names proxies (`createProxy(hostname, port)` → name = upstream address).
    pub async fn find_proxy_by_upstream(&self, host: &str, port: u16) -> Result<Proxy, BoxError> {
        let upstream = format!("{host}:{port}");
        let proxies = self.list_proxies().await?;
        // The proxy NAME is the upstream address (per the host's createProxy),
        // but match on the `upstream` field to be robust to naming changes.
        if let Some(p) = proxies.values().find(|p| p.upstream == upstream) {
            return Ok(p.clone());
        }
        // Fall back to name match, then surface a helpful error.
        if let Some(p) = proxies.get(&upstream) {
            return Ok(p.clone());
        }
        Err(format!(
            "no Toxiproxy proxy with upstream '{upstream}' (available: {:?})",
            proxies.keys().collect::<Vec<_>>()
        )
        .into())
    }

    /// `GET /proxies/{name}/toxics` — active toxics on a proxy.
    pub async fn list_toxics(&self, proxy_name: &str) -> Result<Vec<Toxic>, BoxError> {
        let url = format!("{}/proxies/{}/toxics", self.base_url, proxy_name);
        let resp = self.http.get(&url).send().await?.error_for_status()?;
        Ok(resp.json().await?)
    }

    /// `POST /proxies/{name}/toxics` — add a toxic.
    pub async fn add_toxic(&self, proxy_name: &str, toxic: &Toxic) -> Result<(), BoxError> {
        let url = format!("{}/proxies/{}/toxics", self.base_url, proxy_name);
        self.http
            .post(&url)
            .json(toxic)
            .send()
            .await?
            .error_for_status()?;
        Ok(())
    }

    /// `DELETE /proxies/{name}/toxics/{toxic}` — remove a toxic. An absent toxic
    /// is already the desired end state, so 404 counts as success and repeated
    /// enables stay idempotent.
    pub async fn remove_toxic(&self, proxy_name: &str, toxic_name: &str) -> Result<(), BoxError> {
        let url = format!(
            "{}/proxies/{}/toxics/{}",
            self.base_url, proxy_name, toxic_name
        );
        let resp = self.http.delete(&url).send().await?;
        if resp.status() == reqwest::StatusCode::NOT_FOUND {
            return Ok(());
        }
        resp.error_for_status()?;
        Ok(())
    }

    /// `POST /proxies/{name}` — toggle a proxy's `enabled` flag. Disabling a proxy
    /// immediately closes every open connection through it and refuses new ones;
    /// re-enabling restores it. This severs an already-established connection,
    /// which bandwidth toxics (which only throttle *new* data) do not reliably do.
    pub async fn set_enabled(&self, proxy_name: &str, enabled: bool) -> Result<(), BoxError> {
        let url = format!("{}/proxies/{}", self.base_url, proxy_name);
        self.http
            .post(&url)
            .json(&serde_json::json!({ "enabled": enabled }))
            .send()
            .await?
            .error_for_status()?;
        Ok(())
    }
}

/// Build a `bandwidth` toxic with `rate: 0` for the given stream. Retained for
/// wire-format coverage; connectivity is now cut by disabling the proxy.
#[cfg(test)]
fn bandwidth_zero(name: &str, stream: &str) -> Toxic {
    let mut attributes = HashMap::new();
    attributes.insert("rate".to_string(), serde_json::json!(0));
    Toxic {
        name: name.to_string(),
        toxic_type: "bandwidth".to_string(),
        stream: stream.to_string(),
        toxicity: 1.0,
        attributes,
    }
}

/// One proxied endpoint: which control endpoint to talk to and which proxy
/// (by upstream address) it fronts. Used for both per-instance proxies and the
/// cluster / cluster-read-only endpoint proxies.
#[derive(Debug, Clone)]
struct ProxyEntry {
    /// Control-API client for this proxy's Toxiproxy container.
    client: ToxiproxyClient,
    /// Upstream host of the *real* endpoint (the proxy's name/upstream).
    upstream_host: String,
    /// Upstream port of the real endpoint.
    upstream_port: u16,
}

impl ProxyEntry {
    /// Cut connectivity by disabling the proxy. This closes every open connection
    /// through it immediately and refuses new ones, so a query already in flight on
    /// an established connection fails rather than succeeding.
    async fn disable(&self) -> Result<(), BoxError> {
        let proxy = self
            .client
            .find_proxy_by_upstream(&self.upstream_host, self.upstream_port)
            .await?;
        self.client.set_enabled(&proxy.name, false).await?;
        Ok(())
    }

    /// Restore connectivity by re-enabling the proxy. Idempotent: re-enabling an
    /// already-enabled proxy is a no-op, so this is safe in cleanup even if
    /// `disable` never ran. Also clears any lingering bandwidth toxics from older
    /// runs so a mixed state can never leave the proxy poisoned.
    async fn enable(&self) -> Result<(), BoxError> {
        let proxy = self
            .client
            .find_proxy_by_upstream(&self.upstream_host, self.upstream_port)
            .await?;
        self.client.set_enabled(&proxy.name, true).await?;
        self.client.remove_toxic(&proxy.name, DOWN_STREAM).await?;
        self.client.remove_toxic(&proxy.name, UP_STREAM).await?;
        Ok(())
    }
}

/// Registry of every proxy the host provisioned, mirroring the sibling
/// wrappers' `ProxyHelper` / `initProxies`. Covers all three proxy kinds the
/// host creates (see `TestEnvironmentConfig.createProxyContainers`):
///   - one per DB instance (keyed by instance id),
///   - the cluster (writer) endpoint,
///   - the cluster read-only (reader) endpoint.
///
/// Poison or restore connectivity for any of them. Modeled with a map of
/// instances plus two optional singletons (rather than one stringly-typed map)
/// so instance ids can never collide with endpoint keys.
#[derive(Debug, Clone, Default)]
pub struct ProxyRegistry {
    by_instance: HashMap<String, ProxyEntry>,
    cluster: Option<ProxyEntry>,
    cluster_read_only: Option<ProxyEntry>,
}

impl ProxyRegistry {
    /// Build the registry from `proxyDatabaseInfo` + `databaseInfo`.
    ///
    /// For each proxy, the *proxied* side (`proxyDatabaseInfo`) gives the control
    /// endpoint host, and the *real* side (`databaseInfo`) gives the upstream
    /// address the proxy fronts (which is also the proxy's name). The per-instance
    /// lists are index-aligned (the host builds them in lockstep).
    ///
    /// Returns an error if `NETWORK_OUTAGES_ENABLED` is off / proxy info is
    /// missing, so callers can skip.
    pub fn from_env_info(info: &TestEnvironmentInfo) -> Result<Self, BoxError> {
        let proxy = info
            .proxy_database_info
            .as_ref()
            .ok_or("proxyDatabaseInfo missing (is NETWORK_OUTAGES_ENABLED set?)")?;
        let control_port = proxy.control_port;
        let real = &info.database_info;
        let proxied = &proxy.database_info;

        // --- Per-instance proxies ---
        if proxied.instances.len() != real.instances.len() {
            return Err(format!(
                "proxy/real instance count mismatch: {} proxied vs {} real",
                proxied.instances.len(),
                real.instances.len()
            )
            .into());
        }
        let mut by_instance = HashMap::new();
        for (proxied_inst, real_inst) in proxied.instances.iter().zip(real.instances.iter()) {
            by_instance.insert(
                real_inst.instance_id.clone(),
                ProxyEntry {
                    // Control API lives at the proxied host on the control port.
                    client: ToxiproxyClient::new(&proxied_inst.host, control_port),
                    // The proxy fronts the REAL instance address.
                    upstream_host: real_inst.host.clone(),
                    upstream_port: real_inst.port,
                },
            );
        }

        // --- Cluster (writer) endpoint proxy ---
        // Present only when both the proxied and real cluster endpoints exist
        // and are non-empty (Aurora / multi-az-cluster; not a single RDS instance).
        let cluster = match (&proxied.cluster_endpoint, &real.cluster_endpoint) {
            (Some(proxied_ep), Some(real_ep)) if !proxied_ep.is_empty() && !real_ep.is_empty() => {
                Some(ProxyEntry {
                    client: ToxiproxyClient::new(proxied_ep, control_port),
                    upstream_host: real_ep.clone(),
                    upstream_port: real.cluster_endpoint_port,
                })
            }
            _ => None,
        };

        // --- Cluster read-only (reader) endpoint proxy ---
        let cluster_read_only = match (
            &proxied.cluster_read_only_endpoint,
            &real.cluster_read_only_endpoint,
        ) {
            (Some(proxied_ep), Some(real_ep)) if !proxied_ep.is_empty() && !real_ep.is_empty() => {
                Some(ProxyEntry {
                    client: ToxiproxyClient::new(proxied_ep, control_port),
                    upstream_host: real_ep.clone(),
                    upstream_port: real.cluster_read_only_endpoint_port,
                })
            }
            _ => None,
        };

        Ok(Self {
            by_instance,
            cluster,
            cluster_read_only,
        })
    }

    /// Instance ids known to the registry (for diagnostics / iteration).
    pub fn instance_ids(&self) -> Vec<&str> {
        self.by_instance.keys().map(|s| s.as_str()).collect()
    }

    /// Whether a cluster (writer) endpoint proxy is registered.
    pub fn has_cluster(&self) -> bool {
        self.cluster.is_some()
    }

    /// Whether a cluster read-only (reader) endpoint proxy is registered.
    pub fn has_cluster_read_only(&self) -> bool {
        self.cluster_read_only.is_some()
    }

    fn instance(&self, instance_id: &str) -> Result<&ProxyEntry, BoxError> {
        self.by_instance
            .get(instance_id)
            .ok_or_else(|| format!("no proxy registered for instance '{instance_id}'").into())
    }

    // --- Per-instance connectivity ---

    /// Cut connectivity to one instance.
    pub async fn disable_connectivity(&self, instance_id: &str) -> Result<(), BoxError> {
        self.instance(instance_id)?.disable().await?;
        log::info!("[toxiproxy] disabled connectivity to instance '{instance_id}'");
        Ok(())
    }

    /// Restore connectivity to one instance (idempotent).
    pub async fn enable_connectivity(&self, instance_id: &str) -> Result<(), BoxError> {
        self.instance(instance_id)?.enable().await?;
        log::info!("[toxiproxy] enabled connectivity to instance '{instance_id}'");
        Ok(())
    }

    // --- Cluster (writer) endpoint connectivity ---

    /// Cut connectivity to the cluster (writer) endpoint.
    pub async fn disable_cluster_connectivity(&self) -> Result<(), BoxError> {
        let entry = self
            .cluster
            .as_ref()
            .ok_or("no cluster endpoint proxy registered")?;
        entry.disable().await?;
        log::info!("[toxiproxy] disabled connectivity to cluster endpoint");
        Ok(())
    }

    /// Restore connectivity to the cluster (writer) endpoint (idempotent).
    pub async fn enable_cluster_connectivity(&self) -> Result<(), BoxError> {
        let entry = self
            .cluster
            .as_ref()
            .ok_or("no cluster endpoint proxy registered")?;
        entry.enable().await?;
        log::info!("[toxiproxy] enabled connectivity to cluster endpoint");
        Ok(())
    }

    // --- Cluster read-only (reader) endpoint connectivity ---

    /// Cut connectivity to the cluster read-only (reader) endpoint.
    pub async fn disable_cluster_read_only_connectivity(&self) -> Result<(), BoxError> {
        let entry = self
            .cluster_read_only
            .as_ref()
            .ok_or("no cluster read-only endpoint proxy registered")?;
        entry.disable().await?;
        log::info!("[toxiproxy] disabled connectivity to cluster read-only endpoint");
        Ok(())
    }

    /// Restore connectivity to the cluster read-only (reader) endpoint (idempotent).
    pub async fn enable_cluster_read_only_connectivity(&self) -> Result<(), BoxError> {
        let entry = self
            .cluster_read_only
            .as_ref()
            .ok_or("no cluster read-only endpoint proxy registered")?;
        entry.enable().await?;
        log::info!("[toxiproxy] enabled connectivity to cluster read-only endpoint");
        Ok(())
    }

    // --- Blanket cleanup ---

    /// Restore connectivity to every registered proxy (all instances + cluster +
    /// reader endpoints). Best-effort: logs and continues on per-proxy errors so
    /// one failure doesn't leave others poisoned. Useful as a blanket cleanup
    /// mid-test, where the assertion that follows carries the real signal.
    pub async fn enable_all_connectivity(&self) {
        if let Err(e) = self.enable_all_connectivity_strict().await {
            log::warn!("[toxiproxy] {e}");
        }
    }

    /// Like [`Self::enable_all_connectivity`], but reports failure instead of
    /// logging it. Still attempts every proxy, and names each one that could not
    /// be restored, so a wedged daemon is distinguishable from a wrapper bug.
    /// Use where a test must not proceed against a half-blocked network.
    pub async fn enable_all_connectivity_strict(&self) -> Result<(), BoxError> {
        let mut failures = Vec::new();
        for (id, entry) in &self.by_instance {
            if let Err(e) = entry.enable().await {
                failures.push(format!("instance '{id}': {e}"));
            }
        }
        if let Some(entry) = &self.cluster
            && let Err(e) = entry.enable().await
        {
            failures.push(format!("cluster endpoint: {e}"));
        }
        if let Some(entry) = &self.cluster_read_only
            && let Err(e) = entry.enable().await
        {
            failures.push(format!("cluster read-only endpoint: {e}"));
        }
        if failures.is_empty() {
            Ok(())
        } else {
            Err(format!("could not restore connectivity: {}", failures.join("; ")).into())
        }
    }

    /// Cut connectivity to every registered proxy (all instances + cluster +
    /// reader endpoints). Best-effort: logs and continues on per-proxy errors.
    pub async fn disable_all_connectivity(&self) {
        for (id, entry) in &self.by_instance {
            if let Err(e) = entry.disable().await {
                log::warn!("[toxiproxy] failed to disable connectivity to instance '{id}': {e}");
            }
        }
        if let Some(entry) = &self.cluster
            && let Err(e) = entry.disable().await
        {
            log::warn!("[toxiproxy] failed to disable cluster endpoint connectivity: {e}");
        }
        if let Some(entry) = &self.cluster_read_only
            && let Err(e) = entry.disable().await
        {
            log::warn!("[toxiproxy] failed to disable cluster read-only connectivity: {e}");
        }
    }

    // --- Preflight ---

    /// Confirm every registered proxy is present on its Toxiproxy control API
    /// (so the host provisioned the expected per-instance and endpoint proxies).
    /// Returns an error naming every proxy that could not be found.
    pub async fn verify_all_proxies_reachable(&self) -> Result<(), BoxError> {
        let mut failures = Vec::new();
        for (id, entry) in &self.by_instance {
            if let Err(e) = entry
                .client
                .find_proxy_by_upstream(&entry.upstream_host, entry.upstream_port)
                .await
            {
                failures.push(format!("instance '{id}': {e}"));
            }
        }
        if let Some(entry) = &self.cluster
            && let Err(e) = entry
                .client
                .find_proxy_by_upstream(&entry.upstream_host, entry.upstream_port)
                .await
        {
            failures.push(format!("cluster endpoint: {e}"));
        }
        if let Some(entry) = &self.cluster_read_only
            && let Err(e) = entry
                .client
                .find_proxy_by_upstream(&entry.upstream_host, entry.upstream_port)
                .await
        {
            failures.push(format!("cluster read-only endpoint: {e}"));
        }
        if failures.is_empty() {
            Ok(())
        } else {
            Err(format!("unreachable proxies: {}", failures.join("; ")).into())
        }
    }

    // --- Bounded outage ---

    /// Cut connectivity to an instance for a bounded window, then restore it, on
    /// a spawned task so the caller can keep querying while the outage is open.
    /// Used where the same instance is expected to come back and be re-elected,
    /// rather than replaced.
    ///
    /// `delay` lets the outage start slightly after the caller continues;
    /// `duration` is how long connectivity stays cut. `include_cluster_endpoints`
    /// also cuts the cluster and reader endpoint proxies: on an RDS multi-az
    /// cluster those endpoints resolve independently of the instance, so leaving
    /// them up would let a connection route around the outage.
    ///
    /// Returns only once the spawned task has had [`OUTAGE_START_UP_DELAY`] to
    /// cut the link, so the caller's next query runs against a severed
    /// connection.
    pub async fn simulate_temporary_failure(
        &self,
        instance_id: &str,
        delay: Duration,
        duration: Duration,
        include_cluster_endpoints: bool,
    ) -> tokio::task::JoinHandle<()> {
        let registry = self.clone();
        let id = instance_id.to_string();
        let handle = tokio::spawn(async move {
            tokio::time::sleep(delay).await;
            if let Err(e) = registry.disable_connectivity(&id).await {
                log::warn!("[toxiproxy] simulate_temporary_failure: disable '{id}' failed: {e}");
            }
            if include_cluster_endpoints {
                if registry.has_cluster() {
                    let _ = registry.disable_cluster_connectivity().await;
                }
                if registry.has_cluster_read_only() {
                    let _ = registry.disable_cluster_read_only_connectivity().await;
                }
            }
            tokio::time::sleep(duration).await;
            if let Err(e) = registry.enable_connectivity(&id).await {
                log::warn!("[toxiproxy] simulate_temporary_failure: enable '{id}' failed: {e}");
            }
            if include_cluster_endpoints {
                if registry.has_cluster() {
                    let _ = registry.enable_cluster_connectivity().await;
                }
                if registry.has_cluster_read_only() {
                    let _ = registry.enable_cluster_read_only_connectivity().await;
                }
            }
        });
        tokio::time::sleep(OUTAGE_START_UP_DELAY).await;
        handle
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn toxic_serializes_to_toxiproxy_wire_format() {
        let toxic = bandwidth_zero(DOWN_STREAM, "downstream");
        let json = serde_json::to_value(&toxic).unwrap();
        assert_eq!(json["name"], "DOWN-STREAM");
        assert_eq!(json["type"], "bandwidth");
        assert_eq!(json["stream"], "downstream");
        assert_eq!(json["toxicity"], 1.0);
        assert_eq!(json["attributes"]["rate"], 0);
    }

    #[test]
    fn toxic_omits_empty_stream() {
        let toxic = Toxic {
            name: "x".into(),
            toxic_type: "bandwidth".into(),
            stream: String::new(),
            toxicity: 1.0,
            attributes: HashMap::new(),
        };
        let json = serde_json::to_value(&toxic).unwrap();
        assert!(json.get("stream").is_none(), "empty stream must be omitted");
    }

    #[test]
    fn proxy_deserializes_from_list_response() {
        let raw = r#"{
            "instance-1.proxied.rds.amazonaws.com:8000": {
                "name": "instance-1.rds.amazonaws.com:5432",
                "listen": "0.0.0.0:8666",
                "upstream": "instance-1.rds.amazonaws.com:5432",
                "enabled": true
            }
        }"#;
        let proxies: HashMap<String, Proxy> = serde_json::from_str(raw).unwrap();
        let p = proxies.values().next().unwrap();
        assert_eq!(p.upstream, "instance-1.rds.amazonaws.com:5432");
        assert!(p.enabled);
    }

    /// Aurora-shaped payload with one instance plus cluster + read-only cluster
    /// endpoints, and their proxied counterparts.
    fn aurora_proxy_json() -> &'static str {
        r#"{
            "request": {"engine": "PG", "deployment": "AURORA",
                "features": ["NETWORK_OUTAGES_ENABLED"], "numOfInstances": 1},
            "databaseInfo": {
                "username": "u", "password": "p", "defaultDbName": "d",
                "clusterEndpoint": "c.cluster-x.rds.amazonaws.com", "clusterEndpointPort": 5432,
                "clusterReadOnlyEndpoint": "c.cluster-ro-x.rds.amazonaws.com", "clusterReadOnlyEndpointPort": 5432,
                "instances": [{"instanceId": "instance-1",
                    "host": "instance-1.x.rds.amazonaws.com", "port": 5432}]
            },
            "proxyDatabaseInfo": {
                "username": "u", "password": "p", "defaultDbName": "d",
                "clusterEndpoint": "c.cluster-x.rds.amazonaws.com.proxied", "clusterEndpointPort": 8666,
                "clusterReadOnlyEndpoint": "c.cluster-ro-x.rds.amazonaws.com.proxied", "clusterReadOnlyEndpointPort": 8666,
                "instances": [{"instanceId": "instance-1",
                    "host": "instance-1.x.rds.amazonaws.com.proxied", "port": 8000}],
                "controlPort": 8474
            }
        }"#
    }

    #[test]
    fn registry_maps_instances_and_reports_missing() {
        // proxyDatabaseInfo present with one instance whose proxied host/port
        // differ from the real instance's; registry should map by instance id.
        let info: TestEnvironmentInfo = serde_json::from_str(aurora_proxy_json()).unwrap();
        let registry = ProxyRegistry::from_env_info(&info).unwrap();
        assert_eq!(registry.instance_ids(), vec!["instance-1"]);

        let entry = registry.instance("instance-1").unwrap();
        assert_eq!(entry.upstream_host, "instance-1.x.rds.amazonaws.com");
        assert_eq!(entry.upstream_port, 5432);
        assert!(
            entry
                .client
                .base_url
                .contains("instance-1.x.rds.amazonaws.com.proxied:8474")
        );

        assert!(registry.instance("nope").is_err());
    }

    #[test]
    fn registry_registers_cluster_and_read_only_endpoints() {
        let info: TestEnvironmentInfo = serde_json::from_str(aurora_proxy_json()).unwrap();
        let registry = ProxyRegistry::from_env_info(&info).unwrap();

        assert!(
            registry.has_cluster(),
            "cluster endpoint should be registered"
        );
        assert!(
            registry.has_cluster_read_only(),
            "read-only cluster endpoint should be registered"
        );

        // Cluster proxy: control API at the proxied cluster host; upstream is the
        // real cluster endpoint.
        let cluster = registry.cluster.as_ref().unwrap();
        assert_eq!(cluster.upstream_host, "c.cluster-x.rds.amazonaws.com");
        assert_eq!(cluster.upstream_port, 5432);
        assert!(
            cluster
                .client
                .base_url
                .contains("c.cluster-x.rds.amazonaws.com.proxied:8474")
        );

        // Read-only proxy: upstream is the real RO endpoint, on the cluster port.
        let ro = registry.cluster_read_only.as_ref().unwrap();
        assert_eq!(ro.upstream_host, "c.cluster-ro-x.rds.amazonaws.com");
        assert_eq!(ro.upstream_port, 5432);
    }

    #[test]
    fn registry_omits_cluster_endpoints_for_single_instance() {
        // RDS_MULTI_AZ_INSTANCE (or any deployment) with no cluster endpoints:
        // only the per-instance proxy is registered, no cluster/RO singletons.
        let json = r#"{
            "request": {"engine": "PG", "deployment": "RDS_MULTI_AZ_INSTANCE",
                "features": ["NETWORK_OUTAGES_ENABLED"], "numOfInstances": 1},
            "databaseInfo": {
                "username": "u", "password": "p", "defaultDbName": "d",
                "clusterEndpoint": "", "clusterEndpointPort": 0,
                "instances": [{"instanceId": "instance-1",
                    "host": "instance-1.x.rds.amazonaws.com", "port": 5432}]
            },
            "proxyDatabaseInfo": {
                "username": "u", "password": "p", "defaultDbName": "d",
                "clusterEndpoint": "", "clusterEndpointPort": 0,
                "instances": [{"instanceId": "instance-1",
                    "host": "instance-1.x.rds.amazonaws.com.proxied", "port": 8000}],
                "controlPort": 8474
            }
        }"#;
        let info: TestEnvironmentInfo = serde_json::from_str(json).unwrap();
        let registry = ProxyRegistry::from_env_info(&info).unwrap();
        assert_eq!(registry.instance_ids(), vec!["instance-1"]);
        assert!(!registry.has_cluster());
        assert!(!registry.has_cluster_read_only());
    }

    #[test]
    fn registry_errors_without_proxy_info() {
        let json = r#"{
            "request": {"engine": "PG", "deployment": "AURORA", "features": [], "numOfInstances": 1},
            "databaseInfo": {
                "username": "u", "password": "p", "defaultDbName": "d",
                "clusterEndpoint": "c.rds.amazonaws.com", "clusterEndpointPort": 5432,
                "instances": []
            }
        }"#;
        let info: TestEnvironmentInfo = serde_json::from_str(json).unwrap();
        assert!(ProxyRegistry::from_env_info(&info).is_err());
    }
}
