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
//! Hand-rolled on `reqwest` rather than pulling an unmaintained crate. The wire
//! format matches Toxiproxy's own client (`Shopify/toxiproxy/client/toxic.go`):
//!
//! ```json
//! { "name": "DOWN-STREAM", "type": "bandwidth", "stream": "downstream",
//!   "toxicity": 1.0, "attributes": { "rate": 0 } }
//! ```

use std::collections::HashMap;
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::{BoxError, GdbRegion, TestDatabaseInfo, TestEnvironmentInfo, TestProxyDatabaseInfo};

/// Names of the toxics this registry creates and removes.
const DOWN_STREAM: &str = "DOWN-STREAM";
const UP_STREAM: &str = "UP-STREAM";

/// How long [`ProxyRegistry::simulate_temporary_failure`] waits after spawning
/// the outage task before returning, so the caller cannot issue the query that
/// must fail before connectivity is actually cut.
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
        // Match on the `upstream` field rather than the name, which is more robust.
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

    /// `DELETE /proxies/{name}/toxics/{toxic}` — remove a toxic. 404 counts as
    /// success, since an absent toxic is already the desired end state.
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

    /// `POST /proxies/{name}` — toggle a proxy's `enabled` flag. Disabling closes
    /// every open connection through it immediately, which bandwidth toxics
    /// (throttling only *new* data) do not reliably do.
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

/// A `bandwidth` toxic with `rate: 0`: no data passes on `stream`, and the
/// connection stays open.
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
/// (by upstream address) it fronts.
#[derive(Debug, Clone)]
struct ProxyEntry {
    /// Control-API client for this proxy's Toxiproxy container.
    client: ToxiproxyClient,
    /// Upstream host of the *real* endpoint (the proxy's name/upstream).
    upstream_host: String,
    /// Upstream port of the real endpoint.
    upstream_port: u16,
    /// Which region of a global database this proxy fronts. Always
    /// [`GdbRegion::Primary`] for a single-region environment.
    region: GdbRegion,
}

impl ProxyEntry {
    /// Cut connectivity by disabling the proxy, which closes every open
    /// connection through it immediately and refuses new ones.
    async fn disable(&self) -> Result<(), BoxError> {
        let proxy = self
            .client
            .find_proxy_by_upstream(&self.upstream_host, self.upstream_port)
            .await?;
        self.client.set_enabled(&proxy.name, false).await?;
        Ok(())
    }

    /// Stall connectivity without closing the socket, so only a client-side
    /// timeout can end a call on it. Disabling the proxy would close it instead.
    async fn stall(&self) -> Result<(), BoxError> {
        let proxy = self
            .client
            .find_proxy_by_upstream(&self.upstream_host, self.upstream_port)
            .await?;
        self.client
            .add_toxic(&proxy.name, &bandwidth_zero(DOWN_STREAM, "downstream"))
            .await?;
        self.client
            .add_toxic(&proxy.name, &bandwidth_zero(UP_STREAM, "upstream"))
            .await?;
        Ok(())
    }

    /// Restore connectivity by re-enabling the proxy and removing the stall
    /// toxics. Idempotent.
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

/// Build the entry for a cluster or reader endpoint proxy, when both the
/// proxied and the real endpoint exist and are non-empty. `None` is the normal
/// answer for a deployment with no such endpoint, such as a single RDS instance.
fn endpoint_entry(
    proxied_endpoint: Option<&str>,
    real_endpoint: Option<&str>,
    real_port: u16,
    control_port: u16,
    region: GdbRegion,
) -> Option<ProxyEntry> {
    match (proxied_endpoint, real_endpoint) {
        (Some(proxied_ep), Some(real_ep)) if !proxied_ep.is_empty() && !real_ep.is_empty() => {
            Some(ProxyEntry {
                client: ToxiproxyClient::new(proxied_ep, control_port),
                upstream_host: real_ep.to_string(),
                upstream_port: real_port,
                region,
            })
        }
        _ => None,
    }
}

/// Registry of every proxy the host provisioned. Covers all three proxy kinds
/// the host creates (see `TestEnvironmentConfig.createProxyContainers`):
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
    secondary_cluster: Option<ProxyEntry>,
    secondary_cluster_read_only: Option<ProxyEntry>,
}

impl ProxyRegistry {
    /// Build the registry from `proxyDatabaseInfo` + `databaseInfo`: the proxied
    /// side gives the control endpoint host, the real side the upstream address
    /// the proxy fronts, and the per-instance lists are index-aligned. Errors
    /// when proxy info is missing, so callers can skip.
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
                    region: GdbRegion::Primary,
                },
            );
        }

        // --- Cluster (writer) endpoint proxy ---
        // Absent for a single RDS instance, which has no cluster endpoint.
        let cluster = endpoint_entry(
            proxied.cluster_endpoint.as_deref(),
            real.cluster_endpoint.as_deref(),
            real.cluster_endpoint_port,
            control_port,
            GdbRegion::Primary,
        );

        // --- Cluster read-only (reader) endpoint proxy ---
        let cluster_read_only = endpoint_entry(
            proxied.cluster_read_only_endpoint.as_deref(),
            real.cluster_read_only_endpoint.as_deref(),
            real.cluster_read_only_endpoint_port,
            control_port,
            GdbRegion::Primary,
        );

        let mut registry = Self {
            by_instance,
            cluster,
            cluster_read_only,
            secondary_cluster: None,
            secondary_cluster_read_only: None,
        };

        // --- Secondary region (AURORA_GLOBAL only) ---
        if let (Some(secondary_real), Some(secondary_proxy)) = (
            info.secondary_database_info.as_ref(),
            info.secondary_proxy_database_info.as_ref(),
        ) {
            registry.add_secondary_region(secondary_real, secondary_proxy)?;
        }

        Ok(registry)
    }

    /// Register the secondary region's proxies. Instance entries join the
    /// primary map: a global database cannot repeat an instance identifier.
    fn add_secondary_region(
        &mut self,
        real: &TestDatabaseInfo,
        proxy: &TestProxyDatabaseInfo,
    ) -> Result<(), BoxError> {
        let control_port = proxy.control_port;
        let proxied = &proxy.database_info;

        if proxied.instances.len() != real.instances.len() {
            return Err(format!(
                "secondary-region proxy/real instance count mismatch: {} proxied vs {} real",
                proxied.instances.len(),
                real.instances.len()
            )
            .into());
        }

        for (proxied_inst, real_inst) in proxied.instances.iter().zip(real.instances.iter()) {
            if let Some(existing) = self.by_instance.insert(
                real_inst.instance_id.clone(),
                ProxyEntry {
                    client: ToxiproxyClient::new(&proxied_inst.host, control_port),
                    upstream_host: real_inst.host.clone(),
                    upstream_port: real_inst.port,
                    region: GdbRegion::Secondary,
                },
            ) {
                return Err(format!(
                    "instance id '{}' is published in both regions (primary upstream {}); \
                     region-scoped impairment cannot tell them apart",
                    real_inst.instance_id, existing.upstream_host
                )
                .into());
            }
        }

        self.secondary_cluster = endpoint_entry(
            proxied.cluster_endpoint.as_deref(),
            real.cluster_endpoint.as_deref(),
            real.cluster_endpoint_port,
            control_port,
            GdbRegion::Secondary,
        );
        self.secondary_cluster_read_only = endpoint_entry(
            proxied.cluster_read_only_endpoint.as_deref(),
            real.cluster_read_only_endpoint.as_deref(),
            real.cluster_read_only_endpoint_port,
            control_port,
            GdbRegion::Secondary,
        );

        Ok(())
    }

    /// Every registered endpoint proxy (cluster and reader, both regions).
    fn endpoint_entries(&self) -> Vec<(&'static str, &ProxyEntry)> {
        [
            ("cluster endpoint", self.cluster.as_ref()),
            (
                "cluster read-only endpoint",
                self.cluster_read_only.as_ref(),
            ),
            (
                "secondary cluster endpoint",
                self.secondary_cluster.as_ref(),
            ),
            (
                "secondary cluster read-only endpoint",
                self.secondary_cluster_read_only.as_ref(),
            ),
        ]
        .into_iter()
        .filter_map(|(label, entry)| entry.map(|e| (label, e)))
        .collect()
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

    /// Stall connectivity to one instance: open sockets hang and new connections
    /// never answer. Undone by [`Self::enable_connectivity`].
    pub async fn stall_connectivity(&self, instance_id: &str) -> Result<(), BoxError> {
        self.instance(instance_id)?.stall().await?;
        log::info!("[toxiproxy] stalled connectivity to instance '{instance_id}'");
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

    /// Restore connectivity to every registered proxy. Best-effort: logs and
    /// continues on per-proxy errors so one failure doesn't poison the rest.
    pub async fn enable_all_connectivity(&self) {
        if let Err(e) = self.enable_all_connectivity_strict().await {
            log::warn!("[toxiproxy] {e}");
        }
    }

    /// Like [`Self::enable_all_connectivity`], but reports failure instead of
    /// logging it, naming each proxy that could not be restored. Use where a
    /// test must not proceed against a half-blocked network.
    pub async fn enable_all_connectivity_strict(&self) -> Result<(), BoxError> {
        let mut failures = Vec::new();
        for (id, entry) in &self.by_instance {
            if let Err(e) = entry.enable().await {
                failures.push(format!("instance '{id}': {e}"));
            }
        }
        for (label, entry) in self.endpoint_entries() {
            if let Err(e) = entry.enable().await {
                failures.push(format!("{label}: {e}"));
            }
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
        for (label, entry) in self.endpoint_entries() {
            if let Err(e) = entry.disable().await {
                log::warn!("[toxiproxy] failed to disable {label} connectivity: {e}");
            }
        }
    }

    // --- Region-scoped connectivity (global database) ---

    /// Instance ids the registry holds for one region of a global database.
    pub fn instance_ids_in(&self, region: GdbRegion) -> Vec<&str> {
        self.by_instance
            .iter()
            .filter(|(_, entry)| entry.region == region)
            .map(|(id, _)| id.as_str())
            .collect()
    }

    /// Cut connectivity to everything fronting one region: its instances, its
    /// cluster endpoint and its reader endpoint. Best-effort per proxy. The only
    /// way to test what a driver does when a whole region stops answering while
    /// the database itself is healthy.
    pub async fn disable_region_connectivity(&self, region: GdbRegion) {
        for (id, entry) in self.by_instance.iter().filter(|(_, e)| e.region == region) {
            if let Err(e) = entry.disable().await {
                log::warn!("[toxiproxy] failed to disable connectivity to instance '{id}': {e}");
            }
        }
        for (label, entry) in self
            .endpoint_entries()
            .into_iter()
            .filter(|(_, e)| e.region == region)
        {
            if let Err(e) = entry.disable().await {
                log::warn!("[toxiproxy] failed to disable {label} connectivity: {e}");
            }
        }
        log::info!("[toxiproxy] disabled connectivity to the {region:?} region");
    }

    /// Restore connectivity to everything fronting one region (idempotent).
    pub async fn enable_region_connectivity(&self, region: GdbRegion) {
        for (id, entry) in self.by_instance.iter().filter(|(_, e)| e.region == region) {
            if let Err(e) = entry.enable().await {
                log::warn!("[toxiproxy] failed to enable connectivity to instance '{id}': {e}");
            }
        }
        for (label, entry) in self
            .endpoint_entries()
            .into_iter()
            .filter(|(_, e)| e.region == region)
        {
            if let Err(e) = entry.enable().await {
                log::warn!("[toxiproxy] failed to enable {label} connectivity: {e}");
            }
        }
        log::info!("[toxiproxy] enabled connectivity to the {region:?} region");
    }

    // --- Preflight ---

    /// Confirm every registered proxy is present on its Toxiproxy control API.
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
        for (label, entry) in self.endpoint_entries() {
            if let Err(e) = entry
                .client
                .find_proxy_by_upstream(&entry.upstream_host, entry.upstream_port)
                .await
            {
                failures.push(format!("{label}: {e}"));
            }
        }
        if failures.is_empty() {
            Ok(())
        } else {
            Err(format!("unreachable proxies: {}", failures.join("; ")).into())
        }
    }

    // --- Bounded outage ---

    /// Cut connectivity to an instance for a bounded window on a spawned task,
    /// so the caller can keep querying while the outage is open. Returns only
    /// after [`OUTAGE_START_UP_DELAY`]. `include_cluster_endpoints` also cuts the
    /// cluster and reader endpoints, which resolve independently of the instance.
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

    /// Aurora-shaped payload with one instance plus both cluster endpoints.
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
        // The proxied host/port differ from the real instance's; map by instance id.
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

        // Cluster proxy: control API at the proxied host, upstream the real one.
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
        // With no cluster endpoints, only the per-instance proxy is registered.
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

    // ===== Global database (two-region) =====

    /// A two-region payload with one instance and both endpoints per region.
    fn global_proxy_json() -> &'static str {
        r#"{
            "request": {"engine": "PG", "deployment": "AURORA_GLOBAL",
                "features": ["GLOBAL_DATABASE", "NETWORK_OUTAGES_ENABLED"], "numOfInstances": 1},
            "region": "us-east-2",
            "secondaryRegion": "us-west-2",
            "databaseInfo": {
                "username": "u", "password": "p", "defaultDbName": "d",
                "clusterEndpoint": "pri.cluster-x.us-east-2.rds.amazonaws.com", "clusterEndpointPort": 5432,
                "clusterReadOnlyEndpoint": "pri.cluster-ro-x.us-east-2.rds.amazonaws.com", "clusterReadOnlyEndpointPort": 5432,
                "instances": [{"instanceId": "pri-1",
                    "host": "pri-1.x.us-east-2.rds.amazonaws.com", "port": 5432}]
            },
            "proxyDatabaseInfo": {
                "username": "u", "password": "p", "defaultDbName": "d",
                "clusterEndpoint": "pri.cluster-x.us-east-2.rds.amazonaws.com.proxied", "clusterEndpointPort": 8666,
                "clusterReadOnlyEndpoint": "pri.cluster-ro-x.us-east-2.rds.amazonaws.com.proxied", "clusterReadOnlyEndpointPort": 8666,
                "instances": [{"instanceId": "pri-1",
                    "host": "pri-1.x.us-east-2.rds.amazonaws.com.proxied", "port": 8000}],
                "controlPort": 8474
            },
            "secondaryDatabaseInfo": {
                "username": "u", "password": "p", "defaultDbName": "d",
                "clusterEndpoint": "sec.cluster-y.us-west-2.rds.amazonaws.com", "clusterEndpointPort": 5432,
                "clusterReadOnlyEndpoint": "sec.cluster-ro-y.us-west-2.rds.amazonaws.com", "clusterReadOnlyEndpointPort": 5432,
                "instances": [{"instanceId": "sec-1",
                    "host": "sec-1.y.us-west-2.rds.amazonaws.com", "port": 5432}]
            },
            "secondaryProxyDatabaseInfo": {
                "username": "u", "password": "p", "defaultDbName": "d",
                "clusterEndpoint": "sec.cluster-y.us-west-2.rds.amazonaws.com.proxied", "clusterEndpointPort": 8666,
                "clusterReadOnlyEndpoint": "sec.cluster-ro-y.us-west-2.rds.amazonaws.com.proxied", "clusterReadOnlyEndpointPort": 8666,
                "instances": [{"instanceId": "sec-1",
                    "host": "sec-1.y.us-west-2.rds.amazonaws.com.proxied", "port": 8002}],
                "controlPort": 8474
            }
        }"#
    }

    #[test]
    fn registry_registers_both_regions_and_tags_them() {
        let info: TestEnvironmentInfo = serde_json::from_str(global_proxy_json()).unwrap();
        let registry = ProxyRegistry::from_env_info(&info).unwrap();

        let mut all = registry.instance_ids();
        all.sort_unstable();
        assert_eq!(all, vec!["pri-1", "sec-1"]);

        assert_eq!(registry.instance_ids_in(GdbRegion::Primary), vec!["pri-1"]);
        assert_eq!(
            registry.instance_ids_in(GdbRegion::Secondary),
            vec!["sec-1"]
        );
    }

    /// Both regions' cluster and reader endpoints are registered, so a
    /// region-scoped outage can take an endpoint down with its instances.
    #[test]
    fn registry_registers_endpoints_for_both_regions() {
        let info: TestEnvironmentInfo = serde_json::from_str(global_proxy_json()).unwrap();
        let registry = ProxyRegistry::from_env_info(&info).unwrap();

        let labelled: Vec<&str> = registry
            .endpoint_entries()
            .into_iter()
            .map(|(label, _)| label)
            .collect();
        assert_eq!(
            labelled,
            vec![
                "cluster endpoint",
                "cluster read-only endpoint",
                "secondary cluster endpoint",
                "secondary cluster read-only endpoint",
            ]
        );
    }

    /// A single-region environment keeps exactly the registry it always had:
    /// both instances and endpoints tagged `Primary`, and no secondary entries.
    #[test]
    fn a_single_region_registry_is_entirely_primary() {
        let info: TestEnvironmentInfo = serde_json::from_str(aurora_proxy_json()).unwrap();
        let registry = ProxyRegistry::from_env_info(&info).unwrap();

        assert_eq!(
            registry.instance_ids_in(GdbRegion::Primary),
            vec!["instance-1"]
        );
        assert!(registry.instance_ids_in(GdbRegion::Secondary).is_empty());
        assert_eq!(registry.endpoint_entries().len(), 2);
    }

    /// The same instance id in both regions would make a region-scoped outage
    /// ambiguous, and the map would silently keep only one. An Aurora global
    /// database cannot produce this, so the host built the payload wrong.
    #[test]
    fn a_duplicate_instance_id_across_regions_is_rejected() {
        let json = global_proxy_json().replace("sec-1", "pri-1");
        let info: TestEnvironmentInfo = serde_json::from_str(&json).unwrap();
        let err = ProxyRegistry::from_env_info(&info)
            .expect_err("a duplicated instance id must be rejected")
            .to_string();
        assert!(err.contains("both regions"), "unexpected error: {err}");
    }
}
