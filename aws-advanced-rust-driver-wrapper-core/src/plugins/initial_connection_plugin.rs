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

//! Initial connection strategy plugin — substitutes the connection endpoint with an
//! instance endpoint from the topology and verifies the role of the opened connection.
//!
//! A cluster endpoint is resolved by DNS. During a failover the cluster promotes a new
//! writer, but DNS can take up to 40-60 seconds to catch up, so connecting through a
//! cluster endpoint during that window can land on the old instance. Replacing the
//! endpoint with an instance endpoint taken from the wrapper's topology cache avoids
//! that, and it lets a host selection strategy distribute connections across instances
//! instead of following DNS to a single one.
//!
//! The plugin intercepts the `open` pipeline. It decides two things before returning a
//! connection: whether to replace the requested host with one from the topology, and
//! whether to verify the role of the host that was actually reached. Both are derived
//! from the endpoint type and can be overridden by configuration.

use std::collections::HashSet;
use std::time::Duration;

use async_trait::async_trait;
use tokio::time::Instant;

use crate::connection_props::ConnectionStringParser;
use crate::driver_dialect::DriverDialect;
use crate::errors::error_handler::ErrorCategory;
use crate::errors::plugin_error::PluginError;
use crate::host_info::{HostAvailability, HostRole, HostSpec};
use crate::pipeline_context::PipelineContext;
use crate::plugins::connection_plugin::{ConnectionPlugin, OpenFunc};
use crate::plugins::connection_plugin_trait::ConnectionPlugin as ConnectionPluginTrait;
use crate::properties::{Properties, WrapperProperty};
use crate::rds_utils::{self, RdsUrlType};
use crate::{db_method, host_selector};

// ─── Properties ──────────────────────────────────────────────────────────────

pub const ENDPOINT_SUBSTITUTION_ROLE: WrapperProperty = WrapperProperty::with_choices(
    "endpointSubstitutionRole",
    None,
    "Whether the initial connection URL should be replaced with an instance URL from the \
     topology when one is available, and if so the role of the instance to select. \
     'any' selects any instance and is valid only for a custom cluster endpoint. \
     Overrides the role derived from the endpoint type.",
    &["writer", "reader", "any", "none"],
);

pub const INITIAL_CONNECTION_HOST_SELECTOR_STRATEGY: WrapperProperty = WrapperProperty::new(
    "initialConnectionHostSelectorStrategy",
    Some(host_selector::STRATEGY_RANDOM),
    "The host selection strategy used to pick a host when opening a new connection.",
);

pub const VERIFY_OPENED_CONNECTION_ROLE: WrapperProperty = WrapperProperty::with_choices(
    "verifyOpenedConnectionType",
    None,
    "Whether an opened connection should be verified to be a writer or a reader, or \
     whether no role verification should be performed. Overrides the verification \
     derived from the endpoint type.",
    &["writer", "reader", "none"],
);

pub const OPEN_CONNECTION_RETRY_TIMEOUT_MS: WrapperProperty = WrapperProperty::new(
    "openConnectionRetryTimeoutMs",
    Some("30000"),
    "Maximum allowed time, in milliseconds, for retries when opening a connection.",
);

pub const OPEN_CONNECTION_RETRY_INTERVAL_MS: WrapperProperty = WrapperProperty::new(
    "openConnectionRetryIntervalMs",
    Some("1000"),
    "Time, in milliseconds, between each retry of opening a connection.",
);

pub const WAIT_FOR_INITIAL_TOPOLOGY_MS: WrapperProperty = WrapperProperty::new(
    "waitForInitialTopologyMs",
    Some("0"),
    "Maximum allowed time, in milliseconds, to wait for the cluster topology to be fetched \
     before opening a new connection. When greater than 0 and the topology is not yet \
     available, the plugin waits for it instead of keeping the connection opened through the \
     endpoint from the connection URL, so that host selection strategies such as roundRobin \
     distribute concurrent connections across instances rather than following DNS to a single \
     one. Concurrent connections to the same cluster share one fetch. The wait counts against \
     'openConnectionRetryTimeoutMs'. When 0, no wait is performed.",
);

pub const INACTIVE_CLUSTER_WRITER_ENDPOINT_SUBSTITUTION_ROLE: WrapperProperty =
    WrapperProperty::with_choices(
        "inactiveClusterWriterEndpointSubstitutionRole",
        Some("writer"),
        "Whether a writer cluster endpoint that does not front the writer should be \
         replaced with the writer instance endpoint. Applies when the writer is in a \
         different region than the endpoint from the connection URL, which happens on a \
         secondary region member cluster of an Aurora Global Database. 'none' keeps the \
         endpoint, so the connection stays in its own region and is read-only.",
        &["writer", "none"],
    );

pub const VERIFY_INACTIVE_CLUSTER_WRITER_ENDPOINT_CONNECTION_TYPE: WrapperProperty =
    WrapperProperty::with_choices(
        "verifyInactiveClusterWriterEndpointConnectionType",
        Some("writer"),
        "Whether a connection opened through a writer cluster endpoint that does not front \
         the writer should be verified to be a writer. Also applies before the topology is \
         known, when whether the endpoint fronts the writer cannot be determined. 'none' \
         accepts the connection whatever its role.",
        &["writer", "none"],
    );

// ─── Endpoint substitution ───────────────────────────────────────────────────

/// Whether the host from the connection URL should be replaced with a host from the
/// topology, and with which role.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum InstanceSubstitutionStrategy {
    /// Replace the endpoint with the writer instance endpoint.
    SubstituteWithWriter,
    /// Replace the endpoint with a reader instance endpoint chosen by the configured
    /// host selection strategy.
    SubstituteWithReader,
    /// Replace the endpoint with any instance endpoint chosen by the configured host
    /// selection strategy, regardless of role. Valid only for a custom cluster endpoint.
    SubstituteWithAny,
    /// Keep the endpoint from the connection URL.
    DoNotSubstitute,
}

impl InstanceSubstitutionStrategy {
    /// Parse a property value (`writer`, `reader`, `any`, or `none`), case-insensitively.
    pub fn from_property_value(value: &str) -> Option<Self> {
        match value.to_ascii_lowercase().as_str() {
            "writer" => Some(Self::SubstituteWithWriter),
            "reader" => Some(Self::SubstituteWithReader),
            "any" => Some(Self::SubstituteWithAny),
            "none" => Some(Self::DoNotSubstitute),
            _ => None,
        }
    }

    /// The role a substituted host must have. `None` when no substitution happens, and
    /// also for `SubstituteWithAny`, which selects a host of any role.
    pub fn target_role(&self) -> Option<HostRole> {
        match self {
            Self::SubstituteWithWriter => Some(HostRole::Writer),
            Self::SubstituteWithReader => Some(HostRole::Reader),
            Self::SubstituteWithAny | Self::DoNotSubstitute => None,
        }
    }
}

/// Whether the role of an opened connection should be verified, and against which role.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RoleVerificationSetting {
    Writer,
    Reader,
    None,
}

impl RoleVerificationSetting {
    /// Parse a property value (`writer`, `reader`, or `none`), case-insensitively.
    pub fn from_property_value(value: &str) -> Option<Self> {
        match value.to_ascii_lowercase().as_str() {
            "writer" => Some(Self::Writer),
            "reader" => Some(Self::Reader),
            "none" => Some(Self::None),
            _ => None,
        }
    }

    /// The role to verify against, or `None` when verification is disabled.
    pub fn target_role(&self) -> Option<HostRole> {
        match self {
            Self::Writer => Some(HostRole::Writer),
            Self::Reader => Some(HostRole::Reader),
            Self::None => None,
        }
    }
}

/// What the topology says about a regional writer cluster endpoint.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WriterClusterEndpointState {
    /// A writer instance is known and shares this endpoint's region.
    Active,
    /// A writer instance is known in a different region, so this endpoint belongs to a
    /// secondary region of an Aurora Global Database and fronts no writer.
    Inactive,
    /// No writer instance is known, so the endpoint cannot be classified yet.
    Unknown,
}

/// Classify a writer cluster endpoint against the writer the topology currently names.
///
/// Every member cluster of an Aurora Global Database keeps a writer cluster endpoint, but
/// only the one in the region holding the writer fronts it. The endpoints are
/// indistinguishable by name, so the writer's region is the only way to tell them apart. A
/// writer still named by a cluster endpoint means the topology has not been fetched, so the
/// question is not yet answerable.
fn writer_cluster_endpoint_state(
    connect_host: &str,
    writer_host: Option<&str>,
) -> WriterClusterEndpointState {
    match writer_host {
        Some(writer) if rds_utils::is_rds_instance(writer) => {
            if rds_utils::is_same_region(writer, connect_host) {
                WriterClusterEndpointState::Active
            } else {
                WriterClusterEndpointState::Inactive
            }
        }
        _ => WriterClusterEndpointState::Unknown,
    }
}

/// The substitution applied when no override is configured.
fn default_substitution_strategy(url_type: RdsUrlType) -> InstanceSubstitutionStrategy {
    match url_type {
        // A global writer cluster endpoint always resolves to the region currently holding
        // the writer, so it needs no region check of its own.
        RdsUrlType::RdsGlobalWriterCluster => InstanceSubstitutionStrategy::SubstituteWithWriter,
        RdsUrlType::RdsReaderCluster => InstanceSubstitutionStrategy::SubstituteWithReader,
        // Instance, proxy, proxy endpoint, custom cluster, limitless shard group, IP
        // address, and unrecognized endpoints are used as given.
        _ => InstanceSubstitutionStrategy::DoNotSubstitute,
    }
}

/// The role verification applied when no override is configured.
fn default_role_verification(url_type: RdsUrlType) -> RoleVerificationSetting {
    match url_type {
        // A global endpoint has no region of its own, so no region check applies.
        RdsUrlType::RdsGlobalWriterCluster => RoleVerificationSetting::Writer,
        RdsUrlType::RdsReaderCluster => RoleVerificationSetting::Reader,
        _ => RoleVerificationSetting::None,
    }
}

fn invalid_property_value(prop: &WrapperProperty, value: &str) -> PluginError {
    match prop.choices {
        Some(choices) => PluginError::configuration(format!(
            "Invalid value '{}' for property '{}'. Valid values: {}.",
            value,
            prop.name,
            choices.join(", ")
        )),
        None => PluginError::configuration(format!(
            "Invalid value '{}' for property '{}'.",
            value, prop.name
        )),
    }
}

fn invalid_setting_for_endpoint(
    prop: &WrapperProperty,
    value: &str,
    endpoints: &str,
) -> PluginError {
    PluginError::configuration(format!(
        "Parameter '{}' cannot be set to '{}' when using a {} endpoint.",
        prop.name, value, endpoints
    ))
}

fn invalid_setting_for_instance_endpoint(prop: &WrapperProperty) -> PluginError {
    PluginError::configuration(format!(
        "Parameter '{}' cannot be set when using an instance endpoint.",
        prop.name
    ))
}

/// Reject a configured substitution that the endpoint type does not support.
///
/// Endpoints that are not RDS cluster endpoints — proxy, proxy endpoint, limitless shard
/// group, IP addresses and unrecognized hosts — are left alone.
fn validate_substitution_strategy(
    strategy: InstanceSubstitutionStrategy,
    url_type: RdsUrlType,
) -> Result<(), PluginError> {
    use InstanceSubstitutionStrategy::{
        DoNotSubstitute, SubstituteWithAny, SubstituteWithReader, SubstituteWithWriter,
    };

    if strategy == DoNotSubstitute {
        return Ok(());
    }

    if url_type == RdsUrlType::RdsInstance {
        return Err(invalid_setting_for_instance_endpoint(
            &ENDPOINT_SUBSTITUTION_ROLE,
        ));
    }

    // Non-cluster endpoints (proxy, proxy endpoint, limitless shard group, IP addresses and
    // unrecognized hosts) are used as given, so any configured strategy is left alone.
    if !url_type.is_rds_cluster() {
        return Ok(());
    }

    match (strategy, url_type) {
        (SubstituteWithWriter, RdsUrlType::RdsReaderCluster | RdsUrlType::RdsCustomCluster) => {
            Err(invalid_setting_for_endpoint(
                &ENDPOINT_SUBSTITUTION_ROLE,
                "writer",
                "reader cluster or custom cluster",
            ))
        }
        (
            SubstituteWithReader,
            RdsUrlType::RdsWriterCluster | RdsUrlType::RdsGlobalWriterCluster,
        ) => Err(invalid_setting_for_endpoint(
            &ENDPOINT_SUBSTITUTION_ROLE,
            "reader",
            "writer cluster or global cluster",
        )),
        // A custom cluster is the only cluster endpoint that can select any instance; every
        // other cluster endpoint has a fixed role.
        (SubstituteWithAny, RdsUrlType::RdsCustomCluster) => Ok(()),
        (SubstituteWithAny, _) => Err(invalid_setting_for_endpoint(
            &ENDPOINT_SUBSTITUTION_ROLE,
            "any",
            "writer cluster, reader cluster, or global cluster",
        )),
        _ => Ok(()),
    }
}

/// Reject a configured role verification that the endpoint type does not support.
///
/// Endpoints outside the writer, reader and custom cluster groups accept any role.
fn validate_verification_setting(
    setting: RoleVerificationSetting,
    url_type: RdsUrlType,
) -> Result<(), PluginError> {
    match (setting, url_type) {
        (
            RoleVerificationSetting::Reader,
            RdsUrlType::RdsWriterCluster | RdsUrlType::RdsGlobalWriterCluster,
        ) => Err(invalid_setting_for_endpoint(
            &VERIFY_OPENED_CONNECTION_ROLE,
            "reader",
            "writer cluster or global cluster",
        )),
        (
            RoleVerificationSetting::Writer,
            RdsUrlType::RdsReaderCluster | RdsUrlType::RdsCustomCluster,
        ) => Err(invalid_setting_for_endpoint(
            &VERIFY_OPENED_CONNECTION_ROLE,
            "writer",
            "reader cluster or custom cluster",
        )),
        _ => Ok(()),
    }
}

/// Resolve the substitution to apply for this connection attempt.
///
/// An explicit setting overrides the substitution derived from the endpoint type, and is
/// rejected when the endpoint type does not support it. Substitution only applies to the
/// initial connection.
fn resolve_substitution_strategy(
    props: &Properties,
    url_type: RdsUrlType,
    is_initial_connection: bool,
    connect_host: &str,
    writer_host: Option<&str>,
) -> Result<InstanceSubstitutionStrategy, PluginError> {
    if !is_initial_connection {
        return Ok(InstanceSubstitutionStrategy::DoNotSubstitute);
    }

    if let Some(value) = ENDPOINT_SUBSTITUTION_ROLE.get_string(props) {
        let strategy = InstanceSubstitutionStrategy::from_property_value(value)
            .ok_or_else(|| invalid_property_value(&ENDPOINT_SUBSTITUTION_ROLE, value))?;

        validate_substitution_strategy(strategy, url_type)?;

        return Ok(strategy);
    }

    if url_type == RdsUrlType::RdsWriterCluster {
        return match writer_cluster_endpoint_state(connect_host, writer_host) {
            WriterClusterEndpointState::Active => {
                Ok(InstanceSubstitutionStrategy::SubstituteWithWriter)
            }
            WriterClusterEndpointState::Inactive => inactive_cluster_writer_substitution(props),
            // Without a known writer there is nothing to substitute with.
            WriterClusterEndpointState::Unknown => {
                Ok(InstanceSubstitutionStrategy::DoNotSubstitute)
            }
        };
    }

    Ok(default_substitution_strategy(url_type))
}

/// Resolve the role to verify for this connection attempt, or `None` for no verification.
///
/// An explicit setting overrides the verification derived from the endpoint type, and is
/// rejected when the endpoint type does not support it. Verification only applies to the
/// initial connection.
fn resolve_role_to_verify(
    props: &Properties,
    url_type: RdsUrlType,
    is_initial_connection: bool,
    connect_host: &str,
    writer_host: Option<&str>,
) -> Result<Option<HostRole>, PluginError> {
    if !is_initial_connection {
        return Ok(None);
    }

    if let Some(value) = VERIFY_OPENED_CONNECTION_ROLE.get_string(props) {
        let setting = RoleVerificationSetting::from_property_value(value)
            .ok_or_else(|| invalid_property_value(&VERIFY_OPENED_CONNECTION_ROLE, value))?;

        validate_verification_setting(setting, url_type)?;

        return Ok(setting.target_role());
    }

    if url_type == RdsUrlType::RdsWriterCluster {
        return match writer_cluster_endpoint_state(connect_host, writer_host) {
            WriterClusterEndpointState::Active => Ok(Some(HostRole::Writer)),
            // An endpoint that cannot be shown to front the writer is treated the same as
            // one known not to, so the setting governs both.
            WriterClusterEndpointState::Inactive | WriterClusterEndpointState::Unknown => {
                inactive_cluster_writer_verification(props)
            }
        };
    }

    Ok(default_role_verification(url_type).target_role())
}

/// Whether the topology contains any host that is not the writer.
fn has_readers(hosts: &[HostSpec]) -> bool {
    hosts.iter().any(|host| host.role != HostRole::Writer)
}

/// The host selection strategy to use when opening a connection.
///
/// Uses `initialConnectionHostSelectorStrategy` when set, otherwise the random strategy.
fn resolve_selection_strategy(props: &Properties) -> &str {
    INITIAL_CONNECTION_HOST_SELECTOR_STRATEGY
        .get_string(props)
        .unwrap_or(host_selector::STRATEGY_RANDOM)
}

/// The substitution to apply to a writer cluster endpoint that does not front the writer.
///
/// Only 'writer' and 'none' are accepted; the endpoint has no reader to select. The absent
/// case is unreachable while the property declares a default, and keeps the default out of
/// this function as a literal.
fn inactive_cluster_writer_substitution(
    props: &Properties,
) -> Result<InstanceSubstitutionStrategy, PluginError> {
    let Some(value) = INACTIVE_CLUSTER_WRITER_ENDPOINT_SUBSTITUTION_ROLE.get_string(props) else {
        return Ok(InstanceSubstitutionStrategy::SubstituteWithWriter);
    };

    match InstanceSubstitutionStrategy::from_property_value(value) {
        Some(
            strategy @ (InstanceSubstitutionStrategy::SubstituteWithWriter
            | InstanceSubstitutionStrategy::DoNotSubstitute),
        ) => Ok(strategy),
        _ => Err(invalid_property_value(
            &INACTIVE_CLUSTER_WRITER_ENDPOINT_SUBSTITUTION_ROLE,
            value,
        )),
    }
}

/// The role to verify for a writer cluster endpoint that does not front the writer.
///
/// Only 'writer' and 'none' are accepted, so a 'reader' value is rejected even though the
/// setting can represent it.
fn inactive_cluster_writer_verification(
    props: &Properties,
) -> Result<Option<HostRole>, PluginError> {
    let Some(value) = VERIFY_INACTIVE_CLUSTER_WRITER_ENDPOINT_CONNECTION_TYPE.get_string(props)
    else {
        return Ok(Some(HostRole::Writer));
    };

    match RoleVerificationSetting::from_property_value(value) {
        Some(setting @ (RoleVerificationSetting::Writer | RoleVerificationSetting::None)) => {
            Ok(setting.target_role())
        }
        _ => Err(invalid_property_value(
            &VERIFY_INACTIVE_CLUSTER_WRITER_ENDPOINT_CONNECTION_TYPE,
            value,
        )),
    }
}

/// Restrict candidate hosts to those the connection should consider before applying a host
/// selection strategy.
///
/// When the connect endpoint carries a region, only hosts in that same region are kept, so a
/// regional endpoint selects an instance in its own region. Endpoints without a region, or a
/// connect host whose region cannot be extracted, leave the list unchanged. An empty result
/// is left for the caller to treat as "no instance available" (fall back to the endpoint).
fn filter_candidate_hosts(
    mut hosts: Vec<HostSpec>,
    connect_host: &str,
    url_type: RdsUrlType,
) -> Vec<HostSpec> {
    if !url_type.has_region() {
        return hosts;
    }
    let Some(region) = rds_utils::get_rds_region(connect_host) else {
        return hosts;
    };
    hosts.retain(|host| {
        rds_utils::get_rds_region(&host.host).is_some_and(|r| r.eq_ignore_ascii_case(&region))
    });
    hosts
}

/// Read a millisecond-valued property.
///
/// Every millisecond property here declares a default, so an absent value resolves to it
/// and a `None` from `get_i64` means the configured value could not be parsed. Rejecting it
/// rather than falling back keeps a typo from silently disabling a feature.
fn millis_from_prop(prop: &WrapperProperty, props: &Properties) -> Result<u64, PluginError> {
    match prop.get_i64(props) {
        Some(value) if value >= 0 => Ok(value as u64),
        _ => Err(PluginError::configuration(format!(
            "Parameter '{}' must be a non-negative number of milliseconds.",
            prop.name
        ))),
    }
}

fn duration_from_millis_prop(
    prop: &WrapperProperty,
    props: &Properties,
) -> Result<Duration, PluginError> {
    Ok(Duration::from_millis(millis_from_prop(prop, props)?))
}

/// What to do after a failed connection attempt or a failed role query.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RetryDecision {
    Retry,
    Propagate,
}

/// Wait out the retry interval before another pass.
///
/// Returns `false` without waiting once the deadline has passed, meaning the caller should
/// stop retrying.
async fn wait_for_retry(deadline: Instant, retry_interval: Duration) -> bool {
    if Instant::now() >= deadline {
        return false;
    }
    tokio::time::sleep(retry_interval).await;
    true
}

// ─── Plugin ──────────────────────────────────────────────────────────────────

/// Substitutes the connection endpoint with an instance endpoint from the topology and
/// verifies the role of the opened connection.
///
/// Stateless — everything it needs comes from `PipelineContext` at call time.
#[derive(Debug, PartialEq, Eq)]
pub struct InitialConnectionPlugin {
    subscribed_methods: HashSet<&'static str>,
}

#[async_trait]
impl ConnectionPluginTrait for InitialConnectionPlugin {
    fn subscribed_methods(&self) -> &HashSet<&'static str> {
        &self.subscribed_methods
    }

    async fn open<D, P>(
        &self,
        plugins: &[ConnectionPlugin],
        host_spec: &HostSpec,
        ctx: &PipelineContext<'_, D, P>,
        _is_initial_connection: bool,
        open_func: &OpenFunc<'_, D>,
    ) -> Result<D::Wrapper, PluginError>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        let url_type = rds_utils::identify_rds_type(&host_spec.host);
        let props = ctx.props();
        // The current host is registered together with the connection, and only after the
        // open pipeline returns, so an absent current host means no connection exists yet.
        // A reconnect that left no current host registered would read as initial.
        let is_initial_connection = ctx.plugin_service.current_host().is_none();

        let writer = ctx.plugin_service.writer();
        let writer_host = writer.as_ref().map(|host| host.host.as_str());

        let substitution = resolve_substitution_strategy(
            &props,
            url_type,
            is_initial_connection,
            &host_spec.host,
            writer_host,
        )?;
        let role_to_verify = resolve_role_to_verify(
            &props,
            url_type,
            is_initial_connection,
            &host_spec.host,
            writer_host,
        )?;

        log::debug!(
            "[InitialConnectionPlugin] open() host={} type={:?} initial={} \
             substitution={:?} verify={:?}",
            host_spec.host,
            url_type,
            is_initial_connection,
            substitution,
            role_to_verify
        );

        // Read the timings before the pass-through below so that a value that cannot be
        // parsed is reported no matter which endpoint is being connected to.
        let retry_timeout = duration_from_millis_prop(&OPEN_CONNECTION_RETRY_TIMEOUT_MS, &props)?;
        let retry_interval = duration_from_millis_prop(&OPEN_CONNECTION_RETRY_INTERVAL_MS, &props)?;
        // A zero wait disables the feature. Any wait is spent inside a pass, so it counts
        // against the retry timeout.
        let wait_for_topology_ms = millis_from_prop(&WAIT_FOR_INITIAL_TOPOLOGY_MS, &props)?;

        if substitution == InstanceSubstitutionStrategy::DoNotSubstitute && role_to_verify.is_none()
        {
            let wrapper = open_func(host_spec).await?;
            ctx.plugin_service
                .set_routed_host_spec(Some(host_spec.clone()));
            return Ok(wrapper);
        }

        let deadline = Instant::now() + retry_timeout;

        // The deadline is checked at the end of each pass so that at least one
        // connection attempt is always made, even with a zero retry timeout.
        loop {
            let candidate =
                self.get_candidate_host(plugins, substitution, &host_spec.host, &props, ctx)?;
            let mut target = candidate.clone().unwrap_or_else(|| host_spec.clone());

            let mut wrapper = match open_func(&target).await {
                Ok(wrapper) => wrapper,
                Err(error) => {
                    log::debug!(
                        "[InitialConnectionPlugin] failed to connect to {}: {}",
                        target.host,
                        error
                    );
                    match self.on_attempt_error(
                        &error,
                        plugins,
                        &target,
                        role_to_verify,
                        substitution,
                        ctx,
                    ) {
                        RetryDecision::Propagate => return Err(error),
                        RetryDecision::Retry => {
                            if !wait_for_retry(deadline, retry_interval).await {
                                break;
                            }
                            continue;
                        }
                    }
                }
            };

            // No instance endpoint was available, so the endpoint from the connection URL
            // was used. That connection confirms the dialect (done by the terminal
            // plugin), which is a prerequisite for fetching the topology, and serves as a
            // fallback.
            if candidate.is_none()
                && substitution != InstanceSubstitutionStrategy::DoNotSubstitute
                && self
                    .refresh_topology_after_fallback(plugins, wait_for_topology_ms, &props, ctx)
                    .await
                && let Some(instance) =
                    self.get_candidate_host(plugins, substitution, &host_spec.host, &props, ctx)?
            {
                // The topology arrived while waiting, so connect to an instance endpoint
                // rather than the one DNS resolved. A single re-selection keeps the failure
                // modes the same as a pass that found an instance straight away; looping
                // instead would spin on the wait whenever the topology holds no match.
                let opened = open_func(&instance).await;
                match opened {
                    Ok(instance_wrapper) => {
                        // Assigning over the fallback closes it.
                        wrapper = instance_wrapper;
                        target = instance;
                    }
                    Err(error) => log::debug!(
                        "[InitialConnectionPlugin] failed to connect to the selected \
                         instance {}: {}. Keeping the connection opened through {}.",
                        instance.host,
                        error,
                        target.host
                    ),
                }
            }

            let Some(expected_role) = role_to_verify else {
                ctx.plugin_service.set_routed_host_spec(Some(target));
                return Ok(wrapper);
            };

            let role_result = {
                let mut executor = ctx.driver_dialect.query_executor(&mut wrapper);
                ctx.plugin_service.get_host_role(&mut executor).await
            };

            let actual_role = match role_result {
                Ok(role) => role,
                Err(error) => {
                    log::debug!(
                        "[InitialConnectionPlugin] failed to read the role of {}: {}",
                        target.host,
                        error
                    );
                    drop(wrapper);
                    match self.on_attempt_error(
                        &error,
                        plugins,
                        &target,
                        role_to_verify,
                        substitution,
                        ctx,
                    ) {
                        RetryDecision::Propagate => return Err(error),
                        RetryDecision::Retry => {
                            if !wait_for_retry(deadline, retry_interval).await {
                                break;
                            }
                            continue;
                        }
                    }
                }
            };

            if actual_role == expected_role {
                log::debug!(
                    "[InitialConnectionPlugin] connected to {} with the requested role {}",
                    target.host,
                    expected_role
                );
                ctx.plugin_service.set_routed_host_spec(Some(target));
                return Ok(wrapper);
            }

            log::debug!(
                "[InitialConnectionPlugin] {} has role {} but {} was requested",
                target.host,
                actual_role,
                expected_role
            );

            if let Err(error) = ctx
                .plugin_service
                .force_refresh_host_list(plugins, &props)
                .await
            {
                log::debug!(
                    "[InitialConnectionPlugin] topology refresh failed: {}",
                    error
                );
            }

            let all_hosts = ctx.plugin_service.all_hosts();
            if expected_role == HostRole::Reader
                && !all_hosts.is_empty()
                && !has_readers(&all_hosts)
            {
                // A reader was requested but the cluster has none. Keep the writer
                // connection, which is what a reader cluster endpoint resolves to on a
                // cluster with no read replicas.
                log::debug!(
                    "[InitialConnectionPlugin] a reader was requested but the cluster has \
                     no readers; keeping the connection to {}",
                    target.host
                );
                ctx.plugin_service.set_routed_host_spec(Some(target));
                return Ok(wrapper);
            }

            drop(wrapper);
            if !wait_for_retry(deadline, retry_interval).await {
                break;
            }
        }

        Err(PluginError::timeout(format!(
            "Unable to open a connection with the requested role within {} ms. \
             Adjust '{}' to allow more time.",
            retry_timeout.as_millis(),
            OPEN_CONNECTION_RETRY_TIMEOUT_MS.name
        )))
    }
}

impl Default for InitialConnectionPlugin {
    fn default() -> Self {
        Self::new()
    }
}

impl InitialConnectionPlugin {
    pub fn new() -> Self {
        Self {
            subscribed_methods: HashSet::from([db_method::INIT_HOST_PROVIDER, db_method::OPEN]),
        }
    }

    /// Select the host to connect to from the topology.
    ///
    /// Returns `Ok(None)` when the endpoint should be used as given, either because no
    /// substitution was requested or because no instance endpoint is available yet.
    /// Returns an error only for a host selection strategy the driver cannot satisfy.
    fn get_candidate_host<D, P>(
        &self,
        plugins: &[ConnectionPlugin],
        substitution: InstanceSubstitutionStrategy,
        connect_host: &str,
        props: &Properties,
        ctx: &PipelineContext<'_, D, P>,
    ) -> Result<Option<HostSpec>, PluginError>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        // The writer is taken straight from the topology; only the reader and any-role
        // cases run a host selection strategy.
        let target_role = match substitution {
            InstanceSubstitutionStrategy::DoNotSubstitute => return Ok(None),
            InstanceSubstitutionStrategy::SubstituteWithWriter => {
                // Only instance endpoints are worth substituting. A topology that still
                // holds the endpoint from the connection URL (for example before the first
                // refresh, or with a connection-string host list provider) would otherwise
                // resolve to itself.
                return Ok(ctx
                    .plugin_service
                    .writer()
                    .filter(|host| rds_utils::is_rds_instance(&host.host)));
            }
            // Reader selects a reader; any selects a host of any role (target role `None`).
            InstanceSubstitutionStrategy::SubstituteWithReader
            | InstanceSubstitutionStrategy::SubstituteWithAny => substitution.target_role(),
        };

        let url_type = rds_utils::identify_rds_type(connect_host);
        let strategy = resolve_selection_strategy(props);

        if !ctx
            .plugin_service
            .accepts_strategy(plugins, target_role.as_ref(), strategy, ctx)
        {
            return Err(PluginError::configuration(format!(
                "Unsupported host selection strategy '{}' for property '{}'.",
                strategy, INITIAL_CONNECTION_HOST_SELECTOR_STRATEGY.name
            )));
        }

        let hosts = filter_candidate_hosts(
            ctx.plugin_service.hosts(&ctx.core_services),
            connect_host,
            url_type,
        );
        match ctx.plugin_service.get_host_spec_by_strategy_from_hosts(
            plugins,
            &hosts,
            target_role.as_ref(),
            strategy,
            ctx,
        ) {
            Ok(host) if rds_utils::is_rds_instance(&host.host) => Ok(Some(host)),
            Ok(_) | Err(_) => Ok(None),
        }
    }

    /// Refresh the topology after connecting through the endpoint from the connection URL.
    ///
    /// Returns `true` when a bounded wait was requested and the topology arrived within it,
    /// meaning the caller can re-select a host. With no wait configured a refresh is still
    /// requested so a later pass can select an instance, but the caller keeps the connection
    /// it already has.
    async fn refresh_topology_after_fallback<D, P>(
        &self,
        plugins: &[ConnectionPlugin],
        wait_ms: u64,
        props: &Properties,
        ctx: &PipelineContext<'_, D, P>,
    ) -> bool
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        if wait_ms == 0 {
            if let Err(error) = ctx
                .plugin_service
                .force_refresh_host_list(plugins, props)
                .await
            {
                log::debug!(
                    "[InitialConnectionPlugin] topology refresh failed: {}",
                    error
                );
            }
            return false;
        }

        log::debug!(
            "[InitialConnectionPlugin] waiting up to {} ms for the cluster topology",
            wait_ms
        );

        match ctx
            .plugin_service
            .force_refresh_host_list_with_timeout(plugins, props, true, wait_ms)
            .await
        {
            Ok(true) => true,
            Ok(false) => {
                log::debug!(
                    "[InitialConnectionPlugin] no cluster topology within {} ms; keeping the \
                     connection opened through the requested endpoint",
                    wait_ms
                );
                false
            }
            Err(error) => {
                log::debug!(
                    "[InitialConnectionPlugin] gave up after {} ms waiting for the cluster \
                     topology: {}. Keeping the connection opened through the requested endpoint.",
                    wait_ms,
                    error
                );
                false
            }
        }
    }

    /// Classify a failed attempt and decide whether another pass is worthwhile.
    ///
    /// Marks the host unavailable for every failure other than a login failure, so host
    /// selection avoids it on the next pass.
    fn on_attempt_error<D, P>(
        &self,
        error: &PluginError,
        plugins: &[ConnectionPlugin],
        target: &HostSpec,
        role_to_verify: Option<HostRole>,
        substitution: InstanceSubstitutionStrategy,
        ctx: &PipelineContext<'_, D, P>,
    ) -> RetryDecision
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        let category = ctx.plugin_service.classify_plugin_error(error);

        // Credentials will not change between attempts.
        if category == ErrorCategory::Login {
            return RetryDecision::Propagate;
        }

        ctx.plugin_service
            .set_availability(plugins, target, HostAvailability::NotAvailable);

        match category {
            ErrorCategory::Network => RetryDecision::Retry,
            // A write rejected as read-only means a reader was reached where a writer was
            // wanted, which the next pass can correct.
            ErrorCategory::ReadOnly
                if role_to_verify == Some(HostRole::Writer)
                    || substitution == InstanceSubstitutionStrategy::SubstituteWithWriter =>
            {
                RetryDecision::Retry
            }
            _ => RetryDecision::Propagate,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::connection_plugin_service::{PluginService, PluginServiceHolder};
    use crate::connection_provider::ConnectionProviderManager;
    use crate::core_services_container::CoreServicesContainer;
    use crate::driver_dialect::DatabaseFamily;
    use crate::driver_dialect::query_executor::QueryExecutor;
    use crate::errors::plugin_error::ErrorInfo;
    use crate::host_list_provider::HostListProviderService;
    use crate::host_list_provider::topology_utils::TopologyUtils;
    use crate::host_list_provider::traits::HostListProvider;
    use crate::plugins::default_connection_plugin::DefaultConnectionPlugin;
    use crate::property_definition;
    use crate::tests::mock::{MockParser, MockWrapper, ScriptedDialect};
    use rstest::rstest;
    use std::collections::VecDeque;
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::{Arc, Mutex};

    const WRITER_CLUSTER: &str = "db.cluster-xyz.us-east-1.rds.amazonaws.com";
    const READER_CLUSTER: &str = "db.cluster-ro-xyz.us-east-1.rds.amazonaws.com";
    const CUSTOM_CLUSTER: &str = "db.cluster-custom-xyz.us-east-1.rds.amazonaws.com";
    const GLOBAL_WRITER_CLUSTER: &str = "db.global-xyz.global.rds.amazonaws.com";
    // A writer instance in a different region than every other host here, which is what a
    // secondary region member cluster of an Aurora Global Database sees.
    const REMOTE_INSTANCE: &str = "instance-9.xyz.eu-west-1.rds.amazonaws.com";
    const INSTANCE_1: &str = "instance-1.xyz.us-east-1.rds.amazonaws.com";
    const INSTANCE_2: &str = "instance-2.xyz.us-east-1.rds.amazonaws.com";
    const PROXY: &str = "db.proxy-xyz.us-east-1.rds.amazonaws.com";

    // Hosts used only by the topology-wait tests. `HOST_AVAILABILITY_CACHE` is global and
    // keyed by host URL, and a topology refresh re-applies whatever it holds, so tests that
    // refresh topology need hosts no other test marks unavailable.
    const WAIT_READER_CLUSTER: &str = "waitdb.cluster-ro-xyz.us-east-1.rds.amazonaws.com";
    const WAIT_WRITER_INSTANCE: &str = "wait-writer.xyz.us-east-1.rds.amazonaws.com";
    const WAIT_READER_INSTANCE: &str = "wait-reader.xyz.us-east-1.rds.amazonaws.com";

    // PostgreSQL SQL states, matching PgErrorHandler.
    const SQL_STATE_LOGIN: &str = "28P01";
    const SQL_STATE_NETWORK: &str = "08006";
    const SQL_STATE_READ_ONLY: &str = "25006";
    const SQL_STATE_SYNTAX: &str = "42601";

    fn host(name: &str, role: HostRole) -> HostSpec {
        let host_id = name.split('.').next().unwrap_or(name).to_string();
        HostSpec::new(host_id, name.to_string(), 5432, role, 0)
    }

    fn driver_error(sql_state: &str) -> PluginError {
        PluginError::driver_with_info(
            std::io::Error::other(format!("simulated {sql_state}")),
            ErrorInfo {
                sql_state: Some(sql_state.to_string()),
                error_code: None,
            },
        )
    }

    // ─── Pure resolution: substitution ───────────────────────────────────────

    #[rstest]
    #[case::writer_cluster(WRITER_CLUSTER, InstanceSubstitutionStrategy::SubstituteWithWriter)]
    #[case::reader_cluster(READER_CLUSTER, InstanceSubstitutionStrategy::SubstituteWithReader)]
    #[case::global_writer_cluster(
        GLOBAL_WRITER_CLUSTER,
        InstanceSubstitutionStrategy::SubstituteWithWriter
    )]
    #[case::instance(INSTANCE_1, InstanceSubstitutionStrategy::DoNotSubstitute)]
    #[case::proxy(PROXY, InstanceSubstitutionStrategy::DoNotSubstitute)]
    #[case::custom_cluster(CUSTOM_CLUSTER, InstanceSubstitutionStrategy::DoNotSubstitute)]
    #[case::plain_host("localhost", InstanceSubstitutionStrategy::DoNotSubstitute)]
    #[case::ip("10.0.0.1", InstanceSubstitutionStrategy::DoNotSubstitute)]
    /// The known writer is an instance in the same region as every cluster constant here,
    /// so a writer cluster endpoint is active and the endpoint type alone decides.
    fn substitution_is_derived_from_endpoint_type(
        #[case] host_name: &str,
        #[case] expected: InstanceSubstitutionStrategy,
    ) {
        let url_type = rds_utils::identify_rds_type(host_name);
        let resolved = resolve_substitution_strategy(
            &Properties::new(),
            url_type,
            true,
            host_name,
            Some(INSTANCE_1),
        )
        .unwrap();
        assert_eq!(resolved, expected);
    }

    #[rstest]
    #[case::writer_cluster(WRITER_CLUSTER)]
    #[case::reader_cluster(READER_CLUSTER)]
    #[case::global_writer_cluster(GLOBAL_WRITER_CLUSTER)]
    fn substitution_is_skipped_for_non_initial_connections(#[case] host_name: &str) {
        let url_type = rds_utils::identify_rds_type(host_name);
        let resolved = resolve_substitution_strategy(
            &Properties::new(),
            url_type,
            false,
            host_name,
            Some(INSTANCE_1),
        )
        .unwrap();
        assert_eq!(resolved, InstanceSubstitutionStrategy::DoNotSubstitute);
    }

    #[rstest]
    #[case::writer("writer", InstanceSubstitutionStrategy::SubstituteWithWriter)]
    #[case::reader("reader", InstanceSubstitutionStrategy::SubstituteWithReader)]
    #[case::none("none", InstanceSubstitutionStrategy::DoNotSubstitute)]
    #[case::mixed_case("Reader", InstanceSubstitutionStrategy::SubstituteWithReader)]
    fn substitution_override_wins(
        #[case] value: &str,
        #[case] expected: InstanceSubstitutionStrategy,
    ) {
        let mut props = Properties::new();
        props.set(ENDPOINT_SUBSTITUTION_ROLE.name, value);
        // A proxy endpoint accepts every value, so this exercises parsing and override
        // precedence without tripping endpoint validation.
        let url_type = rds_utils::identify_rds_type(PROXY);
        assert_eq!(
            resolve_substitution_strategy(&props, url_type, true, PROXY, Some(INSTANCE_1)).unwrap(),
            expected
        );
    }

    #[test]
    fn substitution_override_is_rejected_for_an_unsupported_endpoint() {
        let mut props = Properties::new();
        props.set(ENDPOINT_SUBSTITUTION_ROLE.name, "reader");
        let url_type = rds_utils::identify_rds_type(WRITER_CLUSTER);
        let error =
            resolve_substitution_strategy(&props, url_type, true, WRITER_CLUSTER, Some(INSTANCE_1))
                .unwrap_err();
        assert!(matches!(error, PluginError::Configuration(_)));
        assert!(error.to_string().contains(ENDPOINT_SUBSTITUTION_ROLE.name));
    }

    #[rstest]
    #[case::writer_on_reader_cluster(
        InstanceSubstitutionStrategy::SubstituteWithWriter,
        READER_CLUSTER
    )]
    #[case::writer_on_custom_cluster(
        InstanceSubstitutionStrategy::SubstituteWithWriter,
        CUSTOM_CLUSTER
    )]
    #[case::reader_on_writer_cluster(
        InstanceSubstitutionStrategy::SubstituteWithReader,
        WRITER_CLUSTER
    )]
    #[case::reader_on_global_writer_cluster(
        InstanceSubstitutionStrategy::SubstituteWithReader,
        GLOBAL_WRITER_CLUSTER
    )]
    #[case::writer_on_instance(InstanceSubstitutionStrategy::SubstituteWithWriter, INSTANCE_1)]
    #[case::reader_on_instance(InstanceSubstitutionStrategy::SubstituteWithReader, INSTANCE_1)]
    // "any" is valid only for a custom cluster endpoint.
    #[case::any_on_writer_cluster(InstanceSubstitutionStrategy::SubstituteWithAny, WRITER_CLUSTER)]
    #[case::any_on_reader_cluster(InstanceSubstitutionStrategy::SubstituteWithAny, READER_CLUSTER)]
    #[case::any_on_global_writer_cluster(
        InstanceSubstitutionStrategy::SubstituteWithAny,
        GLOBAL_WRITER_CLUSTER
    )]
    #[case::any_on_instance(InstanceSubstitutionStrategy::SubstituteWithAny, INSTANCE_1)]
    fn unsupported_substitution_for_endpoint_is_rejected(
        #[case] strategy: InstanceSubstitutionStrategy,
        #[case] host_name: &str,
    ) {
        let url_type = rds_utils::identify_rds_type(host_name);
        assert!(validate_substitution_strategy(strategy, url_type).is_err());
    }

    #[rstest]
    #[case::writer_on_writer_cluster(
        InstanceSubstitutionStrategy::SubstituteWithWriter,
        WRITER_CLUSTER
    )]
    #[case::writer_on_global_writer_cluster(
        InstanceSubstitutionStrategy::SubstituteWithWriter,
        GLOBAL_WRITER_CLUSTER
    )]
    #[case::reader_on_reader_cluster(
        InstanceSubstitutionStrategy::SubstituteWithReader,
        READER_CLUSTER
    )]
    #[case::reader_on_custom_cluster(
        InstanceSubstitutionStrategy::SubstituteWithReader,
        CUSTOM_CLUSTER
    )]
    #[case::any_on_custom_cluster(InstanceSubstitutionStrategy::SubstituteWithAny, CUSTOM_CLUSTER)]
    // Non-cluster endpoints are left alone rather than rejected.
    #[case::writer_on_proxy(InstanceSubstitutionStrategy::SubstituteWithWriter, PROXY)]
    #[case::any_on_proxy(InstanceSubstitutionStrategy::SubstituteWithAny, PROXY)]
    #[case::none_on_instance(InstanceSubstitutionStrategy::DoNotSubstitute, INSTANCE_1)]
    #[case::none_on_proxy(InstanceSubstitutionStrategy::DoNotSubstitute, PROXY)]
    fn supported_substitution_for_endpoint_is_accepted(
        #[case] strategy: InstanceSubstitutionStrategy,
        #[case] host_name: &str,
    ) {
        let url_type = rds_utils::identify_rds_type(host_name);
        assert!(validate_substitution_strategy(strategy, url_type).is_ok());
    }

    #[test]
    fn invalid_substitution_value_is_rejected() {
        let mut props = Properties::new();
        props.set(ENDPOINT_SUBSTITUTION_ROLE.name, "bogus");
        let url_type = rds_utils::identify_rds_type(WRITER_CLUSTER);
        let error =
            resolve_substitution_strategy(&props, url_type, true, WRITER_CLUSTER, Some(INSTANCE_1))
                .unwrap_err();
        assert!(matches!(error, PluginError::Configuration(_)));
        assert!(error.to_string().contains(ENDPOINT_SUBSTITUTION_ROLE.name));
    }

    // ─── Pure resolution: inactive writer cluster endpoint ───────────────────

    /// The writer sits in another region, so the endpoint fronts no writer. Substituting
    /// it with the writer instance is the default, which crosses regions to stay writable.
    #[test]
    fn an_inactive_writer_cluster_endpoint_is_substituted_by_default() {
        let url_type = rds_utils::identify_rds_type(WRITER_CLUSTER);
        let resolved = resolve_substitution_strategy(
            &Properties::new(),
            url_type,
            true,
            WRITER_CLUSTER,
            Some(REMOTE_INSTANCE),
        )
        .unwrap();
        assert_eq!(resolved, InstanceSubstitutionStrategy::SubstituteWithWriter);
    }

    /// Opting out keeps the endpoint, so the connection stays in its own region.
    #[test]
    fn an_inactive_writer_cluster_endpoint_can_be_left_alone() {
        let mut props = Properties::new();
        props.set(
            INACTIVE_CLUSTER_WRITER_ENDPOINT_SUBSTITUTION_ROLE.name,
            "none",
        );
        let url_type = rds_utils::identify_rds_type(WRITER_CLUSTER);
        let resolved = resolve_substitution_strategy(
            &props,
            url_type,
            true,
            WRITER_CLUSTER,
            Some(REMOTE_INSTANCE),
        )
        .unwrap();
        assert_eq!(resolved, InstanceSubstitutionStrategy::DoNotSubstitute);
    }

    /// With no writer instance to substitute with there is nothing to do. The second case
    /// is what the topology holds before its first fetch: the endpoint from the connection
    /// URL, labelled writer.
    #[rstest]
    #[case::no_writer(None)]
    #[case::writer_is_still_a_cluster_endpoint(Some(WRITER_CLUSTER))]
    fn a_writer_cluster_endpoint_is_not_substituted_while_the_writer_is_unknown(
        #[case] writer_host: Option<&str>,
    ) {
        let url_type = rds_utils::identify_rds_type(WRITER_CLUSTER);
        let resolved = resolve_substitution_strategy(
            &Properties::new(),
            url_type,
            true,
            WRITER_CLUSTER,
            writer_host,
        )
        .unwrap();
        assert_eq!(resolved, InstanceSubstitutionStrategy::DoNotSubstitute);
    }

    /// A global endpoint resolves to the region holding the writer, so a writer elsewhere
    /// says nothing about it and the inactive-endpoint handling must not apply.
    #[test]
    fn a_global_writer_cluster_endpoint_ignores_the_writer_region() {
        let url_type = rds_utils::identify_rds_type(GLOBAL_WRITER_CLUSTER);
        let substitution = resolve_substitution_strategy(
            &Properties::new(),
            url_type,
            true,
            GLOBAL_WRITER_CLUSTER,
            Some(REMOTE_INSTANCE),
        )
        .unwrap();
        let role = resolve_role_to_verify(
            &Properties::new(),
            url_type,
            true,
            GLOBAL_WRITER_CLUSTER,
            Some(REMOTE_INSTANCE),
        )
        .unwrap();

        assert_eq!(
            substitution,
            InstanceSubstitutionStrategy::SubstituteWithWriter
        );
        assert_eq!(role, Some(HostRole::Writer));
    }

    /// The endpoint has no reader to select, so only 'writer' and 'none' are accepted.
    #[rstest]
    #[case::reader("reader")]
    #[case::any("any")]
    #[case::bogus("bogus")]
    fn an_invalid_inactive_substitution_value_is_rejected(#[case] value: &str) {
        let mut props = Properties::new();
        props.set(
            INACTIVE_CLUSTER_WRITER_ENDPOINT_SUBSTITUTION_ROLE.name,
            value,
        );
        let url_type = rds_utils::identify_rds_type(WRITER_CLUSTER);
        let error = resolve_substitution_strategy(
            &props,
            url_type,
            true,
            WRITER_CLUSTER,
            Some(REMOTE_INSTANCE),
        )
        .unwrap_err();

        assert!(matches!(error, PluginError::Configuration(_)));
        assert!(
            error
                .to_string()
                .contains(INACTIVE_CLUSTER_WRITER_ENDPOINT_SUBSTITUTION_ROLE.name)
        );
    }

    // ─── Pure resolution: role verification ──────────────────────────────────

    #[rstest]
    #[case::writer_cluster(WRITER_CLUSTER, Some(HostRole::Writer))]
    #[case::reader_cluster(READER_CLUSTER, Some(HostRole::Reader))]
    #[case::global_writer_cluster(GLOBAL_WRITER_CLUSTER, Some(HostRole::Writer))]
    #[case::instance(INSTANCE_1, None)]
    #[case::proxy(PROXY, None)]
    #[case::custom_cluster(CUSTOM_CLUSTER, None)]
    #[case::plain_host("localhost", None)]
    /// The known writer is an instance in the same region as every cluster constant here,
    /// so a writer cluster endpoint is active and the endpoint type alone decides.
    fn verification_is_derived_from_endpoint_type(
        #[case] host_name: &str,
        #[case] expected: Option<HostRole>,
    ) {
        let url_type = rds_utils::identify_rds_type(host_name);
        assert_eq!(
            resolve_role_to_verify(
                &Properties::new(),
                url_type,
                true,
                host_name,
                Some(INSTANCE_1)
            )
            .unwrap(),
            expected
        );
    }

    #[test]
    fn verification_is_skipped_for_non_initial_connections() {
        let url_type = rds_utils::identify_rds_type(WRITER_CLUSTER);
        assert_eq!(
            resolve_role_to_verify(
                &Properties::new(),
                url_type,
                false,
                WRITER_CLUSTER,
                Some(INSTANCE_1)
            )
            .unwrap(),
            None
        );
    }

    #[rstest]
    #[case::writer("writer", Some(HostRole::Writer))]
    #[case::reader("reader", Some(HostRole::Reader))]
    #[case::none("none", None)]
    #[case::mixed_case("WRITER", Some(HostRole::Writer))]
    fn verification_override_wins(#[case] value: &str, #[case] expected: Option<HostRole>) {
        let mut props = Properties::new();
        props.set(VERIFY_OPENED_CONNECTION_ROLE.name, value);
        // An instance endpoint accepts every role, so this exercises parsing and override
        // precedence without tripping endpoint validation.
        let url_type = rds_utils::identify_rds_type(INSTANCE_1);
        assert_eq!(
            resolve_role_to_verify(&props, url_type, true, INSTANCE_1, Some(INSTANCE_1)).unwrap(),
            expected
        );
    }

    #[test]
    fn verification_override_is_rejected_for_an_unsupported_endpoint() {
        let mut props = Properties::new();
        props.set(VERIFY_OPENED_CONNECTION_ROLE.name, "writer");
        let url_type = rds_utils::identify_rds_type(READER_CLUSTER);
        let error =
            resolve_role_to_verify(&props, url_type, true, READER_CLUSTER, Some(INSTANCE_1))
                .unwrap_err();
        assert!(matches!(error, PluginError::Configuration(_)));
        assert!(
            error
                .to_string()
                .contains(VERIFY_OPENED_CONNECTION_ROLE.name)
        );
    }

    #[rstest]
    #[case::writer_on_reader_cluster(RoleVerificationSetting::Writer, READER_CLUSTER)]
    #[case::writer_on_custom_cluster(RoleVerificationSetting::Writer, CUSTOM_CLUSTER)]
    #[case::reader_on_writer_cluster(RoleVerificationSetting::Reader, WRITER_CLUSTER)]
    #[case::reader_on_global_writer_cluster(RoleVerificationSetting::Reader, GLOBAL_WRITER_CLUSTER)]
    fn unsupported_verification_for_endpoint_is_rejected(
        #[case] setting: RoleVerificationSetting,
        #[case] host_name: &str,
    ) {
        let url_type = rds_utils::identify_rds_type(host_name);
        assert!(validate_verification_setting(setting, url_type).is_err());
    }

    #[rstest]
    #[case::writer_on_writer_cluster(RoleVerificationSetting::Writer, WRITER_CLUSTER)]
    #[case::writer_on_global_writer_cluster(RoleVerificationSetting::Writer, GLOBAL_WRITER_CLUSTER)]
    #[case::reader_on_reader_cluster(RoleVerificationSetting::Reader, READER_CLUSTER)]
    #[case::reader_on_custom_cluster(RoleVerificationSetting::Reader, CUSTOM_CLUSTER)]
    // Endpoints outside the cluster groups accept either role.
    #[case::writer_on_instance(RoleVerificationSetting::Writer, INSTANCE_1)]
    #[case::none_on_writer_cluster(RoleVerificationSetting::None, WRITER_CLUSTER)]
    fn supported_verification_for_endpoint_is_accepted(
        #[case] setting: RoleVerificationSetting,
        #[case] host_name: &str,
    ) {
        let url_type = rds_utils::identify_rds_type(host_name);
        assert!(validate_verification_setting(setting, url_type).is_ok());
    }

    #[test]
    fn invalid_verification_value_is_rejected() {
        let mut props = Properties::new();
        props.set(VERIFY_OPENED_CONNECTION_ROLE.name, "any");
        let url_type = rds_utils::identify_rds_type(WRITER_CLUSTER);
        let error =
            resolve_role_to_verify(&props, url_type, true, WRITER_CLUSTER, Some(INSTANCE_1))
                .unwrap_err();
        assert!(matches!(error, PluginError::Configuration(_)));
        assert!(
            error
                .to_string()
                .contains(VERIFY_OPENED_CONNECTION_ROLE.name)
        );
    }

    /// Verification of an endpoint that cannot be shown to front the writer is governed by
    /// its own setting, which defaults to requiring the writer. Both an inactive endpoint
    /// and one whose writer is not yet known take this path.
    #[rstest]
    #[case::inactive(Some(REMOTE_INSTANCE))]
    #[case::writer_unknown(None)]
    #[case::writer_is_still_a_cluster_endpoint(Some(WRITER_CLUSTER))]
    fn a_writer_cluster_endpoint_that_may_not_front_the_writer_verifies_the_writer_by_default(
        #[case] writer_host: Option<&str>,
    ) {
        let url_type = rds_utils::identify_rds_type(WRITER_CLUSTER);
        let role = resolve_role_to_verify(
            &Properties::new(),
            url_type,
            true,
            WRITER_CLUSTER,
            writer_host,
        )
        .unwrap();
        assert_eq!(role, Some(HostRole::Writer));
    }

    /// Opting out is what lets a connection through a read-only secondary region endpoint
    /// succeed instead of failing verification until the retry timeout expires.
    #[rstest]
    #[case::inactive(Some(REMOTE_INSTANCE))]
    #[case::writer_unknown(None)]
    fn verification_of_a_writer_cluster_endpoint_can_be_disabled(
        #[case] writer_host: Option<&str>,
    ) {
        let mut props = Properties::new();
        props.set(
            VERIFY_INACTIVE_CLUSTER_WRITER_ENDPOINT_CONNECTION_TYPE.name,
            "none",
        );
        let url_type = rds_utils::identify_rds_type(WRITER_CLUSTER);
        let role =
            resolve_role_to_verify(&props, url_type, true, WRITER_CLUSTER, writer_host).unwrap();
        assert_eq!(role, None);
    }

    /// Only 'writer' and 'none' are accepted, so 'reader' is rejected even though the
    /// setting it parses into can represent it.
    #[rstest]
    #[case::reader("reader")]
    #[case::bogus("bogus")]
    fn an_invalid_inactive_verification_value_is_rejected(#[case] value: &str) {
        let mut props = Properties::new();
        props.set(
            VERIFY_INACTIVE_CLUSTER_WRITER_ENDPOINT_CONNECTION_TYPE.name,
            value,
        );
        let url_type = rds_utils::identify_rds_type(WRITER_CLUSTER);
        let error = resolve_role_to_verify(
            &props,
            url_type,
            true,
            WRITER_CLUSTER,
            Some(REMOTE_INSTANCE),
        )
        .unwrap_err();

        assert!(matches!(error, PluginError::Configuration(_)));
        assert!(
            error
                .to_string()
                .contains(VERIFY_INACTIVE_CLUSTER_WRITER_ENDPOINT_CONNECTION_TYPE.name)
        );
    }

    // ─── Enums and small helpers ─────────────────────────────────────────────

    #[rstest]
    #[case::writer("writer", Some(InstanceSubstitutionStrategy::SubstituteWithWriter))]
    #[case::reader("reader", Some(InstanceSubstitutionStrategy::SubstituteWithReader))]
    #[case::any("any", Some(InstanceSubstitutionStrategy::SubstituteWithAny))]
    #[case::any_mixed_case("Any", Some(InstanceSubstitutionStrategy::SubstituteWithAny))]
    #[case::none("none", Some(InstanceSubstitutionStrategy::DoNotSubstitute))]
    #[case::bogus("bogus", None)]
    #[case::empty("", None)]
    fn substitution_from_property_value(
        #[case] value: &str,
        #[case] expected: Option<InstanceSubstitutionStrategy>,
    ) {
        assert_eq!(
            InstanceSubstitutionStrategy::from_property_value(value),
            expected
        );
    }

    #[rstest]
    #[case::writer(
        InstanceSubstitutionStrategy::SubstituteWithWriter,
        Some(HostRole::Writer)
    )]
    #[case::reader(
        InstanceSubstitutionStrategy::SubstituteWithReader,
        Some(HostRole::Reader)
    )]
    #[case::any(InstanceSubstitutionStrategy::SubstituteWithAny, None)]
    #[case::none(InstanceSubstitutionStrategy::DoNotSubstitute, None)]
    fn substitution_target_role(
        #[case] strategy: InstanceSubstitutionStrategy,
        #[case] expected: Option<HostRole>,
    ) {
        assert_eq!(strategy.target_role(), expected);
    }

    #[rstest]
    #[case::writer("writer", Some(RoleVerificationSetting::Writer))]
    #[case::reader("reader", Some(RoleVerificationSetting::Reader))]
    #[case::none("none", Some(RoleVerificationSetting::None))]
    #[case::bogus("bogus", None)]
    fn verification_from_property_value(
        #[case] value: &str,
        #[case] expected: Option<RoleVerificationSetting>,
    ) {
        assert_eq!(
            RoleVerificationSetting::from_property_value(value),
            expected
        );
    }

    #[rstest]
    #[case::writer(RoleVerificationSetting::Writer, Some(HostRole::Writer))]
    #[case::reader(RoleVerificationSetting::Reader, Some(HostRole::Reader))]
    #[case::none(RoleVerificationSetting::None, None)]
    fn verification_target_role(
        #[case] setting: RoleVerificationSetting,
        #[case] expected: Option<HostRole>,
    ) {
        assert_eq!(setting.target_role(), expected);
    }

    /// A writer that is not an RDS instance endpoint leaves the endpoint unclassified
    /// rather than counting as a different region, which is what keeps the pre-fetch host
    /// list from being read as evidence either way. Because that guard runs first, a
    /// region comparison only happens between two hostnames whose regions are readable.
    #[rstest]
    #[case::same_region(Some(INSTANCE_1), WriterClusterEndpointState::Active)]
    #[case::different_region(Some(REMOTE_INSTANCE), WriterClusterEndpointState::Inactive)]
    #[case::no_writer(None, WriterClusterEndpointState::Unknown)]
    #[case::writer_is_a_cluster_endpoint(Some(WRITER_CLUSTER), WriterClusterEndpointState::Unknown)]
    #[case::writer_is_a_reader_cluster_endpoint(
        Some(READER_CLUSTER),
        WriterClusterEndpointState::Unknown
    )]
    // A non-RDS hostname is rejected before any region is compared, so a custom domain
    // cannot be mistaken for a writer in another region.
    #[case::writer_is_not_an_rds_host(
        Some("instance-1.custom-domain.example.com"),
        WriterClusterEndpointState::Unknown
    )]
    fn writer_cluster_endpoint_state_is_read_from_the_known_writer(
        #[case] writer_host: Option<&str>,
        #[case] expected: WriterClusterEndpointState,
    ) {
        assert_eq!(
            writer_cluster_endpoint_state(WRITER_CLUSTER, writer_host),
            expected
        );
    }

    #[test]
    fn has_readers_detects_non_writer_hosts() {
        assert!(!has_readers(&[]));
        assert!(!has_readers(&[host(INSTANCE_1, HostRole::Writer)]));
        assert!(has_readers(&[
            host(INSTANCE_1, HostRole::Writer),
            host(INSTANCE_2, HostRole::Reader),
        ]));
        assert!(has_readers(&[host(INSTANCE_1, HostRole::Unknown)]));
    }

    // ─── Selection strategy ──────────────────────────────────────────────────

    // The configured strategy is used directly.
    #[test]
    fn selection_strategy_uses_the_configured_property() {
        let mut props = Properties::new();
        props.set(
            INITIAL_CONNECTION_HOST_SELECTOR_STRATEGY.name,
            "highestWeight",
        );
        assert_eq!(resolve_selection_strategy(&props), "highestWeight");
    }

    // Neither set: the random default.
    #[test]
    fn selection_strategy_defaults_to_random() {
        assert_eq!(
            resolve_selection_strategy(&Properties::new()),
            host_selector::STRATEGY_RANDOM
        );
    }

    // ─── Region-scoped candidate filtering ───────────────────────────────────

    fn host_in_region(id: &str, region: &str, role: HostRole) -> HostSpec {
        let name = format!("{id}.xyz.{region}.rds.amazonaws.com");
        HostSpec::new(id.to_string(), name, 5432, role, 0)
    }

    // A regional cluster endpoint keeps only hosts in its own region.
    #[test]
    fn candidate_filter_keeps_only_same_region_hosts() {
        let hosts = vec![
            host_in_region("east-1", "us-east-1", HostRole::Reader),
            host_in_region("west-1", "us-west-2", HostRole::Reader),
            host_in_region("east-2", "us-east-1", HostRole::Reader),
        ];
        let connect_host = "db.cluster-ro-xyz.us-east-1.rds.amazonaws.com";
        let url_type = rds_utils::identify_rds_type(connect_host);
        let filtered = filter_candidate_hosts(hosts, connect_host, url_type);
        assert_eq!(filtered.len(), 2);
        assert!(filtered.iter().all(|h| h.host.contains("us-east-1")));
    }

    // No region on the endpoint type: the list is left unchanged.
    #[test]
    fn candidate_filter_is_a_noop_for_a_region_less_endpoint() {
        let hosts = vec![
            host_in_region("east-1", "us-east-1", HostRole::Reader),
            host_in_region("west-1", "us-west-2", HostRole::Reader),
        ];
        let filtered = filter_candidate_hosts(hosts, "localhost", RdsUrlType::Other);
        assert_eq!(filtered.len(), 2);
    }

    // Connect host with no extractable region: the list is left unchanged.
    #[test]
    fn candidate_filter_is_a_noop_when_connect_region_is_unknown() {
        let hosts = vec![host_in_region("east-1", "us-east-1", HostRole::Reader)];
        // A writer cluster url_type has a region, but an IP connect host yields no region.
        let filtered = filter_candidate_hosts(hosts, "10.0.0.1", RdsUrlType::RdsWriterCluster);
        assert_eq!(filtered.len(), 1);
    }

    // No same-region host: the filter empties the list (caller falls back to the endpoint).
    #[test]
    fn candidate_filter_can_empty_the_list() {
        let hosts = vec![host_in_region("west-1", "us-west-2", HostRole::Reader)];
        let connect_host = "db.cluster-ro-xyz.us-east-1.rds.amazonaws.com";
        let url_type = rds_utils::identify_rds_type(connect_host);
        assert!(filter_candidate_hosts(hosts, connect_host, url_type).is_empty());
    }

    #[test]
    fn duration_uses_the_property_default_when_unset() {
        let prop = WrapperProperty::new("someTimeout", Some("250"), "test");
        let mut props = Properties::new();
        assert_eq!(
            duration_from_millis_prop(&prop, &props).unwrap(),
            Duration::from_millis(250)
        );
        props.set(prop.name, "40");
        assert_eq!(
            duration_from_millis_prop(&prop, &props).unwrap(),
            Duration::from_millis(40)
        );
        props.set(prop.name, "0");
        assert_eq!(
            duration_from_millis_prop(&prop, &props).unwrap(),
            Duration::ZERO
        );
    }

    #[rstest]
    #[case::negative("-5")]
    #[case::not_a_number("30s")]
    #[case::underscores("30_000")]
    #[case::empty("")]
    fn duration_rejects_values_it_cannot_use(#[case] value: &str) {
        let prop = WrapperProperty::new("someTimeout", Some("250"), "test");
        let mut props = Properties::new();
        props.set(prop.name, value);
        let error = duration_from_millis_prop(&prop, &props).unwrap_err();
        assert!(matches!(error, PluginError::Configuration(_)));
        assert!(error.to_string().contains(prop.name));
    }

    #[rstest]
    #[case::retry_timeout(OPEN_CONNECTION_RETRY_TIMEOUT_MS.name)]
    #[case::retry_interval(OPEN_CONNECTION_RETRY_INTERVAL_MS.name)]
    #[case::wait_for_topology(WAIT_FOR_INITIAL_TOPOLOGY_MS.name)]
    #[tokio::test]
    async fn unparseable_timing_is_reported_before_connecting(#[case] prop_name: &str) {
        // An instance endpoint would otherwise pass straight through without reading the
        // timings, so this also covers the fail-fast ordering.
        let env = Env::new(INSTANCE_1, []).prop(prop_name, "30s");
        let ctx = env.ctx();
        let log = OpenLog::always_ok();
        let terminal_fn = terminal(Arc::clone(&log));

        let result = InitialConnectionPlugin::new()
            .open(
                &env.plugins,
                &host(INSTANCE_1, HostRole::Unknown),
                &ctx,
                false,
                &*terminal_fn,
            )
            .await;

        let error = result.expect_err("expected a configuration error");
        assert!(matches!(error, PluginError::Configuration(_)));
        assert!(error.to_string().contains(prop_name));
        assert!(log.hosts().is_empty());
    }

    // ─── Open pipeline ───────────────────────────────────────────────────────

    /// Owns everything a [`PipelineContext`] borrows. Tests build one, then call
    /// [`Env::ctx`] to get a context pointing at it.
    struct Env {
        holder: PluginServiceHolder<ScriptedDialect>,
        dialect: ScriptedDialect,
        parser: MockParser,
        core: Arc<CoreServicesContainer>,
        providers: ConnectionProviderManager<ScriptedDialect>,
        plugins: Vec<ConnectionPlugin>,
        props: Properties,
    }

    impl Env {
        /// `roles` scripts the answers to the host-role query, one per verification:
        /// `true` reports a reader, `false` a writer.
        fn new(url_host: &str, roles: impl IntoIterator<Item = bool>) -> Self {
            let mut props = Properties::new();
            props.set("host", url_host);
            props.set("port", "5432");
            // Pin the dialect so resolution never depends on the shared endpoint cache.
            props.set(property_definition::DIALECT.name, "aurora-pg");
            // The retry window only has to be long enough that a test expecting a second
            // pass reliably gets one on a loaded machine; the loop returns as soon as it
            // succeeds, so a generous window costs nothing. Tests that assert on the
            // timeout override it.
            props.set(OPEN_CONNECTION_RETRY_TIMEOUT_MS.name, "10000");
            props.set(OPEN_CONNECTION_RETRY_INTERVAL_MS.name, "1");

            let service = PluginService::<ScriptedDialect>::new(
                props.clone(),
                format!("mock://{url_host}:5432"),
                DatabaseFamily::Postgres,
                None,
            )
            .unwrap();

            Self {
                holder: PluginServiceHolder::Full(service),
                dialect: ScriptedDialect::with_roles(roles),
                parser: MockParser,
                core: Arc::new(CoreServicesContainer::new()),
                providers: ConnectionProviderManager::new(),
                plugins: vec![ConnectionPlugin::DefaultConnectionPlugin(
                    DefaultConnectionPlugin::new(),
                )],
                props,
            }
        }

        fn topology(self, hosts: Vec<HostSpec>) -> Self {
            self.holder.set_hosts(hosts);
            self
        }

        fn prop(mut self, name: &str, value: &str) -> Self {
            self.props.set(name, value);
            self
        }

        fn provider(self, provider: Arc<dyn HostListProvider>) -> Self {
            HostListProviderService::set_host_list_provider(self.holder.expect_full(), provider);
            self
        }

        fn ctx(&self) -> PipelineContext<'_, ScriptedDialect, MockParser> {
            PipelineContext::new(
                self.props.clone(),
                &self.dialect,
                &self.parser,
                &self.holder,
                Arc::clone(&self.core),
                &self.providers,
                #[cfg(feature = "iam")]
                None,
            )
        }

        fn routed_host(&self) -> Option<String> {
            self.holder.routed_host_spec().map(|host| host.host)
        }
    }

    type OpenOutcome = Result<(), PluginError>;

    /// Records the hosts the terminal was asked to connect to and replays a scripted
    /// sequence of outcomes. Attempts past the end of the script succeed.
    struct OpenLog {
        hosts: Mutex<Vec<String>>,
        outcomes: Mutex<VecDeque<OpenOutcome>>,
    }

    impl OpenLog {
        fn new(outcomes: impl IntoIterator<Item = OpenOutcome>) -> Arc<Self> {
            Arc::new(Self {
                hosts: Mutex::new(Vec::new()),
                outcomes: Mutex::new(outcomes.into_iter().collect()),
            })
        }

        fn always_ok() -> Arc<Self> {
            Self::new(Vec::new())
        }

        fn hosts(&self) -> Vec<String> {
            self.hosts.lock().unwrap().clone()
        }
    }

    fn terminal(log: Arc<OpenLog>) -> Box<OpenFunc<'static, ScriptedDialect>> {
        Box::new(move |host_spec: &HostSpec| {
            let host_name = host_spec.host.clone();
            let log = Arc::clone(&log);
            Box::pin(async move {
                log.hosts.lock().unwrap().push(host_name);
                match log.outcomes.lock().unwrap().pop_front() {
                    Some(Err(error)) => Err(error),
                    Some(Ok(())) | None => Ok(MockWrapper::new()),
                }
            }) as Pin<Box<dyn Future<Output = Result<MockWrapper, PluginError>> + Send>>
        })
    }

    /// A host list provider that answers a bounded topology wait with a fixed outcome and
    /// records how it was called, so tests can drive the topology-wait path.
    struct StagedProvider {
        after_wait: Result<Vec<HostSpec>, &'static str>,
        wait_calls: Mutex<Vec<(bool, u64)>>,
    }

    impl StagedProvider {
        fn fetching(hosts: Vec<HostSpec>) -> Arc<Self> {
            Arc::new(Self {
                after_wait: Ok(hosts),
                wait_calls: Mutex::new(Vec::new()),
            })
        }

        fn timing_out() -> Arc<Self> {
            Arc::new(Self {
                after_wait: Err("topology not updated"),
                wait_calls: Mutex::new(Vec::new()),
            })
        }

        fn wait_calls(&self) -> Vec<(bool, u64)> {
            self.wait_calls.lock().unwrap().clone()
        }

        fn outcome(&self) -> Result<Vec<HostSpec>, PluginError> {
            match &self.after_wait {
                Ok(hosts) => Ok(hosts.clone()),
                Err(message) => Err(PluginError::timeout(*message)),
            }
        }
    }

    #[async_trait]
    impl HostListProvider for StagedProvider {
        async fn refresh(&self, _props: &Properties) -> Result<Vec<HostSpec>, PluginError> {
            Ok(Vec::new())
        }

        async fn force_refresh(&self, _props: &Properties) -> Result<Vec<HostSpec>, PluginError> {
            self.outcome()
        }

        async fn force_refresh_with_timeout(
            &self,
            _props: &Properties,
            verify_writer: bool,
            timeout_ms: u64,
        ) -> Result<Option<Vec<HostSpec>>, PluginError> {
            self.wait_calls
                .lock()
                .unwrap()
                .push((verify_writer, timeout_ms));
            // An expired wait is reported as no topology, as the real providers do.
            match self.outcome() {
                Ok(hosts) => Ok(Some(hosts)),
                Err(PluginError::Timeout(_)) => Ok(None),
                Err(e) => Err(e),
            }
        }

        fn cluster_id(&self) -> &str {
            "staged"
        }

        async fn get_current_topology(
            &self,
            _executor: &mut dyn QueryExecutor,
            _topology_utils: &dyn TopologyUtils,
        ) -> Result<Vec<HostSpec>, PluginError> {
            Ok(Vec::new())
        }
    }

    fn wait_topology() -> Vec<HostSpec> {
        vec![
            host(WAIT_WRITER_INSTANCE, HostRole::Writer),
            host(WAIT_READER_INSTANCE, HostRole::Reader),
        ]
    }

    fn cluster_topology() -> Vec<HostSpec> {
        vec![
            host(INSTANCE_1, HostRole::Writer),
            host(INSTANCE_2, HostRole::Reader),
        ]
    }

    #[test]
    fn subscribes_to_open_and_init_host_provider() {
        let plugin = InitialConnectionPlugin::new();
        let methods = ConnectionPluginTrait::subscribed_methods(&plugin);
        assert!(methods.contains(&db_method::OPEN));
        assert!(methods.contains(&db_method::INIT_HOST_PROVIDER));
        // force_open belongs to monitors, which must not be re-routed.
        assert!(!methods.contains(&db_method::FORCE_OPEN));
        assert!(!methods.contains(&db_method::ALL));
    }

    #[tokio::test]
    async fn reader_cluster_substitutes_a_reader_and_verifies_it() {
        let env = Env::new(READER_CLUSTER, [true]).topology(cluster_topology());
        let ctx = env.ctx();
        let log = OpenLog::always_ok();
        let terminal_fn = terminal(Arc::clone(&log));

        let result = InitialConnectionPlugin::new()
            .open(
                &env.plugins,
                &host(READER_CLUSTER, HostRole::Unknown),
                &ctx,
                false,
                &*terminal_fn,
            )
            .await;

        assert!(result.is_ok(), "unexpected error: {:?}", result.err());
        assert_eq!(log.hosts(), vec![INSTANCE_2.to_string()]);
        assert_eq!(env.routed_host(), Some(INSTANCE_2.to_string()));
    }

    #[tokio::test]
    async fn writer_cluster_substitutes_the_writer_and_verifies_it() {
        let env = Env::new(WRITER_CLUSTER, [false]).topology(cluster_topology());
        let ctx = env.ctx();
        let log = OpenLog::always_ok();
        let terminal_fn = terminal(Arc::clone(&log));

        let result = InitialConnectionPlugin::new()
            .open(
                &env.plugins,
                &host(WRITER_CLUSTER, HostRole::Unknown),
                &ctx,
                false,
                &*terminal_fn,
            )
            .await;

        assert!(result.is_ok(), "unexpected error: {:?}", result.err());
        assert_eq!(log.hosts(), vec![INSTANCE_1.to_string()]);
        assert_eq!(env.routed_host(), Some(INSTANCE_1.to_string()));
    }

    /// An empty role script makes any host-role query fail, so these endpoints are only
    /// handled correctly if neither substitution nor verification is attempted.
    #[rstest]
    #[case::instance(INSTANCE_1)]
    #[case::proxy(PROXY)]
    #[case::custom_cluster(CUSTOM_CLUSTER)]
    #[tokio::test]
    async fn endpoints_without_substitution_or_verification_pass_through(#[case] host_name: &str) {
        let env = Env::new(host_name, []).topology(cluster_topology());
        let ctx = env.ctx();
        let log = OpenLog::always_ok();
        let terminal_fn = terminal(Arc::clone(&log));

        let result = InitialConnectionPlugin::new()
            .open(
                &env.plugins,
                &host(host_name, HostRole::Unknown),
                &ctx,
                false,
                &*terminal_fn,
            )
            .await;

        assert!(result.is_ok(), "unexpected error: {:?}", result.err());
        assert_eq!(log.hosts(), vec![host_name.to_string()]);
        assert_eq!(env.routed_host(), Some(host_name.to_string()));
    }

    #[tokio::test]
    async fn non_initial_connections_pass_through() {
        let env = Env::new(WRITER_CLUSTER, []).topology(cluster_topology());
        // A registered current host marks this as a reconnection rather than the first
        // connection, which disables both substitution and verification.
        env.holder
            .set_current_host(host(INSTANCE_1, HostRole::Writer));
        let ctx = env.ctx();
        let log = OpenLog::always_ok();
        let terminal_fn = terminal(Arc::clone(&log));

        let result = InitialConnectionPlugin::new()
            .open(
                &env.plugins,
                &host(WRITER_CLUSTER, HostRole::Unknown),
                &ctx,
                false,
                &*terminal_fn,
            )
            .await;

        assert!(result.is_ok(), "unexpected error: {:?}", result.err());
        assert_eq!(log.hosts(), vec![WRITER_CLUSTER.to_string()]);
    }

    #[tokio::test]
    async fn wrong_role_is_retried() {
        // The first role query reports a writer, the second a reader.
        let env = Env::new(READER_CLUSTER, [false, true]).topology(cluster_topology());
        let ctx = env.ctx();
        let log = OpenLog::always_ok();
        let terminal_fn = terminal(Arc::clone(&log));

        let result = InitialConnectionPlugin::new()
            .open(
                &env.plugins,
                &host(READER_CLUSTER, HostRole::Unknown),
                &ctx,
                false,
                &*terminal_fn,
            )
            .await;

        assert!(result.is_ok(), "unexpected error: {:?}", result.err());
        assert_eq!(
            log.hosts(),
            vec![INSTANCE_2.to_string(), INSTANCE_2.to_string()]
        );
    }

    #[tokio::test]
    async fn persistent_role_mismatch_times_out() {
        let env = Env::new(READER_CLUSTER, [false])
            .topology(cluster_topology())
            .prop(OPEN_CONNECTION_RETRY_TIMEOUT_MS.name, "0");
        let ctx = env.ctx();
        let log = OpenLog::always_ok();
        let terminal_fn = terminal(Arc::clone(&log));

        let result = InitialConnectionPlugin::new()
            .open(
                &env.plugins,
                &host(READER_CLUSTER, HostRole::Unknown),
                &ctx,
                false,
                &*terminal_fn,
            )
            .await;

        assert!(matches!(result, Err(PluginError::Timeout(_))));
        // A zero retry timeout still gets one attempt.
        assert_eq!(log.hosts(), vec![INSTANCE_2.to_string()]);
        assert_eq!(env.routed_host(), None);
    }

    #[tokio::test]
    async fn reader_request_falls_back_to_the_writer_when_no_readers_exist() {
        let env =
            Env::new(READER_CLUSTER, [false]).topology(vec![host(INSTANCE_1, HostRole::Writer)]);
        let ctx = env.ctx();
        let log = OpenLog::always_ok();
        let terminal_fn = terminal(Arc::clone(&log));

        let result = InitialConnectionPlugin::new()
            .open(
                &env.plugins,
                &host(READER_CLUSTER, HostRole::Unknown),
                &ctx,
                false,
                &*terminal_fn,
            )
            .await;

        // No reader to select, so the endpoint from the URL is used, and the writer it
        // resolves to is kept rather than retried until the timeout.
        assert!(result.is_ok(), "unexpected error: {:?}", result.err());
        assert_eq!(log.hosts(), vec![READER_CLUSTER.to_string()]);
        assert_eq!(env.routed_host(), Some(READER_CLUSTER.to_string()));
    }

    #[tokio::test]
    async fn empty_topology_connects_through_the_original_endpoint() {
        let env = Env::new(WRITER_CLUSTER, [false]);
        let ctx = env.ctx();
        let log = OpenLog::always_ok();
        let terminal_fn = terminal(Arc::clone(&log));

        let result = InitialConnectionPlugin::new()
            .open(
                &env.plugins,
                &host(WRITER_CLUSTER, HostRole::Unknown),
                &ctx,
                false,
                &*terminal_fn,
            )
            .await;

        assert!(result.is_ok(), "unexpected error: {:?}", result.err());
        assert_eq!(log.hosts(), vec![WRITER_CLUSTER.to_string()]);
    }

    #[tokio::test]
    async fn topology_holding_only_the_cluster_endpoint_is_not_substituted() {
        let env = Env::new(WRITER_CLUSTER, [false])
            .topology(vec![host(WRITER_CLUSTER, HostRole::Writer)]);
        let ctx = env.ctx();
        let log = OpenLog::always_ok();
        let terminal_fn = terminal(Arc::clone(&log));

        let result = InitialConnectionPlugin::new()
            .open(
                &env.plugins,
                &host(WRITER_CLUSTER, HostRole::Unknown),
                &ctx,
                false,
                &*terminal_fn,
            )
            .await;

        assert!(result.is_ok(), "unexpected error: {:?}", result.err());
        assert_eq!(log.hosts(), vec![WRITER_CLUSTER.to_string()]);
    }

    #[tokio::test]
    async fn network_failure_marks_the_host_unavailable_and_retries() {
        let env =
            Env::new(WRITER_CLUSTER, [false]).topology(vec![host(INSTANCE_1, HostRole::Writer)]);
        let ctx = env.ctx();
        let log = OpenLog::new([Err(driver_error(SQL_STATE_NETWORK))]);
        let terminal_fn = terminal(Arc::clone(&log));

        let result = InitialConnectionPlugin::new()
            .open(
                &env.plugins,
                &host(WRITER_CLUSTER, HostRole::Unknown),
                &ctx,
                false,
                &*terminal_fn,
            )
            .await;

        assert!(result.is_ok(), "unexpected error: {:?}", result.err());
        assert_eq!(
            log.hosts(),
            vec![INSTANCE_1.to_string(), INSTANCE_1.to_string()]
        );
        assert_eq!(
            env.holder.all_hosts()[0].raw_availability(),
            HostAvailability::NotAvailable
        );
    }

    #[tokio::test]
    async fn login_failure_is_not_retried() {
        let env = Env::new(WRITER_CLUSTER, [false]).topology(cluster_topology());
        let ctx = env.ctx();
        let log = OpenLog::new([Err(driver_error(SQL_STATE_LOGIN))]);
        let terminal_fn = terminal(Arc::clone(&log));

        let result = InitialConnectionPlugin::new()
            .open(
                &env.plugins,
                &host(WRITER_CLUSTER, HostRole::Unknown),
                &ctx,
                false,
                &*terminal_fn,
            )
            .await;

        assert!(matches!(result, Err(PluginError::Driver(_))));
        assert_eq!(log.hosts(), vec![INSTANCE_1.to_string()]);
        // The host is left available: the credentials failed, not the host.
        assert_eq!(
            env.holder.all_hosts()[0].raw_availability(),
            HostAvailability::Available
        );
    }

    #[tokio::test]
    async fn read_only_failure_is_retried_when_a_writer_is_wanted() {
        let env =
            Env::new(WRITER_CLUSTER, [false]).topology(vec![host(INSTANCE_1, HostRole::Writer)]);
        let ctx = env.ctx();
        let log = OpenLog::new([Err(driver_error(SQL_STATE_READ_ONLY))]);
        let terminal_fn = terminal(Arc::clone(&log));

        let result = InitialConnectionPlugin::new()
            .open(
                &env.plugins,
                &host(WRITER_CLUSTER, HostRole::Unknown),
                &ctx,
                false,
                &*terminal_fn,
            )
            .await;

        assert!(result.is_ok(), "unexpected error: {:?}", result.err());
        assert_eq!(log.hosts().len(), 2);
    }

    #[tokio::test]
    async fn read_only_failure_is_propagated_when_a_reader_is_wanted() {
        let env = Env::new(READER_CLUSTER, [true]).topology(cluster_topology());
        let ctx = env.ctx();
        let log = OpenLog::new([Err(driver_error(SQL_STATE_READ_ONLY))]);
        let terminal_fn = terminal(Arc::clone(&log));

        let result = InitialConnectionPlugin::new()
            .open(
                &env.plugins,
                &host(READER_CLUSTER, HostRole::Unknown),
                &ctx,
                false,
                &*terminal_fn,
            )
            .await;

        assert!(matches!(result, Err(PluginError::Driver(_))));
        assert_eq!(log.hosts(), vec![INSTANCE_2.to_string()]);
    }

    #[tokio::test]
    async fn unclassified_failure_is_propagated() {
        let env = Env::new(WRITER_CLUSTER, [false]).topology(cluster_topology());
        let ctx = env.ctx();
        let log = OpenLog::new([Err(driver_error(SQL_STATE_SYNTAX))]);
        let terminal_fn = terminal(Arc::clone(&log));

        let result = InitialConnectionPlugin::new()
            .open(
                &env.plugins,
                &host(WRITER_CLUSTER, HostRole::Unknown),
                &ctx,
                false,
                &*terminal_fn,
            )
            .await;

        assert!(matches!(result, Err(PluginError::Driver(_))));
        assert_eq!(log.hosts().len(), 1);
    }

    #[tokio::test]
    async fn unsupported_host_selector_strategy_is_rejected() {
        let env = Env::new(READER_CLUSTER, [])
            .topology(cluster_topology())
            .prop(
                INITIAL_CONNECTION_HOST_SELECTOR_STRATEGY.name,
                "leastConnections",
            );
        let ctx = env.ctx();
        let log = OpenLog::always_ok();
        let terminal_fn = terminal(Arc::clone(&log));

        let result = InitialConnectionPlugin::new()
            .open(
                &env.plugins,
                &host(READER_CLUSTER, HostRole::Unknown),
                &ctx,
                false,
                &*terminal_fn,
            )
            .await;

        let error = result.expect_err("expected a configuration error");
        assert!(matches!(error, PluginError::Configuration(_)));
        assert!(
            error
                .to_string()
                .contains(INITIAL_CONNECTION_HOST_SELECTOR_STRATEGY.name)
        );
        assert!(log.hosts().is_empty());
    }

    #[tokio::test]
    async fn substitution_can_be_disabled_while_verification_still_runs() {
        let env = Env::new(WRITER_CLUSTER, [false])
            .topology(cluster_topology())
            .prop(ENDPOINT_SUBSTITUTION_ROLE.name, "none");
        let ctx = env.ctx();
        let log = OpenLog::always_ok();
        let terminal_fn = terminal(Arc::clone(&log));

        let result = InitialConnectionPlugin::new()
            .open(
                &env.plugins,
                &host(WRITER_CLUSTER, HostRole::Unknown),
                &ctx,
                false,
                &*terminal_fn,
            )
            .await;

        assert!(result.is_ok(), "unexpected error: {:?}", result.err());
        assert_eq!(log.hosts(), vec![WRITER_CLUSTER.to_string()]);
    }

    #[tokio::test]
    async fn both_features_disabled_is_a_single_pass_through() {
        // The empty role script would make any verification fail.
        let env = Env::new(WRITER_CLUSTER, [])
            .topology(cluster_topology())
            .prop(ENDPOINT_SUBSTITUTION_ROLE.name, "none")
            .prop(VERIFY_OPENED_CONNECTION_ROLE.name, "none");
        let ctx = env.ctx();
        let log = OpenLog::always_ok();
        let terminal_fn = terminal(Arc::clone(&log));

        let result = InitialConnectionPlugin::new()
            .open(
                &env.plugins,
                &host(WRITER_CLUSTER, HostRole::Unknown),
                &ctx,
                false,
                &*terminal_fn,
            )
            .await;

        assert!(result.is_ok(), "unexpected error: {:?}", result.err());
        assert_eq!(log.hosts(), vec![WRITER_CLUSTER.to_string()]);
        assert_eq!(env.routed_host(), Some(WRITER_CLUSTER.to_string()));
    }

    #[tokio::test]
    async fn topology_wait_substitutes_an_instance_once_the_topology_arrives() {
        // Only the cluster endpoint is known up front, so the first candidate lookup comes
        // up empty and the connection is opened through it.
        let provider = StagedProvider::fetching(wait_topology());
        let env = Env::new(WAIT_READER_CLUSTER, [true])
            .topology(vec![host(WAIT_READER_CLUSTER, HostRole::Reader)])
            .provider(Arc::clone(&provider) as Arc<dyn HostListProvider>)
            .prop(WAIT_FOR_INITIAL_TOPOLOGY_MS.name, "500");
        let ctx = env.ctx();
        let log = OpenLog::always_ok();
        let terminal_fn = terminal(Arc::clone(&log));

        let result = InitialConnectionPlugin::new()
            .open(
                &env.plugins,
                &host(WAIT_READER_CLUSTER, HostRole::Unknown),
                &ctx,
                false,
                &*terminal_fn,
            )
            .await;

        assert!(result.is_ok(), "unexpected error: {:?}", result.err());
        // The fallback connection is replaced by one to the selected reader instance.
        assert_eq!(
            log.hosts(),
            vec![
                WAIT_READER_CLUSTER.to_string(),
                WAIT_READER_INSTANCE.to_string()
            ]
        );
        assert_eq!(env.routed_host(), Some(WAIT_READER_INSTANCE.to_string()));
        assert_eq!(provider.wait_calls(), vec![(true, 500)]);
    }

    #[tokio::test]
    async fn topology_wait_disabled_keeps_the_fallback_connection() {
        let provider = StagedProvider::fetching(wait_topology());
        let env = Env::new(WAIT_READER_CLUSTER, [true])
            .topology(vec![host(WAIT_READER_CLUSTER, HostRole::Reader)])
            .provider(Arc::clone(&provider) as Arc<dyn HostListProvider>);
        let ctx = env.ctx();
        let log = OpenLog::always_ok();
        let terminal_fn = terminal(Arc::clone(&log));

        let result = InitialConnectionPlugin::new()
            .open(
                &env.plugins,
                &host(WAIT_READER_CLUSTER, HostRole::Unknown),
                &ctx,
                false,
                &*terminal_fn,
            )
            .await;

        assert!(result.is_ok(), "unexpected error: {:?}", result.err());
        assert_eq!(log.hosts(), vec![WAIT_READER_CLUSTER.to_string()]);
        assert_eq!(env.routed_host(), Some(WAIT_READER_CLUSTER.to_string()));
        // The topology is still refreshed so a later pass can substitute, but as a plain
        // refresh rather than a writer-verifying wait.
        let calls = provider.wait_calls();
        assert_eq!(calls.len(), 1);
        assert!(
            !calls[0].0,
            "expected a plain refresh, got a writer-verifying wait"
        );
    }

    #[tokio::test]
    async fn topology_wait_timeout_keeps_the_fallback_connection() {
        let provider = StagedProvider::timing_out();
        let env = Env::new(WAIT_READER_CLUSTER, [true])
            .topology(vec![host(WAIT_READER_CLUSTER, HostRole::Reader)])
            .provider(Arc::clone(&provider) as Arc<dyn HostListProvider>)
            .prop(WAIT_FOR_INITIAL_TOPOLOGY_MS.name, "500");
        let ctx = env.ctx();
        let log = OpenLog::always_ok();
        let terminal_fn = terminal(Arc::clone(&log));

        let result = InitialConnectionPlugin::new()
            .open(
                &env.plugins,
                &host(WAIT_READER_CLUSTER, HostRole::Unknown),
                &ctx,
                false,
                &*terminal_fn,
            )
            .await;

        assert!(result.is_ok(), "unexpected error: {:?}", result.err());
        assert_eq!(log.hosts(), vec![WAIT_READER_CLUSTER.to_string()]);
        assert_eq!(provider.wait_calls(), vec![(true, 500)]);
    }

    #[tokio::test]
    async fn reader_substitution_is_rejected_for_a_writer_cluster_endpoint() {
        let env = Env::new(WRITER_CLUSTER, [])
            .topology(cluster_topology())
            .prop(ENDPOINT_SUBSTITUTION_ROLE.name, "reader");
        let ctx = env.ctx();
        let log = OpenLog::always_ok();
        let terminal_fn = terminal(Arc::clone(&log));

        let result = InitialConnectionPlugin::new()
            .open(
                &env.plugins,
                &host(WRITER_CLUSTER, HostRole::Unknown),
                &ctx,
                false,
                &*terminal_fn,
            )
            .await;

        let error = result.expect_err("expected a configuration error");
        assert!(matches!(error, PluginError::Configuration(_)));
        assert!(error.to_string().contains(ENDPOINT_SUBSTITUTION_ROLE.name));
        // The misconfiguration is caught before any connection is attempted.
        assert!(log.hosts().is_empty());
    }
}
