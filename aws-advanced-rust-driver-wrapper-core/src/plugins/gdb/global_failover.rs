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

//! Choosing a failover target inside an Aurora Global Database.
//!
//! Two things make this different from single-region failover. Candidates are
//! filtered by region as well as role, and the filter to apply is not known until
//! the new writer has been elected: a failover that keeps the writer in the home
//! region calls for a different mode than one that moves it to another continent.
//! Both modes are therefore configured up front, and the one to use is selected
//! from where the new writer landed.

use std::collections::HashSet;
use std::sync::Mutex;

use tokio::time::{Duration, Instant};

use crate::{
    ConnectionStringParser, DriverDialect, HostSpec, PipelineContext, PluginError,
    PluginServiceHolder, Properties, RdsUrlType,
    failover_error::FailoverError,
    gdb::{RegionPosition, Regions},
    plugins::{
        connection_plugin::{ConnectionPlugin as ConnectionPluginEnum, PluginType},
        failover::{
            failover_core::FailoverCore,
            failover_plugin::{FAILOVER_READER_HOST_SELECTOR_STRATEGY, FAILOVER_TIMEOUT_MS},
        },
        gdb::{
            gdb_failover_mode::GdbFailoverMode,
            gdb_failover_plugin::{
                ACTIVE_HOME_FAILOVER_MODE, FAILOVER_HOME_REGION, INACTIVE_HOME_FAILOVER_MODE,
            },
        },
    },
    property_definition, retry_util, utils,
};

/// The resolved configuration, available once the first connection is opened.
#[derive(Debug, Clone)]
struct Resolved {
    regions: Regions,
    /// Applied when the new writer is in the home region.
    active_home: GdbFailoverMode,
    /// Applied when the new writer is outside it.
    inactive_home: GdbFailoverMode,
}

/// Global database failover: candidates are filtered by role and by region, with
/// the filter chosen from the new writer's region.
#[derive(Debug, Default)]
pub(crate) struct GlobalFailover {
    resolved: Mutex<Option<Resolved>>,
}

impl GlobalFailover {
    pub(crate) fn new() -> Self {
        Self {
            resolved: Mutex::new(None),
        }
    }

    /// Resolve the home region and both modes, rejecting a configuration that
    /// could not work.
    ///
    /// Everything here fails at connect time rather than at the first failover,
    /// because a global cluster misconfiguration is otherwise invisible until the
    /// moment it matters least.
    pub(crate) fn init(
        &self,
        url_type: RdsUrlType,
        initial_host: &str,
        props: &Properties,
    ) -> Result<(), PluginError> {
        let regions =
            Regions::resolve(FAILOVER_HOME_REGION.get_string(props), initial_host, props)?;

        let active_home = Self::resolve_mode(&ACTIVE_HOME_FAILOVER_MODE, url_type, props)?;
        let inactive_home = Self::resolve_mode(&INACTIVE_HOME_FAILOVER_MODE, url_type, props)?;

        // Most of this is defaulted rather than configured, so without a record of
        // what was resolved a later failover's choice of host cannot be explained.
        log::debug!(
            "global database failover: home region {}, reachable regions [{}], mode \
             {active_home} while the writer is in the home region and {inactive_home} while it is not",
            regions.home_region(),
            Self::describe_regions(regions.accessible_regions()),
        );

        *self.resolved.lock().unwrap() = Some(Resolved {
            regions,
            active_home,
            inactive_home,
        });
        Ok(())
    }

    /// The reachable regions as a stable, sorted list, for a log line.
    fn describe_regions(regions: Option<&HashSet<String>>) -> String {
        match regions {
            Some(regions) => {
                let mut listed: Vec<&str> = regions.iter().map(String::as_str).collect();
                listed.sort_unstable();
                listed.join(", ")
            }
            None => "unrestricted".to_string(),
        }
    }

    /// A mode from its property, or inferred from the endpoint the user dialled.
    fn resolve_mode(
        property: &crate::properties::WrapperProperty,
        url_type: RdsUrlType,
        props: &Properties,
    ) -> Result<GdbFailoverMode, PluginError> {
        if let Some(mode) = GdbFailoverMode::parse(property.get_string(props))? {
            return Ok(mode);
        }

        // A writer endpoint means the caller wants the writer. Anything else is
        // treated as wanting a local host, preferring the writer over a remote reader.
        Ok(
            if url_type == RdsUrlType::RdsWriterCluster
                || url_type == RdsUrlType::RdsGlobalWriterCluster
            {
                GdbFailoverMode::StrictWriter
            } else {
                GdbFailoverMode::HomeReaderOrWriter
            },
        )
    }

    fn resolved(&self) -> Option<Resolved> {
        self.resolved.lock().unwrap().clone()
    }

    /// The mode that applies to a writer sitting at `position`.
    ///
    /// A position that could not be read falls to the home mode: a writer whose
    /// region is unreadable is far more often a topology or endpoint-template gap
    /// than a genuine cross-region election, and the home mode is the one the user
    /// configured for ordinary operation.
    fn mode_for(resolved: &Resolved, position: Option<RegionPosition>) -> GdbFailoverMode {
        if position == Some(RegionPosition::OutOfHome) {
            resolved.inactive_home
        } else {
            resolved.active_home
        }
    }

    /// Whether a read-only error should move the connection.
    ///
    /// The host that reported the error is the one that was demoted, so its region
    /// decides which mode is in force. Reports false before configuration has been
    /// resolved, which leaves a read-only error to surface to the caller rather
    /// than triggering a failover the plugin cannot yet reason about.
    pub(crate) fn is_strict_writer_mode<D: DriverDialect + 'static>(
        &self,
        plugin_service: &PluginServiceHolder<D>,
    ) -> bool {
        let Some(resolved) = self.resolved() else {
            return false;
        };
        let position = plugin_service
            .current_host()
            .and_then(|host| resolved.regions.region_position(&host.host));

        Self::mode_for(&resolved, position).is_writer_only()
    }

    /// The modes in force, for diagnostics and tests.
    #[cfg(test)]
    pub(crate) fn modes(&self) -> Option<(GdbFailoverMode, GdbFailoverMode)> {
        self.resolved()
            .map(|resolved| (resolved.active_home, resolved.inactive_home))
    }

    /// The resolved regions, for diagnostics and tests.
    #[cfg(test)]
    pub(crate) fn regions(&self) -> Option<Regions> {
        self.resolved().map(|resolved| resolved.regions)
    }

    /// The hosts `mode` would accept out of the current topology.
    ///
    /// Re-evaluated on every retry pass, because the point of retrying is that
    /// topology is still settling.
    // `HostSpec` has interior mutability (its availability is behind a lock), but
    // it is only read while used as a set key here, so the key hashes stay stable.
    #[allow(clippy::mutable_key_type)]
    fn allowed_hosts(
        resolved: &Resolved,
        mode: GdbFailoverMode,
        hosts: Vec<HostSpec>,
    ) -> HashSet<HostSpec> {
        hosts
            .into_iter()
            .filter(|host| {
                mode.accepts(host.role, resolved.regions.region_position(&host.host))
                    && resolved.regions.is_in_accessible_region(&host.host)
            })
            .collect()
    }

    /// Why failover found no writer to follow. The host list arrives already
    /// filtered by the reachable regions, so a writer that moved to an excluded
    /// region is gone before failover looks for one; naming the restriction points
    /// at the configuration rather than at the cluster.
    fn no_reachable_writer_cause(resolved: &Resolved) -> String {
        match resolved.regions.accessible_regions() {
            Some(regions) => {
                let mut listed: Vec<&str> = regions.iter().map(String::as_str).collect();
                listed.sort_unstable();
                format!(
                    "no writer was found among the hosts this application can reach; '{}' is \
                     limited to [{}], which excludes any region the writer may have moved to",
                    property_definition::GDB_ACCESSIBLE_REGIONS.name,
                    listed.join(", ")
                )
            }
            None => "no writer was found in the refreshed global topology".to_string(),
        }
    }

    pub(crate) async fn failover<D, P>(
        &self,
        core: &FailoverCore,
        plugins: &[ConnectionPluginEnum],
        plugin_service: &PluginServiceHolder<D>,
        props: &Properties,
        ctx: &PipelineContext<'_, D, P>,
    ) -> Result<(), PluginError>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        let resolved = self.resolved().ok_or_else(|| {
            PluginError::Failover(FailoverError::Failed {
                cause: "global database failover ran before its configuration was resolved".into(),
            })
        })?;

        let timeout_ms = FAILOVER_TIMEOUT_MS
            .get_u64(props)
            .ok_or_else(|| PluginError::from("Failed to parse failover timeout ms setting."))?;
        // One budget for the whole operation: the election wait and the connection
        // attempts are phases of the same failover, so whatever the wait spends is
        // gone from what the attempts get.
        let deadline = Instant::now() + Duration::from_millis(timeout_ms);

        // Returns once the control plane has settled on a writer. A refresh that
        // could not confirm one is a failed failover, not a transport error.
        let refreshed = plugin_service
            .force_refresh_host_list_with_timeout(plugins, props, true, timeout_ms)
            .await
            .map_err(|e| {
                PluginError::Failover(FailoverError::Failed {
                    cause: format!("unable to refresh host list: {e}").into(),
                })
            })?;
        if !refreshed {
            return Err(PluginError::Failover(FailoverError::Failed {
                cause: "unable to refresh host list".into(),
            }));
        }

        let writer = utils::get_writer(plugin_service.all_hosts()).ok_or_else(|| {
            PluginError::Failover(FailoverError::Failed {
                cause: Self::no_reachable_writer_cause(&resolved).into(),
            })
        })?;

        // The mode follows the new writer, not the host that failed: a cross-region
        // election is exactly the case the second mode exists for.
        let position = resolved.regions.region_position(&writer.host);
        let mode = Self::mode_for(&resolved, position);

        log::debug!(
            "global database failover: the new writer {} is {}, so mode {mode} applies",
            writer.host_and_port(),
            match position {
                Some(RegionPosition::InHome) => "in the home region",
                Some(RegionPosition::OutOfHome) => "outside the home region",
                None => "in a region that cannot be read from its endpoint",
            }
        );
        if position.is_none() {
            // Worth a warning rather than a debug line: the mode about to run was
            // chosen by a fallback rather than from evidence, and the usual reason
            // is that topology discovery has not produced instance hosts yet, so
            // this candidate is the connection endpoint itself.
            log::warn!(
                "global database failover: no region could be read from the writer candidate \
                 {}, so the home-region mode {mode} is being applied rather than one chosen \
                 from where the writer actually landed.",
                writer.host_and_port()
            );
        }

        if mode.is_writer_only() {
            if !resolved.regions.is_in_accessible_region(&writer.host) {
                return Err(PluginError::Failover(FailoverError::Failed {
                    cause: format!(
                        "the new writer {} is not in a region this application can reach, and \
                         the failover mode accepts only the writer",
                        writer.host_and_port()
                    )
                    .into(),
                }));
            }
            return self
                .failover_to_writer(core, plugins, plugin_service, props, &writer, deadline, ctx)
                .await;
        }

        self.failover_to_allowed_host(
            core,
            &resolved,
            mode,
            plugins,
            plugin_service,
            props,
            deadline,
            ctx,
        )
        .await
    }

    // Each parameter is a distinct piece of the failover's state; bundling them
    // into a struct would only move the argument list elsewhere.
    #[allow(clippy::too_many_arguments)]
    async fn failover_to_writer<D, P>(
        &self,
        core: &FailoverCore,
        plugins: &[ConnectionPluginEnum],
        plugin_service: &PluginServiceHolder<D>,
        props: &Properties,
        writer: &HostSpec,
        deadline: Instant,
        ctx: &PipelineContext<'_, D, P>,
    ) -> Result<(), PluginError>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        let outcome = retry_util::get_writer_connection(
            plugins,
            plugin_service,
            props,
            Some(PluginType::GdbFailover),
            true,
            deadline,
            ctx,
        )
        .await;

        match outcome {
            Ok((conn, host_spec)) => {
                let _ = plugin_service.set_current_connection(plugins, conn, host_spec, None);
                Err(PluginError::Failover(
                    core.return_failover_success(plugin_service),
                ))
            }
            Err(PluginError::Timeout(msg)) => Err(PluginError::Failover(FailoverError::Failed {
                cause: format!(
                    "unable to connect to the new writer {}: {msg}",
                    writer.host_and_port()
                )
                .into(),
            })),
            Err(err) => Err(err),
        }
    }

    // Each parameter is a distinct piece of the failover's state; bundling them
    // into a struct would only move the argument list elsewhere.
    #[allow(clippy::too_many_arguments)]
    async fn failover_to_allowed_host<D, P>(
        &self,
        core: &FailoverCore,
        resolved: &Resolved,
        mode: GdbFailoverMode,
        plugins: &[ConnectionPluginEnum],
        plugin_service: &PluginServiceHolder<D>,
        props: &Properties,
        deadline: Instant,
        ctx: &PipelineContext<'_, D, P>,
    ) -> Result<(), PluginError>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        let strategy = FAILOVER_READER_HOST_SELECTOR_STRATEGY.get_string(props);
        let candidates = resolved.clone();

        let outcome = retry_util::get_allowed_connection(
            plugins,
            plugin_service,
            props,
            Some(PluginType::GdbFailover),
            || {
                // Draw from the allowed host list rather than raw topology, so
                // blocked hosts stay excluded.
                let hosts = plugin_service.hosts(&ctx.core_services);
                Some(Self::allowed_hosts(&candidates, mode, hosts))
            },
            strategy,
            mode.verify_role(),
            deadline,
            ctx,
        )
        .await;

        match outcome {
            Ok((conn, host_spec)) => {
                let _ = plugin_service.set_current_connection(plugins, conn, host_spec, None);
                Err(PluginError::Failover(
                    core.return_failover_success(plugin_service),
                ))
            }
            Err(PluginError::Timeout(msg)) => Err(PluginError::Failover(FailoverError::Failed {
                cause: format!(
                    "unable to connect to any host accepted by failover mode '{mode}': {msg}"
                )
                .into(),
            })),
            Err(err) => Err(err),
        }
    }
}

/// The role a mode demands, exposed so the plugin can report it.
#[cfg(test)]
impl GlobalFailover {
    pub(crate) fn mode_for_writer_at(
        &self,
        position: Option<RegionPosition>,
    ) -> Option<GdbFailoverMode> {
        self.resolved()
            .map(|resolved| Self::mode_for(&resolved, position))
    }

    #[allow(clippy::mutable_key_type)]
    pub(crate) fn candidates_for(
        &self,
        mode: GdbFailoverMode,
        hosts: Vec<HostSpec>,
    ) -> Option<HashSet<HostSpec>> {
        self.resolved()
            .map(|resolved| Self::allowed_hosts(&resolved, mode, hosts))
    }

    pub(crate) fn no_writer_cause(&self) -> Option<String> {
        self.resolved()
            .map(|resolved| Self::no_reachable_writer_cause(&resolved))
    }
}
