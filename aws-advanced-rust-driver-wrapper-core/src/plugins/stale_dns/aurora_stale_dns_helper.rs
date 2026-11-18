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

use std::sync::Mutex;

use crate::{
    ConnectionPlugin, ConnectionStringParser, DriverDialect, HostRole, HostSpec, PipelineContext,
    PluginError, Properties, RdsUrlType, WrapperProperty, plugins::OpenFunc, rds_utils, utils,
};

pub const SKIP_INACTIVE_WRITER_CLUSTER_CHECK: WrapperProperty = WrapperProperty::new(
    "skipInactiveWriterClusterEndpointCheck",
    Some("false"),
    "Allows to avoid connection check for inactive cluster writer endpoint.",
);

/// Detects a writer cluster endpoint that resolves to a reader and redirects the
/// connection to the writer instance.
///
/// The cached writer sits behind a synchronous lock that is only taken to read or
/// write the field, never across an await. The redirect reconnects through the
/// full plugin chain, which re-enters the owning plugin's `open`, so holding a
/// lock across that call would deadlock.
#[derive(Debug, Default)]
pub(crate) struct AuroraStaleDnsHelper {
    writer_host_spec: Mutex<Option<HostSpec>>,
}

impl AuroraStaleDnsHelper {
    pub async fn get_verified_connection<D, P>(
        &self,
        is_initial_connection: bool,
        host_spec: HostSpec,
        props: &Properties,
        plugins: &[ConnectionPlugin],
        ctx: &PipelineContext<'_, D, P>,
        open_func: &OpenFunc<'_, D>,
    ) -> Result<Option<D::Wrapper>, PluginError>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        let driver_dialect = ctx.driver_dialect;
        let plugin_service = ctx.plugin_service;
        let core_services = ctx.core_services.clone();
        let rds_url_type = rds_utils::identify_rds_type(&host_spec.host);

        if rds_url_type != RdsUrlType::RdsWriterCluster
            && rds_url_type != RdsUrlType::RdsGlobalWriterCluster
        {
            // It's not a writer cluster endpoint. Continue with a normal workflow.
            return open_func(&host_spec).await.map(Some);
        }

        if rds_url_type == RdsUrlType::RdsWriterCluster {
            let writer = utils::get_writer(plugin_service.all_hosts());
            if let Some(writer) = writer
                && rds_utils::is_rds_instance(&writer.host)
            {
                if is_initial_connection
                    && SKIP_INACTIVE_WRITER_CLUSTER_CHECK.get_bool(props)
                    && !rds_utils::is_same_region(&writer.host, &host_spec.host)
                {
                    // The cluster writer endpoint belongs to a different region than the current writer region.
                    // It means that the cluster is Aurora Global Database and cluster writer endpoint is in secondary region.
                    // In this case the cluster writer endpoint is in inactive state and doesn't represent the current writer
                    // so any connection check should be skipped.
                    // Continue with a normal workflow.
                    return open_func(&host_spec).await.map(Some);
                }
            } else {
                // No writer is available. It could be the case with the first connection when topology isn't yet available.
                // Continue with a normal workflow.
                return open_func(&host_spec).await.map(Some);
            }
        }

        let mut conn = open_func(&host_spec).await?;
        let is_connected_to_reader = plugin_service
            .get_host_role(&mut driver_dialect.query_executor(&mut conn))
            .await?
            == HostRole::Reader;
        if is_connected_to_reader {
            // This is if-statement is only reached if the connection url is a writer cluster endpoint.
            // If the new connection resolves to a reader instance, this means the topology is outdated.
            // Force refresh to update the topology.
            plugin_service
                .force_refresh_host_list(plugins, props)
                .await?;
        } else {
            plugin_service.refresh_host_list(plugins, props).await?;
        }

        // Uncomment this line when debugging
        // TODO: Add log_topology function
        //log::debug!(log_topology(plugin_service.all_hosts()));

        let cached_writer = self.writer_host_spec.lock().unwrap().clone();
        let writer_host = if cached_writer.is_some() {
            cached_writer
        } else {
            let writer_candidate = utils::get_writer(plugin_service.all_hosts());
            if let Some(candidate) = writer_candidate.clone()
                && rds_utils::is_rds_cluster_dns(&candidate.host)
            {
                // Topology has not resolved to instance-level DNS yet — stale DNS detection
                // cannot be performed (no instance IP to compare against).
                if is_connected_to_reader {
                    // Stale DNS: cluster writer endpoint resolved to a reader node.
                    // Close the bad connection and throw so the connection pool retries.
                    drop(conn);
                    log::debug!(
                        "[AuroraStaleDnsHelper] Stale DNS data detected. Opening a connection to '{}'.",
                        candidate.url()
                    );

                    // The caller will handle this result and retry or fail.
                    return Ok(None);
                }
                // Connected to a writer — the connection is valid, topology just lagging.
                return Ok(Some(conn));
            }
            // A concurrent open may have cached a writer since the read above; keep it.
            let mut cached = self.writer_host_spec.lock().unwrap();
            if cached.is_none() {
                *cached = writer_candidate;
            }
            cached.clone()
        };

        log::debug!(
            "[AuroraStaleDnsHelper] Writer host: {:?}",
            writer_host.as_ref().map(HostSpec::url)
        );

        if let Some(writer_host) = writer_host {
            if is_connected_to_reader {
                // Reconnect to writer host if current connection is reader.

                log::debug!(
                    "[AuroraStaleDnsHelper] Stale DNS data detected. Opening a connection to '{}'.",
                    writer_host.url()
                );

                // TODO: Uncomment this when telemetry is implemented
                /*
                if self.stale_dns_detected_counter.is_some() {
                    self.stale_dns_detected_counter.inc();
                }
                */

                let allowed_hosts = plugin_service.hosts(&core_services);
                if !utils::contains_host_and_port(allowed_hosts, &writer_host.host_and_port()) {
                    return Err(PluginError::configuration(format!(
                        "stale DNS: the current writer {} is not in the allowed host list, so the \
                         connection cannot be redirected to it. Check the allowed and blocked \
                         host configuration.",
                        writer_host.host_and_port()
                    )));
                }

                let writer_conn = plugin_service
                    .connect(plugins, &writer_host, ctx, None)
                    .await?;
                if is_initial_connection {
                    plugin_service.set_initial_connection_host_spec(writer_host);
                }

                /*
                try {
                  conn.close();
                } catch (final SQLException ex) {
                  // ignore
                }
                */
                drop(conn);
                return Ok(Some(writer_conn));
            }
        } else {
            return Ok(Some(conn));
        }

        Ok(Some(conn))
    }
}
