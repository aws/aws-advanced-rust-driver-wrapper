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

use crate::{
    ConnectionPlugin, ConnectionStringParser, DriverDialect, HostRole, HostSpec, PipelineContext,
    PluginError, Properties, RdsUrlType, WrapperProperty,
    host_list_provider::HostListProviderService, plugins::OpenFunc, rds_utils, utils,
};

pub const SKIP_INACTIVE_WRITER_CLUSTER_CHECK: WrapperProperty = WrapperProperty::new(
    "skipInactiveWriterClusterEndpointCheck",
    Some("false"),
    "Allows to avoid connection check for inactive cluster writer endpoint.",
);

#[derive(Debug, Clone)]
pub(crate) struct AuroraStaleDnsHelper {
    writer_host_spec: Option<HostSpec>,
}

impl AuroraStaleDnsHelper {
    pub fn new() -> Self {
        Self {
            writer_host_spec: None,
        }
    }

    pub async fn get_verified_connection<D, P>(
        &mut self,
        is_initial_connection: bool,
        hlp_service: &'static dyn HostListProviderService,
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
                    && SKIP_INACTIVE_WRITER_CLUSTER_CHECK.get_bool(&props)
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
            plugin_service.force_refresh_host_list(plugins, props);
        } else {
            plugin_service.refresh_host_list(plugins, props);
        }

        // Uncomment this line when debugging
        // TODO: Add log_topology function
        //log::debug!(log_topology(plugin_service.all_hosts()));

        if self.writer_host_spec.is_none() {
            let writer_candidate = utils::get_writer(plugin_service.all_hosts());
            if let Some(candidate) = writer_candidate.clone()
                && rds_utils::is_rds_cluster_dns(&candidate.host)
            {
                // Topology has not resolved to instance-level DNS yet — stale DNS detection
                // cannot be performed (no instance IP to compare against).
                if is_connected_to_reader {
                    // Stale DNS: cluster writer endpoint resolved to a reader node.
                    // Close the bad connection and throw so the connection pool retries.
                    /*
                    try {
                        conn.close();
                    } catch (final SQLException ex) {
                        // ignore
                    }
                    */
                    drop(conn);
                    //conn;
                    //LOGGER.finest(() -> Messages.get("AuroraStaleDnsHelper.staleDnsDetected",
                    //    new Object[]{writerCandidate}));

                    // The caller will handle this result and retry or fail.
                    return Ok(None);
                }
                // Connected to a writer — the connection is valid, topology just lagging.
                return Ok(Some(conn));
            }
            self.writer_host_spec = writer_candidate;
        }

        //LOGGER.finest(() -> Messages.get("AuroraStaleDnsHelper.writerHostSpec",
        //    new Object[]{this.writerHostSpec}));

        let writer_host = self.writer_host_spec.clone();

        if let Some(writer_host) = writer_host {
            if is_connected_to_reader {
                // Reconnect to writer host if current connection is reader.

                //LOGGER.fine(() -> Messages.get("AuroraStaleDnsHelper.staleDnsDetected",
                //    new Object[]{writerHost}));

                // TODO: Uncomment this when telemetry is implemented
                /*
                if self.stale_dns_detected_counter.is_some() {
                    self.stale_dns_detected_counter.inc();
                }
                */

                let allowed_hosts = plugin_service.hosts(&core_services);
                if !utils::contains_host_and_port(allowed_hosts, &writer_host.host_and_port()) {
                    return Err(PluginError::from(format!("")));
                    /*
                    throw new SQLException(
                        Messages.get("AuroraStaleDnsHelper.currentWriterNotAllowed",
                            new Object[] {
                                writerHost.getHostAndPort(),
                                LogUtils.logTopology(allowedHosts, "")})
                    );
                    */
                }

                let writer_conn = plugin_service
                    .connect(plugins, &writer_host, ctx, None)
                    .await?;
                if is_initial_connection {
                    hlp_service.set_initial_connection_host_spec(writer_host);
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
