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

use std::collections::HashSet;
use tokio::time::{Duration, Instant};

use crate::{
    ConnectionStringParser, DriverDialect, HostAvailability, HostAvailabilityStrategy, HostRole,
    HostSpec, HostSpecBuilder, PipelineContext, PluginError, PluginServiceHolder, Properties,
    plugins::{
        connection_plugin::{ConnectionPlugin as ConnectionPluginEnum, PluginType},
        failover::loop_result::LoopResult,
    },
    utils,
};

pub(crate) async fn get_writer_connection<D, P>(
    plugins: &[ConnectionPluginEnum],
    plugin_service: &PluginServiceHolder<D>,
    props: &Properties,
    skip: Option<PluginType>,
    verify_role: bool,
    timeout_duration: Duration,
    ctx: &PipelineContext<'_, D, P>,
) -> Result<(D::Wrapper, HostSpec), PluginError>
where
    D: DriverDialect + 'static,
    P: ConnectionStringParser + 'static,
{
    get_allowed_connection(
        plugins,
        plugin_service,
        props,
        skip,
        || {
            let updated_hosts = plugin_service.all_hosts();

            let writer_candidate = updated_hosts.iter().find(|x| x.role == HostRole::Writer);

            if let Some(writer_candidate) = writer_candidate {
                let allowed_hosts = plugin_service.hosts(&ctx.core_services);
                if !utils::contains_host_and_port(allowed_hosts, &writer_candidate.host_and_port())
                {
                    //LOGGER.finest(() -> Messages.get("RetryUtil.newWriterNotAllowed",
                    //    new Object[]{
                    //        writerCandidate.getUrl(),
                    //        LogUtils.logTopology(allowedHosts, "")}));
                    return None;
                }

                Some(HashSet::from([writer_candidate.clone()]))
            } else {
                //LOGGER.finest(() -> LogUtils.logTopology(updatedHosts, Messages.get("RetryUtil.noWriterHost")));
                None
            }
        },
        None,
        if verify_role {
            Some(HostRole::Writer)
        } else {
            None
        },
        timeout_duration,
        ctx,
    )
    .await
}

async fn short_delay() {
    tokio::time::sleep(Duration::from_millis(100)).await
}

// Each parameter is a distinct piece of the retry pipeline's state; bundling
// them into a struct would only move the argument list elsewhere.
#[allow(clippy::too_many_arguments)]
// `HostSpec` has interior mutability (its availability is behind a lock), but it
// is only read while used as a set key here, so the key hashes stay stable.
#[allow(clippy::mutable_key_type)]
async fn loop_body<D, P>(
    plugins: &[ConnectionPluginEnum],
    props: &Properties,
    plugin_service: &PluginServiceHolder<D>,
    skip: Option<PluginType>,
    allowed_hosts: &impl Fn() -> Option<HashSet<HostSpec>>,
    strategy: &str,
    verify_role: &Option<HostRole>,
    start: &Instant,
    retry_duration: &Duration,
    ctx: &PipelineContext<'_, D, P>,
) -> Result<LoopResult<D>, PluginError>
where
    D: DriverDialect + 'static,
    P: ConnectionStringParser + 'static,
{
    // The roles in this list might not be accurate, depending on whether the new topology has become available yet.
    plugin_service.refresh_host_list(plugins, props).await?;
    let updated_allowed_hosts = allowed_hosts();
    if let Some(mut updated_allowed_hosts) = updated_allowed_hosts {
        // Make a copy of hosts and set their availability.
        let host_availability_strategy = HostAvailabilityStrategy::from_properties(props).unwrap();
        updated_allowed_hosts = updated_allowed_hosts
            .iter()
            .map(|x| {
                HostSpecBuilder::new()
                    .copy_from(x)
                    .availability_strategy(host_availability_strategy.clone())
                    .availability(HostAvailability::Available)
                    .build()
                    .map_err(PluginError::from)
            })
            .collect::<Result<HashSet<HostSpec>, PluginError>>()?;
        let mut remaining_allowed_hosts: HashSet<HostSpec> = updated_allowed_hosts.clone();

        if remaining_allowed_hosts.is_empty() {
            short_delay().await;
            return Ok(LoopResult::Continue);
        }

        while !remaining_allowed_hosts.is_empty() && start.elapsed() < *retry_duration {
            // A strategy that can't find a host for the requested conditions
            // leaves `candidate_host` as None and the loop retries.
            let candidate_host = plugin_service
                .get_host_spec_by_strategy_from_hosts(
                    plugins,
                    &remaining_allowed_hosts
                        .clone()
                        .into_iter()
                        .collect::<Vec<_>>()[..],
                    verify_role.as_ref(),
                    strategy,
                    ctx,
                )
                .ok();

            if let Some(candidate_host) = candidate_host {
                // Since the roles in the host list might not be accurate, we execute a query to check the instance's role.
                let connection_and_role = connect_and_get_role(
                    plugins,
                    plugin_service,
                    ctx,
                    skip,
                    &candidate_host,
                    verify_role,
                )
                .await;
                match connection_and_role {
                    Ok((connection, role)) => {
                        if verify_role.is_none() || verify_role.unwrap() == role {
                            let builder = HostSpecBuilder::new();
                            let updated_host_spec = builder
                                .copy_from(&candidate_host)
                                .role(role)
                                .build()
                                .unwrap();
                            // Prevents connection from closing in the finally block
                            return Ok(LoopResult::Connection(connection, updated_host_spec));
                        }
                    }
                    Err(_) => {
                        let _final_candidate_host = candidate_host.clone();
                        //LOGGER.finest(() -> Messages.get("RetryUtil.exceptionConnectingToWriter",
                        //    new Object[]{finalCandidateHost.getHost(), ex.getMessage()}));
                    }
                }
                // Connection couldn't be opened or the role is not as expected, so the connection is not valid.
                remaining_allowed_hosts.remove(&candidate_host);
            } else {
                /*
                LOGGER.finest(
                    LogUtils.logTopology(
                        new ArrayList<>(remainingAllowedHosts),
                        Messages.get("RetryUtil.candidateNull", new Object[]{verifyRole})));
                */
                short_delay().await;
                return Ok(LoopResult::Break); // Exit loop over remainingAllowedHosts and fresh topology
            }
        }
        Ok(LoopResult::Continue)
    } else {
        short_delay().await;
        Ok(LoopResult::Continue)
    }
}

async fn connect_and_get_role<D, P>(
    plugins: &[ConnectionPluginEnum],
    plugin_service: &PluginServiceHolder<D>,
    ctx: &PipelineContext<'_, D, P>,
    skip: Option<PluginType>,
    candidate_host: &HostSpec,
    verify_role: &Option<HostRole>,
) -> Result<(D::Wrapper, HostRole), PluginError>
where
    D: DriverDialect + 'static,
    P: ConnectionStringParser + 'static,
{
    let mut conn = plugin_service
        .connect(plugins, candidate_host, ctx, skip)
        .await?;
    let role = if verify_role.is_none() {
        HostRole::Unknown
    } else {
        let mut query_executor = ctx.driver_dialect.query_executor(&mut conn);

        plugin_service.get_host_role(&mut query_executor).await?
    };
    Ok((conn, role))
}

// Each parameter is a distinct piece of the retry pipeline's state; bundling
// them into a struct would only move the argument list elsewhere.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn get_allowed_connection<D, P>(
    plugins: &[ConnectionPluginEnum],
    plugin_service: &PluginServiceHolder<D>,
    props: &Properties,
    skip: Option<PluginType>,
    allowed_hosts: impl Fn() -> Option<HashSet<HostSpec>>,
    strategy: Option<&str>,
    verify_role: Option<HostRole>,
    retry_duration: Duration,
    ctx: &PipelineContext<'_, D, P>,
) -> Result<(D::Wrapper, HostSpec), PluginError>
where
    D: DriverDialect + 'static,
    P: ConnectionStringParser + 'static,
{
    let strategy = strategy.unwrap_or("random");

    let start = Instant::now();
    loop {
        let res = loop_body(
            plugins,
            props,
            plugin_service,
            skip,
            &allowed_hosts,
            strategy,
            &verify_role,
            &start,
            &retry_duration,
            ctx,
        )
        .await?;
        match res {
            LoopResult::Connection(c, h) => return Ok((c, h)),
            LoopResult::Continue => (),
            LoopResult::Break => break,
        }

        if !(start.elapsed() < retry_duration) {
            break;
        }
    }

    // Exhausted the retry budget without a usable connection. Return the typed
    // Timeout variant so the failover plugin maps it to FailoverError::Failed;
    // a generic error would surface as a non-failover error to callers.
    Err(PluginError::timeout(
        "timed out while establishing a connection",
    ))
}
