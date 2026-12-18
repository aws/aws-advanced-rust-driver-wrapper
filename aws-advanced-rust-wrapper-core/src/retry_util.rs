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
    ConnectionStringParser, DriverDialect, Error, HostAvailability, HostAvailabilityStrategy,
    HostRole, HostSpec, HostSpecBuilder, PipelineContext, PluginServiceHolder, Properties,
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
    deadline: Instant,
    ctx: &PipelineContext<'_, D, P>,
) -> Result<(D::Wrapper, HostSpec), Error>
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
                    log::debug!(
                        "failover: the writer {} is not in the allowed host list, so it cannot \
                         be used; waiting for topology to settle",
                        writer_candidate.host_and_port()
                    );
                    return None;
                }

                Some(HashSet::from([writer_candidate.clone()]))
            } else {
                log::trace!(
                    "failover: no host is roled writer among [{}]; waiting for the election",
                    updated_hosts
                        .iter()
                        .map(|host| host.host_and_port())
                        .collect::<Vec<_>>()
                        .join(", ")
                );
                None
            }
        },
        None,
        if verify_role {
            Some(HostRole::Writer)
        } else {
            None
        },
        deadline,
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
    deadline: Instant,
    // Set once any candidate has been dialled, so an exhausted budget can say
    // whether it ran out waiting for topology or waiting on hosts that refused.
    attempted: &mut bool,
    ctx: &PipelineContext<'_, D, P>,
) -> Result<LoopResult<D>, Error>
where
    D: DriverDialect + 'static,
    P: ConnectionStringParser + 'static,
{
    // The roles in this list might not be accurate, depending on whether the new topology has become available yet.
    plugin_service.refresh_host_list(plugins, props).await?;
    let updated_allowed_hosts = allowed_hosts();
    if let Some(mut updated_allowed_hosts) = updated_allowed_hosts {
        // Make a copy of hosts and set their availability.
        let host_availability_strategy =
            HostAvailabilityStrategy::from_properties(props).map_err(Error::configuration)?;
        updated_allowed_hosts = updated_allowed_hosts
            .iter()
            .map(|x| {
                HostSpecBuilder::new()
                    .copy_from(x)
                    .availability_strategy(host_availability_strategy.clone())
                    .availability(HostAvailability::Available)
                    .build()
                    .map_err(Error::from)
            })
            .collect::<Result<HashSet<HostSpec>, Error>>()?;
        let mut remaining_allowed_hosts: HashSet<HostSpec> = updated_allowed_hosts.clone();

        if remaining_allowed_hosts.is_empty() {
            // The common shape right after an election: the host list has been
            // rebuilt around the new writer and has not yet regained the hosts
            // this mode accepts. Naming the hosts it does have is what explains
            // a wait that can run for minutes after the primary region moves.
            log::trace!(
                "failover: no host among [{}] is eligible{}; waiting for topology to settle",
                plugin_service
                    .all_hosts()
                    .iter()
                    .map(|host| host.host_and_port())
                    .collect::<Vec<_>>()
                    .join(", "),
                match verify_role {
                    Some(role) => format!(" as {role:?}"),
                    None => String::new(),
                }
            );
            short_delay().await;
            return Ok(LoopResult::Continue);
        }

        while !remaining_allowed_hosts.is_empty() && Instant::now() < deadline {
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
                *attempted = true;
                match connection_and_role {
                    Ok((connection, role))
                        if verify_role.is_none() || verify_role.unwrap() == role =>
                    {
                        let builder = HostSpecBuilder::new();
                        let updated_host_spec = builder
                            .copy_from(&candidate_host)
                            // With no role to verify, nothing was queried, so the
                            // role the host list reported is the best available.
                            .role(if verify_role.is_some() {
                                role
                            } else {
                                candidate_host.role
                            })
                            .build()
                            .unwrap();
                        // Prevents connection from closing in the finally block
                        return Ok(LoopResult::Connection(connection, updated_host_spec));
                    }
                    Ok((_, role)) => {
                        log::debug!(
                            "failover: {} reported role {role:?}, but {verify_role:?} is \
                             required; dropping it",
                            candidate_host.host_and_port()
                        );
                    }
                    Err(err) => {
                        log::debug!(
                            "failover: {} refused a connection ({err}); dropping it",
                            candidate_host.host_and_port()
                        );
                    }
                }
                // Connection couldn't be opened or the role is not as expected, so the connection is not valid.
                remaining_allowed_hosts.remove(&candidate_host);
            } else {
                log::trace!(
                    "failover: no host among [{}] satisfies {verify_role:?}; refreshing topology",
                    remaining_allowed_hosts
                        .iter()
                        .map(|host| host.host_and_port())
                        .collect::<Vec<_>>()
                        .join(", ")
                );
                short_delay().await;
                break; // Exit loop over remainingAllowedHosts and fresh topology
            }
        }
        Ok(LoopResult::Continue)
    } else {
        // The caller's filter declined to produce a candidate set at all, which
        // for the writer path means no writer has been elected yet.
        log::trace!("failover: no candidate host list is available yet; retrying");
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
) -> Result<(D::Wrapper, HostRole), Error>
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
    // Absolute end of the caller's budget, so a phase that ran before this one
    // has already spent its share.
    deadline: Instant,
    ctx: &PipelineContext<'_, D, P>,
) -> Result<(D::Wrapper, HostSpec), Error>
where
    D: DriverDialect + 'static,
    P: ConnectionStringParser + 'static,
{
    let strategy = strategy.unwrap_or("random");
    let mut attempted = false;

    loop {
        let res = loop_body(
            plugins,
            props,
            plugin_service,
            skip,
            &allowed_hosts,
            strategy,
            &verify_role,
            deadline,
            &mut attempted,
            ctx,
        )
        .await?;
        match res {
            LoopResult::Connection(c, h) => return Ok((c, h)),
            LoopResult::Continue => (),
        }

        if Instant::now() >= deadline {
            break;
        }
    }

    // Exhausted the retry budget without a usable connection. Return the typed
    // Timeout variant so the failover plugin maps it to FailoverError::Failed;
    // a generic error would surface as a non-failover error to callers.
    //
    // The two exhaustion causes need different responses, so they are reported
    // differently: a budget spent before any host was dialled means the earlier
    // phase consumed it, not that the hosts are unreachable.
    Err(Error::timeout(if attempted {
        "every candidate refused a connection before the failover budget ran out"
    } else {
        "the failover budget was spent before any host could be attempted"
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::host_info::host_availability::{
        DEFAULT_HOST_AVAILABILITY_STRATEGY, HOST_AVAILABILITY_STRATEGY_INITIAL_BACKOFF_TIME,
        HOST_AVAILABILITY_STRATEGY_MAX_RETRIES,
    };
    use crate::tests::plugin_env::{PluginEnv, StagedProvider, host};
    use rstest::rstest;

    const WRITER: &str = "writer.cluster-xyz.us-east-1.rds.amazonaws.com";

    // A host-availability setting that fails validation surfaces as a
    // configuration error from writer failover instead of a panic.
    #[rstest]
    #[case::zero_max_retries("0", "30", "host_availability_strategy_max_retries")]
    #[case::zero_initial_backoff("5", "0", "host_availability_strategy_initial_backoff_time")]
    #[tokio::test]
    async fn test_get_writer_connection_invalid_host_availability_returns_configuration_error(
        #[case] max_retries: &str,
        #[case] initial_backoff: &str,
        #[case] offending_property: &str,
    ) {
        let env = PluginEnv::new(WRITER, [false])
            .provider(StagedProvider::fetching(vec![host(
                WRITER,
                HostRole::Writer,
            )]))
            .prop(
                DEFAULT_HOST_AVAILABILITY_STRATEGY.name,
                "exponential_backoff",
            )
            .prop(HOST_AVAILABILITY_STRATEGY_MAX_RETRIES.name, max_retries)
            .prop(
                HOST_AVAILABILITY_STRATEGY_INITIAL_BACKOFF_TIME.name,
                initial_backoff,
            );
        let ctx = env.ctx();

        let result = get_writer_connection(
            &env.plugins,
            &env.holder,
            &env.props,
            None,
            true,
            Instant::now() + Duration::from_secs(5),
            &ctx,
        )
        .await;

        match result {
            Err(Error::Configuration(msg)) => assert!(
                msg.contains(offending_property),
                "unexpected message: {msg}"
            ),
            Err(other) => panic!("expected a configuration error, got {other:?}"),
            Ok(_) => panic!("expected a configuration error, got a connection"),
        }
    }
}
