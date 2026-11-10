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

//! Choosing a failover target inside a single-region cluster.
//!
//! Every host in the topology is a candidate, so the only question is role:
//! the writer, a reader, or whichever answers first.

use std::{collections::HashSet, sync::Mutex};

use tokio::time::{Duration, Instant};

use crate::{
    ConnectionStringParser, DriverDialect, HostAvailability, HostRole, HostSpec, HostSpecBuilder,
    PipelineContext, PluginError, PluginServiceHolder, Properties, RdsUrlType,
    failover_error::FailoverError,
    plugins::{
        connection_plugin::{ConnectionPlugin as ConnectionPluginEnum, PluginType},
        failover::{
            failover_core::FailoverCore,
            failover_mode::FailoverMode,
            failover_plugin::{
                FAILOVER_MODE, FAILOVER_READER_HOST_SELECTOR_STRATEGY, FAILOVER_TIMEOUT_MS,
            },
            loop_result::LoopResult,
        },
    },
    retry_util,
};

/// Single-region failover: the mode names a role, and any host in the cluster
/// holding that role is a candidate.
#[derive(Debug, Default)]
pub(crate) struct RegionalFailover {
    failover_mode: Mutex<Option<FailoverMode>>,
}

impl RegionalFailover {
    pub(crate) fn new() -> Self {
        Self {
            failover_mode: None.into(),
        }
    }

    /// Resolve the mode: the explicit property if set, otherwise inferred from the
    /// endpoint the user dialled.
    pub(crate) fn init(&self, url_type: RdsUrlType, props: &Properties) -> Result<(), PluginError> {
        let mut failover_mode = self.failover_mode.lock().unwrap();
        *failover_mode = FAILOVER_MODE
            .get_string(props)
            .map(FailoverMode::try_from)
            .transpose()?;

        if failover_mode.is_none() {
            // A reader endpoint means the caller wants a reader and will tolerate
            // the writer; anything else is treated as a writer connection.
            *failover_mode = Some(if url_type == RdsUrlType::RdsReaderCluster {
                FailoverMode::ReaderOrWriter
            } else {
                FailoverMode::StrictWriter
            });
        }
        Ok(())
    }

    pub(crate) fn failover_mode(&self) -> FailoverMode {
        *self.failover_mode.lock().unwrap().as_ref().unwrap()
    }

    pub(crate) fn is_strict_writer_mode(&self) -> bool {
        *self.failover_mode.lock().unwrap().as_ref().unwrap() == FailoverMode::StrictWriter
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
        match self.failover_mode() {
            FailoverMode::StrictWriter => {
                self.failover_writer(core, plugins, plugin_service, props, ctx)
                    .await
            }
            FailoverMode::StrictReader | FailoverMode::ReaderOrWriter => {
                self.failover_reader(core, plugins, plugin_service, props, ctx)
                    .await
            }
        }
    }

    async fn get_writer_connection<D, P>(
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
        log::info!("[FailoverPlugin] Starting writer failover procedure.");
        let failover_timeout_ms_setting = FAILOVER_TIMEOUT_MS
            .get_u64(props)
            .ok_or_else(|| PluginError::from("Failed to parse failover timeout ms setting."))?;
        // One budget for the whole operation: whatever the election wait spends is
        // gone from what the connection attempts get.
        let deadline = Instant::now() + Duration::from_millis(failover_timeout_ms_setting);

        // It's expected that this method synchronously returns when topology is stabilized,
        // i.e. when cluster control plane has already chosen a new writer.
        if !plugin_service
            .force_refresh_host_list_with_timeout(plugins, props, true, failover_timeout_ms_setting)
            .await?
        {
            log::error!(
                "[FailoverPlugin] The request to discover the new topology timed out or was unsuccessful."
            );
            return Err(PluginError::Failover(FailoverError::Failed {
                cause: "unable to refresh host list".into(),
            }));
        }

        let (conn, host_spec) = retry_util::get_writer_connection(
            plugins,
            plugin_service,
            props,
            Some(PluginType::Failover),
            true,
            deadline,
            ctx,
        )
        .await?;

        let connected_to = host_spec.url();
        let _ = plugin_service.set_current_connection(plugins, conn, host_spec, None);
        log::debug!("[FailoverPlugin] Connected to: {connected_to}");

        Err(PluginError::Failover(
            core.return_failover_success(plugin_service),
        ))
    }

    async fn failover_writer<D, P>(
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
        match self
            .get_writer_connection(core, plugins, plugin_service, props, ctx)
            .await
        {
            Ok(_) => Ok(()),
            Err(e) => match e {
                PluginError::Timeout(msg) => Err(PluginError::Failover(FailoverError::Failed {
                    cause: msg.into(),
                })),
                err => Err(err),
            },
        }
    }

    async fn failover_reader<D, P>(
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
        log::debug!("[FailoverPlugin] Starting reader failover procedure.");
        let start = Instant::now();
        let failover_timeout_ms_setting = FAILOVER_TIMEOUT_MS
            .get_u64(props)
            .ok_or_else(|| PluginError::from("Failed to parse failover timeout ms setting."))?;
        let timeout_duration = Duration::from_millis(failover_timeout_ms_setting);

        // When we pass a timeout of 0, we inform the plugin service that it should update its topology without waiting
        // for it to get updated, since we do not need updated topology to establish a reader connection.
        if !plugin_service
            .force_refresh_host_list_with_timeout(plugins, props, false, 0)
            .await?
        {
            log::error!(
                "[FailoverPlugin] The request to discover the new topology was unsuccessful."
            );
            return Err(PluginError::Failover(FailoverError::Failed {
                cause: Box::new(PluginError::from(
                    "Failover reader unable to refresh host list",
                )),
            }));
        }
        let result = self
            .get_reader_failover_connection(
                plugins,
                plugin_service,
                props,
                ctx,
                start,
                timeout_duration,
            )
            .await;
        match result {
            Ok((conn, host_spec)) => {
                plugin_service.set_current_connection(plugins, conn, host_spec, None);
            }
            Err(PluginError::Timeout(_err)) => {
                return Err(PluginError::Failover(FailoverError::Failed {
                    cause: "Failover unable to connect to reader".into(),
                }));
            }
            Err(err) => return Err(err),
        }
        Err(PluginError::Failover(
            core.return_failover_success(plugin_service),
        ))
    }

    async fn get_reader_failover_connection<D, P>(
        &self,
        plugins: &[ConnectionPluginEnum],
        plugin_service: &PluginServiceHolder<D>,
        props: &Properties,
        ctx: &PipelineContext<'_, D, P>,
        start: Instant,
        timeout_duration: Duration,
    ) -> Result<(D::Wrapper, HostSpec), PluginError>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        let mut original_writer: Option<HostSpec> = None;
        let mut is_original_writer_still_writer = false;
        let mut need_delay = false;
        loop {
            match self
                .loop_body(
                    plugins,
                    plugin_service,
                    props,
                    ctx,
                    &mut original_writer,
                    &mut is_original_writer_still_writer,
                    &mut need_delay,
                    &start,
                    &timeout_duration,
                )
                .await?
            {
                LoopResult::Connection(c, h) => return Ok((c, h)),
                LoopResult::Continue => (),
            }

            // All hosts failed. Keep trying until we hit the timeout.
            if start.elapsed() >= timeout_duration {
                break;
            }
        }
        Err(PluginError::Timeout("Failover reader timeout.".into()))
    }

    // Each parameter is a distinct piece of the reader-failover loop's state;
    // bundling them into a struct would only move the argument list elsewhere.
    #[allow(clippy::too_many_arguments)]
    // `HostSpec` has interior mutability (its availability is behind a lock), but
    // it is only read while used as a set key here, so the key hashes stay stable.
    #[allow(clippy::mutable_key_type)]
    async fn loop_body<D, P>(
        &self,
        plugins: &[ConnectionPluginEnum],
        plugin_service: &PluginServiceHolder<D>,
        props: &Properties,
        ctx: &PipelineContext<'_, D, P>,
        original_writer: &mut Option<HostSpec>,
        is_original_writer_still_writer: &mut bool,
        need_delay: &mut bool,
        start: &Instant,
        timeout_duration: &Duration,
    ) -> Result<LoopResult<D>, PluginError>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        if *need_delay {
            let sleep_duration = Duration::from_millis(100);
            tokio::time::sleep(sleep_duration).await;
        }
        *need_delay = true;
        // The roles in this list might not be accurate, depending on whether the new topology has become available yet.
        let hosts = plugin_service.hosts(&ctx.core_services);
        let mut reader_candidates: HashSet<HostSpec> = hosts
            .clone()
            .into_iter()
            .filter(|host_spec| host_spec.role == HostRole::Reader)
            .collect();

        if original_writer.is_none() {
            let new_original_writer = hosts
                .into_iter()
                .find(|host_spec| host_spec.role == HostRole::Writer);
            if new_original_writer.is_some()
                && (original_writer.is_none() || new_original_writer != *original_writer)
            {
                *original_writer = new_original_writer;
                *is_original_writer_still_writer = false;
            }
        }

        let failover_reader_host_selector_strategy = FAILOVER_READER_HOST_SELECTOR_STRATEGY
            .get_string(props)
            .ok_or_else(|| {
                PluginError::from("Failed to parse failover_reader_host_selector_strategy.")
            })?;

        // First, try all original readers
        let mut remaining_readers: HashSet<HostSpec> = reader_candidates.clone();
        while !remaining_readers.is_empty() && start.elapsed() < *timeout_duration {
            let mut reader_candidate: Option<HostSpec> = None;

            // No host found leaves `reader_candidate` as None.
            if let Ok(rc) = plugin_service.get_host_spec_by_strategy_from_hosts(
                plugins,
                &remaining_readers
                    .clone()
                    .into_iter()
                    .collect::<Vec<HostSpec>>()[..],
                Some(&HostRole::Reader),
                failover_reader_host_selector_strategy,
                ctx,
            ) {
                reader_candidate = Some(rc);
            }

            if reader_candidate.is_none() {
                // Try all readers assuming they all are available
                let all_available_readers: Vec<HostSpec> = remaining_readers
                    .clone()
                    .into_iter()
                    .map(|x| {
                        let builder = HostSpecBuilder::new();
                        builder
                            .copy_from(&x)
                            .availability(HostAvailability::Available)
                            .build()
                            .unwrap()
                    })
                    .collect();

                // No host found leaves `reader_candidate` as None.
                if let Ok(rc) = plugin_service.get_host_spec_by_strategy_from_hosts(
                    plugins,
                    &all_available_readers.into_iter().collect::<Vec<HostSpec>>()[..],
                    Some(&HostRole::Reader),
                    failover_reader_host_selector_strategy,
                    ctx,
                ) {
                    reader_candidate = Some(rc);
                }
            }

            match reader_candidate {
                None => {
                    log::debug!(
                        "[FailoverPlugin] Unable to find reader in updated host list: {:?}",
                        remaining_readers
                            .iter()
                            .map(HostSpec::url)
                            .collect::<Vec<_>>()
                    );
                    break;
                }
                Some(reader_candidate) => {
                    match self
                        .connect_to_reader_candidate(
                            plugins,
                            plugin_service,
                            ctx,
                            &mut reader_candidates,
                            &reader_candidate,
                            &mut remaining_readers,
                        )
                        .await
                    {
                        Ok(Some(loop_result)) => return Ok(loop_result),
                        Ok(None) => (),
                        Err(_) => {
                            remaining_readers.remove(&reader_candidate);
                        }
                    }
                }
            }
        }

        // We were not able to connect to any of the original readers. We will try connecting to the original writer,
        // which may have been demoted to a reader.
        if original_writer.is_none() || start.elapsed() > *timeout_duration {
            // No writer was found in the original topology, or we have timed out.
            return Ok(LoopResult::Continue);
        }

        if self.failover_mode() == FailoverMode::StrictReader && *is_original_writer_still_writer {
            // The original writer has been verified, so it is not valid when in STRICT_READER mode.
            return Ok(LoopResult::Continue);
        }

        match self
            .connect_to_original_writer(
                plugins,
                plugin_service,
                ctx,
                original_writer,
                is_original_writer_still_writer,
            )
            .await
        {
            Ok(Some(loop_result)) => return Ok(loop_result),
            Ok(None) => (),
            Err(_) => (),
        }
        Ok(LoopResult::Continue)
    }

    async fn connect_to_original_writer<D, P>(
        &self,
        plugins: &[ConnectionPluginEnum],
        plugin_service: &PluginServiceHolder<D>,
        ctx: &PipelineContext<'_, D, P>,
        original_writer: &mut Option<HostSpec>,
        is_original_writer_still_writer: &mut bool,
    ) -> Result<Option<LoopResult<D>>, PluginError>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        // Try the original writer, which may have been demoted to a reader.
        let mut candidate_conn = plugin_service
            .connect(
                plugins,
                original_writer.as_ref().unwrap(),
                ctx,
                Some(PluginType::Failover),
            )
            .await?;
        let role = plugin_service
            .get_host_role(&mut ctx.driver_dialect.query_executor(&mut candidate_conn))
            .await?;
        if role == HostRole::Reader || self.failover_mode() != FailoverMode::StrictReader {
            let builder = HostSpecBuilder::new();
            let updated_host_spec = builder
                .copy_from(original_writer.as_ref().unwrap())
                .role(role)
                .build()
                .unwrap();
            return Ok(Some(LoopResult::Connection(
                candidate_conn,
                updated_host_spec,
            )));
        }

        if role == HostRole::Writer {
            *is_original_writer_still_writer = true;
        } else {
            log::debug!(
                "[FailoverPlugin] Unable to determine host role for '{}'. Since failover mode is set to \
                 STRICT_READER and the host may be a writer, it will not be selected for reader failover.",
                original_writer
                    .as_ref()
                    .map(HostSpec::url)
                    .unwrap_or_default()
            );
        }
        Ok(None)
    }

    // `HostSpec` has interior mutability (its availability is behind a lock), but
    // it is only read while used as a set key here, so the key hashes stay stable.
    #[allow(clippy::mutable_key_type)]
    async fn connect_to_reader_candidate<D, P>(
        &self,
        plugins: &[ConnectionPluginEnum],
        plugin_service: &PluginServiceHolder<D>,
        ctx: &PipelineContext<'_, D, P>,
        reader_candidates: &mut HashSet<HostSpec>,
        reader_candidate: &HostSpec,
        remaining_readers: &mut HashSet<HostSpec>,
    ) -> Result<Option<LoopResult<D>>, PluginError>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        let mut candidate_conn = plugin_service
            .connect(plugins, reader_candidate, ctx, Some(PluginType::Failover))
            .await?;
        // Since the roles in the host list might not be accurate, we execute a query to check the instance's role.
        let role = plugin_service
            .get_host_role(&mut ctx.driver_dialect.query_executor(&mut candidate_conn))
            .await?;
        if role == HostRole::Reader || self.failover_mode() != FailoverMode::StrictReader {
            let builder = HostSpecBuilder::new();
            let updated_host_spec = builder
                .copy_from(reader_candidate)
                .role(role)
                .build()
                .unwrap();
            return Ok(Some(LoopResult::Connection(
                candidate_conn,
                updated_host_spec,
            )));
        }
        // The role is WRITER or UNKNOWN, and we are in STRICT_READER mode, so the connection is not valid.
        remaining_readers.remove(reader_candidate);
        drop(candidate_conn);
        if role == HostRole::Writer {
            // The reader candidate is actually a writer, which is not valid when failoverMode is STRICT_READER.
            // We will remove it from the list of reader candidates to avoid retrying it in future iterations.
            reader_candidates.remove(reader_candidate);
        } else {
            log::debug!(
                "[FailoverPlugin] Unable to determine host role for '{}'. Since failover mode is set to \
                 STRICT_READER and the host may be a writer, it will not be selected for reader failover.",
                reader_candidate.url()
            );
        }
        Ok(None)
    }
}
