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

//! Internal pipeline entry points for the benchmark crate, behind the
//! `__bench-internals` feature.
//!
//! The open pipeline and the initial-connection registration are reached, in a
//! normal build, only through a driver crate's connect call, which performs real
//! I/O and a topology refresh. Timing the pipeline itself needs them against a
//! mock dialect, so they are re-exposed here rather than widened in place. Every
//! function is unstable and may change or disappear in a patch release.

use crate::connection_plugin_service::PluginServiceHolder;
use crate::connection_props::ConnectionStringParser;
use crate::driver_dialect::DriverDialect;
use crate::errors::Error;
use crate::host_info::HostSpec;
use crate::pipeline_context::PipelineContext;
use crate::plugin_manager::{self, PluginChain};

/// Run the open pipeline for an initial connection, skipping no plugin.
pub async fn run_open<D, P>(
    plugins: &PluginChain,
    host_spec: &HostSpec,
    ctx: &PipelineContext<'_, D, P>,
) -> Result<D::Wrapper, Error>
where
    D: DriverDialect + 'static,
    P: ConnectionStringParser + 'static,
{
    plugin_manager::run_open::<D, P>(plugins.as_slice(), host_spec, ctx, None, true).await
}

/// Register `wrapper` as the service's first connection, as a client does after
/// the open pipeline returns.
pub async fn install_initial_connection<D>(
    holder: &PluginServiceHolder<D>,
    plugins: &PluginChain,
    wrapper: D::Wrapper,
    host: HostSpec,
) where
    D: DriverDialect + 'static,
{
    holder
        .set_initial_connection(plugins.as_slice(), wrapper, host, None)
        .await;
}
