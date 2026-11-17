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

//! The three decisions that distinguish one kind of failover from another.
//!
//! An enum rather than a trait: `failover` is generic over the driver dialect and
//! the connection string parser, which makes a trait carrying it impossible to use
//! behind a `dyn` reference. The plugin chain itself is a closed enum for the same
//! reason.

use crate::{
    ConnectionStringParser, DriverDialect, PipelineContext, PluginError, PluginServiceHolder,
    Properties, RdsUrlType,
    plugins::{
        connection_plugin::ConnectionPlugin as ConnectionPluginEnum,
        failover::{failover_core::FailoverCore, regional_failover::RegionalFailover},
        gdb::global_failover::GlobalFailover,
    },
};

/// How a failover target is chosen.
#[derive(Debug)]
pub(crate) enum FailoverScope {
    /// One region: candidates are filtered by role alone.
    Regional(RegionalFailover),
    /// An Aurora Global Database: candidates are filtered by role and by region.
    Global(GlobalFailover),
}

impl FailoverScope {
    pub(crate) fn regional() -> Self {
        Self::Regional(RegionalFailover::new())
    }

    pub(crate) fn global() -> Self {
        Self::Global(GlobalFailover::new())
    }

    /// Resolve configuration against the endpoint the user dialled. Called once
    /// per connection, before any failover can happen.
    pub(crate) fn init(
        &self,
        url_type: RdsUrlType,
        initial_host: &str,
        props: &Properties,
    ) -> Result<(), PluginError> {
        match self {
            Self::Regional(regional) => regional.init(url_type, props),
            Self::Global(global) => global.init(url_type, initial_host, props),
        }
    }

    /// Whether the resolved mode insists on a writer, which decides if a
    /// read-only error is worth moving for.
    pub(crate) fn is_strict_writer_mode<D: DriverDialect + 'static>(
        &self,
        plugin_service: &PluginServiceHolder<D>,
    ) -> bool {
        match self {
            Self::Regional(regional) => regional.is_strict_writer_mode(),
            Self::Global(global) => global.is_strict_writer_mode(plugin_service),
        }
    }

    /// Move the connection to an acceptable host.
    ///
    /// Reports success by returning `Err(PluginError::Failover(..))`, because the
    /// original call did not complete and the caller has to decide whether to
    /// retry it. Only a genuine failure to find any host is `Failed`.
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
        match self {
            Self::Regional(regional) => {
                regional
                    .failover(core, plugins, plugin_service, props, ctx)
                    .await
            }
            Self::Global(global) => {
                global
                    .failover(core, plugins, plugin_service, props, ctx)
                    .await
            }
        }
    }

    /// The regional scope, when this is one. Test and diagnostic use.
    #[cfg(test)]
    pub(crate) fn as_regional(&self) -> Option<&RegionalFailover> {
        match self {
            Self::Regional(regional) => Some(regional),
            Self::Global(_) => None,
        }
    }

    /// The global scope, when this is one. Test and diagnostic use.
    #[cfg(test)]
    pub(crate) fn as_global(&self) -> Option<&GlobalFailover> {
        match self {
            Self::Global(global) => Some(global),
            Self::Regional(_) => None,
        }
    }
}
