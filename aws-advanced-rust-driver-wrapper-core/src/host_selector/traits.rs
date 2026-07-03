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

use crate::host_info::HostSpec;
use crate::plugins::PluginError;
use crate::properties::Properties;

/// Internal trait for host selection strategy implementations.
/// Each strategy struct implements this; the `HostSelector` enum delegates to them.
pub(crate) trait Strategy {
    /// Select a host from the pre-filtered eligible host list.
    /// Callers guarantee `eligible` is non-empty.
    fn select(
        &self,
        eligible: &[HostSpec],
        props: &Properties,
    ) -> Result<HostSpec, PluginError>;
}
