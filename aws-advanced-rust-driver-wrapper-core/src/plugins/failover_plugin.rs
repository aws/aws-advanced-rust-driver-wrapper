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

//! Stub implementation of the failover plugin.
//!
//! Full enhanced failover is future work. This stub subscribes to all methods
//! and relies on the trait's default pass-through implementations for `open`
//! and `execute`.

use std::collections::HashSet;

use async_trait::async_trait;

use crate::{db_method, plugins::connection_plugin_trait::ConnectionPlugin};

/// Stub failover plugin.
///
/// Subscribes to all methods but performs no custom logic — delegates entirely
/// to the next plugin in the chain via the trait's default implementations.
/// Full enhanced failover is future work.
#[derive(Debug, PartialEq, Eq)]
pub struct FailoverPlugin {
    subscribed_methods: HashSet<&'static str>,
}

#[async_trait]
impl ConnectionPlugin for FailoverPlugin {
    fn subscribed_methods(&self) -> &HashSet<&'static str> {
        &self.subscribed_methods
    }
}

impl Default for FailoverPlugin {
    fn default() -> Self {
        Self::new()
    }
}

impl FailoverPlugin {
    pub fn new() -> Self {
        Self {
            // TODO: Update to the correct list of methods when Failover Plugin is implemented
            subscribed_methods: HashSet::from([db_method::ALL]),
        }
    }
}
