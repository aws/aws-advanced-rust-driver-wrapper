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

use crate::{HostRole, HostSpec};

pub fn contains_host_and_port(hosts: Vec<HostSpec>, host_and_port: &str) -> bool {
    if hosts.is_empty() {
        return false;
    }

    for host_spec in hosts {
        if host_spec.host_and_port() == host_and_port {
            return true;
        }
    }

    false
}

pub fn get_writer(topology: Vec<HostSpec>) -> Option<HostSpec> {
    topology
        .into_iter()
        .filter(|host| host.role == HostRole::Writer)
        .next()
}
