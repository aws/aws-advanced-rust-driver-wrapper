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

//! Host list provider infrastructure — topology discovery strategies.

pub mod aurora_topology_utils;
pub mod connection_string_host_list_provider;
pub mod host_list_provider_service;
pub mod rds_host_list_provider;
pub mod topology_utils;
pub mod traits;

pub use aurora_topology_utils::AuroraTopologyUtils;
pub use connection_string_host_list_provider::ConnectionStringHostListProvider;
pub use host_list_provider_service::HostListProviderService;
pub use rds_host_list_provider::RdsHostListProvider;
pub use topology_utils::TopologyUtils;
pub use traits::{DynamicHostListProvider, HostListProvider, StaticHostListProvider};
