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

//! Monitoring module — background monitor management.
//!
//! Shared across all connections. Responsible for lazily creating, running, and
//! managing background monitors (topology refresh, enhanced failure monitoring,
//! custom endpoint monitoring, etc.).

pub mod monitor;
pub mod monitor_service;
pub mod monitor_service_impl;

pub use monitor::{Monitor, MonitorErrorResponse, MonitorState};
pub use monitor_service::{
    MonitorInitContext, MonitorInitializer, MonitorService, MonitorServiceError, MonitorTypeConfig,
};
pub use monitor_service_impl::MonitorServiceImpl;
