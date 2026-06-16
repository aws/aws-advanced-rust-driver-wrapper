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

//! Shared mock types for plugin chain builder tests.
//!
//! # Design
//!
//! - `MockDialect` + `MockWrapper` + `MockExecutor`: Hand-written because `DriverDialect`
//!   has associated types and a GAT (`Executor<'a>`) that `mockall` cannot handle.
//! - `MockParser`: Hand-written because `ConnectionStringParser` requires `Debug` and
//!   provides a deterministic `build_url` format used by tests.
//! - Service stubs (`MockStorageService`, `MockMonitorService`, `MockEventPublisher`):
//!   No-op implementations used as context dependencies.
//!   Generated via `mockall::mock!`.

use crate::client_wrapper::{ClientWrapper, TransactionState};
use crate::connection_props::ConnectionStringParser;
use crate::driver_dialect::{CreateWrapperFuture, DriverDialect};
use crate::events::{Event, EventPublisher, EventSubscriber};
use crate::host_info::HostSpec;
use crate::monitoring::{
    Monitor, MonitorInitContext, MonitorInitializer, MonitorService, MonitorServiceError,
    MonitorTypeConfig,
};
use crate::storage::{ItemClassConfig, StateSnapshot, StorageService};
use crate::properties::Properties;
use std::any::Any;
use std::collections::HashSet;
use std::sync::Arc;

// ─── DriverDialect mock (requires hand-written due to GAT) ──────────────────

#[derive(Debug)]
pub struct MockWrapper {
    inner: Vec<u8>,
}

impl MockWrapper {
    pub fn new() -> Self {
        Self { inner: Vec::new() }
    }
}

impl ClientWrapper for MockWrapper {
    type Inner = Vec<u8>;
    fn inner_mut(&mut self) -> &mut Self::Inner {
        &mut self.inner
    }
    fn transaction_state(&self) -> TransactionState {
        TransactionState::None
    }
}

#[derive(Debug)]
pub struct MockDialect;

pub struct MockExecutor;

#[async_trait::async_trait]
impl crate::driver_dialect::QueryExecutor for MockExecutor {
    async fn check_exists(&mut self, _sql: &str) -> Result<bool, crate::plugins::PluginError> {
        unimplemented!("MockExecutor::check_exists")
    }
    async fn query_bool(&mut self, _sql: &str) -> Result<Option<bool>, crate::plugins::PluginError> {
        unimplemented!("MockExecutor::query_bool")
    }
    async fn query_int(&mut self, _sql: &str) -> Result<Option<i64>, crate::plugins::PluginError> {
        unimplemented!("MockExecutor::query_int")
    }
    async fn query_string(&mut self, _sql: &str) -> Result<Option<String>, crate::plugins::PluginError> {
        unimplemented!("MockExecutor::query_string")
    }
    async fn query_string_pair(&mut self, _sql: &str) -> Result<Option<(String, String)>, crate::plugins::PluginError> {
        unimplemented!("MockExecutor::query_string_pair")
    }
    async fn query_topology(&mut self, _sql: &str, _pattern: &str, _port: u16) -> Result<Vec<HostSpec>, crate::plugins::PluginError> {
        unimplemented!("MockExecutor::query_topology")
    }
}

impl DriverDialect for MockDialect {
    type Wrapper = MockWrapper;
    type Executor<'a> = MockExecutor;
    type Error = std::io::Error;

    fn create_client_wrapper(&self, _props: &Properties) -> CreateWrapperFuture<'_, Self::Wrapper, Self::Error> {
        Box::pin(async { Ok(MockWrapper::new()) })
    }

    fn query_executor<'a>(&self, _wrapper: &'a mut Self::Wrapper) -> Self::Executor<'a> {
        MockExecutor
    }
}

// ─── ConnectionStringParser mock (needs Debug + deterministic build_url) ─────

#[derive(Debug)]
pub struct MockParser;

impl ConnectionStringParser for MockParser {
    fn parse(&self, _url: &str) -> Result<Properties, Box<dyn std::error::Error + Send + Sync>> {
        Ok(Properties::new())
    }

    fn build_url(&self, _props: &Properties, host: &str, port: u16) -> String {
        format!("mock://{}:{}", host, port)
    }
}

// ─── Service mocks (mockall-generated for PipelineContext dependencies) ────────

use mockall::mock;

mock! {
    pub StorageService {}

    impl StorageService for StorageService {
        fn register_item_class_if_absent(&self, item_class: &str, config: ItemClassConfig);
        fn set(&self, item_class: &str, key: &str, item: Box<dyn Any + Send + Sync>);
        fn get(&self, item_class: &str, key: &str, register_data_access: bool) -> Option<Box<dyn Any + Send + Sync>>;
        fn exists(&self, item_class: &str, key: &str) -> bool;
        fn remove(&self, item_class: &str, key: &str);
        fn clear(&self, item_class: &str);
        fn clear_all(&self);
        fn size(&self, item_class: &str) -> usize;
        fn snapshot_state(&self) -> Option<StateSnapshot>;
    }
}

mock! {
    pub MonitorService {}

    impl MonitorService for MonitorService {
        fn register_monitor_type_if_absent(&self, monitor_type: &str, config: MonitorTypeConfig);
        fn run_if_absent(
            &self,
            monitor_type: &str,
            key: &str,
            init_context: MonitorInitContext,
            initializer: MonitorInitializer,
        ) -> Result<Arc<dyn Monitor>, MonitorServiceError>;
        fn get(&self, monitor_type: &str, key: &str) -> Option<Arc<dyn Monitor>>;
        fn remove(&self, monitor_type: &str, key: &str) -> Option<Arc<dyn Monitor>>;
        fn stop_and_remove(&self, monitor_type: &str, key: &str);
        fn stop_and_remove_monitors(&self, monitor_type: &str);
        fn stop_and_remove_all(&self);
        fn release_resources(&self);
        fn snapshot_state(&self) -> Option<StateSnapshot>;
    }
}

mock! {
    pub EventPublisher {}

    impl EventPublisher for EventPublisher {
        fn subscribe(&self, subscriber: Box<dyn EventSubscriber>, event_types: HashSet<String>);
        fn unsubscribe(&self, subscriber_id: u64, event_types: HashSet<String>);
        fn publish(&self, event: Box<dyn Event>);
    }
}
