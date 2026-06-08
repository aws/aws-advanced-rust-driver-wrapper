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

use crate::client_wrapper::{ClientWrapper, TransactionState};
use crate::connection_props::ConnectionStringParser;
use crate::connection_provider::ConnectionProvider;
use crate::driver_dialect::{CreateWrapperFuture, DriverDialect};
use crate::event_publisher::EventPublisher;
use crate::monitor_service::MonitorService;
use crate::storage_service::StorageService;
use crate::properties::Properties;
use std::any::Any;
use std::time::Duration;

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

/// A no-op executor for the mock dialect.
pub struct MockExecutor;

#[async_trait::async_trait]
impl crate::driver_dialect::QueryExecutor for MockExecutor {
    async fn check_exists(&mut self, _sql: &str) -> Result<bool, crate::plugins::PluginError> {
        unimplemented!("MockExecutor")
    }
    async fn query_bool(&mut self, _sql: &str) -> Result<Option<bool>, crate::plugins::PluginError> {
        unimplemented!("MockExecutor")
    }
    async fn query_int(&mut self, _sql: &str) -> Result<Option<i64>, crate::plugins::PluginError> {
        unimplemented!("MockExecutor")
    }
    async fn query_string(&mut self, _sql: &str) -> Result<Option<String>, crate::plugins::PluginError> {
        unimplemented!("MockExecutor")
    }
    async fn query_string_pair(&mut self, _sql: &str) -> Result<Option<(String, String)>, crate::plugins::PluginError> {
        unimplemented!("MockExecutor")
    }
    async fn query_topology(&mut self, _sql: &str, _pattern: &str, _port: u16) -> Result<Vec<crate::host_info::HostSpec>, crate::plugins::PluginError> {
        unimplemented!("MockExecutor")
    }
}

impl DriverDialect for MockDialect {
    type Wrapper = MockWrapper;
    type Executor<'a> = MockExecutor;
    type Error = std::io::Error;

    fn create_client_wrapper(&self, _props: &Properties) -> CreateWrapperFuture<'_, Self::Wrapper, Self::Error> {
        Box::pin(async { Ok(MockWrapper::new()) })
    }

    fn query_executor<'a>(
        &self,
        _wrapper: &'a mut Self::Wrapper,
    ) -> Self::Executor<'a> {
        MockExecutor
    }
}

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

// -- Mock services for PluginContext tests --

/// No-op storage service for testing.
pub struct MockStorageService;

impl StorageService for MockStorageService {
    fn put(&self, _key: &str, _value: Box<dyn Any + Send + Sync>, _ttl: Duration) {}
    fn get(&self, _key: &str) -> Option<Box<dyn Any + Send + Sync>> {
        None
    }
    fn remove(&self, _key: &str) {}
    fn contains(&self, _key: &str) -> bool {
        false
    }
}

/// No-op monitor service for testing.
pub struct MockMonitorService;

impl MonitorService for MockMonitorService {
    fn shutdown(&self) {}
}

/// No-op event publisher for testing.
pub struct MockEventPublisher;

impl EventPublisher for MockEventPublisher {
    fn publish(&self, _event_type: &str, _payload: Box<dyn Any + Send + Sync>) {}
    fn subscribe(&self, _event_type: &str, _handler: Box<dyn Fn(&dyn Any) + Send + Sync>) -> u64 {
        0
    }
    fn unsubscribe(&self, _subscription_id: u64) {}
}

/// No-op connection provider for testing.
pub struct MockConnectionProvider;

impl ConnectionProvider for MockConnectionProvider {}
