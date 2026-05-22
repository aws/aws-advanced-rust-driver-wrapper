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

//! DialectProvider — resolves the correct Dialect for a connection.
//!
//! Mirrors Java's DialectProvider. Currently a stub that always returns
//! AuroraPgDialect; will be extended to guess/probe the dialect
//! from connection URL, properties, or a live connection.

use super::aurora_pg_dialect::AuroraPgDialect;
use super::dialect::Dialect;
use std::sync::Arc;

/// Resolves the Dialect from connection context.
pub trait DialectProvider: Send + Sync + std::fmt::Debug {
    /// Return the dialect for the given connection properties.
    fn get_dialect(&self) -> Arc<dyn Dialect>;
}

/// Default provider — always returns AuroraPgDialect.
#[derive(Debug, Default)]
pub struct DefaultDialectProvider;

impl DialectProvider for DefaultDialectProvider {
    fn get_dialect(&self) -> Arc<dyn Dialect> {
        Arc::new(AuroraPgDialect)
    }
}
