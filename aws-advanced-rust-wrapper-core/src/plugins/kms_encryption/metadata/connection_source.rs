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

//! Where the metadata executor comes from for one metadata operation.
//!
//! Metadata and keys are read over a dedicated connection, never the application
//! connection, and the access is read-only at runtime. A source yields an
//! executor for the duration of one operation and is responsible for the
//! connection lifecycle around it.
//!
//! Two production shapes are intended:
//!
//! - a short-lived source that opens its own connection whose plugin chain
//!   excludes the KMS plugin, runs one operation, and closes the connection
//!   afterward; and
//! - an admin-supplied source that reuses a connection handed in by the
//!   provisioning utility and does not close it.
//!
//! Opening a real connection, and excluding the KMS plugin from its chain,
//! depends on the plugin and driver wiring that lands with the plugin, so only
//! the trait and an in-memory test source are provided here.

use std::future::Future;
use std::ops::DerefMut;

use crate::plugins::kms_encryption::metadata::manager::MetadataQueryExecutor;
use crate::plugins::kms_encryption::schema_validator::MetadataError;

/// Supplies a [`MetadataQueryExecutor`] for the span of one metadata operation.
///
/// A short-lived source opens and later closes its own connection; an
/// admin-supplied source reuses one connection across operations. In both cases
/// the connection's plugin chain excludes the KMS plugin, the application
/// connection is never used, and runtime access is read-only.
///
/// [`MetadataConnectionSource::acquire`] yields a guard that dereferences to the
/// executor; the source keeps control of the connection lifecycle through the
/// guard, so a short-lived source closes its connection when the guard drops and
/// an admin-supplied source leaves its connection open.
pub trait MetadataConnectionSource {
    /// The executor this source yields for one operation.
    type Executor: MetadataQueryExecutor + Send;

    /// The guard this source hands out for one operation. Dereferences to the
    /// executor and governs the connection lifecycle on drop.
    type Guard<'a>: DerefMut<Target = Self::Executor> + Send
    where
        Self: 'a;

    /// Acquires an executor guard for one metadata operation.
    fn acquire(&self) -> impl Future<Output = Result<Self::Guard<'_>, MetadataError>> + Send;
}

/// An in-memory source wrapping a single executor, for tests.
///
/// The wrapped executor is reused across operations, mirroring the
/// admin-supplied shape; it is never closed.
pub struct InMemoryMetadataSource<E> {
    executor: tokio::sync::Mutex<E>,
}

impl<E> InMemoryMetadataSource<E> {
    /// Wraps an executor as an in-memory source.
    pub fn new(executor: E) -> Self {
        Self {
            executor: tokio::sync::Mutex::new(executor),
        }
    }
}

impl<E> MetadataConnectionSource for InMemoryMetadataSource<E>
where
    E: MetadataQueryExecutor + Send,
{
    type Executor = E;
    type Guard<'a>
        = tokio::sync::MutexGuard<'a, E>
    where
        Self: 'a;

    async fn acquire(&self) -> Result<Self::Guard<'_>, MetadataError> {
        Ok(self.executor.lock().await)
    }
}
