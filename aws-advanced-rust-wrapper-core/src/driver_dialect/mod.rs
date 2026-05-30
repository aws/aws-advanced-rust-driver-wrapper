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

//! Driver dialect — driver-specific connection creation and query execution.
//!
//! Each Rust database driver (tokio-postgres, sqlx, etc.) implements DriverDialect
//! to create ClientWrapper instances. Query execution is handled by QueryExecutor.

pub mod query_executor;

pub use self::query_executor::QueryExecutor;

use crate::client_wrapper::ClientWrapper;
use crate::properties::Properties;
use std::future::Future;
use std::pin::Pin;

/// Future returned by `create_client_wrapper`. Boxed to allow async trait method.
pub type CreateWrapperFuture<'a, W, E> =
    Pin<Box<dyn Future<Output = Result<W, E>> + Send + 'a>>;

/// Connection factory and QueryExecutor provider.
/// Creates ClientWrapper instances from properties and provides QueryExecutor
/// instances for executing queries against those connections.
pub trait DriverDialect: Send + Sync {
    /// The ClientWrapper type for this driver.
    type Wrapper: ClientWrapper + Send;

    /// The QueryExecutor type for this driver, parameterized by lifetime.
    type Executor<'a>: QueryExecutor + 'a where Self: 'a;

    /// Error type (wrapper creation, etc.).
    type Error: std::error::Error + Send + Sync + 'static;

    /// Create the ClientWrapper from connection properties.
    fn create_client_wrapper(
        &self,
        props: &Properties,
    ) -> CreateWrapperFuture<'_, Self::Wrapper, Self::Error>;

    /// Create a QueryExecutor wrapping the given ClientWrapper's inner connection.
    /// The returned executor borrows the wrapper for its lifetime.
    fn query_executor<'a>(
        &self,
        wrapper: &'a mut Self::Wrapper,
    ) -> Self::Executor<'a>;
}
