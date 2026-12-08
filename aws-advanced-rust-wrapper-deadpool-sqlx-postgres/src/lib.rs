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

#![forbid(unsafe_code)]

//! A `deadpool` pool of [`AwsPgConnection`] values. Every pooled connection
//! runs the full wrapper plugin chain, and sqlx queries run on `&mut *conn`.
//!
//! [`AwsPgConnection`]: aws_advanced_rust_wrapper_sqlx_postgres::AwsPgConnection

mod config;
mod manager;

/// Re-exported so callers can name `Timeouts`, `Runtime`, `PoolError`, and
/// hooks without a matching direct dependency.
pub use deadpool;

pub use config::AwsSqlxPgPoolConfig;
pub use manager::{AwsSqlxPgManager, AwsSqlxPgPool};
