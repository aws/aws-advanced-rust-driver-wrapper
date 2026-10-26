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

//! An external, user-controlled connection pool for the `aws-sqlx-mysql`
//! wrapper connection [`AwsMySqlConnection`], built on `deadpool`'s generic
//! `managed` module.
//!
//! The pool manages [`AwsMySqlConnection`] values rather than raw sqlx
//! `MySqlConnection`s, so every connection the pool opens runs the full wrapper
//! plugin chain (IAM authentication, failover, topology discovery, and so on).
//! Callers get deadpool's checkout/return ergonomics with full wrapper
//! behavior, and can still run sqlx's `Executor`-based query API on each
//! checked-out connection.
//!
//! The pooled connection is not generic over TLS: TLS is handled by sqlx
//! through the connection URL, so the manager, pool alias, and builder are all
//! plain, non-generic types.
//!
//! [`AwsMySqlConnection`]: aws_sqlx_mysql::AwsMySqlConnection

mod config;
mod manager;

pub use config::AwsSqlxMySqlPoolConfig;
pub use manager::{AwsSqlxMySqlManager, AwsSqlxMySqlPool};
