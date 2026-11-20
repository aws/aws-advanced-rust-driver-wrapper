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

//! Deadpool-backed connection provider for the AWS Advanced Rust Driver Wrapper.
//!
//! This crate is deadpool-specific but datasource-generic: it plugs a native
//! `deadpool` pool into the frozen `ConnectionProvider` seam. It depends only on
//! the core crate and `deadpool`, never on a driver crate.
//!
//! # Session state
//!
//! A pooled `connect()` can return a physical connection another caller used
//! before. Recycle rolls back any open transaction (and on MySQL restores
//! autocommit), but other session settings changed with raw SQL persist across
//! checkouts: `SET ROLE`, `search_path`, `application_name`, MySQL user
//! variables, and so on. Code that changes privilege or schema settings should
//! reset them before returning the connection, for example with `RESET ROLE`.

pub mod connection_provider;
pub mod guard_adapter;
pub mod manager;

#[cfg(test)]
mod mock;

pub use connection_provider::{DeadpoolConnectionProvider, PoolSizing};
pub use guard_adapter::DeadpoolGuardAdapter;
pub use manager::{Credentials, WrapperManager};
