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

//! Database dialect — database-engine-specific query strings and behavior.
//!
//! - **Dialect**: provides SQL strings (e.g. topology query for Aurora PG)
//! - **DialectProvider**: resolves the correct Dialect from connection context

pub mod dialect;
pub mod dialect_provider;

pub use self::dialect::{AuroraPgDialect, Dialect};
pub use self::dialect_provider::{DefaultDialectProvider, DialectProvider};
