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

//! Which columns are encrypted, how, and with which key.
//!
//! Reads the `encryption_metadata` table (joined to `key_storage`) over a
//! dedicated connection and holds the result in two indexes: one keyed by
//! `"table.column"` for name lookups during write analysis, and one keyed by the
//! PostgreSQL catalog `(table_oid, column_id)` for result-column lookups during
//! reads. Both indexes live under one lock so a reader never sees one updated
//! without the other.
//!
//! ## Name keying
//! The name index is keyed on the `table_name` / `column_name` strings exactly as
//! stored, as `"table.column"`. The write analyzer folds unquoted identifiers to
//! lowercase and keeps quoted ones as written, keying a table by its last name
//! part (no schema). The admin utility that writes `encryption_metadata` is
//! therefore responsible for storing already-folded names so an analyzer-produced
//! key matches a stored key. The manager does not re-fold names read from the
//! database.
//!
//! ## Schema scope
//! `encryption_metadata` carries no schema column, so same-named tables in
//! different schemas share one configuration.

mod connection_source;
mod manager;
mod refresh;
#[cfg(feature = "kms")]
mod wrapper_source;

#[cfg(all(test, feature = "kms"))]
mod tests;

pub use connection_source::{InMemoryMetadataSource, MetadataConnectionSource};
pub use manager::{ColumnEncryptionConfig, MetadataManager, MetadataQueryExecutor, MetadataRow};
pub use refresh::{RefreshHandle, spawn_refresh};
#[cfg(feature = "kms")]
pub use wrapper_source::{
    WrapperKeyStorage, WrapperMetadataBootstrap, WrapperMetadataExecutor, WrapperMetadataSource,
    WrapperSchemaExecutor,
};
