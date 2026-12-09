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

//! Statement classification categories shared between plugins.

/// The category of a single SQL statement.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StatementType {
    /// Reads only (e.g. `SELECT` without locking or `INTO`).
    Read,
    /// Modifies data/schema or takes locks (DML, DDL, `SELECT ... FOR UPDATE`,
    /// `SELECT ... INTO`, mutating CTE, ...).
    Write,
    /// Transaction boundary control (`BEGIN`, `COMMIT`, `ROLLBACK`, ...).
    TransactionControl,
    /// Connection/session configuration (`SET`, `USE`, `SHOW`).
    SessionControl,
    /// Could not be classified (parse failure or unsupported statement).
    Unknown,
}
