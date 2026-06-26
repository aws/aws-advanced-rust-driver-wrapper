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

//! Well-known SQL state codes as `&'static str` constants.
//!
//! These constants enable zero-cost comparisons and prefix matching
//! for error classification. Used by exception handlers and failover logic.

/// Connection exception class (generic).
pub const CONNECTION_EXCEPTION: &str = "08000";

/// Unable to connect to the database server.
pub const CONNECTION_UNABLE_TO_CONNECT: &str = "08001";

/// Connection does not exist / not open.
pub const CONNECTION_NOT_OPEN: &str = "08003";

/// Server rejected connection (SCRAM auth, access denied).
pub const CONNECTION_REJECTED: &str = "08004";

/// Connection failure (generic).
pub const CONNECTION_FAILURE: &str = "08006";

/// Connection failure during transaction — outcome unknown.
pub const CONNECTION_FAILURE_DURING_TRANSACTION: &str = "08007";

/// Communication error (link failure).
pub const COMMUNICATION_ERROR: &str = "08S01";

/// Communication link changed (connection switched — used by failover signaling).
pub const COMMUNICATION_LINK_CHANGED: &str = "08S02";

/// Active SQL transaction (cannot perform operation).
pub const ACTIVE_SQL_TRANSACTION: &str = "25001";

/// Write in read-only SQL transaction (PostgreSQL).
pub const READ_ONLY_SQL_TRANSACTION: &str = "25006";

/// Invalid password (PostgreSQL).
pub const INVALID_PASSWORD: &str = "28P01";

/// Invalid authorization specification (access denied).
pub const INVALID_AUTHORIZATION: &str = "28000";
