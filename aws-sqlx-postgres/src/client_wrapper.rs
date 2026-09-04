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

//! sqlx PostgreSQL ClientWrapper implementation.
//!
//! One wrapper type serves both roles: a `Direct` connection opened during
//! construction via `connect(url)` (owns the PgConnection), and a `Pooled`
//! connection that holds a pool-neutral guard reaching the underlying
//! PgConnection. Dropping a `Pooled` wrapper returns the connection to its
//! pool by RAII through the guard.

use aws_advanced_rust_driver_wrapper_core::{ClientWrapper, PooledConn, TransactionState};
use futures_core::future::BoxFuture;
use sqlx::Connection;
use sqlx::postgres::PgConnection;

/// sqlx PostgreSQL connection wrapper serving both the direct and pooled paths.
pub enum SqlxPgConnectionWrapper {
    /// A directly-opened connection: owns the PgConnection opened during
    /// construction.
    Direct {
        conn: PgConnection,
        tx_state: TransactionState,
    },
    /// A pooled connection held behind a pool-neutral guard. The guard yields
    /// `&mut PgConnection` and returns the connection on drop.
    Pooled(Box<dyn PooledConn<PgConnection>>),
}

impl SqlxPgConnectionWrapper {
    /// Open a connection to the given URL and construct the wrapper.
    /// Builds the `Direct` variant; the connection is opened here.
    pub fn connect(url: &str) -> BoxFuture<'_, Result<Self, sqlx::Error>> {
        let url = url.to_string();
        Box::pin(async move {
            let conn = PgConnection::connect(&url).await?;
            Ok(Self::Direct {
                conn,
                tx_state: TransactionState::None,
            })
        })
    }

    /// Build the `Pooled` variant from a checked-out pool-neutral guard.
    pub fn from_pool_guard(guard: Box<dyn PooledConn<PgConnection>>) -> Self {
        Self::Pooled(guard)
    }
}

impl ClientWrapper for SqlxPgConnectionWrapper {
    type Inner = PgConnection;

    fn inner_mut(&mut self) -> &mut Self::Inner {
        match self {
            Self::Direct { conn, .. } => conn,
            Self::Pooled(guard) => guard.inner_mut(),
        }
    }

    fn transaction_state(&self) -> TransactionState {
        match self {
            Self::Direct { tx_state, .. } => *tx_state,
            // Pooled transaction state is handled via recycle rollback on checkout.
            Self::Pooled(_) => TransactionState::None,
        }
    }

    fn set_transaction_state(&mut self, state: TransactionState) {
        match self {
            Self::Direct { tx_state, .. } => *tx_state = state,
            // No-op on pooled connections; recycle rolls back on the next checkout.
            Self::Pooled(_) => {}
        }
    }
}

impl std::fmt::Debug for SqlxPgConnectionWrapper {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Direct { conn, tx_state } => f
                .debug_struct("SqlxPgConnectionWrapper::Direct")
                .field("conn", conn)
                .field("tx_state", tx_state)
                .finish(),
            // The boxed guard is not Debug; identify the variant only.
            Self::Pooled(_) => f.write_str("SqlxPgConnectionWrapper::Pooled"),
        }
    }
}
