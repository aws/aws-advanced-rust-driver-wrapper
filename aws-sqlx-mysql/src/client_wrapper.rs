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

//! sqlx MySql ClientWrapper implementation.
//!
//! The connection is opened during construction via `connect(url)`.

use crate::query_executor::SqlxMySqlQueryExecutor;
use aws_advanced_rust_driver_wrapper_core::driver_dialect::query_executor::QueryExecutor;
use aws_advanced_rust_driver_wrapper_core::{ClientWrapper, TransactionState};
use futures_core::future::BoxFuture;
use sqlx::Connection;
use sqlx::mysql::MySqlConnection;

/// sqlx MySQL connection wrapper. Holds the inner MySqlConnection.
#[derive(Debug)]
pub struct SqlxMySqlConnectionWrapper {
    pub(crate) conn: MySqlConnection,
    tx_state: TransactionState,
}

impl SqlxMySqlConnectionWrapper {
    /// Open a connection to the given URL and construct the wrapper.
    /// The connection is opened here (during construction).
    pub fn connect(url: &str) -> BoxFuture<'_, Result<Self, sqlx::Error>> {
        let url = url.to_string();
        Box::pin(async move {
            let conn = MySqlConnection::connect(&url).await?;
            Ok(Self {
                conn,
                tx_state: TransactionState::None,
            })
        })
    }
}

impl ClientWrapper for SqlxMySqlConnectionWrapper {
    type Inner = MySqlConnection;
    fn inner_mut(&mut self) -> &mut Self::Inner {
        &mut self.conn
    }

    fn query_executor(&mut self) -> Box<dyn QueryExecutor + '_> {
        Box::new(SqlxMySqlQueryExecutor::new(&mut self.conn))
    }

    fn as_any_mut(&mut self) -> &mut dyn std::any::Any {
        self
    }

    fn into_any(self: Box<Self>) -> Box<dyn std::any::Any> {
        self
    }

    fn transaction_state(&self) -> TransactionState {
        self.tx_state
    }

    fn set_transaction_state(&mut self, state: TransactionState) {
        self.tx_state = state;
    }
}

/// Recover the native `MySqlConnection` from the core's driver-agnostic
/// `Box<dyn ClientWrapper>` on the execute path.
pub(crate) fn mysql_conn(w: &mut Box<dyn ClientWrapper>) -> &mut MySqlConnection {
    w.as_any_mut()
        .downcast_mut::<SqlxMySqlConnectionWrapper>()
        .expect("execute-path wrapper is always SqlxMySqlConnectionWrapper")
        .inner_mut()
}
