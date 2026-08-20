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

use aws_advanced_rust_driver_wrapper_core::{ClientWrapper, TransactionState};
use futures_core::future::BoxFuture;
use sqlx::mysql::{MySqlConnectOptions, MySqlConnection};
use sqlx::{ConnectOptions, Connection};

/// sqlx MySQL connection wrapper. Holds the inner MySqlConnection.
#[derive(Debug)]
pub struct SqlxMySqlConnectionWrapper {
    pub(crate) conn: MySqlConnection,
    tx_state: TransactionState,
}

impl SqlxMySqlConnectionWrapper {
    /// Open a connection to the given URL and construct the wrapper.
    /// The connection is opened here (during construction).
    ///
    /// When `enable_cleartext` is true, the `mysql_clear_password` authentication
    /// plugin is enabled on the connection options. This is required for AWS IAM
    /// authentication, which sends the IAM token as a cleartext password.
    pub fn connect(url: &str, enable_cleartext: bool) -> BoxFuture<'_, Result<Self, sqlx::Error>> {
        let url = url.to_string();
        Box::pin(async move {
            let conn = if enable_cleartext {
                let options = url
                    .parse::<MySqlConnectOptions>()?
                    .enable_cleartext_plugin(true);
                options.connect().await?
            } else {
                MySqlConnection::connect(&url).await?
            };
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

    fn transaction_state(&self) -> TransactionState {
        self.tx_state
    }

    fn set_transaction_state(&mut self, state: TransactionState) {
        self.tx_state = state;
    }
}
