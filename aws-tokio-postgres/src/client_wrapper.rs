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

//! tokio-postgres ClientWrapper implementation.
//!
//! The connection is opened during construction via `connect(conn_str, tls)`.
//! Holds both Client and Connection; spawns the Connection so the Client remains usable.

use crate::query_executor::TokioPgQueryExecutor;
use aws_advanced_rust_driver_wrapper_core::driver_dialect::query_executor::QueryExecutor;
use aws_advanced_rust_driver_wrapper_core::{ClientWrapper, TransactionState};
use tokio::task::JoinHandle;
use tokio_postgres::Socket;

/// tokio-postgres client wrapper. Holds the Client and spawns the Connection
/// so the Client remains usable (Connection is driven in a background task).
pub struct TokioPgClientWrapper {
    pub(crate) client: tokio_postgres::Client,
    _connection_handle: JoinHandle<()>,
    tx_state: TransactionState,
}

impl TokioPgClientWrapper {
    /// Open a connection to the given connection string with the provided TLS.
    /// This is the only way to create a connected wrapper; the connection is opened here.
    pub async fn connect<T>(conn_str: &str, tls: T) -> Result<Self, tokio_postgres::Error>
    where
        T: tokio_postgres::tls::MakeTlsConnect<Socket>,
        T::Stream: Send + 'static,
    {
        let (client, connection) = tokio_postgres::connect(conn_str, tls).await?;
        let _connection_handle = tokio::spawn(async move {
            let _ = connection.await;
        });
        Ok(Self {
            client,
            _connection_handle,
            tx_state: TransactionState::None,
        })
    }
}

impl ClientWrapper for TokioPgClientWrapper {
    type Inner = tokio_postgres::Client;

    fn inner_mut(&mut self) -> &mut Self::Inner {
        &mut self.client
    }

    fn query_executor(&mut self) -> Box<dyn QueryExecutor + '_> {
        Box::new(TokioPgQueryExecutor::new(&mut self.client))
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

/// Recover the native `tokio_postgres::Client` from the core's driver-agnostic
/// `Box<dyn ClientWrapper>` on the execute path.
pub(crate) fn pg_client(w: &mut Box<dyn ClientWrapper>) -> &mut tokio_postgres::Client {
    w.as_any_mut()
        .downcast_mut::<TokioPgClientWrapper>()
        .expect("execute-path wrapper is always TokioPgClientWrapper")
        .inner_mut()
}

impl std::fmt::Debug for TokioPgClientWrapper {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TokioPgClientWrapper")
            .field("client", &self.client)
            .field("tx_state", &self.tx_state)
            .finish()
    }
}
