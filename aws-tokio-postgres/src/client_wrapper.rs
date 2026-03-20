//! tokio-postgres ClientWrapper implementation.
//!
//! The connection is opened during construction via `connect(conn_str, tls)`.
//! Holds both Client and Connection; spawns the Connection so the Client remains usable.

use aws_advanced_rust_wrapper_core::{ClientWrapper, TransactionState};
use tokio::task::JoinHandle;
use tokio_postgres::Socket;

/// tokio-postgres client wrapper. Holds the Client and spawns the Connection
/// so the Client remains usable (Connection is driven in a background task).
pub struct TokioPgClientWrapper {
    pub(crate) client: tokio_postgres::Client,
    #[allow(dead_code)]
    _connection_handle: JoinHandle<()>,
    tx_state: TransactionState,
}

impl TokioPgClientWrapper {
    /// Open a connection to the given connection string with the provided TLS.
    /// This is the only way to create a connected wrapper; the connection is opened here.
    pub async fn connect<T>(
        conn_str: &str,
        tls: T,
    ) -> Result<Self, tokio_postgres::Error>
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

    fn transaction_state(&self) -> TransactionState {
        self.tx_state
    }

    fn set_transaction_state(&mut self, state: TransactionState) {
        self.tx_state = state;
    }
}

impl std::fmt::Debug for TokioPgClientWrapper {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TokioPgClientWrapper")
            .field("client", &self.client)
            .field("tx_state", &self.tx_state)
            .finish()
    }
}
