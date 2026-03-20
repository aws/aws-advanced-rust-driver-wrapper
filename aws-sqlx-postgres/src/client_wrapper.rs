//! sqlx PostgreSQL ClientWrapper implementation.
//!
//! The connection is opened during construction via `connect(url)`.

use aws_advanced_rust_wrapper_core::{ClientWrapper, TransactionState};
use futures_core::future::BoxFuture;
use sqlx::postgres::PgConnection;
use sqlx::Connection;

/// sqlx PostgreSQL connection wrapper. Holds the inner PgConnection.
#[derive(Debug)]
pub struct SqlxPgConnectionWrapper {
    pub(crate) conn: PgConnection,
    tx_state: TransactionState,
}

impl SqlxPgConnectionWrapper {
    /// Open a connection to the given URL and construct the wrapper.
    /// The connection is opened here (during construction).
    pub fn connect(url: &str) -> BoxFuture<'_, Result<Self, sqlx::Error>> {
        let url = url.to_string();
        Box::pin(async move {
            let conn = PgConnection::connect(&url).await?;
            Ok(Self {
                conn,
                tx_state: TransactionState::None,
            })
        })
    }
}

impl ClientWrapper for SqlxPgConnectionWrapper {
    type Inner = PgConnection;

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
