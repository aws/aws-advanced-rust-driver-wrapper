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

//! Builder for transactions with an isolation level, access mode, or
//! deferrability.

use crate::client::AwsClient;
use crate::query_executor::pg_plugin_error;
use crate::transaction::AwsTransaction;
use aws_advanced_rust_driver_wrapper_core::PluginError;
use aws_advanced_rust_driver_wrapper_core::db_method::{self, DBMethod};
use aws_advanced_rust_driver_wrapper_core::{ClientWrapper, TransactionState, run_execute};
use tokio_postgres::IsolationLevel;
use tokio_postgres::Socket;

/// Configures and starts a transaction. Created by
/// [`AwsClient::build_transaction`].
///
/// Unset options take the server's session defaults.
#[derive(Debug)]
pub struct AwsTransactionBuilder<'a, Tls>
where
    Tls: tokio_postgres::tls::MakeTlsConnect<Socket> + Clone + Send + Sync + 'static,
    Tls::Stream: Send + 'static,
    Tls::TlsConnect: Send,
    <Tls::TlsConnect as tokio_postgres::tls::TlsConnect<Socket>>::Future: Send,
{
    client: &'a mut AwsClient<Tls>,
    isolation_level: Option<IsolationLevel>,
    read_only: Option<bool>,
    deferrable: Option<bool>,
}

impl<'a, Tls> AwsTransactionBuilder<'a, Tls>
where
    Tls: tokio_postgres::tls::MakeTlsConnect<Socket> + Clone + Send + Sync + 'static,
    Tls::Stream: Send + 'static,
    Tls::TlsConnect: Send,
    <Tls::TlsConnect as tokio_postgres::tls::TlsConnect<Socket>>::Future: Send,
{
    pub(crate) fn new(client: &'a mut AwsClient<Tls>) -> Self {
        Self {
            client,
            isolation_level: None,
            read_only: None,
            deferrable: None,
        }
    }

    /// Sets the isolation level of the transaction.
    pub fn isolation_level(mut self, isolation_level: IsolationLevel) -> Self {
        self.isolation_level = Some(isolation_level);
        self
    }

    /// Sets the access mode of the transaction.
    pub fn read_only(mut self, read_only: bool) -> Self {
        self.read_only = Some(read_only);
        self
    }

    /// Sets the deferrability of the transaction.
    ///
    /// Only takes effect on a serializable, read-only transaction: starting it
    /// may block, but once started it cannot fail on a serialization conflict.
    pub fn deferrable(mut self, deferrable: bool) -> Self {
        self.deferrable = Some(deferrable);
        self
    }

    /// Starts the transaction. Dropping the returned guard without calling
    /// `commit` or `rollback` rolls it back.
    ///
    /// Fails if a transaction is already open on this connection, for example
    /// one opened with a raw `BEGIN`: starting another would leave the server
    /// in the first one with a warning, and the requested options unapplied.
    pub async fn start(self) -> Result<AwsTransaction<'a, Tls>, PluginError> {
        let statement = start_statement(self.isolation_level, self.read_only, self.deferrable)?;
        let statement = statement.as_str();
        let container = &self.client.container;
        let ctx = container.pipeline_context().with_sql(statement);
        run_execute(
            container.plugins(),
            &ctx,
            &DBMethod::new(db_method::BEGIN, false, false, false, false),
            |mut w| async move {
                if w.transaction_state() == TransactionState::Active {
                    return (
                        w,
                        Err(PluginError::configuration("a transaction is already open")),
                    );
                }
                let r = w
                    .inner_mut()
                    .batch_execute(statement)
                    .await
                    .map_err(pg_plugin_error);
                (w, r)
            },
        )
        .await?;
        Ok(AwsTransaction::new(container))
    }
}

/// The `START TRANSACTION` statement for the given options, in the same form
/// tokio-postgres sends for its own transaction builder.
fn start_statement(
    isolation_level: Option<IsolationLevel>,
    read_only: Option<bool>,
    deferrable: Option<bool>,
) -> Result<String, PluginError> {
    let mut modes = Vec::with_capacity(3);
    if let Some(level) = isolation_level {
        let level = match level {
            IsolationLevel::ReadUncommitted => "READ UNCOMMITTED",
            IsolationLevel::ReadCommitted => "READ COMMITTED",
            IsolationLevel::RepeatableRead => "REPEATABLE READ",
            IsolationLevel::Serializable => "SERIALIZABLE",
            other => {
                return Err(PluginError::configuration(format!(
                    "unsupported isolation level: {other:?}"
                )));
            }
        };
        modes.push(format!("ISOLATION LEVEL {level}"));
    }
    if let Some(read_only) = read_only {
        modes.push(if read_only { "READ ONLY" } else { "READ WRITE" }.to_string());
    }
    if let Some(deferrable) = deferrable {
        modes.push(
            if deferrable {
                "DEFERRABLE"
            } else {
                "NOT DEFERRABLE"
            }
            .to_string(),
        );
    }

    if modes.is_empty() {
        Ok("START TRANSACTION".to_string())
    } else {
        Ok(format!("START TRANSACTION {}", modes.join(", ")))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aws_advanced_rust_driver_wrapper_core::does_open_transaction;
    use rstest::rstest;

    #[rstest]
    #[case::no_options(None, None, None, "START TRANSACTION")]
    #[case::read_uncommitted(
        Some(IsolationLevel::ReadUncommitted),
        None,
        None,
        "START TRANSACTION ISOLATION LEVEL READ UNCOMMITTED"
    )]
    #[case::read_committed(
        Some(IsolationLevel::ReadCommitted),
        None,
        None,
        "START TRANSACTION ISOLATION LEVEL READ COMMITTED"
    )]
    #[case::repeatable_read(
        Some(IsolationLevel::RepeatableRead),
        None,
        None,
        "START TRANSACTION ISOLATION LEVEL REPEATABLE READ"
    )]
    #[case::serializable(
        Some(IsolationLevel::Serializable),
        None,
        None,
        "START TRANSACTION ISOLATION LEVEL SERIALIZABLE"
    )]
    #[case::read_only(None, Some(true), None, "START TRANSACTION READ ONLY")]
    #[case::read_write(None, Some(false), None, "START TRANSACTION READ WRITE")]
    #[case::deferrable(None, None, Some(true), "START TRANSACTION DEFERRABLE")]
    #[case::not_deferrable(None, None, Some(false), "START TRANSACTION NOT DEFERRABLE")]
    #[case::level_and_access(
        Some(IsolationLevel::Serializable),
        Some(true),
        None,
        "START TRANSACTION ISOLATION LEVEL SERIALIZABLE, READ ONLY"
    )]
    #[case::access_and_deferrable(
        None,
        Some(true),
        Some(true),
        "START TRANSACTION READ ONLY, DEFERRABLE"
    )]
    #[case::all_options(
        Some(IsolationLevel::Serializable),
        Some(true),
        Some(true),
        "START TRANSACTION ISOLATION LEVEL SERIALIZABLE, READ ONLY, DEFERRABLE"
    )]
    fn builds_the_start_statement(
        #[case] isolation_level: Option<IsolationLevel>,
        #[case] read_only: Option<bool>,
        #[case] deferrable: Option<bool>,
        #[case] expected: &str,
    ) {
        assert_eq!(
            start_statement(isolation_level, read_only, deferrable).unwrap(),
            expected
        );
    }

    /// The statement must read as opening a transaction on its own, so tracking
    /// stays right even for a plugin that inspects the SQL rather than the method.
    #[rstest]
    #[case::no_options(None, None, None)]
    #[case::all_options(Some(IsolationLevel::Serializable), Some(true), Some(true))]
    fn start_statement_reads_as_opening_a_transaction(
        #[case] isolation_level: Option<IsolationLevel>,
        #[case] read_only: Option<bool>,
        #[case] deferrable: Option<bool>,
    ) {
        let statement = start_statement(isolation_level, read_only, deferrable).unwrap();
        let execute = [DBMethod::new(
            db_method::EXECUTE,
            false,
            false,
            false,
            false,
        )];
        assert!(does_open_transaction(
            db_method::EXECUTE,
            Some(&statement),
            true,
            &execute,
            &[]
        ));
    }
}
