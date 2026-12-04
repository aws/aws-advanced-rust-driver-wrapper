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

//! `connectTimeout` and `socketTimeout` handling.
//!
//! Both bound an async call with `tokio::time::timeout`. On expiry the call's
//! future is dropped and the error carries a connection-class SQLSTATE, so it
//! classifies as a network error the same way a severed socket does.

use std::future::Future;
use std::time::Duration;

use crate::errors::plugin_error::{ErrorInfo, PluginError};
use crate::errors::sql_state;
use crate::properties::{Properties, WrapperProperty};
use crate::property_definition::{CONNECT_TIMEOUT, SOCKET_TIMEOUT};

/// The configured `connectTimeout`, or `None` when unset, unparseable or zero.
pub fn connect_timeout(props: &Properties) -> Option<Duration> {
    positive_ms(&CONNECT_TIMEOUT, props)
}

/// The configured `socketTimeout`, or `None` when unset, unparseable or zero.
pub fn socket_timeout(props: &Properties) -> Option<Duration> {
    positive_ms(&SOCKET_TIMEOUT, props)
}

fn positive_ms(prop: &WrapperProperty, props: &Properties) -> Option<Duration> {
    prop.get_u64(props)
        .filter(|ms| *ms > 0)
        .map(Duration::from_millis)
}

/// Runs a connection attempt under `timeout`. An expired attempt fails with
/// SQLSTATE 08001 (unable to connect).
pub async fn with_connect_timeout<T, F>(timeout: Option<Duration>, fut: F) -> Result<T, PluginError>
where
    F: Future<Output = Result<T, PluginError>>,
{
    bounded(
        timeout,
        fut,
        CONNECT_TIMEOUT.name,
        sql_state::CONNECTION_UNABLE_TO_CONNECT,
    )
    .await
}

/// Runs a network-bound call under `timeout`. An expired call fails with
/// SQLSTATE 08006 (connection failure).
///
/// The call is abandoned mid-exchange, so the connection it ran on must not be
/// reused.
pub async fn with_socket_timeout<T, F>(timeout: Option<Duration>, fut: F) -> Result<T, PluginError>
where
    F: Future<Output = Result<T, PluginError>>,
{
    bounded(
        timeout,
        fut,
        SOCKET_TIMEOUT.name,
        sql_state::CONNECTION_FAILURE,
    )
    .await
}

async fn bounded<T, F>(
    timeout: Option<Duration>,
    fut: F,
    property: &str,
    state: &str,
) -> Result<T, PluginError>
where
    F: Future<Output = Result<T, PluginError>>,
{
    let Some(limit) = timeout else {
        return fut.await;
    };
    match tokio::time::timeout(limit, fut).await {
        Ok(result) => result,
        Err(_) => Err(timeout_error(property, limit, state)),
    }
}

/// The error for a call that exceeded `socketTimeout` (SQLSTATE 08006).
pub(crate) fn socket_timeout_error(limit: Duration) -> PluginError {
    timeout_error(SOCKET_TIMEOUT.name, limit, sql_state::CONNECTION_FAILURE)
}

fn timeout_error(property: &str, limit: Duration, state: &str) -> PluginError {
    PluginError::driver_with_info(
        std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            format!("{property} of {}ms expired", limit.as_millis()),
        ),
        ErrorInfo {
            sql_state: Some(state.to_string()),
            error_code: None,
        },
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error_handler::{ErrorCategory, ErrorHandler};
    use crate::errors::mysql_error_handler::MySqlErrorHandler;
    use crate::errors::pg_error_handler::PgErrorHandler;
    use rstest::rstest;

    fn props_with(entries: &[(&str, &str)]) -> Properties {
        let mut props = Properties::new();
        for (k, v) in entries {
            props.set(*k, *v);
        }
        props
    }

    #[rstest]
    #[case::unset(&[], None)]
    #[case::zero_disables(&[("connectTimeout", "0")], None)]
    #[case::unparseable(&[("connectTimeout", "soon")], None)]
    #[case::negative(&[("connectTimeout", "-5")], None)]
    #[case::set(&[("connectTimeout", "2500")], Some(Duration::from_millis(2500)))]
    fn connect_timeout_reads_property(
        #[case] entries: &[(&str, &str)],
        #[case] expected: Option<Duration>,
    ) {
        assert_eq!(connect_timeout(&props_with(entries)), expected);
    }

    #[rstest]
    #[case::unset(&[], None)]
    #[case::zero_disables(&[("socketTimeout", "0")], None)]
    #[case::set(&[("socketTimeout", "5000")], Some(Duration::from_millis(5000)))]
    fn socket_timeout_reads_property(
        #[case] entries: &[(&str, &str)],
        #[case] expected: Option<Duration>,
    ) {
        assert_eq!(socket_timeout(&props_with(entries)), expected);
    }

    #[rstest]
    #[tokio::test]
    async fn no_timeout_passes_through() {
        let r = with_socket_timeout(None, async { Ok::<_, PluginError>(7) }).await;
        assert_eq!(r.ok(), Some(7));
    }

    #[rstest]
    #[tokio::test]
    async fn fast_call_keeps_its_result() {
        let r = with_connect_timeout(Some(Duration::from_secs(30)), async {
            Ok::<_, PluginError>(7)
        })
        .await;
        assert_eq!(r.ok(), Some(7));
    }

    #[rstest]
    #[tokio::test]
    async fn inner_error_is_preserved() {
        let r: Result<(), _> = with_socket_timeout(Some(Duration::from_secs(30)), async {
            Err(PluginError::configuration("inner failure"))
        })
        .await;
        assert!(matches!(r, Err(PluginError::Configuration(msg)) if msg == "inner failure"));
    }

    /// Both timeouts must classify as network errors on every dialect family so
    /// failover and connect retries react to them.
    #[rstest]
    #[case::connect_pg(true, &PgErrorHandler, sql_state::CONNECTION_UNABLE_TO_CONNECT)]
    #[case::connect_mysql(true, &MySqlErrorHandler, sql_state::CONNECTION_UNABLE_TO_CONNECT)]
    #[case::socket_pg(false, &PgErrorHandler, sql_state::CONNECTION_FAILURE)]
    #[case::socket_mysql(false, &MySqlErrorHandler, sql_state::CONNECTION_FAILURE)]
    #[tokio::test]
    async fn expired_call_is_a_network_error(
        #[case] connect: bool,
        #[case] handler: &dyn ErrorHandler,
        #[case] expected_state: &str,
    ) {
        let pending = std::future::pending::<Result<(), PluginError>>();
        let limit = Some(Duration::from_millis(20));
        let r = if connect {
            with_connect_timeout(limit, pending).await
        } else {
            with_socket_timeout(limit, pending).await
        };
        let err = r.expect_err("the timeout should fire");
        let state = err.error_info().sql_state.as_deref();
        assert_eq!(state, Some(expected_state));
        assert_eq!(
            handler.classify(expected_state, None),
            ErrorCategory::Network
        );
    }
}
