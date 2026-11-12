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

//! Default connection provider that delegates connection creation to the
//! `DriverDialect` and host selection to `HostSelector`.

use crate::connection_provider::{ConnectFuture, ConnectionProvider};
use crate::driver_dialect::DriverDialect;
use crate::errors::plugin_error::PluginError;
use crate::host_info::{HostRole, HostSpec};
use crate::host_selector::HostSelector;
use crate::properties::Properties;

/// Default connection provider: delegates connection creation to the `DriverDialect`
/// and host selection to `HostSelector`. Accepts any URL.
///
/// Holds a reference to the `DriverDialect` (borrowed from the service container),
/// avoiding a clone of the dialect.
pub struct DriverConnectionProvider<'d, D> {
    dialect: &'d D,
}

impl<'d, D> DriverConnectionProvider<'d, D> {
    /// Create a provider that borrows the given dialect for connection creation.
    pub fn new(dialect: &'d D) -> Self {
        Self { dialect }
    }
}

impl<'d, D: DriverDialect + 'd> ConnectionProvider<D> for DriverConnectionProvider<'d, D> {
    fn accepts_url(&self, _protocol: &str, _host_spec: &HostSpec, _props: &Properties) -> bool {
        true
    }

    fn accepts_strategy(&self, _role: Option<HostRole>, strategy: &str) -> bool {
        HostSelector::from_strategy_name(strategy).is_some()
    }

    fn get_host_spec_by_strategy(
        &self,
        hosts: &[HostSpec],
        role: Option<HostRole>,
        strategy: &str,
        props: &Properties,
    ) -> Result<HostSpec, PluginError> {
        let selector = HostSelector::from_strategy_name(strategy).ok_or_else(|| {
            PluginError::configuration(format!(
                "Unsupported host selection strategy '{strategy}' for DriverConnectionProvider"
            ))
        })?;
        selector.get_host(hosts, role, props)
    }

    fn connect<'a>(
        &'a self,
        _host_spec: &'a HostSpec,
        props: &'a Properties,
    ) -> ConnectFuture<'a, D::Wrapper> {
        Box::pin(async move {
            self.dialect
                .create_client_wrapper(props)
                .await
                .map_err(PluginError::from)
        })
    }

    fn target_name(&self) -> &str {
        "DriverConnectionProvider"
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db_method::DBMethod;
    use crate::driver_dialect::{CreateWrapperFuture, DatabaseFamily};
    use crate::errors::plugin_error::DriverError;
    use crate::host_info::HostAvailability;
    use crate::host_selector::{
        STRATEGY_HIGHEST_WEIGHT, STRATEGY_RANDOM, STRATEGY_ROUND_ROBIN, STRATEGY_WEIGHTED_RANDOM,
    };
    use crate::tests::mock::{MockDialect, MockExecutor, MockWrapper};
    use proptest::prelude::*;
    use rstest::*;

    // A dialect whose connection creation always fails, used to verify error mapping.
    #[derive(Debug, Clone)]
    struct FailingDialect;

    impl DriverDialect for FailingDialect {
        type Wrapper = MockWrapper;
        type Executor<'a> = MockExecutor;
        #[cfg(feature = "kms")]
        type ParamEncoder<'p> = crate::encryption::NoParamEncoder;

        fn database_family(&self) -> DatabaseFamily {
            DatabaseFamily::Postgres
        }

        fn create_client_wrapper(
            &self,
            _props: &Properties,
        ) -> CreateWrapperFuture<'_, Self::Wrapper> {
            Box::pin(async {
                Err(DriverError::without_info(std::io::Error::other(
                    "connection refused",
                )))
            })
        }

        fn query_executor<'a>(&self, _wrapper: &'a mut Self::Wrapper) -> Self::Executor<'a> {
            MockExecutor
        }

        fn execute_sql_methods(&self) -> Vec<DBMethod> {
            vec![]
        }

        fn open_transaction_methods(&self) -> Vec<DBMethod> {
            vec![]
        }

        fn close_transaction_methods(&self) -> Vec<DBMethod> {
            vec![]
        }

        fn closing_sql_object_methods(&self) -> Vec<DBMethod> {
            vec![]
        }

        fn network_bound_methods(&self) -> &'static [&'static str] {
            &[]
        }
    }

    fn make_host(idx: usize, role: HostRole, available: bool) -> HostSpec {
        let spec = HostSpec::new(
            format!("id-{idx}"),
            format!("host-{idx}.example.com"),
            5432,
            role,
            100,
        );
        if !available {
            spec.set_availability(HostAvailability::NotAvailable);
        }
        spec
    }

    // ─── proptest generators ────────────────────────────────────────────────

    fn arb_role() -> impl Strategy<Value = HostRole> {
        prop_oneof![
            Just(HostRole::Writer),
            Just(HostRole::Reader),
            Just(HostRole::Unknown),
        ]
    }

    fn arb_opt_role() -> impl Strategy<Value = Option<HostRole>> {
        prop_oneof![Just(None), arb_role().prop_map(Some)]
    }

    fn arb_supported_strategy() -> impl Strategy<Value = String> {
        prop_oneof![
            Just(STRATEGY_RANDOM.to_string()),
            Just(STRATEGY_ROUND_ROBIN.to_string()),
            Just(STRATEGY_WEIGHTED_RANDOM.to_string()),
            Just(STRATEGY_HIGHEST_WEIGHT.to_string()),
        ]
    }

    fn arb_strategy_name() -> impl Strategy<Value = String> {
        prop_oneof![arb_supported_strategy(), "[a-zA-Z]{1,20}"]
    }

    fn arb_hosts() -> impl Strategy<Value = Vec<HostSpec>> {
        prop::collection::vec((arb_role(), any::<bool>()), 1..=6).prop_map(|specs| {
            specs
                .into_iter()
                .enumerate()
                .map(|(i, (role, available))| make_host(i, role, available))
                .collect()
        })
    }

    // ─── Property tests ──────────────────────────────────────────────────────

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]

        // The default provider accepts any URL regardless of protocol, host, or port.
        #[test]
        fn accepts_all_urls(
            protocol in ".*",
            host in "[a-z]{1,10}",
            port in any::<u16>(),
            role in arb_role(),
        ) {
            let dialect = MockDialect;
            let provider = DriverConnectionProvider::new(&dialect);
            let host_spec = HostSpec::new("id".into(), host, port, role, 100);
            let props = Properties::new();
            prop_assert!(provider.accepts_url(&protocol, &host_spec, &props));
        }

        // accepts_strategy is true exactly when HostSelector recognizes the strategy,
        // and an unrecognized strategy yields a Configuration error.
        #[test]
        fn strategy_acceptance_matches_recognition(
            strategy in arb_strategy_name(),
            role in arb_opt_role(),
        ) {
            let dialect = MockDialect;
            let provider = DriverConnectionProvider::new(&dialect);
            let props = Properties::new();

            let recognized = HostSelector::from_strategy_name(&strategy).is_some();
            prop_assert_eq!(provider.accepts_strategy(role, &strategy), recognized);

            if !recognized {
                let hosts = vec![make_host(0, HostRole::Writer, true)];
                let res = provider.get_host_spec_by_strategy(&hosts, role, &strategy, &props);
                prop_assert!(matches!(res, Err(PluginError::Configuration(_))));
            }
        }

        // A supported strategy selects an available host matching the requested role,
        // or errors when no eligible host exists.
        #[test]
        fn strategy_delegation_returns_eligible_host(
            hosts in arb_hosts(),
            role in arb_opt_role(),
            strategy in arb_supported_strategy(),
        ) {
            let dialect = MockDialect;
            let provider = DriverConnectionProvider::new(&dialect);
            let props = Properties::new();

            let eligible_count = hosts
                .iter()
                .filter(|h| {
                    role.is_none_or(|r| h.role == r)
                        && h.availability() == HostAvailability::Available
                })
                .count();

            let result = provider.get_host_spec_by_strategy(&hosts, role, &strategy, &props);

            if eligible_count == 0 {
                prop_assert!(result.is_err());
            } else {
                let selected = result.expect("expected a host to be selected");
                if let Some(r) = role {
                    prop_assert_eq!(selected.role, r);
                }
                prop_assert_eq!(selected.availability(), HostAvailability::Available);
                prop_assert!(hosts.contains(&selected));
            }
        }
    }

    // ─── Unit tests ──────────────────────────────────────────────────────────

    #[rstest]
    fn target_name_is_descriptive() {
        let dialect = MockDialect;
        let provider = DriverConnectionProvider::new(&dialect);
        assert_eq!(provider.target_name(), "DriverConnectionProvider");
    }

    #[rstest]
    #[case::random(STRATEGY_RANDOM)]
    #[case::round_robin(STRATEGY_ROUND_ROBIN)]
    #[case::weighted_random(STRATEGY_WEIGHTED_RANDOM)]
    #[case::highest_weight(STRATEGY_HIGHEST_WEIGHT)]
    fn accepts_supported_strategies(#[case] strategy: &str) {
        let dialect = MockDialect;
        let provider = DriverConnectionProvider::new(&dialect);
        assert!(provider.accepts_strategy(None, strategy));
    }

    #[rstest]
    #[case::unknown("unknown")]
    #[case::empty("")]
    #[case::wrong_case("Random")]
    fn rejects_unsupported_strategies(#[case] strategy: &str) {
        let dialect = MockDialect;
        let provider = DriverConnectionProvider::new(&dialect);
        assert!(!provider.accepts_strategy(None, strategy));
    }

    #[rstest]
    #[case::unknown("unknown")]
    #[case::empty("")]
    fn get_host_spec_by_strategy_unsupported_returns_configuration(#[case] strategy: &str) {
        let dialect = MockDialect;
        let provider = DriverConnectionProvider::new(&dialect);
        let hosts = vec![make_host(0, HostRole::Writer, true)];
        let props = Properties::new();
        let result = provider.get_host_spec_by_strategy(&hosts, None, strategy, &props);
        assert!(matches!(result, Err(PluginError::Configuration(_))));
    }

    #[rstest]
    #[case::random(STRATEGY_RANDOM)]
    #[case::round_robin(STRATEGY_ROUND_ROBIN)]
    #[case::weighted_random(STRATEGY_WEIGHTED_RANDOM)]
    #[case::highest_weight(STRATEGY_HIGHEST_WEIGHT)]
    fn get_host_spec_by_strategy_supported_returns_member(#[case] strategy: &str) {
        let dialect = MockDialect;
        let provider = DriverConnectionProvider::new(&dialect);
        let hosts = vec![
            make_host(0, HostRole::Writer, true),
            make_host(1, HostRole::Reader, true),
        ];
        let props = Properties::new();
        let selected = provider
            .get_host_spec_by_strategy(&hosts, None, strategy, &props)
            .expect("supported strategy should select a host");
        assert!(hosts.contains(&selected));
    }

    #[tokio::test]
    async fn connect_delegates_to_dialect() {
        let dialect = MockDialect;
        let provider = DriverConnectionProvider::new(&dialect);
        let host_spec = make_host(0, HostRole::Writer, true);
        let props = Properties::new();
        let result = provider.connect(&host_spec, &props).await;
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn connect_maps_driver_error_to_plugin_driver() {
        let dialect = FailingDialect;
        let provider = DriverConnectionProvider::new(&dialect);
        let host_spec = make_host(0, HostRole::Writer, true);
        let props = Properties::new();
        let result = provider.connect(&host_spec, &props).await;
        assert!(matches!(result, Err(PluginError::Driver(_))));
    }
}
