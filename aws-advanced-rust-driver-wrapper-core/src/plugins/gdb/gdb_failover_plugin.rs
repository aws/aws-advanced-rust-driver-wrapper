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

//! Failover for Aurora Global Database clusters.
//!
//! Same interception and reporting as single-region failover — both share
//! [`FailoverCore`] — but the choice of replacement host is region-aware. See
//! [`GlobalFailover`](super::global_failover::GlobalFailover) for how a target is
//! chosen, and [`GdbFailoverMode`](super::gdb_failover_mode::GdbFailoverMode) for
//! what the modes mean.
//!
//! Use this instead of the single-region failover plugin, never alongside it: two
//! plugins both reacting to the same failure would fight over the connection.

use std::collections::HashSet;

use async_trait::async_trait;

use crate::{
    AnyResult, ConnectionStringParser, DriverDialect, HostSpec, PipelineContext, PluginError,
    WrapperProperty,
    db_method::{self, DBMethod},
    plugins::{
        ExecuteFunc, OpenFunc,
        connection_plugin::ConnectionPlugin as ConnectionPluginEnum,
        connection_plugin_trait::ConnectionPlugin,
        failover::{failover_core::FailoverCore, failover_scope::FailoverScope},
    },
};

// Every property added here must also be listed in
// `property_definition::ALL_WRAPPER_PROPERTIES`, or it is forwarded to the
// underlying driver, which rejects keys it does not know.

/// The spellings accepted by the two mode properties.
const MODE_CHOICES: &[&str] = &[
    "strict-writer",
    "strict-home-reader",
    "strict-out-of-home-reader",
    "strict-any-reader",
    "home-reader-or-writer",
    "out-of-home-reader-or-writer",
    "any-reader-or-writer",
];

pub const FAILOVER_HOME_REGION: WrapperProperty = WrapperProperty::new(
    "failoverHomeRegion",
    None,
    "The AWS region the application treats as home, which failover modes are \
     expressed relative to. Read from the connection endpoint when unset, which \
     is not possible for a global writer cluster endpoint or a custom domain \
     because neither carries a region, so those require this property.",
);

pub const ACTIVE_HOME_FAILOVER_MODE: WrapperProperty = WrapperProperty::with_choices(
    "activeHomeFailoverMode",
    None,
    "Which hosts failover may choose from when the newly elected writer is in the \
     home region. Defaults to 'strict-writer' for a writer or global writer cluster \
     endpoint, and 'home-reader-or-writer' otherwise.",
    MODE_CHOICES,
);

pub const INACTIVE_HOME_FAILOVER_MODE: WrapperProperty = WrapperProperty::with_choices(
    "inactiveHomeFailoverMode",
    None,
    "Which hosts failover may choose from when the newly elected writer is outside \
     the home region, which is the case after a cross-region failover. Set this \
     differently from 'activeHomeFailoverMode' to keep reads local rather than \
     paying cross-region latency on every statement. Defaults to 'strict-writer' \
     for a writer or global writer cluster endpoint, and 'home-reader-or-writer' \
     otherwise.",
    MODE_CHOICES,
);

/// Reacts to connection failures on a global cluster by switching to a host the
/// configured mode accepts, and reports the outcome as a `FailoverError`.
pub struct GdbFailoverPlugin {
    subscribed_methods: HashSet<&'static str>,
    core: FailoverCore,
    scope: FailoverScope,
}

impl std::fmt::Debug for GdbFailoverPlugin {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GdbFailoverPlugin")
            .field("core", &self.core)
            .field("scope", &self.scope)
            .finish()
    }
}

impl Default for GdbFailoverPlugin {
    fn default() -> Self {
        Self::new()
    }
}

impl GdbFailoverPlugin {
    pub fn new() -> Self {
        Self {
            subscribed_methods: HashSet::from([db_method::ALL]),
            core: FailoverCore::new(),
            scope: FailoverScope::global(),
        }
    }
}

#[async_trait]
impl ConnectionPlugin for GdbFailoverPlugin {
    fn subscribed_methods(&self) -> &HashSet<&'static str> {
        &self.subscribed_methods
    }

    async fn open<D, P>(
        &self,
        plugins: &[ConnectionPluginEnum],
        host_spec: &HostSpec,
        ctx: &PipelineContext<'_, D, P>,
        is_initial_connection: bool,
        open_func: &OpenFunc<'_, D>,
    ) -> Result<D::Wrapper, PluginError>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        self.core
            .open(
                &self.scope,
                plugins,
                host_spec,
                ctx,
                is_initial_connection,
                open_func,
            )
            .await
    }

    async fn execute<'a, D, P>(
        &'a self,
        plugins: &[ConnectionPluginEnum],
        wrapper: D::Wrapper,
        method: &DBMethod,
        ctx: &PipelineContext<'_, D, P>,
        execute_func: ExecuteFunc<'a, D>,
    ) -> (D::Wrapper, Result<AnyResult, PluginError>)
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
        D::Wrapper: 'a,
    {
        self.core
            .execute(&self.scope, plugins, wrapper, method, ctx, execute_func)
            .await
    }
}

#[cfg(test)]
// Candidate sets are `HashSet<HostSpec>`, and `HostSpec` keeps its availability
// behind a lock. These tests only read the hosts they hold, so the key hashes
// stay stable.
#[allow(clippy::mutable_key_type)]
mod tests {
    use super::*;
    use crate::failover_error::FailoverError;
    use crate::gdb::RegionPosition;
    use crate::host_info::HostRole;
    use crate::plugins::gdb::gdb_failover_mode::GdbFailoverMode;
    use crate::plugins::gdb::global_failover::GlobalFailover;
    use crate::property_definition::GDB_ACCESSIBLE_REGIONS;
    use crate::tests::plugin_env::{PluginEnv, StagedProvider, host};
    use rstest::rstest;

    const GLOBAL_CLUSTER: &str = "gdb.global-xyz.global.rds.amazonaws.com";
    const EAST_WRITER_CLUSTER: &str = "gdb.cluster-xyz.us-east-1.rds.amazonaws.com";
    const EAST_READER_CLUSTER: &str = "gdb.cluster-ro-xyz.us-east-1.rds.amazonaws.com";
    const EAST_INSTANCE: &str = "gdb-i1.xyz.us-east-1.rds.amazonaws.com";
    const EAST_WRITER: &str = "gdb-w1.xyz.us-east-1.rds.amazonaws.com";
    const EAST_READER: &str = "gdb-r1.xyz.us-east-1.rds.amazonaws.com";
    const WEST_WRITER: &str = "gdb-w2.abc.us-west-2.rds.amazonaws.com";
    const WEST_READER: &str = "gdb-r2.abc.us-west-2.rds.amazonaws.com";
    const EU_READER: &str = "gdb-r3.def.eu-west-1.rds.amazonaws.com";
    const REGIONLESS_READER: &str = "gdb-r4.internal.example.com";
    const PROXY: &str = "gdb.proxy-xyz.us-east-1.rds.amazonaws.com";

    /// Home is us-east-1; readers in three regions plus one whose region cannot
    /// be read from its endpoint.
    fn global_topology() -> Vec<HostSpec> {
        vec![
            host(EAST_WRITER, HostRole::Writer),
            host(EAST_READER, HostRole::Reader),
            host(WEST_READER, HostRole::Reader),
            host(EU_READER, HostRole::Reader),
            host(REGIONLESS_READER, HostRole::Reader),
        ]
    }

    fn names(hosts: &HashSet<HostSpec>) -> Vec<String> {
        let mut names: Vec<String> = hosts.iter().map(|h| h.host.clone()).collect();
        names.sort();
        names
    }

    /// A plugin whose configuration has been resolved, as it would be after the
    /// first `open`.
    fn initialized(env: &PluginEnv) -> GdbFailoverPlugin {
        let plugin = GdbFailoverPlugin::new();
        plugin
            .core
            .init(&plugin.scope, &env.holder, &env.props)
            .expect("configuration resolves");
        plugin
    }

    fn try_init(env: &PluginEnv) -> Result<GdbFailoverPlugin, PluginError> {
        let plugin = GdbFailoverPlugin::new();
        plugin.core.init(&plugin.scope, &env.holder, &env.props)?;
        Ok(plugin)
    }

    fn global_failover_of(plugin: &GdbFailoverPlugin) -> &GlobalFailover {
        plugin
            .scope
            .as_global()
            .expect("the global plugin uses the global scope")
    }

    /// An environment on a global cluster with the home region configured.
    fn global_env(url_host: &str) -> PluginEnv {
        PluginEnv::global(url_host, [])
            .prop(FAILOVER_HOME_REGION.name, "us-east-1")
            .topology(global_topology())
    }

    // ─── Properties ──────────────────────────────────────────────────────────

    #[test]
    fn the_advertised_choices_match_the_mode_names() {
        // Nothing validates a configured value against `choices` — it reaches the
        // user as documentation only — so the two lists can drift apart without
        // any connection failing.
        let names: Vec<&str> = GdbFailoverMode::ALL.iter().map(|m| m.as_str()).collect();
        assert_eq!(MODE_CHOICES, names.as_slice());
    }

    // ─── Subscription ────────────────────────────────────────────────────────

    #[test]
    fn subscribes_to_every_method() {
        let plugin = GdbFailoverPlugin::new();
        assert!(
            ConnectionPlugin::subscribed_methods(&plugin).contains(&db_method::ALL),
            "failover has to observe every call to notice a failure"
        );
    }

    // ─── Configuration checked at connect time ───────────────────────────────

    #[test]
    fn a_single_region_dialect_is_accepted() {
        // At connect time the dialect is still a guess, and only a global endpoint
        // resolves to a region-spanning one. Gating on it would refuse a global
        // cluster dialled through an instance or member-cluster endpoint.
        let env = PluginEnv::new(EAST_WRITER_CLUSTER, [])
            .prop(FAILOVER_HOME_REGION.name, "us-east-1")
            .topology(global_topology());

        let plugin = try_init(&env).expect("the dialect does not gate configuration");

        assert_eq!(
            global_failover_of(&plugin).modes(),
            Some((GdbFailoverMode::StrictWriter, GdbFailoverMode::StrictWriter))
        );
    }

    #[test]
    fn an_rds_proxy_endpoint_disables_failover() {
        // RDS Proxy fails over on its own, so the wrapper stays out of the way:
        // the connection still opens, and the driver's errors reach the caller
        // untouched. The topology is populated so the only reason to stand down
        // is the endpoint.
        let env = PluginEnv::global(PROXY, [])
            .prop(FAILOVER_HOME_REGION.name, "us-east-1")
            .topology(global_topology());

        let plugin = try_init(&env).expect("a proxy endpoint still connects");

        assert!(!plugin.core.is_failover_enabled(&env.holder));
    }

    #[test]
    fn a_global_endpoint_without_a_home_region_is_rejected() {
        let env = PluginEnv::global(GLOBAL_CLUSTER, []).topology(global_topology());

        let err = try_init(&env)
            .expect_err("a global endpoint carries no region")
            .to_string();

        assert!(err.contains("does not carry one"), "{err}");
    }

    #[test]
    fn the_home_region_is_inferred_from_an_instance_endpoint() {
        // No home region is configured on purpose. An instance endpoint carries
        // its region, and reading it from there is what lets an ordinary cluster
        // work with no region configuration at all.
        let env = PluginEnv::global(EAST_INSTANCE, []).topology(global_topology());

        let plugin = try_init(&env).expect("an instance endpoint carries its region");

        assert_eq!(
            global_failover_of(&plugin)
                .regions()
                .expect("resolved")
                .home_region(),
            "us-east-1"
        );
    }

    #[test]
    fn a_global_endpoint_works_with_a_configured_home_region() {
        let plugin = initialized(&global_env(GLOBAL_CLUSTER));
        assert_eq!(
            global_failover_of(&plugin)
                .regions()
                .expect("resolved")
                .home_region(),
            "us-east-1"
        );
    }

    #[test]
    fn an_unreachable_home_region_is_rejected() {
        let env = global_env(GLOBAL_CLUSTER).prop(GDB_ACCESSIBLE_REGIONS.name, "us-west-2");

        let err = try_init(&env)
            .expect_err("home must be reachable")
            .to_string();

        assert!(err.contains("not among the reachable regions"), "{err}");
    }

    #[test]
    fn an_unrecognized_mode_is_rejected() {
        let env =
            global_env(GLOBAL_CLUSTER).prop(ACTIVE_HOME_FAILOVER_MODE.name, "writer-reelected");

        let err = try_init(&env)
            .expect_err("an unknown mode cannot be honoured")
            .to_string();

        assert!(err.contains("writer-reelected"), "{err}");
    }

    #[test]
    fn configuration_resolution_runs_once() {
        let env = global_env(GLOBAL_CLUSTER);
        let plugin = initialized(&env);
        assert_eq!(
            global_failover_of(&plugin).modes(),
            Some((GdbFailoverMode::StrictWriter, GdbFailoverMode::StrictWriter))
        );

        // A later call with a conflicting property must not re-resolve.
        let mut later = env.props.clone();
        later.set(ACTIVE_HOME_FAILOVER_MODE.name, "strict-any-reader");
        plugin
            .core
            .init(&plugin.scope, &env.holder, &later)
            .unwrap();

        assert_eq!(
            global_failover_of(&plugin).modes(),
            Some((GdbFailoverMode::StrictWriter, GdbFailoverMode::StrictWriter))
        );
    }

    // ─── Default modes ───────────────────────────────────────────────────────

    #[rstest]
    #[case::global_writer_cluster(GLOBAL_CLUSTER, GdbFailoverMode::StrictWriter)]
    #[case::writer_cluster(EAST_WRITER_CLUSTER, GdbFailoverMode::StrictWriter)]
    #[case::reader_cluster(EAST_READER_CLUSTER, GdbFailoverMode::HomeReaderOrWriter)]
    #[case::instance(EAST_INSTANCE, GdbFailoverMode::HomeReaderOrWriter)]
    fn both_modes_default_from_the_endpoint(
        #[case] url_host: &str,
        #[case] expected: GdbFailoverMode,
    ) {
        // A writer endpoint means the caller wants the writer; anything else
        // prefers a local host. Both modes take the same default, so the
        // cross-region case only differs once the user configures it.
        let plugin = initialized(&global_env(url_host));
        assert_eq!(
            global_failover_of(&plugin).modes(),
            Some((expected, expected))
        );
    }

    #[test]
    fn each_mode_can_be_configured_independently() {
        let env = global_env(GLOBAL_CLUSTER)
            .prop(ACTIVE_HOME_FAILOVER_MODE.name, "strict-writer")
            .prop(INACTIVE_HOME_FAILOVER_MODE.name, "strict-home-reader");

        assert_eq!(
            global_failover_of(&initialized(&env)).modes(),
            Some((
                GdbFailoverMode::StrictWriter,
                GdbFailoverMode::StrictHomeReader
            ))
        );
    }

    // ─── Which mode applies ──────────────────────────────────────────────────

    #[rstest]
    #[case::writer_stayed_home(Some(RegionPosition::InHome), GdbFailoverMode::StrictWriter)]
    #[case::writer_moved_away(Some(RegionPosition::OutOfHome), GdbFailoverMode::StrictHomeReader)]
    // An unreadable region falls to the home mode: it is far more often a
    // topology gap than a genuine cross-region election.
    #[case::region_unreadable(None, GdbFailoverMode::StrictWriter)]
    fn the_mode_follows_the_new_writers_region(
        #[case] position: Option<RegionPosition>,
        #[case] expected: GdbFailoverMode,
    ) {
        let env = global_env(GLOBAL_CLUSTER)
            .prop(ACTIVE_HOME_FAILOVER_MODE.name, "strict-writer")
            .prop(INACTIVE_HOME_FAILOVER_MODE.name, "strict-home-reader");
        let plugin = initialized(&env);

        assert_eq!(
            global_failover_of(&plugin).mode_for_writer_at(position),
            Some(expected)
        );
    }

    // ─── Read-only errors ────────────────────────────────────────────────────

    #[rstest]
    // The host that reported the error is the one that was demoted, so its region
    // decides which of the two modes is in force.
    #[case::home_host_strict_writer(EAST_WRITER, "strict-writer", "strict-home-reader", true)]
    #[case::home_host_reader_mode(EAST_WRITER, "strict-home-reader", "strict-writer", false)]
    #[case::away_host_strict_writer(WEST_WRITER, "strict-home-reader", "strict-writer", true)]
    #[case::away_host_reader_mode(WEST_WRITER, "strict-writer", "strict-home-reader", false)]
    fn a_read_only_error_moves_only_under_a_writer_only_mode(
        #[case] current_host: &str,
        #[case] active: &str,
        #[case] inactive: &str,
        #[case] expected: bool,
    ) {
        let env = global_env(GLOBAL_CLUSTER)
            .prop(ACTIVE_HOME_FAILOVER_MODE.name, active)
            .prop(INACTIVE_HOME_FAILOVER_MODE.name, inactive)
            .connected(current_host, HostRole::Writer, false);
        let plugin = initialized(&env);

        assert_eq!(plugin.scope.is_strict_writer_mode(&env.holder), expected);
    }

    #[test]
    fn a_read_only_error_does_not_move_before_configuration_is_resolved() {
        // Reporting true here would start a failover the plugin cannot yet reason
        // about; the error surfaces to the caller instead.
        let env = global_env(GLOBAL_CLUSTER).connected(EAST_WRITER, HostRole::Writer, false);
        let plugin = GdbFailoverPlugin::new();

        assert!(!plugin.scope.is_strict_writer_mode(&env.holder));
    }

    // ─── Candidate sets, per mode ────────────────────────────────────────────

    #[rstest]
    #[case::strict_home_reader(GdbFailoverMode::StrictHomeReader, vec![EAST_READER])]
    #[case::strict_out_of_home_reader(
        GdbFailoverMode::StrictOutOfHomeReader,
        vec![EU_READER, WEST_READER]
    )]
    #[case::strict_any_reader(
        GdbFailoverMode::StrictAnyReader,
        vec![EAST_READER, EU_READER, REGIONLESS_READER, WEST_READER]
    )]
    #[case::home_reader_or_writer(
        GdbFailoverMode::HomeReaderOrWriter,
        vec![EAST_READER, EAST_WRITER]
    )]
    #[case::out_of_home_reader_or_writer(
        GdbFailoverMode::OutOfHomeReaderOrWriter,
        vec![EAST_WRITER, EU_READER, WEST_READER]
    )]
    #[case::any_reader_or_writer(
        GdbFailoverMode::AnyReaderOrWriter,
        vec![EAST_READER, EAST_WRITER, EU_READER, REGIONLESS_READER, WEST_READER]
    )]
    fn each_mode_selects_its_own_candidates(
        #[case] mode: GdbFailoverMode,
        #[case] expected: Vec<&str>,
    ) {
        let plugin = initialized(&global_env(GLOBAL_CLUSTER));
        let candidates = global_failover_of(&plugin)
            .candidates_for(mode, global_topology())
            .expect("resolved");

        let mut expected: Vec<String> = expected.into_iter().map(str::to_string).collect();
        expected.sort();
        assert_eq!(names(&candidates), expected, "{mode}");
    }

    #[test]
    fn a_reachable_region_restriction_narrows_every_mode() {
        let env =
            global_env(GLOBAL_CLUSTER).prop(GDB_ACCESSIBLE_REGIONS.name, "us-east-1,us-west-2");
        let plugin = initialized(&env);

        // eu-west-1 is dropped, and so is the host whose region cannot be read:
        // once a restriction is in force an unplaceable host is not worth dialling.
        let candidates = global_failover_of(&plugin)
            .candidates_for(GdbFailoverMode::StrictAnyReader, global_topology())
            .expect("resolved");

        assert_eq!(
            names(&candidates),
            vec![EAST_READER.to_string(), WEST_READER.to_string()]
        );
    }

    #[test]
    fn a_restriction_can_leave_a_mode_with_nothing() {
        // A legitimate outcome, not an error: the retry loop keeps looking until
        // the budget runs out, in case topology is still settling.
        let env = global_env(GLOBAL_CLUSTER).prop(GDB_ACCESSIBLE_REGIONS.name, "us-east-1");
        let plugin = initialized(&env);

        let candidates = global_failover_of(&plugin)
            .candidates_for(GdbFailoverMode::StrictOutOfHomeReader, global_topology())
            .expect("resolved");

        assert!(candidates.is_empty());
    }

    #[test]
    fn a_missing_writer_names_the_region_restriction_that_hid_it() {
        let env =
            global_env(GLOBAL_CLUSTER).prop(GDB_ACCESSIBLE_REGIONS.name, "us-east-1,us-west-2");
        let plugin = initialized(&env);

        let cause = global_failover_of(&plugin)
            .no_writer_cause()
            .expect("resolved");

        assert!(
            cause.contains(GDB_ACCESSIBLE_REGIONS.name)
                && cause.contains("us-east-1, us-west-2")
                && cause.contains("which excludes any region the writer may have moved to"),
            "the cause should name the restriction and what it lists, got: {cause}"
        );
    }

    #[test]
    fn a_missing_writer_without_a_restriction_blames_the_topology() {
        let plugin = initialized(&global_env(GLOBAL_CLUSTER));

        let cause = global_failover_of(&plugin)
            .no_writer_cause()
            .expect("resolved");

        assert_eq!(
            cause,
            "no writer was found in the refreshed global topology"
        );
    }

    #[test]
    fn a_host_with_no_readable_region_is_dropped_by_region_sensitive_modes() {
        let plugin = initialized(&global_env(GLOBAL_CLUSTER));
        let scope = global_failover_of(&plugin);

        for mode in [
            GdbFailoverMode::StrictHomeReader,
            GdbFailoverMode::StrictOutOfHomeReader,
            GdbFailoverMode::HomeReaderOrWriter,
            GdbFailoverMode::OutOfHomeReaderOrWriter,
        ] {
            let candidates = scope.candidates_for(mode, global_topology()).unwrap();
            assert!(
                !names(&candidates).contains(&REGIONLESS_READER.to_string()),
                "{mode} kept a host it cannot place"
            );
        }
    }

    // ─── Failover outcomes ───────────────────────────────────────────────────

    async fn run_failover(plugin: &GdbFailoverPlugin, env: &PluginEnv) -> PluginError {
        plugin
            .scope
            .failover(
                &plugin.core,
                &env.plugins,
                &env.holder,
                &env.props,
                &env.ctx(),
            )
            .await
            .expect_err("failover always reports through Err, success included")
    }

    fn failed_cause(err: &PluginError) -> String {
        match err {
            PluginError::Failover(FailoverError::Failed { cause }) => cause.to_string(),
            other => panic!("expected a failed failover, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn failover_fails_when_the_topology_cannot_be_refreshed() {
        // No host list provider, so there is no way to learn who the new writer is.
        let env = global_env(GLOBAL_CLUSTER);
        let plugin = initialized(&env);

        let err = run_failover(&plugin, &env).await;

        assert!(failed_cause(&err).contains("refresh host list"));
    }

    #[tokio::test]
    async fn failover_fails_when_the_refreshed_topology_has_no_writer() {
        // Readers only: the election has not produced a writer, so no mode can
        // be chosen and there is nothing to connect to.
        let env = global_env(GLOBAL_CLUSTER).provider(StagedProvider::fetching(vec![
            host(EAST_READER, HostRole::Reader),
            host(WEST_READER, HostRole::Reader),
        ]));
        let plugin = initialized(&env);

        let err = run_failover(&plugin, &env).await;

        assert!(failed_cause(&err).contains("no writer"), "{err}");
    }

    #[tokio::test]
    async fn failover_fails_when_a_writer_only_mode_cannot_reach_the_new_writer() {
        // The writer was elected in a region the application has no route to, and
        // the mode accepts nothing else. Reported rather than retried, because no
        // amount of waiting makes that region reachable.
        let env = global_env(GLOBAL_CLUSTER)
            .prop(ACTIVE_HOME_FAILOVER_MODE.name, "strict-writer")
            .prop(INACTIVE_HOME_FAILOVER_MODE.name, "strict-writer")
            .prop(GDB_ACCESSIBLE_REGIONS.name, "us-east-1")
            .provider(StagedProvider::fetching(vec![
                host(EU_READER, HostRole::Writer),
                host(EAST_READER, HostRole::Reader),
            ]));
        let plugin = initialized(&env);

        let err = run_failover(&plugin, &env).await;
        let cause = failed_cause(&err);

        assert!(
            cause.contains("not in a region this application can reach"),
            "{cause}"
        );
        assert!(cause.contains(EU_READER), "{cause}");
    }

    #[tokio::test]
    async fn failover_waits_for_the_writer_election_before_choosing() {
        // The blocking refresh has to verify the writer, or the mode would be
        // chosen from pre-failover topology.
        let provider = StagedProvider::fetching(vec![host(EAST_WRITER, HostRole::Writer)]);
        let env = global_env(GLOBAL_CLUSTER)
            .prop(
                crate::plugins::failover::failover_plugin::FAILOVER_TIMEOUT_MS.name,
                "250",
            )
            .provider(provider.clone());
        let plugin = initialized(&env);

        let _ = run_failover(&plugin, &env).await;

        assert_eq!(
            provider.wait_calls(),
            vec![(true, 250)],
            "the election wait must verify the writer and use the failover budget"
        );
    }

    #[tokio::test]
    async fn a_mode_that_accepts_either_role_keeps_the_role_the_topology_reported() {
        // Such a mode asks for no live role check, so nothing is learned about the
        // host it lands on. The role the topology gave has to survive onto the new
        // current host: recorded as unknown, the host satisfies no role filter and
        // the connection switch is reported without naming what it switched to.
        let env = global_env(GLOBAL_CLUSTER)
            .prop(ACTIVE_HOME_FAILOVER_MODE.name, "home-reader-or-writer")
            .prop(INACTIVE_HOME_FAILOVER_MODE.name, "home-reader-or-writer")
            .provider(StagedProvider::fetching(vec![host(
                EAST_WRITER,
                HostRole::Writer,
            )]));
        let plugin = initialized(&env);

        let err = run_failover(&plugin, &env).await;

        assert!(
            matches!(err, PluginError::Failover(FailoverError::Success { .. })),
            "{err:?}"
        );
        let landed = env
            .holder
            .current_host()
            .expect("a successful failover attaches a connection");
        assert_eq!(landed.host, EAST_WRITER);
        assert_eq!(landed.role, HostRole::Writer);
    }

    #[tokio::test]
    async fn failover_gives_up_once_the_budget_is_spent() {
        // No candidate ever connects, so the retry loop runs until the single
        // failover budget is exhausted and reports a failure.
        let env = global_env(GLOBAL_CLUSTER)
            .prop(ACTIVE_HOME_FAILOVER_MODE.name, "strict-home-reader")
            .prop(INACTIVE_HOME_FAILOVER_MODE.name, "strict-home-reader")
            .prop(
                crate::plugins::failover::failover_plugin::FAILOVER_TIMEOUT_MS.name,
                "150",
            )
            .provider(StagedProvider::fetching(vec![
                host(EAST_WRITER, HostRole::Writer),
                host(EU_READER, HostRole::Reader),
            ]));
        let plugin = initialized(&env);

        let err = run_failover(&plugin, &env).await;
        let cause = failed_cause(&err);

        // The message names the mode, since an empty candidate set is usually a
        // mode that does not match the cluster's shape.
        assert!(cause.contains("strict-home-reader"), "{cause}");
    }

    #[test]
    fn the_writer_is_a_candidate_from_any_region() {
        // A global cluster has one writer; a mode that accepts a writer accepts it
        // wherever it was elected.
        let topology = vec![
            host(WEST_WRITER, HostRole::Writer),
            host(EAST_READER, HostRole::Reader),
        ];
        let plugin = initialized(&global_env(GLOBAL_CLUSTER));

        let candidates = global_failover_of(&plugin)
            .candidates_for(GdbFailoverMode::HomeReaderOrWriter, topology)
            .expect("resolved");

        assert_eq!(
            names(&candidates),
            vec![EAST_READER.to_string(), WEST_WRITER.to_string()]
        );
    }
}
