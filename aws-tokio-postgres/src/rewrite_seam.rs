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

//! Tests for the path a plugin's SQL rewrite and parameter substitution take
//! from the plugin's `execute` to the call that reaches the driver.
//!
//! The execute-family methods on the client and the transaction end in a closure
//! that picks the effective SQL with [`effective_execute_sql`] and binds
//! parameters with [`bind_params`]. Driving that closure for real needs a live
//! server, so these tests run a plugin against a stand-in closure that reports
//! what it would have sent instead of sending it. Everything between the
//! plugin's write and the report is the production code the client uses.

use crate::bound_params::bind_params;
use crate::connection_props::TokioPgConnectionStringParser;
use crate::statement::effective_execute_sql;
use crate::test_support::{ContextFixture, Dialect, encode, offline_wrapper};
use async_trait::async_trait;
use aws_advanced_rust_driver_wrapper_core::db_method::{self, DBMethod};
use aws_advanced_rust_driver_wrapper_core::plugins::ExecuteFunc;
use aws_advanced_rust_driver_wrapper_core::plugins::connection_plugin_trait::ConnectionPlugin;
use aws_advanced_rust_driver_wrapper_core::{
    AnyResult, ConnectionStringParser, DriverDialect, ParameterSubstitution, PipelineContext,
    PluginError,
};
use rstest::rstest;
use std::collections::{HashMap, HashSet};
use tokio_postgres::types::{ToSql, Type};

const ANNOTATED: &str =
    "INSERT INTO users (name, ssn, note) VALUES ($1, /*@encrypt:users.ssn*/$2, $3)";
const STRIPPED: &str = "INSERT INTO users (name, ssn, note) VALUES ($1, $2, $3)";
const CIPHERTEXT: [u8; 5] = [0x00, 0xDE, 0xAD, 0xFF, 0x01];

type Ctx<'a> = PipelineContext<'a, Dialect, TokioPgConnectionStringParser>;

/// What the closure would have sent: the effective SQL, and the wire bytes of
/// each bound parameter in `$N` order.
type Observed = (String, Vec<Vec<u8>>);

fn execute_method() -> DBMethod {
    DBMethod::new(db_method::EXECUTE, false, false, false, false)
}

/// Stands in for a plugin that rewrites SQL and encrypts a parameter: during
/// pre-execute it records stripped SQL and a substitution, then delegates.
struct RewritingPlugin {
    subscribed_methods: HashSet<&'static str>,
    clean_sql: String,
    substitution: ParameterSubstitution,
}

impl RewritingPlugin {
    fn new(clean_sql: &str, by_ordinal: HashMap<u32, Vec<u8>>) -> Self {
        Self {
            subscribed_methods: HashSet::from([db_method::ALL]),
            clean_sql: clean_sql.to_owned(),
            substitution: ParameterSubstitution { by_ordinal },
        }
    }
}

#[async_trait]
impl ConnectionPlugin for RewritingPlugin {
    fn subscribed_methods(&self) -> &HashSet<&'static str> {
        &self.subscribed_methods
    }

    async fn execute<'a, D, P>(
        &'a self,
        wrapper: D::Wrapper,
        _method: &DBMethod,
        ctx: &PipelineContext<'_, D, P>,
        execute_func: ExecuteFunc<'a, D>,
    ) -> (D::Wrapper, Result<AnyResult, PluginError>)
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
        D::Wrapper: 'a,
    {
        ctx.update_sql_context(|analysis| analysis.clean_sql = Some(self.clean_sql.clone()));
        ctx.set_parameter_substitution(self.substitution.clone());
        execute_func(wrapper).await
    }
}

/// A plugin that writes nothing, so the closure sees whatever the application
/// supplied.
struct PassThroughPlugin {
    subscribed_methods: HashSet<&'static str>,
}

impl PassThroughPlugin {
    fn new() -> Self {
        Self {
            subscribed_methods: HashSet::from([db_method::ALL]),
        }
    }
}

#[async_trait]
impl ConnectionPlugin for PassThroughPlugin {
    fn subscribed_methods(&self) -> &HashSet<&'static str> {
        &self.subscribed_methods
    }
}

/// A terminal closure that reports what it would send instead of sending it,
/// selecting SQL and binding parameters exactly as the client's closures do.
fn reporting_terminal<'a>(
    ctx: &'a Ctx<'a>,
    query: &'a str,
    params: &'a [&'a (dyn ToSql + Sync)],
    types: &'a [Type],
) -> ExecuteFunc<'a, Dialect> {
    Box::new(move |wrapper| {
        Box::pin(async move {
            let analysis = ctx.sql_context();
            let effective = effective_execute_sql(&analysis, query).to_owned();
            let bound = bind_params(ctx, params);
            let bytes = bound
                .as_refs()
                .iter()
                .zip(types)
                .map(|(param, ty)| encode(*param, ty))
                .collect();
            let observed: Observed = (effective, bytes);
            (wrapper, Ok(Box::new(observed) as AnyResult))
        })
    })
}

/// Run `plugin`'s execute against the reporting closure and return what the
/// closure saw.
async fn observe<'a, Plugin>(
    plugin: &'a Plugin,
    ctx: &'a Ctx<'a>,
    query: &'a str,
    params: &'a [&'a (dyn ToSql + Sync)],
    types: &'a [Type],
) -> Observed
where
    Plugin: ConnectionPlugin,
{
    let terminal = reporting_terminal(ctx, query, params, types);
    let (_wrapper, result) = plugin
        .execute(offline_wrapper(), &execute_method(), ctx, terminal)
        .await;
    *result
        .expect("the reporting closure always succeeds")
        .downcast::<Observed>()
        .expect("the closure reports what it would have sent")
}

#[rstest]
#[case::first(1, [Type::BYTEA, Type::TEXT, Type::TEXT])]
#[case::middle(2, [Type::TEXT, Type::BYTEA, Type::TEXT])]
#[case::last(3, [Type::TEXT, Type::TEXT, Type::BYTEA])]
#[tokio::test]
async fn a_producer_rewrites_the_sql_and_substitutes_one_ordinal(
    #[case] ordinal: u32,
    #[case] types: [Type; 3],
) {
    let fixture = ContextFixture::new();
    let ctx = fixture.ctx();
    let plugin = RewritingPlugin::new(STRIPPED, HashMap::from([(ordinal, CIPHERTEXT.to_vec())]));
    let (name, ssn, note) = ("Ada".to_string(), "111".to_string(), "note".to_string());
    let params: [&(dyn ToSql + Sync); 3] = [&name, &ssn, &note];

    let (sql, bytes) = observe(&plugin, &ctx, ANNOTATED, &params, &types).await;

    assert_eq!(sql, STRIPPED, "the closure should send the rewritten SQL");
    let substituted = (ordinal - 1) as usize;
    assert_eq!(bytes[substituted], CIPHERTEXT, "ciphertext binds as bytea");
    // Every other ordinal still carries the application's own value.
    let originals = [name.as_bytes(), ssn.as_bytes(), note.as_bytes()];
    for i in (0..params.len()).filter(|&i| i != substituted) {
        assert_eq!(
            bytes[i],
            originals[i],
            "ordinal {} should be unchanged",
            i + 1
        );
    }
}

#[tokio::test]
async fn a_producer_can_substitute_several_ordinals_at_once() {
    let fixture = ContextFixture::new();
    let ctx = fixture.ctx();
    let plugin = RewritingPlugin::new(
        STRIPPED,
        HashMap::from([(1, CIPHERTEXT.to_vec()), (3, Vec::new())]),
    );
    let (name, ssn, note) = ("Ada".to_string(), "111".to_string(), "note".to_string());
    let params: [&(dyn ToSql + Sync); 3] = [&name, &ssn, &note];
    let types = [Type::BYTEA, Type::TEXT, Type::BYTEA];

    let (sql, bytes) = observe(&plugin, &ctx, ANNOTATED, &params, &types).await;

    assert_eq!(sql, STRIPPED);
    assert_eq!(bytes[0], CIPHERTEXT);
    assert_eq!(bytes[1], ssn.as_bytes());
    assert!(bytes[2].is_empty(), "an empty substitution binds no bytes");
}

#[tokio::test]
async fn without_a_producer_sql_and_params_reach_the_driver_unchanged() {
    let fixture = ContextFixture::new();
    let ctx = fixture.ctx();
    let plugin = PassThroughPlugin::new();
    let (name, ssn, note) = ("Ada".to_string(), "111".to_string(), "note".to_string());
    let params: [&(dyn ToSql + Sync); 3] = [&name, &ssn, &note];
    let types = [Type::TEXT, Type::TEXT, Type::TEXT];

    let (sql, bytes) = observe(&plugin, &ctx, ANNOTATED, &params, &types).await;

    assert_eq!(sql, ANNOTATED, "with no rewrite the original SQL is sent");
    assert_eq!(bytes[0], name.as_bytes());
    assert_eq!(bytes[1], ssn.as_bytes());
    assert_eq!(bytes[2], note.as_bytes());
    assert!(ctx.parameter_substitution().is_none());
}

#[tokio::test]
async fn application_values_are_unchanged_so_a_retry_re_encrypts_from_plaintext() {
    let fixture = ContextFixture::new();
    let ctx = fixture.ctx();
    let plugin = RewritingPlugin::new(STRIPPED, HashMap::from([(2, CIPHERTEXT.to_vec())]));
    let (name, ssn, note) = ("Ada".to_string(), "111".to_string(), "note".to_string());
    let params: [&(dyn ToSql + Sync); 3] = [&name, &ssn, &note];
    let types = [Type::TEXT, Type::BYTEA, Type::TEXT];

    observe(&plugin, &ctx, ANNOTATED, &params, &types).await;

    // Re-issuing the same call starts from the same plaintext, so a retry
    // encrypts afresh rather than encrypting ciphertext.
    assert_eq!(
        (name.as_str(), ssn.as_str(), note.as_str()),
        ("Ada", "111", "note")
    );
    let (sql, bytes) = observe(&plugin, &ctx, ANNOTATED, &params, &types).await;
    assert_eq!(sql, STRIPPED);
    assert_eq!(bytes[1], CIPHERTEXT);
}
