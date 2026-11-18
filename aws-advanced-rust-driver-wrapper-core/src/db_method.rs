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

// We define these method names as constants instead of an enum because
// each wrapper defines its own methods, so we don't know all the method names
// up front.
pub const OPEN: &str = "open";
pub const FORCE_OPEN: &str = "force_open";
pub const ACCEPTS_STRATEGY: &str = "accepts_strategy";
pub const GET_HOST_SPEC_BY_STRATEGY: &str = "get_host_spec_by_strategy";
pub const INIT_HOST_PROVIDER: &str = "init_host_provider";
pub const NOTIFY_CONNECTION_CHANGED: &str = "notify_connection_changed";
pub const NOTIFY_NODE_LIST_CHANGED: &str = "notify_node_list_changed";
pub const CONNECTION_CLOSE: &str = "close";
pub const CONNECTION_ISCLOSED: &str = "is_closed";
pub const CONNECTION_PING: &str = "ping";
pub const ALL: &str = "*";

// Transaction lifecycle. Used by every wrapper.
pub const BEGIN: &str = "begin";
pub const COMMIT: &str = "commit";
pub const ROLLBACK: &str = "rollback";

// Statement execution. Used by every wrapper.
pub const EXECUTE: &str = "execute";

// Statement preparation. Used by the tokio-postgres and sqlx wrappers.
pub const PREPARE: &str = "prepare";

// tokio-postgres specific.
pub const EXECUTE_WITH: &str = "execute_with";
pub const QUERY: &str = "query";
pub const QUERY_ONE: &str = "query_one";
pub const QUERY_OPT: &str = "query_opt";
pub const PREPARE_TYPED: &str = "prepare_typed";
pub const BATCH_EXECUTE: &str = "batch_execute";
pub const SIMPLE_QUERY: &str = "simple_query";

// sqlx specific, shared by the postgres and mysql wrappers.
pub const FETCH_MANY: &str = "fetch_many";
pub const FETCH_OPTIONAL: &str = "fetch_optional";
pub const DESCRIBE: &str = "describe";
pub const CLEAR_CACHED_STATEMENTS: &str = "clear_cached_statements";

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct DBMethod {
    name: String,
    always_use_pipeline: bool,
    wrap_results: bool,
    should_lock_connection: bool,
    check_bounded_connection: bool,
}

impl DBMethod {
    pub fn new(
        name: &str,
        always_use_pipeline: bool,
        wrap_results: bool,
        should_lock_connection: bool,
        check_bounded_connection: bool,
    ) -> Self {
        Self {
            name: name.to_string(),
            always_use_pipeline,
            wrap_results,
            should_lock_connection,
            check_bounded_connection,
        }
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn always_use_pipeline(&self) -> bool {
        self.always_use_pipeline
    }

    pub fn wrap_results(&self) -> bool {
        self.wrap_results
    }

    pub fn should_lock_connection(&self) -> bool {
        self.should_lock_connection
    }

    pub fn check_bounded_connection(&self) -> bool {
        self.check_bounded_connection
    }
}

impl std::fmt::Display for DBMethod {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> Result<(), std::fmt::Error> {
        write!(f, "{}", self.name)
    }
}
