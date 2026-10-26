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

#![forbid(unsafe_code)]

//! An external, user-controlled connection pool for the `aws-sqlx-postgres`
//! wrapper connection [`AwsPgConnection`], built on `deadpool`'s generic
//! `managed` module.
//!
//! The pool manages [`AwsPgConnection`] values rather than raw sqlx
//! `PgConnection`s, so every connection the pool opens runs the full wrapper
//! plugin chain (IAM authentication, failover, topology discovery, and so on).
//! Callers get deadpool's checkout/return ergonomics with full wrapper
//! behavior, and can still run sqlx's `Executor`-based query API on each
//! checked-out connection.
//!
//! The pooled connection is not generic over TLS: TLS is handled by sqlx
//! through the connection URL, so the manager, pool alias, and builder are all
//! plain, non-generic types.
//!
//! [`AwsPgConnection`]: aws_sqlx_postgres::AwsPgConnection

mod config;
mod manager;

pub use config::AwsSqlxPgPoolConfig;
pub use manager::{AwsSqlxPgManager, AwsSqlxPgPool};

#[cfg(test)]
mod wiring_tests {
    //! Compile-only wiring checks: the crate's public re-export surface and the
    //! `Manager` associated-type bindings. These open no connection and need no
    //! database; a successful build is the assertion.

    // Re-export surface: this `use` of the crate-root path fails to compile if
    // any of these items is not re-exported from the crate root.
    #[allow(unused_imports)]
    use crate::{AwsSqlxPgManager, AwsSqlxPgPool, AwsSqlxPgPoolConfig};

    use aws_sqlx_postgres::AwsPgConnection;
    use deadpool::managed::{Manager, Pool};

    /// A reflexive marker trait: `T: SameAs<U>` holds only when `T` and `U` are
    /// the same type, so a type-equality assertion becomes a trait bound.
    trait SameAs<T> {}
    impl<T> SameAs<T> for T {}

    fn assert_type_eq<T, U>()
    where
        T: SameAs<U>,
    {
    }

    /// Compile-time proof that the pool alias equals the spelled-out deadpool
    /// pool type and that the manager binds `Type = AwsPgConnection` and
    /// `Error = sqlx::Error`.
    #[test]
    fn public_types_bind_as_expected() {
        assert_type_eq::<AwsSqlxPgPool, Pool<AwsSqlxPgManager>>();
        assert_type_eq::<<AwsSqlxPgManager as Manager>::Type, AwsPgConnection>();
        assert_type_eq::<<AwsSqlxPgManager as Manager>::Error, sqlx::Error>();

        // `AwsSqlxPgPoolConfig::new` is reachable through the public surface.
        let _ctor: fn(
            &'static str,
            std::sync::Arc<aws_sqlx_postgres::App<aws_sqlx_postgres::SqlxPgDriverDialect>>,
        ) -> AwsSqlxPgPoolConfig = AwsSqlxPgPoolConfig::new;
    }
}
