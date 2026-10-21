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

//! A result row returned by the wrapper's query methods.

use std::fmt;
#[cfg(feature = "kms")]
use std::sync::Arc;

#[cfg(feature = "kms")]
use aws_advanced_rust_driver_wrapper_core::EncryptionServices;
use aws_advanced_rust_driver_wrapper_core::{
    ConnectionStringParser, DriverDialect, FullServiceContainer,
};
use tokio_postgres::Column;
use tokio_postgres::row::RowIndex;
use tokio_postgres::types::FromSql;

/// A row of a query result.
///
/// Mirrors the accessors of [`tokio_postgres::Row`]. When the connection has
/// encryption services, the row carries a handle to them so encrypted columns
/// can be read through the same accessors.
pub struct AwsRow {
    inner: tokio_postgres::Row,
    #[cfg(feature = "kms")]
    encryption: Option<Arc<EncryptionServices>>,
}

/// The connection's encryption services, read once per query and shared by
/// every row it returns. Zero-sized when the `kms` feature is off.
#[cfg(feature = "kms")]
pub(crate) struct EncryptionHandle(Option<Arc<EncryptionServices>>);

/// The connection's encryption services, read once per query and shared by
/// every row it returns. Zero-sized when the `kms` feature is off.
#[cfg(not(feature = "kms"))]
pub(crate) struct EncryptionHandle;

impl EncryptionHandle {
    /// Read the handle from a connection's service container.
    #[cfg(feature = "kms")]
    pub(crate) fn from_container<D, P>(container: &FullServiceContainer<D, P>) -> Self
    where
        D: DriverDialect + fmt::Debug + 'static,
        P: ConnectionStringParser,
    {
        Self(container.encryption().cloned())
    }

    /// Read the handle from a connection's service container.
    #[cfg(not(feature = "kms"))]
    pub(crate) fn from_container<D, P>(_container: &FullServiceContainer<D, P>) -> Self
    where
        D: DriverDialect + fmt::Debug + 'static,
        P: ConnectionStringParser,
    {
        Self
    }

    /// Wrap a row returned by the driver, attaching the connection's
    /// encryption services when it has any.
    #[cfg(feature = "kms")]
    pub(crate) fn wrap(&self, row: tokio_postgres::Row) -> AwsRow {
        match &self.0 {
            Some(encryption) => AwsRow::new(row, Some(Arc::clone(encryption))),
            None => AwsRow::plain(row),
        }
    }

    /// Wrap a row returned by the driver.
    #[cfg(not(feature = "kms"))]
    pub(crate) fn wrap(&self, row: tokio_postgres::Row) -> AwsRow {
        AwsRow::plain(row)
    }
}

impl AwsRow {
    /// Wrap a row that carries no encryption handle.
    pub(crate) fn plain(row: tokio_postgres::Row) -> Self {
        Self {
            inner: row,
            #[cfg(feature = "kms")]
            encryption: None,
        }
    }

    /// Wrap a row together with the connection's encryption services, if any.
    #[cfg(feature = "kms")]
    pub(crate) fn new(
        row: tokio_postgres::Row,
        encryption: Option<Arc<EncryptionServices>>,
    ) -> Self {
        Self {
            inner: row,
            encryption,
        }
    }

    /// Returns information about the columns of data in the row.
    pub fn columns(&self) -> &[Column] {
        self.inner.columns()
    }

    /// Determines if the row contains no values.
    pub fn is_empty(&self) -> bool {
        self.inner.is_empty()
    }

    /// Returns the number of values in the row.
    pub fn len(&self) -> usize {
        self.inner.len()
    }

    /// Deserializes a value from the row.
    ///
    /// The value can be specified either by its numeric index in the row, or
    /// by its column name.
    ///
    /// # Panics
    ///
    /// Panics if the index is out of bounds or if the value cannot be
    /// converted to the specified type.
    #[track_caller]
    pub fn get<'a, I, T>(&'a self, idx: I) -> T
    where
        I: RowIndex + fmt::Display,
        T: FromSql<'a>,
    {
        self.inner.get(idx)
    }

    /// Like [`AwsRow::get`], but returns a `Result` rather than panicking.
    pub fn try_get<'a, I, T>(&'a self, idx: I) -> Result<T, tokio_postgres::Error>
    where
        I: RowIndex + fmt::Display,
        T: FromSql<'a>,
    {
        self.inner.try_get(idx)
    }

    /// Borrows the underlying driver row, so code written against
    /// `tokio_postgres::Row` (row-mapping crates, a `TryFrom<&Row>` impl) keeps
    /// working.
    ///
    /// With column encryption on, an encrypted column read through this returns
    /// the stored ciphertext rather than the decrypted value; read encrypted
    /// columns through [`AwsRow`]'s own accessors to decrypt.
    pub fn as_row(&self) -> &tokio_postgres::Row {
        &self.inner
    }

    /// Consumes the wrapper and returns the underlying driver row.
    ///
    /// The same encryption caveat as [`AwsRow::as_row`] applies: an encrypted
    /// column read from the returned row yields ciphertext.
    pub fn into_inner(self) -> tokio_postgres::Row {
        self.inner
    }
}

impl fmt::Debug for AwsRow {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut s = f.debug_struct("AwsRow");
        s.field("inner", &self.inner);
        #[cfg(feature = "kms")]
        s.field("has_encryption", &self.encryption.is_some());
        s.finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::{live_tls, offline_container};
    use aws_advanced_rust_driver_wrapper_core::ClientWrapper;
    use rstest::rstest;

    // A `tokio_postgres::Row` can only come from a server, so value-level checks
    // are ignored by default and run against the database named by `PG_CONN_STR`.

    fn assert_send_sync<T: Send + Sync>() {}

    #[test]
    fn row_is_send_and_sync() {
        assert_send_sync::<AwsRow>();
    }

    #[test]
    fn plain_constructor_has_expected_signature() {
        let _plain: fn(tokio_postgres::Row) -> AwsRow = AwsRow::plain;
    }

    #[cfg(feature = "kms")]
    #[test]
    fn new_constructor_has_expected_signature() {
        let _new: fn(tokio_postgres::Row, Option<Arc<EncryptionServices>>) -> AwsRow = AwsRow::new;
    }

    #[test]
    fn escape_hatch_accessors_have_expected_signatures() {
        let _as_row: fn(&AwsRow) -> &tokio_postgres::Row = AwsRow::as_row;
        let _into_inner: fn(AwsRow) -> tokio_postgres::Row = AwsRow::into_inner;
    }

    // -- Encryption handle --

    #[cfg(not(feature = "kms"))]
    #[test]
    fn handle_is_zero_sized_without_kms() {
        assert_eq!(std::mem::size_of::<EncryptionHandle>(), 0);
    }

    #[cfg(feature = "kms")]
    #[test]
    fn handle_from_container_without_encryption_is_empty() {
        let handle = EncryptionHandle::from_container(&offline_container());
        assert!(handle.0.is_none());
    }

    #[cfg(not(feature = "kms"))]
    #[test]
    fn handle_from_container_builds_without_kms() {
        let _handle: EncryptionHandle = EncryptionHandle::from_container(&offline_container());
    }

    #[cfg(feature = "kms")]
    #[test]
    fn handle_from_container_shares_container_services() {
        let services = Arc::new(EncryptionServices::new());
        let container = offline_container().with_encryption(Arc::clone(&services));
        let handle = EncryptionHandle::from_container(&container);
        assert!(Arc::ptr_eq(handle.0.as_ref().unwrap(), &services));
    }

    // -- Live: row parity --

    const PARITY_SQL: &str = "SELECT 1::int4 AS a, 'x'::text AS b, NULL::text AS c";

    fn conn_str() -> String {
        std::env::var("PG_CONN_STR").expect("PG_CONN_STR not set")
    }

    async fn live_row(sql: &str) -> tokio_postgres::Row {
        let mut wrapper = crate::TokioPgClientWrapper::connect(&conn_str(), live_tls())
            .await
            .expect("connect failed");
        wrapper
            .inner_mut()
            .query_one(sql, &[])
            .await
            .expect("query failed")
    }

    /// A column addressed by position or by name.
    enum Col {
        At(usize),
        Named(&'static str),
    }

    #[tokio::test]
    #[ignore = "requires a live database connection"]
    async fn plain_row_metadata_matches_inner_row() {
        let row = live_row(PARITY_SQL).await;
        let wrapped = AwsRow::plain(row.clone());

        assert_eq!(wrapped.len(), row.len());
        assert_eq!(wrapped.len(), 3);
        assert_eq!(wrapped.is_empty(), row.is_empty());
        assert_eq!(wrapped.columns().len(), row.columns().len());
        for (w, r) in wrapped.columns().iter().zip(row.columns()) {
            assert_eq!(w.name(), r.name());
            assert_eq!(w.type_(), r.type_());
        }
        let names: Vec<_> = wrapped.columns().iter().map(Column::name).collect();
        assert_eq!(names, ["a", "b", "c"]);
    }

    #[tokio::test]
    #[ignore = "requires a live database connection"]
    async fn as_row_and_into_inner_expose_the_driver_row() {
        let row = live_row(PARITY_SQL).await;
        let wrapped = AwsRow::plain(row.clone());

        // Borrowed access reads the same values as the driver row.
        let borrowed = wrapped.as_row();
        assert_eq!(borrowed.get::<_, i32>("a"), row.get::<_, i32>("a"));
        assert_eq!(borrowed.get::<_, &str>("b"), row.get::<_, &str>("b"));

        // Consuming access yields a usable driver row.
        let inner = wrapped.into_inner();
        assert_eq!(inner.get::<_, i32>("a"), 1);
        assert_eq!(inner.get::<_, &str>("b"), "x");
    }

    #[rstest]
    #[case::int_by_index(Col::At(0))]
    #[case::int_by_name(Col::Named("a"))]
    #[tokio::test]
    #[ignore = "requires a live database connection"]
    async fn plain_row_get_int_matches_inner_row(#[case] col: Col) {
        let row = live_row(PARITY_SQL).await;
        let wrapped = AwsRow::plain(row.clone());
        let (w, r): (i32, i32) = match col {
            Col::At(i) => (wrapped.get(i), row.get(i)),
            Col::Named(n) => (wrapped.get(n), row.get(n)),
        };
        assert_eq!(w, r);
        assert_eq!(w, 1);
    }

    #[rstest]
    #[case::text_by_index(Col::At(1), Some("x"))]
    #[case::text_by_name(Col::Named("b"), Some("x"))]
    #[case::null_by_index(Col::At(2), None)]
    #[case::null_by_name(Col::Named("c"), None)]
    #[tokio::test]
    #[ignore = "requires a live database connection"]
    async fn plain_row_get_text_matches_inner_row(
        #[case] col: Col,
        #[case] expected: Option<&str>,
    ) {
        let row = live_row(PARITY_SQL).await;
        let wrapped = AwsRow::plain(row.clone());
        let (w, r): (Option<&str>, Option<&str>) = match col {
            Col::At(i) => (wrapped.get(i), row.get(i)),
            Col::Named(n) => (wrapped.get(n), row.get(n)),
        };
        assert_eq!(w, r);
        assert_eq!(w, expected);
    }

    #[rstest]
    #[case::wrong_type(Col::Named("b"))]
    #[case::unknown_name(Col::Named("zz"))]
    #[case::index_out_of_range(Col::At(9))]
    #[tokio::test]
    #[ignore = "requires a live database connection"]
    async fn plain_row_try_get_error_matches_inner_row(#[case] col: Col) {
        let row = live_row(PARITY_SQL).await;
        let wrapped = AwsRow::plain(row.clone());
        let (w, r) = match col {
            Col::At(i) => (wrapped.try_get::<_, i32>(i), row.try_get::<_, i32>(i)),
            Col::Named(n) => (wrapped.try_get::<_, i32>(n), row.try_get::<_, i32>(n)),
        };
        assert_eq!(w.unwrap_err().to_string(), r.unwrap_err().to_string());
    }

    #[tokio::test]
    #[ignore = "requires a live database connection"]
    async fn handle_without_encryption_wraps_plain_row() {
        let row = live_row(PARITY_SQL).await;
        let wrapped = EncryptionHandle::from_container(&offline_container()).wrap(row);
        #[cfg(feature = "kms")]
        assert!(wrapped.encryption.is_none());
        assert_eq!(wrapped.get::<_, i32>("a"), 1);
    }

    #[cfg(feature = "kms")]
    #[tokio::test]
    #[ignore = "requires a live database connection"]
    async fn handle_with_encryption_attaches_services_to_row() {
        let row = live_row(PARITY_SQL).await;
        let services = Arc::new(EncryptionServices::new());
        let container = offline_container().with_encryption(Arc::clone(&services));
        let wrapped = EncryptionHandle::from_container(&container).wrap(row);
        assert!(Arc::ptr_eq(wrapped.encryption.as_ref().unwrap(), &services));
        // Every access still delegates to the inner row.
        assert_eq!(wrapped.get::<_, &str>("b"), "x");
    }

    // -- Live: the client wraps every result shape --

    #[tokio::test]
    #[ignore = "requires a live database connection"]
    async fn client_wraps_each_result_shape() {
        use crate::AwsGenericClient;

        let app = crate::App::new();
        let mut client = crate::connect(&app, &conn_str(), live_tls())
            .await
            .expect("connect failed");

        let rows = client
            .query("SELECT n::int4 AS n FROM generate_series(1, 3) AS n", &[])
            .await
            .expect("query failed");
        let values: Vec<i32> = rows.iter().map(|r| r.get("n")).collect();
        assert_eq!(values, [1, 2, 3]);

        let row = client
            .query_one(PARITY_SQL, &[])
            .await
            .expect("query_one failed");
        assert_eq!(row.get::<_, i32>(0), 1);
        assert_eq!(row.get::<_, &str>("b"), "x");
        assert_eq!(row.get::<_, Option<&str>>("c"), None);

        let some = client
            .query_opt("SELECT 'y'::text AS v", &[])
            .await
            .expect("query_opt failed");
        assert_eq!(some.expect("expected a row").get::<_, &str>("v"), "y");

        let none = client
            .query_opt("SELECT 1 WHERE false", &[])
            .await
            .expect("query_opt failed");
        assert!(none.is_none());
    }
}
