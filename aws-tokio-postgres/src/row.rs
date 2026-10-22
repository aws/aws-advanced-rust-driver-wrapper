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
//!
//! When the connection has encryption services and the result has encrypted
//! columns, each row carries a shared, pre-resolved read context: which columns
//! are encrypted and the data keys the whole result needs, resolved once at
//! result time. The value accessors ([`Row::get`] / [`Row::try_get`]) stay
//! synchronous, matching `tokio_postgres::Row`, because every key the result
//! needs is already in that context; a per-value key lookup never awaits.

use std::fmt;
#[cfg(feature = "kms")]
use std::sync::{Arc, OnceLock};

use aws_advanced_rust_driver_wrapper_core::{
    ConnectionStringParser, DriverDialect, FullServiceContainer,
};
use tokio_postgres::Column;
use tokio_postgres::types::FromSql;

mod sealed {
    /// Seals [`AwsRowIndex`](super::AwsRowIndex) so it cannot be implemented
    /// outside this crate. A row is only ever addressed by numeric position or by
    /// column name, and a resolver must agree with the driver's own resolution
    /// (the resolved ordinal drives both the decrypt check and driver delegation),
    /// so the implementations are fixed here.
    pub trait Sealed {}

    impl Sealed for usize {}
    impl Sealed for str {}
    impl Sealed for String {}
    impl<T: ?Sized + Sealed> Sealed for &T {}
}

/// Resolves a column index for an [`Row`], by numeric position or by name.
///
/// Mirrors the resolution `tokio_postgres::Row` performs for its own accessors
/// (exact name match first, then an ASCII case-insensitive fallback), so an
/// `Row` lookup selects the same column the underlying driver would. Defined
/// here rather than reusing `tokio_postgres::row::RowIndex`, whose only method is
/// `#[doc(hidden)]` and outside the crate's stable API.
///
/// Sealed: it cannot be implemented outside this crate, so the only indices are
/// a position or a name, each resolving the way the driver does.
pub trait AwsRowIndex: sealed::Sealed {
    /// The ordinal of the matching column, or `None` if there is no match.
    fn index_of(&self, columns: &[Column]) -> Option<usize>;
}

impl AwsRowIndex for usize {
    fn index_of(&self, columns: &[Column]) -> Option<usize> {
        (*self < columns.len()).then_some(*self)
    }
}

impl AwsRowIndex for str {
    fn index_of(&self, columns: &[Column]) -> Option<usize> {
        if let Some(idx) = columns.iter().position(|c| c.name() == self) {
            return Some(idx);
        }
        columns
            .iter()
            .position(|c| c.name().eq_ignore_ascii_case(self))
    }
}

impl AwsRowIndex for String {
    fn index_of(&self, columns: &[Column]) -> Option<usize> {
        self.as_str().index_of(columns)
    }
}

impl<T> AwsRowIndex for &T
where
    T: ?Sized + AwsRowIndex,
{
    fn index_of(&self, columns: &[Column]) -> Option<usize> {
        (*self).index_of(columns)
    }
}

#[cfg(feature = "kms")]
use crate::decrypt_read::ResolvedRead;
#[cfg(feature = "kms")]
use aws_advanced_rust_driver_wrapper_core::TypeMarker;
#[cfg(feature = "kms")]
use zeroize::Zeroizing;

/// A decrypted column value retained for the row's lifetime.
///
/// `FromSql<'a>` borrows the bytes it decodes for the row's lifetime, but a
/// decrypted value is produced during a `&self` access, so its buffer must be
/// held somewhere that lives as long as the row. Each encrypted column has one
/// slot, written at most once on first access and read as a stable `&'a` borrow
/// thereafter.
#[cfg(feature = "kms")]
type DecryptedCell = (TypeMarker, Zeroizing<Vec<u8>>);

/// An error from reading a value out of an [`Row`].
///
/// A plain column surfaces the underlying `tokio_postgres::Error`. An encrypted
/// column can also fail decryption or integrity verification, which has no
/// representation in `tokio_postgres::Error` (its constructors are private), so
/// those surface as [`RowError::Encryption`]. [`Row::get`] panics on either,
/// matching `tokio_postgres::Row::get`.
#[derive(Debug)]
#[non_exhaustive]
pub enum RowError {
    /// An error from the underlying driver (type mismatch, bad index, SQL NULL
    /// into a non-`Option` type).
    Driver(tokio_postgres::Error),
    /// A decryption or integrity failure reading an encrypted column.
    #[cfg(feature = "kms")]
    Encryption(aws_advanced_rust_driver_wrapper_core::EncryptionError),
    /// Decrypted plaintext could not be decoded into the requested Rust type: an
    /// ordinary type mismatch, like reading a text column as `i32`.
    #[cfg(feature = "kms")]
    Decode(Box<dyn std::error::Error + Sync + Send>),
}

impl fmt::Display for RowError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            RowError::Driver(e) => write!(f, "{e}"),
            #[cfg(feature = "kms")]
            RowError::Encryption(e) => write!(f, "{e}"),
            #[cfg(feature = "kms")]
            RowError::Decode(e) => write!(f, "error decoding decrypted column: {e}"),
        }
    }
}

impl std::error::Error for RowError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            RowError::Driver(e) => Some(e),
            #[cfg(feature = "kms")]
            RowError::Encryption(e) => Some(e),
            #[cfg(feature = "kms")]
            RowError::Decode(e) => Some(e.as_ref()),
        }
    }
}

impl From<tokio_postgres::Error> for RowError {
    fn from(e: tokio_postgres::Error) -> Self {
        RowError::Driver(e)
    }
}

/// A row of a query result.
///
/// Mirrors the accessors of [`tokio_postgres::Row`]. When the result has
/// encrypted columns, the row carries a shared read context so those columns are
/// decrypted transparently through the same accessors.
pub struct Row {
    inner: tokio_postgres::Row,
    #[cfg(feature = "kms")]
    read: Option<Arc<ResolvedRead>>,
    /// One retention slot per column, present only for a row with encrypted
    /// columns. Holds each decrypted value for the row's lifetime so a borrowing
    /// `FromSql` type can read it.
    #[cfg(feature = "kms")]
    decrypted: Vec<OnceLock<DecryptedCell>>,
}

/// The connection's encryption services, read once per query and shared by
/// every row it returns. Zero-sized when the `kms` feature is off.
#[cfg(feature = "kms")]
pub(crate) struct EncryptionHandle(
    Option<Arc<aws_advanced_rust_driver_wrapper_core::EncryptionServices>>,
);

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

    /// Whether this handle carries encryption services.
    #[cfg(feature = "kms")]
    pub(crate) fn services(
        &self,
    ) -> Option<&Arc<aws_advanced_rust_driver_wrapper_core::EncryptionServices>> {
        self.0.as_ref()
    }

    /// Refuses a simple-protocol query when encrypted columns are configured.
    ///
    /// Simple-protocol rows carry only column names, not the table OID and
    /// attribute number the read path resolves encrypted columns by, and their
    /// values arrive as text rather than the stored binary ciphertext. With
    /// nothing to describe a result's columns, an encrypted column cannot be
    /// told from a plain one, so a result would hand back ciphertext as if it
    /// were plaintext. When any column is configured for encryption, such a
    /// query is refused rather than served undecrypted.
    #[cfg(feature = "kms")]
    pub(crate) fn guard_simple_query(
        &self,
    ) -> Result<(), aws_advanced_rust_driver_wrapper_core::PluginError> {
        use aws_advanced_rust_driver_wrapper_core::EncryptionError;
        if let Some(enc) = self.services()
            && enc.metadata().any_encrypted_columns()
        {
            return Err(EncryptionError::ResultNotDescribable.into());
        }
        Ok(())
    }

    /// Without the `kms` feature there is no encryption, so a simple-protocol
    /// query is always allowed.
    #[cfg(not(feature = "kms"))]
    pub(crate) fn guard_simple_query(
        &self,
    ) -> Result<(), aws_advanced_rust_driver_wrapper_core::PluginError> {
        Ok(())
    }

    /// Wrap a batch of rows returned by the driver.
    ///
    /// Resolves the result's encrypted columns and pre-fetches the data keys the
    /// whole batch needs once, then shares that context across every row so the
    /// synchronous accessors never await. When the handle is absent or no column
    /// is encrypted, every row is a transparent pass-through.
    #[cfg(feature = "kms")]
    pub(crate) async fn wrap_rows(
        &self,
        rows: Vec<tokio_postgres::Row>,
    ) -> Result<Vec<Row>, aws_advanced_rust_driver_wrapper_core::PluginError> {
        let read = match self.services() {
            Some(enc) => crate::decrypt_read::resolve_result(enc, &rows).await?,
            None => None,
        };
        Ok(rows
            .into_iter()
            .map(|row| match &read {
                // A row with encrypted columns carries the shared read context
                // and one retention slot per column.
                Some(read) => {
                    let decrypted = (0..row.len()).map(|_| OnceLock::new()).collect();
                    Row {
                        inner: row,
                        read: Some(Arc::clone(read)),
                        decrypted,
                    }
                }
                // Nothing in the result is encrypted; a transparent pass-through.
                None => Row::plain(row),
            })
            .collect())
    }

    /// Wrap a batch of rows returned by the driver.
    #[cfg(not(feature = "kms"))]
    pub(crate) async fn wrap_rows(
        &self,
        rows: Vec<tokio_postgres::Row>,
    ) -> Result<Vec<Row>, aws_advanced_rust_driver_wrapper_core::PluginError> {
        Ok(rows.into_iter().map(Row::plain).collect())
    }

    /// Wrap an optional single row returned by the driver.
    pub(crate) async fn wrap_opt(
        &self,
        row: Option<tokio_postgres::Row>,
    ) -> Result<Option<Row>, aws_advanced_rust_driver_wrapper_core::PluginError> {
        match row {
            Some(row) => Ok(Some(
                self.wrap_rows(vec![row])
                    .await?
                    .pop()
                    .expect("wrap_rows returns one row for one input"),
            )),
            None => Ok(None),
        }
    }
}

impl Row {
    /// Wrap a row that carries no encryption read context.
    pub(crate) fn plain(row: tokio_postgres::Row) -> Self {
        Self {
            inner: row,
            #[cfg(feature = "kms")]
            read: None,
            #[cfg(feature = "kms")]
            decrypted: Vec::new(),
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
    /// by its column name. An encrypted column is decrypted transparently.
    ///
    /// # Panics
    ///
    /// Panics if the index is out of bounds, if the value cannot be converted to
    /// the specified type, or if an encrypted column fails to decrypt. Prefer
    /// [`Row::try_get`] where a decryption or integrity failure must be
    /// handled.
    #[track_caller]
    pub fn get<'a, I, T>(&'a self, idx: I) -> T
    where
        I: AwsRowIndex + fmt::Display,
        T: FromSql<'a>,
    {
        match self.try_get(&idx) {
            Ok(value) => value,
            Err(e) => panic!("error retrieving column {idx}: {e}"),
        }
    }

    /// Like [`Row::get`], but returns a `Result` rather than panicking.
    ///
    /// A plain column surfaces a `tokio_postgres::Error` through
    /// [`RowError::Driver`]; an encrypted column that fails decryption or
    /// integrity verification surfaces through [`RowError::Encryption`].
    pub fn try_get<'a, I, T>(&'a self, idx: I) -> Result<T, RowError>
    where
        I: AwsRowIndex + fmt::Display,
        T: FromSql<'a>,
    {
        let ordinal = idx.index_of(self.inner.columns());
        #[cfg(feature = "kms")]
        {
            if let Some(read) = &self.read
                && let Some(ordinal) = ordinal
                && read.is_encrypted(ordinal)
            {
                return self.try_get_encrypted::<T>(ordinal, read);
            }
        }
        // Delegate to the driver by resolved ordinal; an unresolved index falls
        // through to the driver with a sentinel out-of-bounds position so it
        // raises its own "no such column" error.
        let driver_index = ordinal.unwrap_or(self.inner.columns().len());
        self.inner
            .try_get(driver_index)
            .map_err(RowError::Driver)
    }

    /// Borrows the underlying driver row, so code written against
    /// `tokio_postgres::Row` (row-mapping crates, a `TryFrom<&Row>` impl) keeps
    /// working.
    ///
    /// With column encryption on, an encrypted column read through this returns
    /// the stored ciphertext rather than the decrypted value; read encrypted
    /// columns through [`Row`]'s own accessors to decrypt.
    pub fn as_row(&self) -> &tokio_postgres::Row {
        &self.inner
    }

    /// Consumes the wrapper and returns the underlying driver row.
    ///
    /// The same encryption caveat as [`Row::as_row`] applies: an encrypted
    /// column read from the returned row yields ciphertext.
    pub fn into_inner(self) -> tokio_postgres::Row {
        self.inner
    }

    /// Reads and decrypts an encrypted column at `ordinal`.
    #[cfg(feature = "kms")]
    fn try_get_encrypted<'a, T>(
        &'a self,
        ordinal: usize,
        read: &ResolvedRead,
    ) -> Result<T, RowError>
    where
        T: FromSql<'a>,
    {
        use aws_advanced_rust_driver_wrapper_core::{UnverifiedAction, unverified_action};

        // A cached decrypted value is retained for the row's lifetime, so decode
        // directly from its stable buffer.
        if let Some((marker, plaintext)) = self.decrypted.get(ordinal).and_then(OnceLock::get) {
            return decode_plaintext::<T>(*marker, plaintext);
        }

        // Read the stored bytea. A SQL NULL is returned as the caller's typed
        // NULL by delegating, so `Option<T>` yields `None` and a non-`Option`
        // `T` errors exactly as the driver would.
        let raw: Option<Vec<u8>> = self.inner.try_get(ordinal).map_err(RowError::Driver)?;
        let Some(raw) = raw else {
            return self.inner.try_get(ordinal).map_err(RowError::Driver);
        };

        match read.decrypt(ordinal, &raw) {
            Ok(cell) => {
                // Retain the decrypted value for the row's lifetime, then decode
                // from the retained buffer so a borrowing `FromSql` type is valid.
                let slot = &self.decrypted[ordinal];
                let _ = slot.set(cell);
                let (marker, plaintext) = slot.get().expect("slot was just set");
                decode_plaintext::<T>(*marker, plaintext)
            }
            Err(e) => match unverified_action(&e, read.return_unverified_data()) {
                // Return the stored bytes as the caller's type without decrypting.
                UnverifiedAction::DecodeStoredBytes => {
                    self.inner.try_get(ordinal).map_err(RowError::Driver)
                }
                UnverifiedAction::SurfaceError => Err(RowError::Encryption(e)),
            },
        }
    }
}

/// Decodes retained plaintext under the wire type its marker names.
///
/// A marker this wrapper does not write (markers 7â€“13 and 99) has no wire type
/// and is refused with [`RowError::Encryption`] carrying
/// `UnsupportedTypeMarker`, rather than decoded wrongly. A `FromSql` decode
/// failure of genuine plaintext (an ordinary type mismatch, like reading a
/// `STRING` marker as `i32`) surfaces as the driver error `FromSql` produced.
#[cfg(feature = "kms")]
fn decode_plaintext<'a, T>(marker: TypeMarker, plaintext: &'a [u8]) -> Result<T, RowError>
where
    T: FromSql<'a>,
{
    use aws_advanced_rust_driver_wrapper_core::EncryptionError;

    let Some(wire_ty) = crate::encode_probe::wire_type(marker) else {
        return Err(RowError::Encryption(
            EncryptionError::UnsupportedTypeMarker(marker.as_byte()),
        ));
    };
    T::from_sql(&wire_ty, plaintext).map_err(RowError::Decode)
}

impl fmt::Debug for Row {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut s = f.debug_struct("Row");
        s.field("inner", &self.inner);
        #[cfg(feature = "kms")]
        s.field("has_encryption", &self.read.is_some());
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
        assert_send_sync::<Row>();
    }

    #[test]
    fn row_error_is_send_sync_and_error() {
        assert_send_sync::<RowError>();
        fn is_error<T: std::error::Error>() {}
        is_error::<RowError>();
    }

    #[test]
    fn plain_constructor_has_expected_signature() {
        let _plain: fn(tokio_postgres::Row) -> Row = Row::plain;
    }

    #[test]
    fn escape_hatch_accessors_have_expected_signatures() {
        let _as_row: fn(&Row) -> &tokio_postgres::Row = Row::as_row;
        let _into_inner: fn(Row) -> tokio_postgres::Row = Row::into_inner;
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
        assert!(handle.services().is_none());
    }

    #[cfg(not(feature = "kms"))]
    #[test]
    fn handle_from_container_builds_without_kms() {
        let _handle: EncryptionHandle = EncryptionHandle::from_container(&offline_container());
    }

    #[cfg(feature = "kms")]
    #[test]
    fn handle_from_container_shares_container_services() {
        use aws_advanced_rust_driver_wrapper_core::EncryptionServices;
        let services = Arc::new(EncryptionServices::new_for_tests());
        let container = offline_container().with_encryption(Arc::clone(&services));
        let handle = EncryptionHandle::from_container(&container);
        assert!(Arc::ptr_eq(handle.services().unwrap(), &services));
    }

    // -- Simple-query guard --

    #[cfg(feature = "kms")]
    #[test]
    fn guard_allows_simple_query_when_no_column_is_encrypted() {
        use aws_advanced_rust_driver_wrapper_core::EncryptionServices;
        // Services with no configured columns: nothing can read back as
        // ciphertext, so a simple-protocol query is allowed.
        let services = Arc::new(EncryptionServices::new_for_tests());
        let container = offline_container().with_encryption(Arc::clone(&services));
        let handle = EncryptionHandle::from_container(&container);
        assert!(handle.guard_simple_query().is_ok());
    }

    #[cfg(feature = "kms")]
    #[test]
    fn guard_allows_simple_query_without_encryption_services() {
        // No encryption services attached at all: always allowed.
        let handle = EncryptionHandle::from_container(&offline_container());
        assert!(handle.guard_simple_query().is_ok());
    }

    #[cfg(not(feature = "kms"))]
    #[test]
    fn guard_allows_simple_query_without_kms_feature() {
        let handle = EncryptionHandle::from_container(&offline_container());
        assert!(handle.guard_simple_query().is_ok());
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
        let wrapped = Row::plain(row.clone());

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
        let wrapped = Row::plain(row.clone());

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
        let wrapped = Row::plain(row.clone());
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
    // Uppercase name hits the ASCII case-insensitive fallback; must match the
    // column the driver's own resolution selects.
    #[case::text_by_name_case_insensitive(Col::Named("B"), Some("x"))]
    #[case::null_by_index(Col::At(2), None)]
    #[case::null_by_name(Col::Named("c"), None)]
    #[tokio::test]
    #[ignore = "requires a live database connection"]
    async fn plain_row_get_text_matches_inner_row(
        #[case] col: Col,
        #[case] expected: Option<&str>,
    ) {
        let row = live_row(PARITY_SQL).await;
        let wrapped = Row::plain(row.clone());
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
        let wrapped = Row::plain(row.clone());
        let (w, r) = match col {
            Col::At(i) => (wrapped.try_get::<_, i32>(i), row.try_get::<_, i32>(i)),
            Col::Named(n) => (wrapped.try_get::<_, i32>(n), row.try_get::<_, i32>(n)),
        };
        // The wrapper's error renders identically to the inner driver error.
        assert_eq!(w.unwrap_err().to_string(), r.unwrap_err().to_string());
    }

    #[tokio::test]
    #[ignore = "requires a live database connection"]
    async fn handle_without_encryption_wraps_plain_row() {
        let row = live_row(PARITY_SQL).await;
        let wrapped = EncryptionHandle::from_container(&offline_container())
            .wrap_rows(vec![row])
            .await
            .expect("wrap failed")
            .pop()
            .unwrap();
        #[cfg(feature = "kms")]
        assert!(wrapped.read.is_none());
        assert_eq!(wrapped.get::<_, i32>("a"), 1);
    }

    #[cfg(feature = "kms")]
    #[tokio::test]
    #[ignore = "requires a live database connection"]
    async fn handle_with_encryption_but_no_encrypted_columns_wraps_plain_row() {
        use aws_advanced_rust_driver_wrapper_core::EncryptionServices;
        let row = live_row(PARITY_SQL).await;
        let services = Arc::new(EncryptionServices::new_for_tests());
        let container = offline_container().with_encryption(Arc::clone(&services));
        let wrapped = EncryptionHandle::from_container(&container)
            .wrap_rows(vec![row])
            .await
            .expect("wrap failed")
            .pop()
            .unwrap();
        // No column is configured, so the row is a transparent pass-through.
        assert!(wrapped.read.is_none());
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

#[cfg(all(test, feature = "kms"))]
mod decode_tests {
    use super::*;
    use crate::encode_probe::encode_param;
    use aws_advanced_rust_driver_wrapper_core::EncryptionError;
    use rstest::rstest;
    use tokio_postgres::types::ToSql;

    /// Decodes plaintext wire bytes produced by probing a value of a writable
    /// marker, confirming the round-trip from marker + bytes back to the value.
    #[test]
    fn decode_round_trips_string() {
        let (marker, bytes) = encode_param(&"hello".to_string()).unwrap();
        let bytes = bytes.unwrap();
        let decoded: String = decode_plaintext(marker, &bytes).unwrap();
        assert_eq!(decoded, "hello");
    }

    #[test]
    fn decode_round_trips_integer() {
        let (marker, bytes) = encode_param(&42i32).unwrap();
        let bytes = bytes.unwrap();
        let decoded: i32 = decode_plaintext(marker, &bytes).unwrap();
        assert_eq!(decoded, 42);
    }

    #[test]
    fn decode_round_trips_bytes() {
        let value: Vec<u8> = vec![9, 8, 7];
        let (marker, bytes) = encode_param(&value).unwrap();
        let bytes = bytes.unwrap();
        let decoded: Vec<u8> = decode_plaintext(marker, &bytes).unwrap();
        assert_eq!(decoded, value);
    }

    #[rstest]
    #[case(&2.5f64)]
    #[case(&2.5f32)]
    #[case(&true)]
    #[case(&42i64)]
    fn decode_round_trips_each_writable_marker(#[case] value: &(dyn ToSql + Sync)) {
        // The value probes to its marker; decoding under that marker yields a
        // value whose re-probe matches, confirming the wire type is consistent.
        let (marker, bytes) = encode_param(value).unwrap();
        let bytes = bytes.unwrap();
        // Decode into the matching Rust type by marker.
        match marker {
            TypeMarker::Double => {
                let v: f64 = decode_plaintext(marker, &bytes).unwrap();
                assert_eq!(v, 2.5);
            }
            TypeMarker::Float => {
                let v: f32 = decode_plaintext(marker, &bytes).unwrap();
                assert_eq!(v, 2.5);
            }
            TypeMarker::Boolean => {
                let v: bool = decode_plaintext(marker, &bytes).unwrap();
                assert!(v);
            }
            TypeMarker::Long => {
                let v: i64 = decode_plaintext(marker, &bytes).unwrap();
                assert_eq!(v, 42);
            }
            other => panic!("unexpected marker {other:?}"),
        }
    }

    #[rstest]
    #[case(TypeMarker::BigDecimal)]
    #[case(TypeMarker::Date)]
    #[case(TypeMarker::Time)]
    #[case(TypeMarker::Timestamp)]
    #[case(TypeMarker::LocalDate)]
    #[case(TypeMarker::LocalTime)]
    #[case(TypeMarker::LocalDateTime)]
    #[case(TypeMarker::Generic)]
    fn decode_refuses_markers_this_wrapper_does_not_write(#[case] marker: TypeMarker) {
        let err = decode_plaintext::<String>(marker, b"anything").unwrap_err();
        match err {
            RowError::Encryption(EncryptionError::UnsupportedTypeMarker(b)) => {
                assert_eq!(b, marker.as_byte());
            }
            other => panic!("expected UnsupportedTypeMarker, got {other:?}"),
        }
    }

    #[test]
    fn decode_type_mismatch_surfaces_a_decode_error() {
        // A STRING marker's bytes read as i32 is an ordinary type mismatch.
        let (marker, bytes) = encode_param(&"not-an-int".to_string()).unwrap();
        let bytes = bytes.unwrap();
        let err = decode_plaintext::<i32>(marker, &bytes).unwrap_err();
        assert!(matches!(err, RowError::Decode(_)));
    }
}
