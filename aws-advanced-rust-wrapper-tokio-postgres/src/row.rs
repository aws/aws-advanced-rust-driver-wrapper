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
//! columns, every encrypted cell is decrypted when the result is wrapped, using
//! data keys fetched once for the whole result. Each row keeps only its own
//! decrypted values, never key material. The value accessors ([`Row::get`] /
//! [`Row::try_get`]) stay synchronous, matching `tokio_postgres::Row`.

use std::fmt;
#[cfg(feature = "kms")]
use std::sync::Arc;

use aws_advanced_rust_wrapper_core::{ConnectionStringParser, DriverDialect, FullServiceContainer};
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
use crate::decrypt_read::{DecryptedRow, DecryptedValue};
#[cfg(feature = "kms")]
use aws_advanced_rust_wrapper_core::plugins::kms_encryption::TypeMarker;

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
    Encryption(aws_advanced_rust_wrapper_core::plugins::kms_encryption::EncryptionError),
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
/// Mirrors the accessors of [`tokio_postgres::Row`]. Encrypted columns are
/// decrypted when the result is wrapped and read back transparently through the
/// same accessors.
pub struct Row {
    inner: tokio_postgres::Row,
    /// One slot per column, present only for a row with encrypted columns. An
    /// encrypted column's slot holds its decrypted value (in a `Zeroizing`
    /// buffer, so it is wiped when the row drops) for a borrowing `FromSql` type
    /// to read. The row holds no key material.
    #[cfg(feature = "kms")]
    decrypted: Option<DecryptedRow>,
}

/// The connection's encryption services, read once per query and shared by
/// every row it returns. Zero-sized when the `kms` feature is off.
#[cfg(feature = "kms")]
pub(crate) struct EncryptionHandle(
    Option<Arc<aws_advanced_rust_wrapper_core::plugins::kms_encryption::EncryptionServices>>,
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
        Self(
            aws_advanced_rust_wrapper_core::plugins::kms_encryption::encryption_services(
                container.plugins(),
            )
            .cloned(),
        )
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
    ) -> Option<&Arc<aws_advanced_rust_wrapper_core::plugins::kms_encryption::EncryptionServices>>
    {
        self.0.as_ref()
    }

    /// Refuses a simple-protocol query that names a table with encrypted columns.
    ///
    /// Simple-protocol rows carry only column names, not the table OID and
    /// attribute number the read path resolves encrypted columns by, and their
    /// values arrive as text rather than the stored binary ciphertext. A result
    /// from an encrypted table would hand back ciphertext as if it were
    /// plaintext, so a query whose SQL names such a table is refused rather than
    /// served undecrypted. Queries that name no encrypted table (`SELECT 1`,
    /// `SHOW`, `SET`, reads of unencrypted tables) are allowed.
    ///
    /// The check is by name: a view or function that reads an encrypted table
    /// under another name is not detected. SQL that cannot be tokenized is
    /// refused when any column is encrypted.
    ///
    /// The guard runs ahead of the plugin pipeline, so it loads or reloads the
    /// metadata itself; otherwise the first statement on a connection would be
    /// checked against an empty index.
    #[cfg(feature = "kms")]
    pub(crate) async fn guard_simple_query(
        &self,
        sql: &str,
    ) -> Result<(), aws_advanced_rust_wrapper_core::Error> {
        use aws_advanced_rust_wrapper_core::plugins::kms_encryption::EncryptionError;

        let Some(enc) = self.services() else {
            return Ok(());
        };
        enc.ensure_metadata_current().await?;
        let metadata = enc.metadata();
        if metadata.any_encrypted_columns()
            && names_encrypted_table(sql, |table| metadata.table_has_encrypted_columns(table))
        {
            return Err(EncryptionError::ResultNotDescribable.into());
        }
        Ok(())
    }

    /// Without the `kms` feature there is no encryption, so a simple-protocol
    /// query is always allowed.
    #[cfg(not(feature = "kms"))]
    pub(crate) async fn guard_simple_query(
        &self,
        _sql: &str,
    ) -> Result<(), aws_advanced_rust_wrapper_core::Error> {
        Ok(())
    }

    /// Wrap a batch of rows returned by the driver.
    ///
    /// Decrypts every encrypted cell of the batch up front, fetching the data
    /// keys it needs once, so the synchronous accessors never await and no row
    /// retains key material. When the handle is absent or no column is
    /// encrypted, every row is a transparent pass-through.
    #[cfg(feature = "kms")]
    pub(crate) async fn wrap_rows(
        &self,
        rows: Vec<tokio_postgres::Row>,
    ) -> Result<Vec<Row>, aws_advanced_rust_wrapper_core::Error> {
        let decrypted = match self.services() {
            Some(enc) => crate::decrypt_read::decrypt_result(enc, &rows).await?,
            None => None,
        };
        let Some(decrypted) = decrypted else {
            // Nothing in the result is encrypted; a transparent pass-through.
            return Ok(rows.into_iter().map(Row::plain).collect());
        };
        Ok(rows
            .into_iter()
            .zip(decrypted)
            .map(|(row, cells)| Row {
                inner: row,
                decrypted: Some(cells),
            })
            .collect())
    }

    /// Wrap a batch of rows returned by the driver.
    #[cfg(not(feature = "kms"))]
    pub(crate) async fn wrap_rows(
        &self,
        rows: Vec<tokio_postgres::Row>,
    ) -> Result<Vec<Row>, aws_advanced_rust_wrapper_core::Error> {
        Ok(rows.into_iter().map(Row::plain).collect())
    }

    /// Wrap an optional single row returned by the driver.
    pub(crate) async fn wrap_opt(
        &self,
        row: Option<tokio_postgres::Row>,
    ) -> Result<Option<Row>, aws_advanced_rust_wrapper_core::Error> {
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
            decrypted: None,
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
            if let Some(cells) = &self.decrypted
                && let Some(ordinal) = ordinal
                && let Some(Some(cell)) = cells.get(ordinal)
            {
                return self.read_decrypted::<T>(ordinal, cell);
            }
        }
        // Delegate to the driver by resolved ordinal; an unresolved index falls
        // through to the driver with a sentinel out-of-bounds position so it
        // raises its own "no such column" error.
        let driver_index = ordinal.unwrap_or(self.inner.columns().len());
        self.inner.try_get(driver_index).map_err(RowError::Driver)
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

    /// Reads an encrypted column at `ordinal` from its retained decrypted value.
    #[cfg(feature = "kms")]
    fn read_decrypted<'a, T>(
        &'a self,
        ordinal: usize,
        cell: &'a DecryptedValue,
    ) -> Result<T, RowError>
    where
        T: FromSql<'a>,
    {
        match cell {
            DecryptedValue::Plaintext(marker, plaintext) => {
                decode_plaintext::<T>(*marker, plaintext)
            }
            DecryptedValue::Null => decode_null::<T>(self.inner.columns()[ordinal].type_()),
            // Stored bytes returned undecrypted after a failed integrity check
            // (unverified data allowed) are read through the driver as the raw
            // stored column.
            DecryptedValue::Unverified => self.inner.try_get(ordinal).map_err(RowError::Driver),
            DecryptedValue::Failed(e) => Err(RowError::Encryption(e.clone())),
        }
    }
}

/// Whether `sql` names a table for which `is_encrypted` holds.
///
/// Every identifier word of the SQL is checked, folded the way table names are
/// stored, so a schema-qualified or quoted reference matches too. A word that
/// only happens to equal an encrypted table's name (a column or alias) also
/// matches, which errs toward refusing. SQL that cannot be tokenized counts as
/// naming one.
#[cfg(feature = "kms")]
fn names_encrypted_table(sql: &str, is_encrypted: impl Fn(&str) -> bool) -> bool {
    match aws_advanced_rust_wrapper_core::parser::identifier_words(sql) {
        Some(words) => words.iter().any(|word| is_encrypted(word)),
        None => true,
    }
}

/// Decodes retained plaintext under the wire type its marker names.
///
/// A marker this wrapper does not write (markers 7â€“13 and 99) has no wire type
/// and is refused with [`RowError::Encryption`] carrying
/// `UnsupportedTypeMarker`, rather than decoded wrongly. A Rust type that does
/// not accept the marker's wire type (like reading a `STRING` marker as `i32`)
/// is refused with [`RowError::Decode`] carrying a `WrongType`, before any bytes
/// are read; `from_sql` alone does not check the type and would reinterpret
/// bytes of a matching length.
#[cfg(feature = "kms")]
fn decode_plaintext<'a, T>(marker: TypeMarker, plaintext: &'a [u8]) -> Result<T, RowError>
where
    T: FromSql<'a>,
{
    use aws_advanced_rust_wrapper_core::plugins::kms_encryption::EncryptionError;
    use tokio_postgres::types::WrongType;

    let Some(wire_ty) = crate::encode_probe::wire_type(marker) else {
        return Err(RowError::Encryption(
            EncryptionError::UnsupportedTypeMarker(marker.as_byte()),
        ));
    };
    if !T::accepts(&wire_ty) {
        return Err(RowError::Decode(Box::new(WrongType::new::<T>(wire_ty))));
    }
    T::from_sql(&wire_ty, plaintext).map_err(RowError::Decode)
}

/// Decodes a SQL NULL in an encrypted column.
///
/// A NULL is stored unencrypted, so it carries no type marker, and the stored
/// column type (bytea) says nothing about the type it was written as. The
/// caller's type is therefore not checked against `stored_ty`: any `Option<T>`
/// reads `None`, and a non-`Option` type fails with `WasNull`.
#[cfg(feature = "kms")]
fn decode_null<'a, T>(stored_ty: &tokio_postgres::types::Type) -> Result<T, RowError>
where
    T: FromSql<'a>,
{
    T::from_sql_null(stored_ty).map_err(RowError::Decode)
}

impl fmt::Debug for Row {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut s = f.debug_struct("Row");
        s.field("inner", &self.inner);
        #[cfg(feature = "kms")]
        s.field("has_encryption", &self.decrypted.is_some());
        s.finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::offline_container;
    #[cfg(feature = "kms")]
    use crate::test_support::offline_container_with_encryption;

    // A `tokio_postgres::Row` can only come from a server, so value-level and
    // result-shape parity is exercised by the integration-test crate rather than
    // here; these unit tests cover the offline surface.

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
        use aws_advanced_rust_wrapper_core::plugins::kms_encryption::EncryptionServices;
        let services = Arc::new(EncryptionServices::new_for_tests());
        let container = offline_container_with_encryption(Arc::clone(&services));
        let handle = EncryptionHandle::from_container(&container);
        assert!(Arc::ptr_eq(handle.services().unwrap(), &services));
    }

    // -- Simple-query guard --

    #[cfg(feature = "kms")]
    #[tokio::test]
    async fn guard_allows_simple_query_when_no_column_is_encrypted() {
        use aws_advanced_rust_wrapper_core::plugins::kms_encryption::EncryptionServices;
        // Services with no configured columns: nothing can read back as
        // ciphertext, so a simple-protocol query is allowed.
        let services = Arc::new(EncryptionServices::new_for_tests());
        let container = offline_container_with_encryption(Arc::clone(&services));
        let handle = EncryptionHandle::from_container(&container);
        assert!(
            handle
                .guard_simple_query("SELECT ssn FROM users")
                .await
                .is_ok()
        );
    }

    #[cfg(feature = "kms")]
    #[tokio::test]
    async fn guard_allows_simple_query_without_encryption_services() {
        // No encryption services attached at all: always allowed.
        let handle = EncryptionHandle::from_container(&offline_container());
        assert!(
            handle
                .guard_simple_query("SELECT ssn FROM users")
                .await
                .is_ok()
        );
    }

    #[cfg(not(feature = "kms"))]
    #[tokio::test]
    async fn guard_allows_simple_query_without_kms_feature() {
        let handle = EncryptionHandle::from_container(&offline_container());
        assert!(
            handle
                .guard_simple_query("SELECT ssn FROM users")
                .await
                .is_ok()
        );
    }

    /// `users` is the only table with encrypted columns.
    #[cfg(feature = "kms")]
    fn users_encrypted(table: &str) -> bool {
        table == "users"
    }

    #[cfg(feature = "kms")]
    #[rstest::rstest]
    #[case::select_literal("SELECT 1")]
    #[case::show("SHOW server_version")]
    #[case::set("SET statement_timeout = 0")]
    #[case::transaction_control("BEGIN; COMMIT")]
    #[case::unencrypted_table("SELECT name FROM orders")]
    #[case::prefix_is_not_a_match("SELECT * FROM users_archive")]
    #[case::quoted_case_differs("SELECT * FROM \"Users\"")]
    fn names_no_encrypted_table(#[case] sql: &str) {
        assert!(!names_encrypted_table(sql, users_encrypted));
    }

    #[cfg(feature = "kms")]
    #[rstest::rstest]
    #[case::plain_read("SELECT ssn FROM users")]
    #[case::unquoted_folds_case("SELECT ssn FROM Users")]
    #[case::quoted_lowercase("SELECT ssn FROM \"users\"")]
    #[case::schema_qualified("SELECT ssn FROM public.users")]
    #[case::join("SELECT o.id FROM orders o JOIN users u ON u.id = o.user_id")]
    #[case::subquery("SELECT * FROM orders WHERE user_id IN (SELECT id FROM users)")]
    #[case::second_statement("SELECT 1; SELECT ssn FROM users")]
    #[case::write("INSERT INTO users (name) VALUES ('a')")]
    #[case::untokenizable("SELECT 'unterminated")]
    fn names_an_encrypted_table(#[case] sql: &str) {
        assert!(names_encrypted_table(sql, users_encrypted));
    }
}

#[cfg(all(test, feature = "kms"))]
mod decode_tests {
    use super::*;
    use crate::encode_probe::encode_param;
    use aws_advanced_rust_wrapper_core::plugins::kms_encryption::EncryptionError;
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

    /// Asserts `result` is a `WrongType` decode error, not a reinterpreted value.
    fn assert_wrong_type<T: std::fmt::Debug>(result: Result<T, RowError>) {
        match result {
            Err(RowError::Decode(e)) => assert!(
                e.downcast_ref::<tokio_postgres::types::WrongType>()
                    .is_some(),
                "expected WrongType, got {e}"
            ),
            other => panic!("expected a WrongType decode error, got {other:?}"),
        }
    }

    // Each string has exactly the byte width of the target type, so a decode that
    // skipped the type check would reinterpret the bytes rather than fail.
    #[rstest]
    #[case::four_bytes_as_i32("abcd")]
    #[case::ten_bytes_as_i32("not-an-int")]
    fn decode_string_as_i32_is_wrong_type(#[case] value: &str) {
        let (marker, bytes) = encode_param(&value.to_string()).unwrap();
        assert_wrong_type(decode_plaintext::<i32>(marker, &bytes.unwrap()));
    }

    #[rstest]
    fn decode_string_as_f32_is_wrong_type() {
        let (marker, bytes) = encode_param(&"abcd".to_string()).unwrap();
        assert_wrong_type(decode_plaintext::<f32>(marker, &bytes.unwrap()));
    }

    #[rstest]
    fn decode_eight_byte_string_as_i64_is_wrong_type() {
        let (marker, bytes) = encode_param(&"abcdefgh".to_string()).unwrap();
        assert_wrong_type(decode_plaintext::<i64>(marker, &bytes.unwrap()));
    }

    #[rstest]
    fn decode_eight_byte_string_as_f64_is_wrong_type() {
        let (marker, bytes) = encode_param(&"abcdefgh".to_string()).unwrap();
        assert_wrong_type(decode_plaintext::<f64>(marker, &bytes.unwrap()));
    }

    #[rstest]
    fn decode_integer_as_string_is_wrong_type() {
        let (marker, bytes) = encode_param(&1_633_837_924i32).unwrap();
        assert_wrong_type(decode_plaintext::<String>(marker, &bytes.unwrap()));
    }

    // Every Option type reads a NULL encrypted cell as None, whatever type the
    // non-NULL values were written as, so one Rust type reads the whole column.
    #[rstest]
    fn decode_null_reads_none_for_any_option_type() {
        let bytea = tokio_postgres::types::Type::BYTEA;
        assert_eq!(decode_null::<Option<String>>(&bytea).unwrap(), None);
        assert_eq!(decode_null::<Option<i32>>(&bytea).unwrap(), None);
        assert_eq!(decode_null::<Option<f64>>(&bytea).unwrap(), None);
        assert_eq!(decode_null::<Option<bool>>(&bytea).unwrap(), None);
        assert_eq!(decode_null::<Option<Vec<u8>>>(&bytea).unwrap(), None);
    }

    #[rstest]
    fn decode_null_into_a_non_option_type_is_was_null() {
        let bytea = tokio_postgres::types::Type::BYTEA;
        match decode_null::<String>(&bytea) {
            Err(RowError::Decode(e)) => assert!(
                e.downcast_ref::<tokio_postgres::types::WasNull>().is_some(),
                "expected WasNull, got {e}"
            ),
            other => panic!("expected a WasNull decode error, got {other:?}"),
        }
    }

    // The same Option<String> reads both a NULL cell and a non-NULL one.
    #[rstest]
    fn option_string_reads_both_null_and_non_null_cells() {
        let (marker, bytes) = encode_param(&"111-11-1111".to_string()).unwrap();
        let value: Option<String> = decode_plaintext(marker, &bytes.unwrap()).unwrap();
        assert_eq!(value.as_deref(), Some("111-11-1111"));
        let null: Option<String> = decode_null(&tokio_postgres::types::Type::BYTEA).unwrap();
        assert_eq!(null, None);
    }

    #[rstest]
    fn decode_i32_as_f32_is_wrong_type() {
        let (marker, bytes) = encode_param(&7i32).unwrap();
        assert_wrong_type(decode_plaintext::<f32>(marker, &bytes.unwrap()));
    }
}
