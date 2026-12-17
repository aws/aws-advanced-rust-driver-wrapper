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

//! Server-side enforcement SQL for encrypted columns.
//!
//! A database-side trigger is the only guarantee that an encrypted column never
//! holds plaintext: the client-side plugin can be bypassed by another
//! application, by direct SQL, or by a statement shape the analyzer refuses. The
//! trigger verifies the HMAC tag on every write and rejects any value that lacks
//! a valid tag.
//!
//! The HMAC key sits unencrypted in `key_storage`, so the server can verify an
//! integrity tag without ever holding a data key, and so without being able to
//! decrypt anything. A new or changed value must carry the column's current
//! key's HMAC tag. An `UPDATE` that leaves the encrypted value unchanged is not
//! re-checked, so rows written before a key rotation can still have their other
//! columns updated.
//!
//! After a rotation, a process whose metadata still names the previous key has
//! its encrypted writes rejected until its next metadata refresh. Keeping the
//! trigger strict means a retired key cannot sign new values.
//!
//! These functions emit SQL; running it is the admin utility's job.

use crate::plugins::kms_encryption::schema_name::SchemaName;

/// The enforcement function's name, referenced by every per-column trigger.
pub const ENFORCE_FUNCTION_NAME: &str = "enforce_encrypted_column";

/// A PostgreSQL quoted identifier: wraps in double quotes and doubles any
/// embedded quote. Used for a table or column name interpolated into trigger
/// DDL, so a name needing quoting cannot break the statement.
fn quote_ident(ident: &str) -> String {
    format!("\"{}\"", ident.replace('"', "\"\""))
}

/// A single-quoted SQL string literal: wraps in single quotes and doubles any
/// embedded quote. Used for a column name passed to the trigger as an argument.
fn quote_literal(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}

/// The version stamped on the installed enforcement function. Check it with
/// `SELECT obj_description('{schema}.enforce_encrypted_column'::regproc, 'pg_proc')`.
pub const ENFORCE_FUNCTION_VERSION: &str =
    "aws-advanced-rust-driver-wrapper kms_encryption trigger v1";

/// The SQL that creates the shared enforcement function in `schema`.
///
/// The function refuses a new or changed value unless it carries a valid HMAC
/// tag under the column's current key: a plaintext, a tampered value, or a value
/// signed with a previous key is rejected. HMAC coverage starts at the key id, so
/// neither the key id nor the type marker can be altered without failing
/// verification. An `UPDATE` that leaves the column unchanged skips the check.
///
/// The function pins its `search_path` to `pg_catalog`, so a session cannot put
/// its own functions or operators ahead of the built-in ones to get a value past
/// the check, and calls `hmac` from the `public` schema, where the returned SQL
/// installs `pgcrypto` if absent. If `pgcrypto` already lives in another schema,
/// the `public.hmac` reference must be changed to match.
pub fn create_enforcement_function_sql(schema: &SchemaName) -> String {
    let schema = schema.quoted();
    format!(
        "CREATE EXTENSION IF NOT EXISTS pgcrypto WITH SCHEMA public;

CREATE OR REPLACE FUNCTION {schema}.{ENFORCE_FUNCTION_NAME}() RETURNS trigger
SET search_path = pg_catalog, pg_temp
AS $enforce$
DECLARE
  col_name  text := TG_ARGV[0];
  col_value bytea;
  hmac_key  bytea;
  unchanged boolean;
BEGIN
  -- An UPDATE that leaves the encrypted value as it was is not re-checked, so a
  -- row written before a key rotation can still have its other columns updated.
  IF TG_OP = 'UPDATE' THEN
    EXECUTE format('SELECT ($1).%I IS NOT DISTINCT FROM ($2).%I', col_name, col_name)
      INTO unchanged USING NEW, OLD;
    IF unchanged THEN
      RETURN NEW;
    END IF;
  END IF;

  EXECUTE format('SELECT ($1).%I', col_name) INTO col_value USING NEW;
  IF col_value IS NULL THEN
    RETURN NEW;
  END IF;

  -- Read the column's current HMAC key from key_storage.
  SELECT ks.hmac_key INTO hmac_key
    FROM {schema}.encryption_metadata em
    JOIN {schema}.key_storage ks ON em.key_id = ks.id
   WHERE em.table_name = TG_TABLE_NAME AND em.column_name = col_name;

  IF hmac_key IS NULL THEN
    RAISE EXCEPTION 'No HMAC key is configured for %.%', TG_TABLE_NAME, col_name;
  END IF;

  IF length(col_value) < 65
     OR substring(col_value from 1 for 32) <> public.hmac(substring(col_value from 33), hmac_key, 'sha256'::text) THEN
    RAISE EXCEPTION 'Column %.% does not carry a valid HMAC tag (plaintext or tampered value)', TG_TABLE_NAME, col_name;
  END IF;

  RETURN NEW;
END;
$enforce$ LANGUAGE plpgsql;

COMMENT ON FUNCTION {schema}.{ENFORCE_FUNCTION_NAME}() IS '{ENFORCE_FUNCTION_VERSION}';"
    )
}

/// The trigger name for one enforced column: `{table}_{column}_encrypted`.
pub fn trigger_name(table: &str, column: &str) -> String {
    format!("{table}_{column}_encrypted")
}

/// The SQL that installs a `BEFORE INSERT OR UPDATE` trigger enforcing `column`
/// on `table`, calling the shared enforcement function with the column name.
///
/// Dropped first so re-running setup is idempotent. The table and column are
/// quoted as identifiers; the column is also passed to the function as a quoted
/// string literal.
pub fn create_column_trigger_sql(schema: &SchemaName, table: &str, column: &str) -> String {
    let schema = schema.quoted();
    let trigger = quote_ident(&trigger_name(table, column));
    let table_ident = quote_ident(table);
    let column_arg = quote_literal(column);
    format!(
        "DROP TRIGGER IF EXISTS {trigger} ON {table_ident};
CREATE TRIGGER {trigger}
BEFORE INSERT OR UPDATE ON {table_ident}
FOR EACH ROW EXECUTE FUNCTION {schema}.{ENFORCE_FUNCTION_NAME}({column_arg});"
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use rstest::rstest;

    fn schema() -> SchemaName {
        SchemaName::new("encrypt").unwrap()
    }

    #[test]
    fn enforcement_function_names_the_schema_and_function() {
        let sql = create_enforcement_function_sql(&schema());
        assert!(sql.contains("CREATE EXTENSION IF NOT EXISTS pgcrypto"));
        assert!(sql.contains("\"encrypt\".enforce_encrypted_column()"));
        // Both metadata tables are joined through the configured schema.
        assert!(sql.contains("\"encrypt\".encryption_metadata"));
        assert!(sql.contains("\"encrypt\".key_storage"));
    }

    #[test]
    fn enforcement_function_covers_the_key_id_and_marker() {
        let sql = create_enforcement_function_sql(&schema());
        // HMAC coverage starts at byte 33 (1-based), i.e. just past the 32-byte
        // tag, so the key id and marker are inside the verified region.
        assert!(sql.contains(
            "substring(col_value from 1 for 32) <> public.hmac(substring(col_value from 33), hmac_key"
        ));
    }

    #[test]
    fn enforcement_function_checks_only_the_current_key() {
        let sql = create_enforcement_function_sql(&schema());
        // The only HMAC key consulted is the column's current one; a value signed
        // with a previous key is rejected.
        assert!(sql.contains("JOIN \"encrypt\".key_storage ks ON em.key_id = ks.id"));
        assert!(!sql.contains("payload_key_id"));
        assert_eq!(sql.matches("public.hmac(").count(), 1);
    }

    #[test]
    fn enforcement_function_skips_unchanged_updates() {
        let sql = create_enforcement_function_sql(&schema());
        assert!(sql.contains("IF TG_OP = 'UPDATE' THEN"));
        assert!(sql.contains("IS NOT DISTINCT FROM ($2).%I"));
        assert!(sql.contains("USING NEW, OLD"));
    }

    #[test]
    fn enforcement_function_pins_search_path_and_qualifies_hmac() {
        let sql = create_enforcement_function_sql(&schema());
        assert!(sql.contains("CREATE EXTENSION IF NOT EXISTS pgcrypto WITH SCHEMA public"));
        assert!(sql.contains("SET search_path = pg_catalog, pg_temp"));
        assert!(!sql.contains(" hmac("));
    }

    #[test]
    fn enforcement_function_stamps_its_version() {
        let sql = create_enforcement_function_sql(&schema());
        assert!(sql.contains(&format!(
            "COMMENT ON FUNCTION \"encrypt\".enforce_encrypted_column() IS '{ENFORCE_FUNCTION_VERSION}'"
        )));
    }

    #[test]
    fn enforcement_function_accepts_null_and_rejects_untagged() {
        let sql = create_enforcement_function_sql(&schema());
        assert!(sql.contains("IF col_value IS NULL THEN\n    RETURN NEW;"));
        assert!(sql.contains("does not carry a valid HMAC tag"));
        // A column with no configured HMAC key is a hard error, not a pass.
        assert!(sql.contains("No HMAC key is configured"));
    }

    #[test]
    fn column_trigger_is_idempotent_and_before_insert_or_update() {
        let sql = create_column_trigger_sql(&schema(), "users", "ssn");
        assert!(sql.contains("DROP TRIGGER IF EXISTS \"users_ssn_encrypted\" ON \"users\""));
        assert!(sql.contains("CREATE TRIGGER \"users_ssn_encrypted\""));
        assert!(sql.contains("BEFORE INSERT OR UPDATE ON \"users\""));
        assert!(sql.contains("EXECUTE FUNCTION \"encrypt\".enforce_encrypted_column('ssn')"));
    }

    #[test]
    fn trigger_name_combines_table_and_column() {
        assert_eq!(trigger_name("users", "ssn"), "users_ssn_encrypted");
    }

    // A table or column name that needs quoting must not break the DDL.
    #[rstest]
    #[case::embedded_quote("od\"d", "\"od\"\"d\"")]
    #[case::plain("users", "\"users\"")]
    fn identifiers_are_quoted(#[case] input: &str, #[case] expected: &str) {
        assert_eq!(quote_ident(input), expected);
    }

    #[test]
    fn column_literal_escapes_single_quotes() {
        let sql = create_column_trigger_sql(&schema(), "t", "o'col");
        assert!(sql.contains("enforce_encrypted_column('o''col')"));
    }
}
