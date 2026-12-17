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

//! Audit logging for per-column encrypt and decrypt operations.
//!
//! When enabled, each operation emits a single structured `key=value` line
//! carrying only metadata: the operation, the caller-supplied `table.column`
//! identifier, the algorithm name, the integer key id, and a timestamp. A value
//! or key byte is never part of the line. When disabled, nothing is recorded.

use jiff::Timestamp;

use crate::plugins::kms_encryption::type_marker::EncryptionAlgorithm;

/// The operation an audit line records.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuditOp {
    /// A value was encrypted before being written.
    Encrypt,
    /// A stored value was decrypted after being read.
    Decrypt,
}

impl AuditOp {
    /// The uppercase name used in the audit line.
    fn as_str(self) -> &'static str {
        match self {
            AuditOp::Encrypt => "ENCRYPT",
            AuditOp::Decrypt => "DECRYPT",
        }
    }
}

/// Records encrypt/decrypt operations as structured log lines when enabled.
pub struct AuditLogger {
    enabled: bool,
}

impl AuditLogger {
    /// Creates a logger that records only when `enabled`.
    pub fn new(enabled: bool) -> Self {
        Self { enabled }
    }

    /// Whether this logger records operations.
    pub fn enabled(&self) -> bool {
        self.enabled
    }

    /// Records one operation. When disabled this returns immediately. The
    /// recorded line carries only the operation, the caller-supplied
    /// `column_identifier` (`"table.column"` text, never a value), the algorithm
    /// metadata name, the integer key id, and the current timestamp.
    pub fn record(
        &self,
        op: AuditOp,
        column_identifier: &str,
        algorithm: EncryptionAlgorithm,
        key_id: i32,
    ) {
        if !self.enabled {
            return;
        }
        let line = format_record(op, column_identifier, algorithm, key_id, Timestamp::now());
        log::info!("{line}");
    }
}

/// Formats one audit line. Pure and clock-injected so its content is unit-tested
/// without a logging backend.
fn format_record(
    op: AuditOp,
    column_identifier: &str,
    algorithm: EncryptionAlgorithm,
    key_id: i32,
    timestamp: Timestamp,
) -> String {
    format!(
        "AUDIT operation={} column={} algorithm={} key_id={} timestamp={}",
        op.as_str(),
        column_identifier,
        algorithm.as_metadata_str(),
        key_id,
        timestamp
    )
}

#[cfg(all(test, feature = "kms"))]
mod tests {
    use super::*;

    /// A sentinel standing in for a value or key byte. No audit line may contain
    /// it, since the line records only metadata.
    const SECRET_SENTINEL: &str = "SECRET";

    #[test]
    fn disabled_logger_reports_disabled() {
        let logger = AuditLogger::new(false);
        assert!(!logger.enabled());
    }

    #[test]
    fn enabled_logger_reports_enabled() {
        let logger = AuditLogger::new(true);
        assert!(logger.enabled());
    }

    #[test]
    fn disabled_record_is_a_no_op() {
        // A disabled logger emits nothing; `record` returns without touching the
        // logging backend. There is no state to observe, so this exercises the
        // early-return path and asserts it does not panic.
        let logger = AuditLogger::new(false);
        logger.record(
            AuditOp::Encrypt,
            "users.ssn",
            EncryptionAlgorithm::Aes256Gcm,
            7,
        );
    }

    #[test]
    fn formatted_line_contains_all_metadata_fields() {
        let ts: Timestamp = "2024-01-02T03:04:05Z".parse().unwrap();
        let line = format_record(
            AuditOp::Encrypt,
            "users.ssn",
            EncryptionAlgorithm::Aes256Gcm,
            42,
            ts,
        );
        assert!(line.contains("operation=ENCRYPT"));
        assert!(line.contains("column=users.ssn"));
        assert!(line.contains("algorithm=AES-256-GCM"));
        assert!(line.contains("key_id=42"));
        assert!(line.contains("timestamp=2024-01-02T03:04:05Z"));
    }

    #[test]
    fn formatted_line_renders_decrypt_op() {
        let ts: Timestamp = "2024-01-02T03:04:05Z".parse().unwrap();
        let line = format_record(
            AuditOp::Decrypt,
            "accounts.balance",
            EncryptionAlgorithm::Aes128Gcm,
            9,
            ts,
        );
        assert!(line.contains("operation=DECRYPT"));
        assert!(line.contains("algorithm=AES-128-GCM"));
    }

    #[test]
    fn formatted_line_carries_no_value_bytes() {
        let ts: Timestamp = "2024-01-02T03:04:05Z".parse().unwrap();
        let line = format_record(
            AuditOp::Encrypt,
            "users.ssn",
            EncryptionAlgorithm::Aes256Gcm,
            1,
            ts,
        );
        assert!(
            !line.contains(SECRET_SENTINEL),
            "audit line leaked value/key content: {line}"
        );
    }
}
