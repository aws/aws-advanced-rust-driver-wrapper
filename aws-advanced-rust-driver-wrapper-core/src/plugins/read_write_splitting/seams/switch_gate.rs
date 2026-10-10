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

//! Switch gate seam — decides whether a connection switch is allowed right now.
//!
//! The `auto` and `simple` variants both use [`TransactionAwareGate`], which refuses
//! to switch while a transaction is active (switching mid-transaction would strand the
//! transaction on the old connection).

use super::routing_signal::TargetRole;

/// Decides whether the engine may switch to the desired role at this moment.
pub trait SwitchGate: Send + Sync {
    /// Whether a switch to `desired` is currently permitted.
    ///
    /// Stage 1 is a stub (always allows); Stage 5 wires the real transaction check via
    /// `PluginService::is_in_transaction`.
    fn can_switch(&self, desired: TargetRole) -> bool;
}

/// Blocks switching while a transaction is active.
///
/// The two flags mirror the JDBC `TransactionAwareGate` variants used by the SQL-routed
/// plugins (autocommit-off and in-transaction handling); they are stored now and read by
/// the real `can_switch` check added in Stage 5.
#[derive(Debug, Default)]
#[allow(dead_code)] // Fields are read by the Stage 5 transaction-aware switch check.
pub struct TransactionAwareGate {
    pin_on_autocommit_off: bool,
    pin_on_open_transaction: bool,
}

impl TransactionAwareGate {
    pub fn new(pin_on_autocommit_off: bool, pin_on_open_transaction: bool) -> Self {
        Self {
            pin_on_autocommit_off,
            pin_on_open_transaction,
        }
    }
}

impl SwitchGate for TransactionAwareGate {
    fn can_switch(&self, _desired: TargetRole) -> bool {
        // Stage 5 implements the transaction-aware check.
        true
    }
}
