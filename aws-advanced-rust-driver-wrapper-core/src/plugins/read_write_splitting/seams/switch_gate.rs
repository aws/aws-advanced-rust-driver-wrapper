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

/// Internal contract every switch-gate variant implements. Not part of the public API:
/// the enum [`SwitchGateSeam`] is the dispatch surface (mirrors the private `Strategy`
/// trait behind `HostSelector`).
pub(crate) trait SwitchGate {
    /// Whether a switch to `desired` is currently permitted.
    ///
    // TODO(Stage 5): wire the real transaction-aware check via
    // `PluginService::is_in_transaction` (and, once session state exists, the
    // autocommit-off case). This likely needs the call-time context passed in.
    fn can_switch(&self, desired: TargetRole) -> bool;
}

/// Enum-dispatched switch gate.
///
/// Enum dispatch (rather than `Box<dyn SwitchGate>`) matches the house pattern used by
/// `HostSelector` and `ConnectionPlugin`. Dispatch is via inherent methods; the trait is
/// only an internal contract the variants satisfy.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SwitchGateSeam {
    TransactionAware(TransactionAwareGate),
}

impl SwitchGateSeam {
    /// Whether a switch to `desired` is currently permitted.
    pub fn can_switch(&self, desired: TargetRole) -> bool {
        match self {
            Self::TransactionAware(s) => s.can_switch(desired),
        }
    }
}

/// Blocks switching while a transaction is active.
///
/// The two flags mirror the JDBC `TransactionAwareGate` variants used by the SQL-routed
/// plugins (autocommit-off and in-transaction handling); they are stored now and read by
/// the real `can_switch` check added in Stage 5.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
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
        // TODO(Stage 5): refuse to switch while a transaction is active (and, per the
        // two flags, while autocommit is off), so a switch never strands a transaction
        // on the old connection. Returns `true` unconditionally until then.
        true
    }
}
