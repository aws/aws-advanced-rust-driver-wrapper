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

/// The call-time facts a [`SwitchGate`] consults.
///
/// A small value type (rather than the full `PipelineContext`) so the gate stays
/// non-generic and trivially testable. New fields are added as gates need them.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SwitchContext {
    /// Whether the current connection is inside an active transaction.
    pub in_transaction: bool,
    /// Whether autocommit is currently off.
    ///
    // TODO(deferred): not populated yet — needs session-state autocommit tracking.
    // `TransactionAwareGate` reads it only when `pin_on_autocommit_off` is set.
    pub autocommit_off: bool,
}

/// Internal contract every switch-gate variant implements. Not part of the public API:
/// the enum [`SwitchGateSeam`] is the dispatch surface (mirrors the private `Strategy`
/// trait behind `HostSelector`).
pub(crate) trait SwitchGate {
    /// Whether a switch to `desired` is currently permitted, given the call-time state.
    fn can_switch(&self, desired: TargetRole, cx: SwitchContext) -> bool;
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
    pub fn can_switch(&self, desired: TargetRole, cx: SwitchContext) -> bool {
        match self {
            Self::TransactionAware(s) => s.can_switch(desired, cx),
        }
    }
}

/// Blocks switching while a transaction is active.
///
/// Mirrors the JDBC `TransactionAwareGate`: a switch is always refused while a
/// transaction is open (JDBC's `isInTransaction()` pin — unconditional, no flag), so an
/// in-progress transaction is never stranded on the connection being switched away from.
/// `pin_on_autocommit_off` additionally refuses a switch to a reader while autocommit is
/// off (a switch to the writer is still allowed); it is opt-in
/// because it depends on session-state tracking that is not wired yet.
//
// TODO(bound-statement rerouting): JDBC's gate also consults `honorKeepHint` to decide
// whether an explicit `Keep` decision pins to the current connection. We don't carry that
// flag yet because the engine's `perform_switch` short-circuits `TargetRole::Keep` (and
// `NoDecision`) *before* the gate is consulted, so the gate never sees `Keep`. When
// bound-statement rerouting lands (a re-executed bound statement overriding a prior
// `Keep`), move the `Keep` handling out of that step-1 bail and into `can_switch` as
// `honorKeepHint`: `Keep` + honor → veto; `Keep` + !honor → fall through to role routing.
// Leave the `NoDecision` precondition bail in the engine — it is "no target", not a gate
// policy.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TransactionAwareGate {
    pin_on_autocommit_off: bool,
}

impl TransactionAwareGate {
    pub fn new(pin_on_autocommit_off: bool) -> Self {
        Self {
            pin_on_autocommit_off,
        }
    }
}

impl SwitchGate for TransactionAwareGate {
    fn can_switch(&self, desired: TargetRole, cx: SwitchContext) -> bool {
        // Always refuse the switch while a transaction is active, so it is never stranded
        // on the connection being switched away from (JDBC pins unconditionally here).
        if cx.in_transaction {
            return false;
        }
        // Autocommit-off pinning is opt-in and never blocks a switch to the writer: a
        // write issued with autocommit off must still reach the writer, otherwise it runs
        // on a read-only reader and fails (e.g. MySQL error 1290 on a `--super-read-only`
        // reader). It depends on session-state
        // tracking that is not wired yet; `cx.autocommit_off` is always false today, so
        // this is a no-op until that lands.
        if self.pin_on_autocommit_off && cx.autocommit_off && desired != TargetRole::Writer {
            return false;
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn gate() -> TransactionAwareGate {
        // The `auto` assembly turns the autocommit-off pin on; the in-transaction pin is
        // unconditional and needs no flag.
        TransactionAwareGate::new(true)
    }

    #[test]
    fn allows_switch_outside_a_transaction() {
        let cx = SwitchContext::default();
        assert!(gate().can_switch(TargetRole::Reader, cx));
        assert!(gate().can_switch(TargetRole::Writer, cx));
    }

    #[test]
    fn blocks_switch_while_in_a_transaction() {
        let cx = SwitchContext {
            in_transaction: true,
            ..SwitchContext::default()
        };
        assert!(!gate().can_switch(TargetRole::Reader, cx));
        assert!(!gate().can_switch(TargetRole::Writer, cx));
    }

    #[test]
    fn in_transaction_pin_is_unconditional_regardless_of_autocommit_flag() {
        // The in-transaction pin does not depend on `pin_on_autocommit_off`: even with
        // that flag off, an active transaction still blocks the switch.
        let no_autocommit_pin = TransactionAwareGate::new(false);
        let cx = SwitchContext {
            in_transaction: true,
            ..SwitchContext::default()
        };
        assert!(!no_autocommit_pin.can_switch(TargetRole::Reader, cx));
        assert!(!no_autocommit_pin.can_switch(TargetRole::Writer, cx));
    }

    #[test]
    fn autocommit_off_pin_blocks_switch_to_a_reader() {
        let cx = SwitchContext {
            autocommit_off: true,
            ..SwitchContext::default()
        };
        assert!(!gate().can_switch(TargetRole::Reader, cx));
    }

    #[test]
    fn autocommit_off_pin_does_not_block_switch_to_the_writer() {
        let cx = SwitchContext {
            autocommit_off: true,
            ..SwitchContext::default()
        };
        assert!(gate().can_switch(TargetRole::Writer, cx));
    }

    #[test]
    fn autocommit_off_is_ignored_when_the_pin_is_disabled() {
        let no_autocommit_pin = TransactionAwareGate::new(false);
        let cx = SwitchContext {
            autocommit_off: true,
            ..SwitchContext::default()
        };
        assert!(no_autocommit_pin.can_switch(TargetRole::Reader, cx));
        assert!(no_autocommit_pin.can_switch(TargetRole::Writer, cx));
    }
}
