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

//! Pool-neutral guard trait for a checked-out connection.
//!
//! `PooledConn<C>` is the neutral guard that a driver wrapper's pooled variant holds.
//! It exposes mutable access to the underlying connection `C` via `inner_mut()`.
//! Returning the connection to its pool on drop is provided by the concrete adapter,
//! which lives in a pool-library crate; this trait names no pool library.

use crate::client_wrapper::AbandonSignal;

/// Neutral guard over a checked-out connection of type `C`.
///
/// The pooled wrapper variant holds a `Box<dyn PooledConn<C>>` and reaches the
/// underlying connection through `inner_mut()`. The concrete adapter that implements
/// this trait supplies return-to-pool behavior in its own `Drop`.
pub trait PooledConn<C>: Send {
    /// Mutable reference to the checked-out connection.
    fn inner_mut(&mut self) -> &mut C;

    /// Signal that, once set, makes the guard discard the connection on drop
    /// instead of returning it to the pool. `None` when the guard cannot discard.
    fn abandon_signal(&self) -> Option<AbandonSignal> {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::PooledConn;

    // Compile-time guard: `PooledConn<C>` must stay object-safe (dyn-compatible),
    // since the driver wrapper holds it as `Box<dyn PooledConn<C>>`. Adding a
    // generic method or a by-value `self` method would break this and fail to
    // compile. The trait's real behavior is exercised against the concrete
    // adapters and pool in the `aws-advanced-rust-wrapper-deadpool-internal-pooling` crate.
    #[test]
    fn pooled_conn_is_object_safe() {
        fn _assert_dyn_compatible(_: &dyn PooledConn<()>) {}
    }
}
