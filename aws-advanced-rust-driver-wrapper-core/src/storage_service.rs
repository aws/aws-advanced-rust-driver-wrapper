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

//! Storage service trait — typed key-value cache with TTL.
//!
//! Shared across all connections to the same cluster. Used for topology caching,
//! host availability status, allowed/blocked hosts, etc.
//!
//! Full implementation in TICKET-018.

use std::any::Any;
use std::time::Duration;

/// Typed key-value cache with TTL, shared across connections.
///
/// In Java this is `StorageService` — a global cache keyed by `StorageKey<T>`.
/// Stores topology snapshots, host availability, and other data that should
/// persist across connection lifetimes.
pub trait StorageService: Send + Sync {
    /// Store a value with a TTL. The value is erased to `Box<dyn Any + Send + Sync>`
    /// so the trait remains object-safe.
    fn put(&self, key: &str, value: Box<dyn Any + Send + Sync>, ttl: Duration);

    /// Retrieve a value by key. Returns `None` if missing or expired.
    fn get(&self, key: &str) -> Option<Box<dyn Any + Send + Sync>>;

    /// Remove a value by key.
    fn remove(&self, key: &str);

    /// Check if a key exists and is not expired.
    fn contains(&self, key: &str) -> bool;
}
