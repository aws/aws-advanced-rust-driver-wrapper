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

//! Storage module — typed key-value cache with TTL and lifecycle hooks.
//!
//! Shared across all connections to the same cluster. Used for topology caching,
//! host availability status, allowed/blocked hosts, custom endpoint info, etc.

pub(crate) mod cache_item;
pub mod cache_map;
pub mod sliding_expiration_cache;
pub mod storage_service;

pub use cache_map::CacheMap;
pub use sliding_expiration_cache::SlidingExpirationCache;
pub use storage_service::StateSnapshot;
pub use storage_service::StorageService;
