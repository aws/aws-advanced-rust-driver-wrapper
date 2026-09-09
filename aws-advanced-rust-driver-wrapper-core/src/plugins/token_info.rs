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

//! Cached authentication token value shared across plugins.

use jiff::Timestamp;
use std::fmt;

/// A cached authentication token.
///
/// Stored in the `StorageService` token cache and reused across connections
/// until it expires, to avoid re-generating a token on every connection.
/// Shared by authentication plugins (e.g. IAM) that cache short-lived tokens.
#[derive(Clone)]
pub struct TokenInfo {
    token: String,
    expiration: Timestamp,
}

impl fmt::Debug for TokenInfo {
    /// Redacts the token value so it is never leaked through `Debug`
    /// formatting (e.g. diagnostic snapshots, logs, telemetry).
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TokenInfo")
            .field("token", &"<redacted>")
            .field("expiration", &self.expiration)
            .finish()
    }
}

impl TokenInfo {
    /// Create a new `TokenInfo` wrapping the given token string and its
    /// expiration timestamp.
    pub fn new(token: impl Into<String>, expiration: Timestamp) -> Self {
        Self {
            token: token.into(),
            expiration,
        }
    }

    /// The cached token string.
    pub fn token(&self) -> &str {
        &self.token
    }

    /// The timestamp at which the token expires.
    pub fn expiration(&self) -> Timestamp {
        self.expiration
    }

    /// Returns `true` if the current time has passed the token's expiration.
    pub fn is_expired(&self) -> bool {
        Timestamp::now() > self.expiration
    }
}
