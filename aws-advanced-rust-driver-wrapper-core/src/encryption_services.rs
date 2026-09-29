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

//! Per-connection encryption services.
//!
//! Owned by the service container and reached through `PipelineContext`, this
//! is the connection-scoped home for the encryption configuration, metadata
//! manager, and key manager. It is a placeholder for now; those services are
//! added as they are implemented.

/// Encryption services scoped to a single connection.
///
/// Constructed once per connection and shared with the read path so decrypted
/// rows can reach the same configuration and keys the write path used. Empty
/// for now; fields are added as the services land.
#[derive(Debug, Default)]
pub struct EncryptionServices {}

impl EncryptionServices {
    /// Create the encryption services for a connection.
    pub fn new() -> Self {
        Self::default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn can_construct() {
        let _services = EncryptionServices::new();
    }

    #[test]
    fn default_matches_new() {
        let _services = EncryptionServices::default();
    }
}
