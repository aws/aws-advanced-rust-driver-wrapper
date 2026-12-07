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

//! Connection properties owned by the IAM authentication plugin.
//!
//! **Compiled on every build**, even without the `iam` feature, mirroring
//! [`crate::plugins::federated_auth::properties`] and for the same reason: a
//! `WrapperProperty` is a `const` with no dependency on the AWS SDK crates, while
//! [`crate::property_definition::ALL_WRAPPER_PROPERTIES`] must be unconditional so
//! these names are stripped from the target driver's connection string on every
//! build.
//!
//! A build without `iam` can still be handed `iam_region` or `iam_host` (from a config
//! template, or a connection string carried over from a deployment that had the
//! feature on), and forwarding them is worse than ignoring them: the libpq
//! `key=value` form rejects an unknown key outright, so the connection fails, and
//! sqlx-postgres logs one at `WARN` with its value.
//!
//! `iam_auth_plugin` re-exports these, so `iam_auth_plugin::IAM_HOST` still resolves.

use crate::properties::WrapperProperty;

/// Overrides the host that is used to generate the IAM token.
pub const IAM_HOST: WrapperProperty = WrapperProperty::new(
    "iam_host",
    None,
    "Overrides the host that is used to generate the IAM token",
);

/// Overrides the port used for IAM token generation.
pub const IAM_DEFAULT_PORT: WrapperProperty = WrapperProperty::new(
    "iam_default_port",
    None,
    "Overrides the port used for IAM token generation. When set, it takes precedence over \
     the connection port; otherwise the connection port, then the dialect default, is used",
);

/// Overrides the AWS region used for IAM token generation.
/// If not set, the region is extracted from the RDS hostname.
pub const IAM_REGION: WrapperProperty = WrapperProperty::new(
    "iam_region",
    None,
    "Overrides the AWS region used for IAM token generation",
);

/// IAM token cache expiration in seconds.
/// Tokens are cached for this duration to avoid re-signing on every connection.
/// Default: 870 seconds (14.5 minutes), leaving a 30-second buffer before the
/// token's hard 15-minute expiry.
pub const IAM_EXPIRATION: WrapperProperty = WrapperProperty::new(
    "iam_expiration",
    Some("870"),
    "IAM token cache expiration in seconds, capped at 86400",
);

/// The property name on which to set the generated token.
/// Default: "password". Change this if your driver uses a different property name
/// for the connection password.
pub const IAM_ACCESS_TOKEN_PROPERTY_NAME: WrapperProperty = WrapperProperty::new(
    "iam_access_token_property_name",
    Some("password"),
    "The property name to set the token on (default: password)",
);
