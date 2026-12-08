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

//! Connection properties owned by the SAML federated authentication plugins.

use crate::properties::WrapperProperty;

pub(crate) const DEFAULT_HTTP_TIMEOUT_MILLIS: &str = "60000";
#[cfg(any(feature = "federated-auth", feature = "okta"))]
pub(crate) const DEFAULT_HTTP_TIMEOUT_MS: u64 = 60_000;

pub const IDP_ENDPOINT: WrapperProperty = WrapperProperty::new(
    "idp_endpoint",
    None,
    "The hosting URL of the Identity Provider",
);

pub const IDP_USERNAME: WrapperProperty =
    WrapperProperty::new("idp_username", None, "The federated user name");

pub const IDP_PASSWORD: WrapperProperty =
    WrapperProperty::new("idp_password", None, "The federated user password");

pub const IAM_ROLE_ARN: WrapperProperty = WrapperProperty::new(
    "iam_role_arn",
    None,
    "The ARN of the IAM Role that is to be assumed",
);

pub const IAM_IDP_ARN: WrapperProperty =
    WrapperProperty::new("iam_idp_arn", None, "The ARN of the Identity Provider");

pub const IAM_TOKEN_EXPIRATION: WrapperProperty = WrapperProperty::new(
    "iam_token_expiration",
    Some("870"),
    "IAM token cache expiration in seconds, capped at 86400",
);

pub const DB_USER: WrapperProperty = WrapperProperty::new(
    "db_user",
    None,
    "The database user used to access the database",
);

pub const HTTP_CLIENT_SOCKET_TIMEOUT: WrapperProperty = WrapperProperty::new(
    "http_client_socket_timeout",
    Some(DEFAULT_HTTP_TIMEOUT_MILLIS),
    "Per-read timeout in milliseconds for requests to the Identity Provider, capped at \
     600000, defaulting to 60000 if not a positive number. Also bounds the whole \
     request, at five times its value",
);

pub const HTTP_CLIENT_CONNECT_TIMEOUT: WrapperProperty = WrapperProperty::new(
    "http_client_connect_timeout",
    Some(DEFAULT_HTTP_TIMEOUT_MILLIS),
    "Connect timeout in milliseconds for requests to the Identity Provider, capped at \
     600000, defaulting to 60000 if not a positive number",
);

pub const SSL_INSECURE: WrapperProperty = WrapperProperty::with_choices(
    "ssl_insecure",
    Some("false"),
    "Whether to skip verification of the Identity Provider's certificate",
    &["true", "false"],
);

pub const IDP_REQUIRE_HTTPS: WrapperProperty = WrapperProperty::with_choices(
    "idp_require_https",
    Some("true"),
    "Whether requests to the Identity Provider must use HTTPS. Set to false only to \
     reach an Identity Provider that serves plain HTTP, not recommended in an prod environment.",
    &["true", "false"],
);

pub const IDP_ALLOWED_REDIRECT_HOSTS: WrapperProperty = WrapperProperty::new(
    "idp_allowed_redirect_hosts",
    None,
    "Comma separated list of additional hosts a redirect from the Identity Provider may \
     target. Matched exactly; wildcards are rejected",
);

pub const IDP_PORT: WrapperProperty = WrapperProperty::new(
    "idp_port",
    Some("443"),
    "The hosting port of the Identity Provider",
);

pub const RELAYING_PARTY_ID: WrapperProperty = WrapperProperty::new(
    "rp_identifier",
    Some("urn:amazon:webservices"),
    "The relying party identifier",
);

pub const APP_ID: WrapperProperty = WrapperProperty::new(
    "app_id",
    None,
    "The ID of the AWS application configured on Okta",
);
