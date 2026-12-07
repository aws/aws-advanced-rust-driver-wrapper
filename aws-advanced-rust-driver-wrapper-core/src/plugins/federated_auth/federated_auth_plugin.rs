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

//! Configuration for the `federated_auth` plugin code: ADFS.
//!
//! The plugin itself is [`crate::plugins::federated_auth::SamlAuthPlugin`], shared
//! with the `okta` code; this module holds the plugin code, the properties only ADFS
//! reads, and re-exports of the properties both share.

pub use crate::plugins::federated_auth::properties::{IDP_PORT, RELAYING_PARTY_ID};

pub const PLUGIN_CODE: &str =
    crate::plugins::connection_plugin::ConnectionPlugin::FEDERATED_AUTH_CODE;

pub use crate::plugins::federated_auth::base_saml_auth_plugin::{
    DB_USER, HTTP_CLIENT_CONNECT_TIMEOUT, HTTP_CLIENT_SOCKET_TIMEOUT, IAM_IDP_ARN, IAM_ROLE_ARN,
    IAM_TOKEN_EXPIRATION, IDP_ALLOWED_REDIRECT_HOSTS, IDP_ENDPOINT, IDP_PASSWORD,
    IDP_REQUIRE_HTTPS, IDP_USERNAME, SSL_INSECURE,
};
pub use crate::plugins::iam::iam_auth_plugin::{IAM_DEFAULT_PORT, IAM_HOST, IAM_REGION};

#[cfg(test)]
mod tests {
    use super::*;
    use crate::properties::Properties;
    use rstest::*;

    #[rstest]
    fn idp_port_defaults_to_443() {
        assert_eq!(IDP_PORT.get_string(&Properties::new()), Some("443"));
    }

    #[rstest]
    fn relaying_party_id_has_the_aws_default() {
        assert_eq!(
            RELAYING_PARTY_ID.get_string(&Properties::new()),
            Some("urn:amazon:webservices")
        );
    }

    #[rstest]
    fn token_expiration_defaults_to_870_seconds() {
        assert_eq!(IAM_TOKEN_EXPIRATION.get_i64(&Properties::new()), Some(870));
    }
}
