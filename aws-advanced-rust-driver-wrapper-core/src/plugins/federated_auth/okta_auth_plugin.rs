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

//! Configuration for the `okta` plugin code.
//!
//! The plugin itself is [`crate::plugins::federated_auth::SamlAuthPlugin`], shared
//! with the `federated_auth` code; this module holds the plugin code, the property
//! only Okta reads, and re-exports of the properties both share.

pub use crate::plugins::federated_auth::properties::APP_ID;

pub const PLUGIN_CODE: &str = crate::plugins::connection_plugin::ConnectionPlugin::OKTA_CODE;

pub use crate::plugins::federated_auth::base_saml_auth_plugin::{
    DB_USER, HTTP_CLIENT_CONNECT_TIMEOUT, HTTP_CLIENT_SOCKET_TIMEOUT, IAM_IDP_ARN, IAM_ROLE_ARN,
    IAM_TOKEN_EXPIRATION, IDP_ALLOWED_REDIRECT_HOSTS, IDP_ENDPOINT, IDP_PASSWORD, IDP_USERNAME,
    SSL_INSECURE,
};
pub use crate::plugins::iam::iam_auth_plugin::{IAM_DEFAULT_PORT, IAM_HOST, IAM_REGION};

#[cfg(test)]
mod tests {
    use super::*;
    use crate::properties::Properties;
    use rstest::*;

    #[rstest]
    fn app_id_has_no_default() {
        assert_eq!(APP_ID.get_string(&Properties::new()), None);
    }

    /// Both plugins expose the same names for the properties they share.
    #[cfg(feature = "federated-auth")]
    #[rstest]
    fn shared_properties_match_the_federated_auth_plugin() {
        use crate::plugins::federated_auth::federated_auth_plugin as federated;
        assert_eq!(DB_USER.name, federated::DB_USER.name);
        assert_eq!(IDP_ENDPOINT.name, federated::IDP_ENDPOINT.name);
        assert_eq!(IDP_USERNAME.name, federated::IDP_USERNAME.name);
        assert_eq!(IDP_PASSWORD.name, federated::IDP_PASSWORD.name);
        assert_eq!(IAM_ROLE_ARN.name, federated::IAM_ROLE_ARN.name);
        assert_eq!(IAM_IDP_ARN.name, federated::IAM_IDP_ARN.name);
        assert_eq!(
            IAM_TOKEN_EXPIRATION.name,
            federated::IAM_TOKEN_EXPIRATION.name
        );
    }
}
