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

use std::collections::HashSet;
use async_trait::async_trait;
use crate::{db_method, WrapperProperty};
use crate::plugins::connection_plugin_trait::ConnectionPlugin;

pub const IAM_DEFAULT_PORT: WrapperProperty = WrapperProperty::new(
    "iamDefaultPort",
    None,
    "Overrides the default port for IAM token generation when port is not provided",
);

pub const IAM_REGION: WrapperProperty = WrapperProperty::new(
    "iamRegion",
    None,
    "Overrides the AWS region used for IAM token generation",
);

pub const IAM_EXPIRATION: WrapperProperty = WrapperProperty::new(
    "iamExpiration",
    Some("870"),
    "IAM token cache expiration in seconds",
);

pub const IAM_TOKEN_EXPIRATION: WrapperProperty = WrapperProperty::new(
    "iamTokenExpiration",
    Some("900"),
    "IAM auth token expiration in seconds (passed to RDS signer)",
);

pub const IAM_ACCESS_TOKEN_PROPERTY_NAME: WrapperProperty = WrapperProperty::new(
    "iamAccessTokenPropertyName",
    Some("password"),
    "The  property name to set the token on (default: password)",
);

#[derive(Debug, PartialEq, Eq)]
pub struct IamAuthPlugin {
    subscribed_methods: HashSet<&'static str>,
}

#[async_trait]
impl ConnectionPlugin for IamAuthPlugin {
    fn subscribed_methods(&self) -> &HashSet<&'static str> {
        &self.subscribed_methods
    }
}

impl Default for IamAuthPlugin {
    fn default() -> Self {
        Self::new()
    }
}

impl IamAuthPlugin {
    pub fn new() -> Self {
        Self {
            subscribed_methods: HashSet::from([db_method::ALL]),
        }
    }
}