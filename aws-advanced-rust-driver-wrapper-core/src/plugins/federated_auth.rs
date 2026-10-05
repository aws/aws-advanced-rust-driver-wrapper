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

//! SAML federated authentication plugins.
//!
//! Each plugin has its own Cargo feature, off by default: `federated-auth` for the
//! `federatedAuth` plugin. Without it neither the plugin nor the HTTP and STS
//! dependencies it needs are compiled; the plugin code still resolves, and reports
//! which feature to enable.
//!
//! The shared layer below is gated on a plugin being enabled, not on the `_saml`
//! dependency bundle. Nothing in it is reachable without a plugin, so gating it on
//! `_saml` alone would make `--features _saml` a configuration in which every item
//! here is dead code — which `-Dwarnings` rejects, and which a feature-matrix check
//! (`cargo hack --each-feature`) would name. `_saml` exists only to carry the
//! dependencies the SAML plugins share.

/// Connection properties, compiled on every build — see the module docs for why.
pub mod properties;

#[cfg(feature = "federated-auth")]
pub(crate) mod base_saml_auth_plugin;

/// The plugin the SAML codes resolve to, and the Identity Provider it targets.
///
/// Re-exported here so there is exactly one public path to each, while the module
/// that defines them stays crate-private.
#[cfg(feature = "federated-auth")]
pub use base_saml_auth_plugin::{SamlAuthPlugin, SamlIdp};
#[cfg(feature = "federated-auth")]
pub(crate) mod credentials_provider_factory;
#[cfg(feature = "federated-auth")]
pub(crate) mod http_client_factory;
#[cfg(feature = "federated-auth")]
pub(crate) mod saml_utils;

#[cfg(feature = "federated-auth")]
pub(crate) mod adfs_credentials_provider_factory;
#[cfg(feature = "federated-auth")]
pub mod federated_auth_plugin;
