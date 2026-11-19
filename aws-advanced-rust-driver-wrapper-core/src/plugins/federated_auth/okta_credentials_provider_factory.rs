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

//! Obtains a SAML assertion from Okta.

use std::sync::LazyLock;

use async_trait::async_trait;
use aws_credential_types::provider::SharedCredentialsProvider;
use regex::Regex;
use reqwest::Client;
use reqwest::header::{ACCEPT, CONTENT_TYPE};

use crate::errors::plugin_error::PluginError;
use crate::plugins::federated_auth::base_saml_auth_plugin::{
    IDP_ALLOWED_REDIRECT_HOSTS, IDP_ENDPOINT, IDP_PASSWORD, IDP_REQUIRE_HTTPS, IDP_USERNAME,
    SSL_INSECURE, http_timeouts,
};
use crate::plugins::federated_auth::credentials_provider_factory::{
    CredentialsProviderFactory, get_aws_credentials_provider_from_saml_assertion,
};
use crate::plugins::federated_auth::http_client_factory::{
    ResponseSummary, get_http_client, send_and_read,
};
use crate::plugins::federated_auth::okta_auth_plugin::{self, APP_ID};
use crate::plugins::federated_auth::saml_utils;
use crate::properties::Properties;

const OKTA_AWS_APP_NAME: &str = "amazon_aws";
const ONE_TIME_TOKEN: &str = "onetimetoken";

static INPUT_TAG_PATTERN: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?s)<input(.+?)/?>").unwrap());
static NAME_ATTRIBUTE_PATTERN: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r#"name\s*=\s*"(.*?)""#).unwrap());
static VALUE_ATTRIBUTE_PATTERN: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r#"(?s)value\s*=\s*"(.*?)""#).unwrap());

#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct OktaCredentialsProviderFactory;

#[async_trait]
impl CredentialsProviderFactory for OktaCredentialsProviderFactory {
    async fn get_aws_credentials_provider(
        &self,
        region: Option<&str>,
        props: &Properties,
    ) -> Result<SharedCredentialsProvider, PluginError> {
        let assertion = self.get_saml_assertion(props).await?;
        get_aws_credentials_provider_from_saml_assertion(&assertion, region, props).await
    }

    fn cache_key_segments<'a>(&self, props: &'a Properties) -> Vec<Option<&'a str>> {
        vec![APP_ID.get_string(props)]
    }
}

impl OktaCredentialsProviderFactory {
    async fn get_saml_assertion(&self, props: &Properties) -> Result<String, PluginError> {
        // Checked before the credentials are sent to Okta.
        if APP_ID.get_string(props).is_none_or(str::is_empty) {
            return Err(PluginError::configuration(format!(
                "The '{}' property is required by the {} plugin.",
                APP_ID.name,
                okta_auth_plugin::PLUGIN_CODE
            )));
        }
        let idp_host = saml_utils::idp_host(IDP_ENDPOINT.get_string(props))?;

        let require_https = IDP_REQUIRE_HTTPS.get_bool(props);
        let session_token = self
            .get_session_token(props, &idp_host, require_https)
            .await
            .inspect_err(|e| {
                log::error!("[OktaCredentialsProviderFactory] Failed to get the session token: {e}")
            })?;
        let saml_url = saml_url(props);
        // Validated before the token is appended, so the token cannot reach the
        // invalid-URL message.
        saml_utils::validate_url(&saml_url, &idp_host, require_https)?;

        // A second client, so the session cookies set by the authn call are not
        // replayed on this request.
        let client = self.build_client(props, &idp_host, require_https)?;
        let (status, body, summary) = send_and_read(
            "Okta SAML Assertion request failed",
            client
                .get(&saml_url)
                .query(&[(ONE_TIME_TOKEN, session_token.as_str())]),
        )
        .await
        .inspect_err(|e| {
            log::error!("[OktaCredentialsProviderFactory] Failed to get SAML Assertion: {e}")
        })?;

        if !status.is_success() {
            // This request URL carried the one-time token, and error pages echo
            // the request URI, so the body is described rather than quoted.
            let error = PluginError::configuration(saml_request_failed(&summary));
            log::error!("[OktaCredentialsProviderFactory] Failed to get SAML Assertion: {error}");
            return Err(error);
        }

        extract_saml_response(&body).inspect_err(|e| {
            log::error!("[OktaCredentialsProviderFactory] Failed to get SAML Assertion: {e}")
        })
    }

    /// Fetch the single-use session token Okta issues for the SAML request.
    async fn get_session_token(
        &self,
        props: &Properties,
        idp_host: &str,
        require_https: bool,
    ) -> Result<String, PluginError> {
        let endpoint = format!(
            "{}/api/v1/authn",
            saml_utils::idp_base_url(
                IDP_ENDPOINT.get_string(props).unwrap_or_default(),
                require_https
            )
        );
        saml_utils::validate_url(&endpoint, idp_host, require_https)?;

        let body = serde_json::json!({
            "username": IDP_USERNAME.get_string(props).unwrap_or_default(),
            "password": IDP_PASSWORD.get_string(props).unwrap_or_default(),
        });

        let client = self.build_client(props, idp_host, require_https)?;
        let (status, body, summary) = send_and_read(
            "Okta session token request failed",
            client
                .post(&endpoint)
                .header(ACCEPT, "application/json")
                .header(CONTENT_TYPE, "application/json")
                .json(&body),
        )
        .await?;

        if !status.is_success() {
            return Err(PluginError::configuration(session_token_request_failed(
                &summary,
            )));
        }

        extract_session_token(&body)
    }

    fn build_client(
        &self,
        props: &Properties,
        idp_host: &str,
        require_https: bool,
    ) -> Result<Client, PluginError> {
        let (socket_timeout_ms, connect_timeout_ms) =
            http_timeouts(okta_auth_plugin::PLUGIN_CODE, props);
        get_http_client(
            okta_auth_plugin::PLUGIN_CODE,
            socket_timeout_ms,
            connect_timeout_ms,
            SSL_INSECURE.get_bool(props),
            saml_utils::parse_allowed_redirect_hosts(
                idp_host,
                IDP_ALLOWED_REDIRECT_HOSTS.get_string(props),
            )?,
            require_https,
        )
    }
}

fn saml_url(props: &Properties) -> String {
    format!(
        "{}/app/{OKTA_AWS_APP_NAME}/{}/sso/saml",
        saml_utils::idp_base_url(
            IDP_ENDPOINT.get_string(props).unwrap_or_default(),
            IDP_REQUIRE_HTTPS.get_bool(props)
        ),
        APP_ID.get_string(props).unwrap_or_default()
    )
}

fn session_token_request_failed(summary: &ResponseSummary) -> String {
    format!(
        "Failed to retrieve the session token from Okta with HTTP status '{}', reason phrase \
         '{}', content type '{}', and a {} byte response. Ensure the provided Okta username, \
         password, and endpoint are correct.",
        summary.status.as_u16(),
        summary.reason(),
        summary.content_type,
        summary.len
    )
}

fn saml_request_failed(summary: &ResponseSummary) -> String {
    format!(
        "Okta SAML Assertion request failed with HTTP status '{}', reason phrase '{}', content \
         type '{}', and a {} byte response",
        summary.status.as_u16(),
        summary.reason(),
        summary.content_type,
        summary.len
    )
}

fn extract_session_token(body: &str) -> Result<String, PluginError> {
    let response: serde_json::Value = serde_json::from_str(body).map_err(|e| {
        PluginError::configuration(format!(
            "Invalid response from the session token request to Okta: {e}"
        ))
    })?;

    if let Some(token) = response.get("sessionToken").and_then(|t| t.as_str()) {
        return Ok(token.to_string());
    }

    // Okta answers 200 with a transaction status when the user must act before a
    // token is issued, so the status is the only explanation.
    if let Some(status) = response.get("status").and_then(|s| s.as_str()) {
        return Err(PluginError::configuration(format!(
            "The session token request to Okta returned status '{status}' instead of a session \
             token. {}",
            status_remedy(status)
        )));
    }

    Err(PluginError::configuration(
        match response.get("errorCode").and_then(|c| c.as_str()) {
            Some(code) => {
                format!("The session token request to Okta failed with error code '{code}'.")
            }
            None => "Invalid response from the session token request to Okta: no \
                     'sessionToken' field."
                .to_string(),
        },
    ))
}

/// What the user can do about an Okta transaction status.
fn status_remedy(status: &str) -> &'static str {
    match status {
        s if s.starts_with("MFA_") => "Multi-factor authentication is not supported.",
        "LOCKED_OUT" => "The Okta user is locked out. Unlock the user in Okta and try again.",
        "PASSWORD_EXPIRED" | "PASSWORD_WARN" | "PASSWORD_RESET" => {
            "The Okta user's password must be changed. Change it in Okta and try again."
        }
        _ => "The plugin cannot complete this step of the Okta sign-in.",
    }
}

/// Read the `SAMLResponse` value out of the SSO response by its `name` attribute.
fn extract_saml_response(body: &str) -> Result<String, PluginError> {
    for capture in INPUT_TAG_PATTERN.captures_iter(body) {
        let Some(tag) = capture.get(0) else { continue };
        let tag = tag.as_str();

        let is_saml_response = NAME_ATTRIBUTE_PATTERN
            .captures(tag)
            .and_then(|captures| captures.get(1))
            .is_some_and(|name| name.as_str() == "SAMLResponse");

        if is_saml_response
            && let Some(value) = VALUE_ATTRIBUTE_PATTERN
                .captures(tag)
                .and_then(|captures| captures.get(1))
        {
            return Ok(saml_utils::unescape_html_entities(
                value.as_str(),
                saml_utils::HTML_ENTITIES,
            ));
        }
    }

    Err(PluginError::configuration(
        "The SAML Assertion request did not return a valid response containing a SAMLResponse.",
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use reqwest::StatusCode;
    use rstest::*;

    const SAML_PAGE: &str = include_str!("testdata/okta/saml-assertion.html");
    const EXPECTED_ASSERTION: &str = include_str!("testdata/okta/assertion.txt");
    const SESSION_RESPONSE: &str = include_str!("testdata/okta/session.txt");
    const EXPECTED_SESSION_TOKEN: &str = include_str!("testdata/okta/expected-session-token.txt");

    // ─── saml_url ───────────────────────────────────────────────────────────

    #[rstest]
    fn saml_url_is_built_from_the_endpoint_and_app() {
        let mut props = Properties::new();
        props.set("idpEndpoint", "example.okta.com");
        props.set("appId", "0oa1b2c3d4");
        assert_eq!(
            saml_url(&props),
            "https://example.okta.com/app/amazon_aws/0oa1b2c3d4/sso/saml"
        );
    }

    /// Okta reads `idpRequireHttps` the same way ADFS does, so both request URLs it
    /// builds — the SAML one here and the authn one in `get_session_token` — follow it.
    #[rstest]
    fn saml_url_is_built_over_http_when_the_requirement_is_off() {
        let mut props = Properties::new();
        props.set("idpEndpoint", "example.okta.com");
        props.set("appId", "0oa1b2c3d4");
        props.set("idpRequireHttps", "false");
        assert_eq!(
            saml_url(&props),
            "http://example.okta.com/app/amazon_aws/0oa1b2c3d4/sso/saml"
        );
    }

    #[rstest]
    fn saml_url_keeps_a_scheme_in_the_endpoint() {
        let mut props = Properties::new();
        props.set("idpEndpoint", "https://example.okta.com");
        props.set("appId", "0oa1b2c3d4");
        assert_eq!(
            saml_url(&props),
            "https://example.okta.com/app/amazon_aws/0oa1b2c3d4/sso/saml"
        );
    }

    // ─── extract_session_token ──────────────────────────────────────────────

    #[rstest]
    fn session_token_matches_the_reference_fixture() {
        assert_eq!(
            extract_session_token(SESSION_RESPONSE).unwrap(),
            EXPECTED_SESSION_TOKEN.trim()
        );
    }

    #[rstest]
    #[case::not_json("<html>gateway timeout</html>")]
    #[case::wrong_type(r#"{"sessionToken":42}"#)]
    #[case::empty_object("{}")]
    fn session_token_errors_without_the_field(#[case] body: &str) {
        let err = extract_session_token(body).unwrap_err().to_string();
        assert!(
            err.contains("session token request to Okta"),
            "message: {err}"
        );
    }

    /// Okta answers a step-up challenge with 200 and a status rather than a token,
    /// so "invalid response" would hide the most likely real-world failure.
    #[rstest]
    fn session_token_names_the_okta_status_when_there_is_no_token() {
        let err = extract_session_token(r#"{"status":"MFA_REQUIRED","stateToken":"abc"}"#)
            .unwrap_err()
            .to_string();
        assert!(err.contains("MFA_REQUIRED"), "message: {err}");
        assert!(err.contains("Multi-factor authentication is not supported"));
    }

    #[rstest]
    #[case::locked_out("LOCKED_OUT", "locked out")]
    #[case::password_expired("PASSWORD_EXPIRED", "password must be changed")]
    #[case::password_warn("PASSWORD_WARN", "password must be changed")]
    #[case::password_reset("PASSWORD_RESET", "password must be changed")]
    #[case::mfa_enroll("MFA_ENROLL", "Multi-factor authentication is not supported")]
    #[case::other("RECOVERY", "cannot complete this step")]
    fn session_token_explains_the_okta_status(#[case] status: &str, #[case] remedy: &str) {
        let err = extract_session_token(&format!(r#"{{"status":"{status}"}}"#))
            .unwrap_err()
            .to_string();
        assert!(err.contains(status), "message: {err}");
        assert!(err.contains(remedy), "message: {err}");
        if !status.starts_with("MFA_") {
            assert!(!err.contains("Multi-factor"), "message: {err}");
        }
    }

    #[rstest]
    fn session_token_names_the_okta_error_code() {
        let err = extract_session_token(r#"{"errorCode":"E0000047"}"#)
            .unwrap_err()
            .to_string();
        assert!(err.contains("error code 'E0000047'"), "message: {err}");
        assert!(!err.contains("Multi-factor"), "message: {err}");
    }

    // ─── get_saml_assertion ─────────────────────────────────────────────────

    #[rstest]
    #[case::missing(None)]
    #[case::empty(Some(""))]
    #[tokio::test]
    async fn a_missing_app_id_fails_before_any_request(#[case] app_id: Option<&str>) {
        let mut props = Properties::new();
        // Unresolvable, so reaching the network would fail with a different error.
        props.set("idpEndpoint", "okta.invalid");
        if let Some(app_id) = app_id {
            props.set("appId", app_id);
        }
        let err = OktaCredentialsProviderFactory
            .get_saml_assertion(&props)
            .await
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("'appId' property is required by the okta plugin"),
            "message: {err}"
        );
    }

    // ─── extract_saml_response ──────────────────────────────────────────────

    #[rstest]
    fn saml_response_matches_the_reference_assertion() {
        assert_eq!(
            extract_saml_response(SAML_PAGE).unwrap(),
            EXPECTED_ASSERTION.trim()
        );
    }

    /// The tag is parsed rather than assumed to have a fixed attribute order,
    /// so a reordered tag must still match.
    #[rstest]
    fn saml_response_is_attribute_order_independent() {
        let body = r#"<input value="assertion-value" name="SAMLResponse" type="hidden"/>"#;
        assert_eq!(extract_saml_response(body).unwrap(), "assertion-value");
    }

    /// The Okta response splits the attributes across lines.
    #[rstest]
    fn saml_response_spans_multiple_lines() {
        let body = "<input name=\"SAMLResponse\" type=\"hidden\"\n  value=\"assertion-value\"/>";
        assert_eq!(extract_saml_response(body).unwrap(), "assertion-value");
    }

    /// Unlike the ADFS path, this one resolves entities.
    #[rstest]
    fn saml_response_is_entity_unescaped() {
        let body = r#"<input name="SAMLResponse" value="a&amp;b"/>"#;
        assert_eq!(extract_saml_response(body).unwrap(), "a&b");
    }

    #[rstest]
    fn saml_response_missing_is_reported_without_the_body() {
        let body = "<html>no assertion for secret@example.com</html>";
        let err = extract_saml_response(body).unwrap_err().to_string();
        assert!(err.contains("did not return a valid response"));
        assert!(!err.contains("secret@example.com"));
    }

    // ─── message formatting ────────────────────────────────────────────────

    /// The SAML request URL carries the one-time token, so its failure message
    /// must not quote the response.
    #[rstest]
    fn saml_failure_reports_type_and_length_only() {
        let summary = ResponseSummary {
            status: StatusCode::FORBIDDEN,
            content_type: "text/html".to_string(),
            len: 512,
        };
        let message = saml_request_failed(&summary);
        assert_eq!(
            message,
            "Okta SAML Assertion request failed with HTTP status '403', reason phrase \
             'Forbidden', content type 'text/html', and a 512 byte response"
        );
    }

    /// The authn request carried the password.
    #[rstest]
    fn session_token_failure_reports_type_and_length_only() {
        let summary = ResponseSummary {
            status: StatusCode::TOO_MANY_REQUESTS,
            content_type: "application/json".to_string(),
            len: 96,
        };
        let message = session_token_request_failed(&summary);
        assert!(message.contains("HTTP status '429'"));
        assert!(message.contains("reason phrase 'Too Many Requests'"));
        assert!(message.contains("a 96 byte response"));
        assert!(!message.contains("errorCode"));
    }

    // ─── regex statics ─────────────────────────────────────────────────────

    #[rstest]
    fn every_pattern_compiles() {
        LazyLock::force(&INPUT_TAG_PATTERN);
        LazyLock::force(&NAME_ATTRIBUTE_PATTERN);
        LazyLock::force(&VALUE_ATTRIBUTE_PATTERN);
    }
}
