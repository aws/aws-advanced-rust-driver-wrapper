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

//! Obtains a SAML assertion from an ADFS IdP-initiated sign-on pages.

use std::collections::HashSet;
use std::sync::LazyLock;

use async_trait::async_trait;
use aws_credential_types::provider::SharedCredentialsProvider;
use regex::Regex;
use reqwest::Client;

use crate::errors::plugin_error::PluginError;
use crate::plugins::federated_auth::base_saml_auth_plugin::{
    IDP_ALLOWED_REDIRECT_HOSTS, IDP_ENDPOINT, IDP_PASSWORD, IDP_REQUIRE_HTTPS, IDP_USERNAME,
    SSL_INSECURE, http_timeouts,
};
use crate::plugins::federated_auth::credentials_provider_factory::{
    CredentialsProviderFactory, get_aws_credentials_provider_from_saml_assertion,
};
use crate::plugins::federated_auth::federated_auth_plugin::{self, IDP_PORT, RELAYING_PARTY_ID};
use crate::plugins::federated_auth::http_client_factory::{
    ResponseSummary, body_excerpt, get_http_client, send_and_read,
};
use crate::plugins::federated_auth::saml_utils;
use crate::properties::Properties;

static SAML_RESPONSE_PATTERN: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r#"SAMLResponse[^0-9A-Za-z_]+value="([^"]+)""#).unwrap());

static INPUT_TAG_PATTERN: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?s)<input(.+?)/>").unwrap());

static FORM_ACTION_PATTERN: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r#"<form.*?action="([^"]+)""#).unwrap());

static NAME_ATTRIBUTE_PATTERN: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r#"(name)\s*=\s*"(.*?)""#).unwrap());

static VALUE_ATTRIBUTE_PATTERN: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r#"(value)\s*=\s*"(.*?)""#).unwrap());

#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct AdfsCredentialsProviderFactory;

#[async_trait]
impl CredentialsProviderFactory for AdfsCredentialsProviderFactory {
    async fn get_aws_credentials_provider(
        &self,
        region: Option<&str>,
        props: &Properties,
    ) -> Result<SharedCredentialsProvider, PluginError> {
        let assertion = self.get_saml_assertion(props).await?;
        get_aws_credentials_provider_from_saml_assertion(&assertion, region, props).await
    }

    fn cache_key_segments<'a>(&self, props: &'a Properties) -> Vec<Option<&'a str>> {
        vec![
            IDP_PORT.get_string(props),
            RELAYING_PARTY_ID.get_string(props),
        ]
    }
}

impl AdfsCredentialsProviderFactory {
    async fn get_saml_assertion(&self, props: &Properties) -> Result<String, PluginError> {
        let idp_host = saml_utils::idp_host(IDP_ENDPOINT.get_string(props))?;
        check_port(props)?;

        let require_https = IDP_REQUIRE_HTTPS.get_bool(props);
        let (socket_timeout_ms, connect_timeout_ms) =
            http_timeouts(federated_auth_plugin::PLUGIN_CODE, props);
        let client = get_http_client(
            federated_auth_plugin::PLUGIN_CODE,
            socket_timeout_ms,
            connect_timeout_ms,
            SSL_INSECURE.get_bool(props),
            saml_utils::parse_allowed_redirect_hosts(
                &idp_host,
                IDP_ALLOWED_REDIRECT_HOSTS.get_string(props),
            )?,
            require_https,
        )?;

        let mut uri = sign_in_page_url(props);
        let sign_in_page_body = self
            .get_sign_in_page_body(&client, &uri, &idp_host, require_https)
            .await
            .inspect_err(|e| {
                log::error!("[AdfsCredentialsProviderFactory] Failed to get the sign-on page: {e}")
            })?;

        if let Some(action) = get_form_action_from_html_body(&sign_in_page_body)
            && action.starts_with('/')
        {
            uri = form_action_url(props, &action);
        }

        let params = get_parameters_from_html_body(&sign_in_page_body, props);
        let content = self
            .get_form_action_body(&client, &uri, &idp_host, params, require_https)
            .await
            .inspect_err(|e| {
                log::error!(
                    "[AdfsCredentialsProviderFactory] Failed to submit the sign-on form: {e}"
                )
            })?;

        // SAML response is base64 encoded.
        extract_saml_response(&content).inspect_err(|e| {
            log::error!("[AdfsCredentialsProviderFactory] Failed to get SAML Assertion: {e}")
        })
    }

    async fn get_sign_in_page_body(
        &self,
        client: &Client,
        uri: &str,
        idp_host: &str,
        require_https: bool,
    ) -> Result<String, PluginError> {
        log::trace!("[AdfsCredentialsProviderFactory] ADFS SignOn URL: '{uri}'");
        saml_utils::validate_url(uri, idp_host, require_https)?;

        let (status, body, summary) =
            send_and_read("ADFS SignOn page request failed", client.get(uri)).await?;

        if !status.is_success() {
            return Err(PluginError::configuration(format!(
                "ADFS SignOn page request failed with HTTP status '{}', reason phrase '{}', and \
                 response '{}'",
                summary.status.as_u16(),
                summary.reason(),
                body_excerpt(&body)
            )));
        }

        Ok(body)
    }

    async fn get_form_action_body(
        &self,
        client: &Client,
        uri: &str,
        idp_host: &str,
        params: Vec<(String, String)>,
        require_https: bool,
    ) -> Result<String, PluginError> {
        log::trace!("[AdfsCredentialsProviderFactory] ADFS SignOn Action URL: '{uri}'");
        saml_utils::validate_url(uri, idp_host, require_https)?;

        let (status, body, summary) = send_and_read(
            "ADFS SignOn page POST action failed",
            client.post(uri).form(&params),
        )
        .await?;

        if !status.is_success() {
            return Err(PluginError::configuration(post_action_failed(&summary)));
        }

        Ok(body)
    }
}

fn post_action_failed(summary: &ResponseSummary) -> String {
    format!(
        "ADFS SignOn page POST action failed with HTTP status '{}', reason phrase '{}', content \
         type '{}', and a {} byte response",
        summary.status.as_u16(),
        summary.reason(),
        summary.content_type,
        summary.len
    )
}

/// Reject an `idpEndpoint` port that disagrees with an explicitly set `idpPort`.
fn check_port(props: &Properties) -> Result<(), PluginError> {
    let endpoint = IDP_ENDPOINT.get_string(props).unwrap_or_default();
    if let (Some(endpoint_port), Some(idp_port)) = (
        saml_utils::endpoint_port(endpoint),
        props.get(IDP_PORT.name),
    ) && idp_port.trim() != endpoint_port.to_string()
    {
        return Err(PluginError::configuration(format!(
            "The 'idpEndpoint' property '{endpoint}' has port {endpoint_port}, but 'idpPort' is \
             '{idp_port}'. Set the port in only one of them."
        )));
    }
    Ok(())
}

/// The scheme, host and port the ADFS URLs are built on.
///
/// A port written in `idpEndpoint` is used as is; `idpPort` is appended only when the
/// endpoint has none, so the port is never written twice.
fn adfs_base_url(props: &Properties) -> String {
    let endpoint = IDP_ENDPOINT.get_string(props).unwrap_or_default();
    let base = saml_utils::idp_base_url(endpoint, IDP_REQUIRE_HTTPS.get_bool(props));
    if saml_utils::endpoint_port(endpoint).is_some() {
        base
    } else {
        format!("{base}:{}", IDP_PORT.get_string(props).unwrap_or_default())
    }
}

fn sign_in_page_url(props: &Properties) -> String {
    format!(
        "{}/adfs/ls/IdpInitiatedSignOn.aspx?loginToRp={}",
        adfs_base_url(props),
        RELAYING_PARTY_ID.get_string(props).unwrap_or_default()
    )
}

fn form_action_url(props: &Properties, action: &str) -> String {
    format!("{}{action}", adfs_base_url(props))
}

fn extract_saml_response(content: &str) -> Result<String, PluginError> {
    SAML_RESPONSE_PATTERN
        .captures(content)
        .and_then(|captures| captures.get(1))
        .map(|value| value.as_str().to_string())
        .ok_or_else(|| {
            // Found no content from the response. This could happen even if the return code is 2xx.
            PluginError::configuration(
                "Failed login. Could not obtain a SAML Assertion from the ADFS SignOn page POST \
                 response.",
            )
        })
}

/// Collect the `<input>` tags to resubmit, first occurrence of each name winning.
///
/// Document order is preserved and the first tag for a given name wins, because a
/// sign-on page can carry the same field twice and only the first has a value.
fn get_input_tags_from_html(body: &str) -> Vec<&str> {
    let mut seen = HashSet::new();
    let mut tags = Vec::new();

    for capture in INPUT_TAG_PATTERN.captures_iter(body) {
        let Some(tag) = capture.get(0) else { continue };
        let tag = tag.as_str();
        let name = get_value_by_key(tag, &NAME_ATTRIBUTE_PATTERN).to_lowercase();
        if !name.is_empty() && seen.insert(name) {
            tags.push(tag);
        }
    }

    tags
}

fn get_value_by_key(input: &str, pattern: &Regex) -> String {
    pattern
        .captures(input)
        .and_then(|captures| captures.get(2))
        .map(|value| saml_utils::unescape_html_entities(value.as_str(), saml_utils::HTML_ENTITIES))
        .unwrap_or_default()
}

/// Build the form body for the sign-on POST.
///
/// Field names are matched by substring, in this order, because a sign-on page
/// names them things like `ctl00$ContentPlaceHolder1$UsernameTextBox`. The
/// submitted name is the original-cased one.
fn get_parameters_from_html_body(body: &str, props: &Properties) -> Vec<(String, String)> {
    let mut parameters = Vec::new();

    for tag in get_input_tags_from_html(body) {
        let name = get_value_by_key(tag, &NAME_ATTRIBUTE_PATTERN);
        let value = get_value_by_key(tag, &VALUE_ATTRIBUTE_PATTERN);
        let name_lower = name.to_lowercase();

        if name_lower.contains("username") {
            parameters.push((
                name,
                IDP_USERNAME
                    .get_string(props)
                    .unwrap_or_default()
                    .to_string(),
            ));
        } else if name_lower.contains("authmethod") {
            if !value.is_empty() {
                parameters.push((name, value));
            }
        } else if name_lower.contains("password") {
            parameters.push((
                name,
                IDP_PASSWORD
                    .get_string(props)
                    .unwrap_or_default()
                    .to_string(),
            ));
        } else {
            // Carries the remaining hidden fields, which the sign-on POST needs.
            parameters.push((name, value));
        }
    }

    parameters
}

fn get_form_action_from_html_body(body: &str) -> Option<String> {
    FORM_ACTION_PATTERN
        .captures(body)
        .and_then(|captures| captures.get(1))
        .map(|action| {
            saml_utils::unescape_html_entities(action.as_str(), saml_utils::HTML_ENTITIES)
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use reqwest::StatusCode;
    use rstest::*;

    const SIGN_IN_PAGE: &str = include_str!("testdata/adfs-sign-in-page.html");
    const SAML_PAGE: &str = include_str!("testdata/adfs-saml.html");
    const EXPECTED_ASSERTION: &str = include_str!("testdata/saml-assertion.txt");

    fn props() -> Properties {
        let mut props = Properties::new();
        props.set("idpEndpoint", "ec2amaz-ab3cdef.example.com");
        props.set("idpPort", "443");
        props.set("idpUsername", "someFederatedUsername@example.com");
        props.set("idpPassword", "someRandomPassword");
        props
    }

    // ─── get_value_by_key ───────────────────────────────────────────────────

    #[rstest]
    #[case::plain(r#"<input name="UserName" />"#, "UserName")]
    #[case::spaced(r#"<input name = "UserName" />"#, "UserName")]
    #[case::missing(r#"<input type="hidden" />"#, "")]
    fn get_value_by_key_reads_the_name(#[case] tag: &str, #[case] expected: &str) {
        assert_eq!(get_value_by_key(tag, &NAME_ATTRIBUTE_PATTERN), expected);
    }

    // ─── get_input_tags_from_html ───────────────────────────────────────────

    /// The fixture carries two AuthMethod inputs and only the first has a value,
    /// so last-wins would drop the field from the POST entirely.
    #[rstest]
    fn input_tags_keep_the_first_occurrence_in_document_order() {
        let tags = get_input_tags_from_html(SIGN_IN_PAGE);
        let names: Vec<String> = tags
            .iter()
            .map(|tag| get_value_by_key(tag, &NAME_ATTRIBUTE_PATTERN))
            .collect();

        assert_eq!(names, vec!["UserName", "Password", "Kmsi", "AuthMethod"]);
        let auth_method = tags[3];
        assert_eq!(
            get_value_by_key(auth_method, &VALUE_ATTRIBUTE_PATTERN),
            "FormsAuthentication"
        );
    }

    #[rstest]
    fn input_tags_skip_unnamed_tags() {
        let tags = get_input_tags_from_html(r#"<input type="submit" /><input name="a" />"#);
        assert_eq!(tags.len(), 1);
    }

    // ─── get_parameters_from_html_body ──────────────────────────────────────

    #[rstest]
    fn parameters_match_the_reference_form_body() {
        let parameters = get_parameters_from_html_body(SIGN_IN_PAGE, &props());
        assert_eq!(
            parameters,
            vec![
                (
                    "UserName".to_string(),
                    "someFederatedUsername@example.com".to_string()
                ),
                ("Password".to_string(), "someRandomPassword".to_string()),
                ("Kmsi".to_string(), "true".to_string()),
                ("AuthMethod".to_string(), "FormsAuthentication".to_string()),
            ]
        );
    }

    /// Names are matched by substring, so a container-prefixed field still maps.
    #[rstest]
    fn parameters_match_names_by_substring() {
        let body = r#"<input name="ctl00$Content$UsernameTextBox" value="x" />
                      <input name="ctl00$Content$PasswordTextBox" value="y" />"#;
        let parameters = get_parameters_from_html_body(body, &props());
        assert_eq!(
            parameters,
            vec![
                (
                    "ctl00$Content$UsernameTextBox".to_string(),
                    "someFederatedUsername@example.com".to_string()
                ),
                (
                    "ctl00$Content$PasswordTextBox".to_string(),
                    "someRandomPassword".to_string()
                ),
            ]
        );
    }

    /// Order matters: a name containing both words takes the username branch.
    #[rstest]
    fn parameters_apply_the_branches_in_order() {
        let body = r#"<input name="usernamepassword" value="x" />"#;
        let parameters = get_parameters_from_html_body(body, &props());
        assert_eq!(parameters[0].1, "someFederatedUsername@example.com");
    }

    #[rstest]
    fn parameters_skip_an_empty_auth_method() {
        let body = r#"<input name="AuthMethod" />"#;
        assert!(get_parameters_from_html_body(body, &props()).is_empty());
    }

    // ─── get_form_action_from_html_body ─────────────────────────────────────

    #[rstest]
    fn form_action_is_read_and_unescaped() {
        let body = r#"<form method="post" action="/adfs/ls/?a=1&amp;b=2">"#;
        assert_eq!(
            get_form_action_from_html_body(body).as_deref(),
            Some("/adfs/ls/?a=1&b=2")
        );
    }

    #[rstest]
    fn form_action_is_absent_when_there_is_no_form() {
        assert!(get_form_action_from_html_body("<html></html>").is_none());
    }

    // ─── URL construction ──────────────────────────────────────────────────

    #[rstest]
    fn sign_in_page_url_is_built_from_the_properties() {
        let mut props = props();
        props.set("rpIdentifier", "urn:amazon:webservices");
        assert_eq!(
            sign_in_page_url(&props),
            "https://ec2amaz-ab3cdef.example.com:443/adfs/ls/IdpInitiatedSignOn.aspx\
             ?loginToRp=urn:amazon:webservices"
        );
    }

    #[rstest]
    fn form_action_url_is_anchored_to_the_endpoint() {
        assert_eq!(
            form_action_url(&props(), "/adfs/ls/?id=1"),
            "https://ec2amaz-ab3cdef.example.com:443/adfs/ls/?id=1"
        );
    }
    /// The reported failure: `https://http://adfs.example.com:443/...`.
    #[rstest]
    fn both_urls_keep_a_scheme_in_the_endpoint() {
        let mut props = props();
        props.set("idpEndpoint", "http://adfs.example.com");
        props.set("idpRequireHttps", "false");
        assert!(sign_in_page_url(&props).starts_with("http://adfs.example.com:443/adfs/ls/"));
        assert_eq!(
            form_action_url(&props, "/adfs/ls/?id=1"),
            "http://adfs.example.com:443/adfs/ls/?id=1"
        );
    }

    #[rstest]
    fn both_urls_are_built_over_http_when_the_requirement_is_off() {
        let mut props = props();
        props.set("idpRequireHttps", "false");
        assert!(sign_in_page_url(&props).starts_with("http://ec2amaz-ab3cdef.example.com:443/"));
        assert!(
            form_action_url(&props, "/adfs/ls/?id=1")
                .starts_with("http://ec2amaz-ab3cdef.example.com:443/")
        );
    }

    #[rstest]
    #[case::bare("adfs.example.com:8443")]
    #[case::with_scheme("https://adfs.example.com:8443/")]
    fn a_port_in_the_endpoint_is_not_written_twice(#[case] endpoint: &str) {
        let mut props = props();
        props.set("idpEndpoint", endpoint);
        props.remove("idpPort");
        assert!(
            sign_in_page_url(&props).starts_with("https://adfs.example.com:8443/adfs/ls/"),
            "{}",
            sign_in_page_url(&props)
        );
        assert_eq!(
            form_action_url(&props, "/adfs/ls/?id=1"),
            "https://adfs.example.com:8443/adfs/ls/?id=1"
        );
        assert!(check_port(&props).is_ok());
    }

    #[rstest]
    fn an_endpoint_port_matching_idp_port_is_accepted() {
        let mut props = props();
        props.set("idpEndpoint", "adfs.example.com:443");
        assert!(check_port(&props).is_ok());
        assert!(sign_in_page_url(&props).starts_with("https://adfs.example.com:443/adfs/ls/"));
    }

    #[rstest]
    fn an_endpoint_port_conflicting_with_idp_port_names_both() {
        let mut props = props();
        props.set("idpEndpoint", "adfs.example.com:8443");
        let err = check_port(&props).unwrap_err().to_string();
        assert!(
            err.contains("'idpEndpoint'") && err.contains("'idpPort'"),
            "{err}"
        );
    }

    // ─── extract_saml_response ─────────────────────────────────────────────

    #[rstest]
    fn saml_response_matches_the_reference_assertion() {
        let assertion = extract_saml_response(SAML_PAGE).unwrap();
        let expected: String = EXPECTED_ASSERTION
            .chars()
            .filter(|c| *c != '\n' && *c != '\r')
            .collect();
        assert_eq!(assertion, expected);
    }

    /// The raw capture is returned, so HTML entities in the assertion survive.
    #[rstest]
    fn saml_response_is_not_entity_unescaped() {
        let body = r#"<input name="SAMLResponse" value="a&amp;b" />"#;
        assert_eq!(extract_saml_response(body).unwrap(), "a&amp;b");
    }

    #[rstest]
    fn saml_response_missing_reports_a_failed_login_without_the_body() {
        let body = "<html>Incorrect user ID or password for secret@example.com</html>";
        let err = extract_saml_response(body).unwrap_err().to_string();
        assert!(err.contains("Failed login"));
        assert!(!err.contains("secret@example.com"));
    }

    // ─── message formatting ────────────────────────────────────────────────

    /// The POST carried the credentials, so its failure message must describe the
    /// response without quoting it.
    #[rstest]
    fn post_action_failure_reports_type_and_length_only() {
        let summary = ResponseSummary {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            content_type: "text/html; charset=utf-8".to_string(),
            len: 4821,
        };
        let message = post_action_failed(&summary);
        assert_eq!(
            message,
            "ADFS SignOn page POST action failed with HTTP status '500', reason phrase \
             'Internal Server Error', content type 'text/html; charset=utf-8', and a 4821 byte \
             response"
        );
    }

    // ─── regex statics ─────────────────────────────────────────────────────

    /// A pattern the crate rejects would only panic when its path first runs.
    #[rstest]
    fn every_pattern_compiles() {
        LazyLock::force(&SAML_RESPONSE_PATTERN);
        LazyLock::force(&INPUT_TAG_PATTERN);
        LazyLock::force(&FORM_ACTION_PATTERN);
        LazyLock::force(&NAME_ATTRIBUTE_PATTERN);
        LazyLock::force(&VALUE_ATTRIBUTE_PATTERN);
    }

    /// The pattern's `\W` is ASCII-only, so a non-ASCII separator between the
    /// name and the value still matches.
    #[rstest]
    fn saml_response_pattern_matches_a_non_ascii_separator() {
        let body = "SAMLResponse\u{e9}value=\"abc\"";
        assert_eq!(extract_saml_response(body).unwrap(), "abc");
    }
}
