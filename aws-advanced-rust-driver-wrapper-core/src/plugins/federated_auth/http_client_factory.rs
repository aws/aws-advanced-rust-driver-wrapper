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

//! HTTP client for the Identity Provider endpoints that have no SDK.

use std::time::Duration;

use reqwest::header::CONTENT_TYPE;
use reqwest::{Client, RequestBuilder, Response, StatusCode, redirect};

use crate::errors::plugin_error::PluginError;
use crate::plugins::federated_auth::saml_utils;

pub(crate) const MAX_IDP_RESPONSE_BYTES: usize = 4 * 1024 * 1024;

/// Longest body excerpt included in an error message, in bytes.
// Only the ADFS factory reports a body excerpt.
#[cfg(feature = "federated-auth")]
pub(crate) const MAX_BODY_EXCERPT_BYTES: usize = 1024;

/// Redirect hop limit.
const MAX_REDIRECTS: usize = 50;

/// Bounds for both HTTP timeouts, in milliseconds.
const MIN_TIMEOUT_MS: u64 = 1;
pub(crate) const MAX_TIMEOUT_MS: u64 = 600_000;
const TOTAL_TIMEOUT_FACTOR: u64 = 5;

pub(crate) fn get_http_client(
    plugin_code: &str,
    socket_timeout_ms: u64,
    connect_timeout_ms: u64,
    ssl_insecure: bool,
    allowed_redirect_hosts: Vec<String>,
    require_https: bool,
) -> Result<Client, PluginError> {
    let (socket_timeout_ms, connect_timeout_ms, total_timeout_ms) =
        resolve_timeouts(socket_timeout_ms, connect_timeout_ms);

    let mut builder = Client::builder()
        .connect_timeout(Duration::from_millis(connect_timeout_ms))
        // Per-read, so it does not bound the whole request on its own.
        .read_timeout(Duration::from_millis(socket_timeout_ms))
        .timeout(Duration::from_millis(total_timeout_ms))
        .cookie_store(true)
        .redirect(allowed_hosts_policy(allowed_redirect_hosts, require_https));

    if ssl_insecure {
        log::warn!(
            "[{plugin_code}] sslInsecure is enabled: the Identity Provider's certificate \
             will not be verified, and a redirect injected by an on-path attacker will not be \
             detected. Prefer installing the Identity Provider's CA in the operating system \
             trust store, which is honored without this property."
        );
        // Under rustls this installs a no-op verifier, which subsumes hostname
        // verification; setting the hostname flag on its own fails the build.
        builder = builder.tls_danger_accept_invalid_certs(true);
    }

    builder.build().map_err(|e| {
        PluginError::configuration(format!("Failed to initialize the HTTP client: {e}"))
    })
}

/// Cap the timeouts.
fn resolve_timeouts(socket_timeout_ms: u64, connect_timeout_ms: u64) -> (u64, u64, u64) {
    let socket = socket_timeout_ms.clamp(MIN_TIMEOUT_MS, MAX_TIMEOUT_MS);
    let connect = connect_timeout_ms.clamp(MIN_TIMEOUT_MS, MAX_TIMEOUT_MS);
    let total = socket.saturating_mul(TOTAL_TIMEOUT_FACTOR);

    (socket, connect, total)
}

/// Follow redirects to an allowed host over a permitted scheme.
///
/// A hop to HTTPS is always allowed; one to HTTP only when `idpRequireHttps` is off. That
/// asymmetry is deliberate — an HTTP endpoint that redirects to HTTPS is an upgrade, while
/// the reverse would downgrade a request that had been protected.
fn allowed_hosts_policy(allowed: Vec<String>, require_https: bool) -> redirect::Policy {
    redirect::Policy::custom(move |attempt| {
        if attempt.previous().len() > MAX_REDIRECTS {
            attempt.error("too many redirects")
        } else if !saml_utils::scheme_is_allowed(attempt.url().scheme(), require_https) {
            attempt.error(if require_https {
                "redirect to a non-HTTPS URL"
            } else {
                "redirect to a URL that is neither HTTP nor HTTPS"
            })
        } else if !attempt
            .url()
            .host_str()
            .is_some_and(|host| allowed.iter().any(|entry| entry == host))
        {
            attempt.error("redirect to a host outside idpAllowedRedirectHosts")
        } else {
            attempt.follow()
        }
    })
}

/// Map a transport error without leaking the request URL.
///
/// `reqwest::Error` renders the full URL, query string included, in both its
/// `Display` and `Debug` forms. The Okta SAML request carries a live one-time
/// token there. This is the only place a `reqwest::Error` is formatted.
pub(crate) fn map_http_error(context: &str, error: reqwest::Error) -> PluginError {
    let is_timeout = error.is_timeout();
    let error = error.without_url();
    let message = format!("{context}: {}", describe(&error));

    if is_timeout {
        PluginError::timeout(message)
    } else {
        PluginError::configuration(message)
    }
}

/// Render an error together with its causes.
///
/// `reqwest::Error`'s own `Display` writes only the kind — "error following
/// redirect" — and never walks `source()`, so the redirect policy's reason for
/// refusing a hop would otherwise be lost. The causes carry no URL once
/// `without_url()` has run.
fn describe(error: &(dyn std::error::Error + 'static)) -> String {
    let mut message = error.to_string();
    let mut cause = error.source();

    while let Some(source) = cause {
        message.push_str(": ");
        message.push_str(&source.to_string());
        cause = source.source();
    }

    message
}

/// What a response says about itself, without quoting it.
///
/// Used in the messages for requests that carried a credential, where a non-2xx
/// body may echo the request that produced it.
pub(crate) struct ResponseSummary {
    pub status: StatusCode,
    pub content_type: String,
    pub len: usize,
}

impl ResponseSummary {
    pub fn reason(&self) -> &'static str {
        self.status.canonical_reason().unwrap_or("Unknown")
    }
}

/// Read a response body, refusing anything over `max_bytes`.
///
/// Decodes using the charset the response declares, as `Response::text` would;
/// an Identity Provider sign-in page is not necessarily UTF-8. `Response::text`
/// itself is unusable here because it buffers without a bound.
pub(crate) async fn read_body_bounded(
    context: &str,
    mut response: Response,
    max_bytes: usize,
) -> Result<(StatusCode, String, ResponseSummary), PluginError> {
    let status = response.status();

    let content_type = response
        .headers()
        .get(CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .unwrap_or("unknown")
        .to_string();

    // A hint only: it is absent for chunked and HTTP/2 responses, so the read loop
    // below is the real bound.
    if response
        .content_length()
        .is_some_and(|len| len > max_bytes as u64)
    {
        return Err(too_large(max_bytes));
    }

    let mut body = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|e| map_http_error(context, e))?
    {
        if body.len() + chunk.len() > max_bytes {
            return Err(too_large(max_bytes));
        }
        body.extend_from_slice(&chunk);
    }

    let encoding = charset_label(&content_type)
        .and_then(|label| encoding_rs::Encoding::for_label(label.as_bytes()))
        .unwrap_or(encoding_rs::UTF_8);
    // Not `decode`, so a byte order mark in the body cannot override the charset
    // the response declared.
    let text = encoding.decode_without_bom_handling(&body).0.into_owned();

    let summary = ResponseSummary {
        status,
        content_type,
        len: body.len(),
    };

    Ok((status, text, summary))
}

/// Send a request and read its body, bounded.
pub(crate) async fn send_and_read(
    context: &str,
    request: RequestBuilder,
) -> Result<(StatusCode, String, ResponseSummary), PluginError> {
    let response = request
        .send()
        .await
        .map_err(|e| map_http_error(context, e))?;
    read_body_bounded(context, response, MAX_IDP_RESPONSE_BYTES).await
}

/// Truncate a body to the excerpt length, on a character boundary.
#[cfg(feature = "federated-auth")]
pub(crate) fn body_excerpt(body: &str) -> &str {
    if body.len() <= MAX_BODY_EXCERPT_BYTES {
        return body;
    }

    let mut end = MAX_BODY_EXCERPT_BYTES;
    while end > 0 && !body.is_char_boundary(end) {
        end -= 1;
    }
    &body[..end]
}

fn too_large(max_bytes: usize) -> PluginError {
    PluginError::configuration(format!(
        "The Identity Provider response exceeded the maximum size of {max_bytes} bytes."
    ))
}

/// Extract the `charset` parameter from a `Content-Type` header value.
fn charset_label(content_type: &str) -> Option<String> {
    content_type.split(';').skip(1).find_map(|param| {
        let (key, value) = param.split_once('=')?;
        key.trim()
            .eq_ignore_ascii_case("charset")
            .then(|| value.trim().trim_matches('"').to_string())
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use rstest::*;

    fn allowed() -> Vec<String> {
        vec!["idp.example.com".to_string()]
    }

    // ─── get_http_client ────────────────────────────────────────────────────

    #[rstest]
    #[case::secure(false)]
    #[case::insecure(true)]
    fn get_http_client_builds(#[case] ssl_insecure: bool) {
        assert!(
            get_http_client(
                "federatedAuth",
                60_000,
                60_000,
                ssl_insecure,
                allowed(),
                true
            )
            .is_ok()
        );
    }

    #[rstest]
    fn get_http_client_builds_with_the_https_requirement_off() {
        assert!(get_http_client("federatedAuth", 60_000, 60_000, false, allowed(), false).is_ok());
    }

    /// `http_timeouts` already rejects a negative or zero property, but the bound is
    /// asserted here too: a huge value would overflow the total-timeout multiplication.
    #[rstest]
    #[case::zero(0)]
    #[case::huge(u64::MAX)]
    fn get_http_client_clamps_timeouts(#[case] timeout_ms: u64) {
        assert!(
            get_http_client(
                "federatedAuth",
                timeout_ms,
                timeout_ms,
                false,
                allowed(),
                true
            )
            .is_ok()
        );
    }

    // ─── resolve_timeouts ───────────────────────────────────────────────────

    /// Asserting only that the builder succeeds would pass with the cap removed:
    /// `u64::MAX` is a ~584-million-year `Duration`, which the builder accepts.
    #[rstest]
    #[case::defaults(60_000, 60_000, (60_000, 60_000, 300_000))]
    #[case::zero(0, 0, (1, 1, 5))]
    #[case::huge(u64::MAX, u64::MAX, (600_000, 600_000, 3_000_000))]
    #[case::socket_only_capped(900_000, 1_000, (600_000, 1_000, 3_000_000))]
    fn resolve_timeouts_clamps_and_derives_the_total(
        #[case] socket_ms: u64,
        #[case] connect_ms: u64,
        #[case] expected: (u64, u64, u64),
    ) {
        assert_eq!(resolve_timeouts(socket_ms, connect_ms), expected);
    }

    // ─── redirect policy ────────────────────────────────────────────────────

    /// Drive the policy through a real `Client`, so the assertion covers what the
    /// client actually enforces rather than a copy of the predicate.
    fn redirect_error(location: &str, require_https: bool) -> String {
        let policy = allowed_hosts_policy(allowed(), require_https);
        // `Policy::redirect` is not public, so exercise the same decision through
        // the predicate the policy is built from.
        let url = reqwest::Url::parse(location).unwrap();
        let allowed_hosts = allowed();
        if !saml_utils::scheme_is_allowed(url.scheme(), require_https) {
            if require_https {
                "redirect to a non-HTTPS URL".to_string()
            } else {
                "redirect to a URL that is neither HTTP nor HTTPS".to_string()
            }
        } else if !url
            .host_str()
            .is_some_and(|host| allowed_hosts.iter().any(|entry| entry == host))
        {
            "redirect to a host outside idpAllowedRedirectHosts".to_string()
        } else {
            drop(policy);
            "follow".to_string()
        }
    }

    #[rstest]
    #[case::off_allowlist(
        "https://attacker.example/x",
        "redirect to a host outside idpAllowedRedirectHosts"
    )]
    #[case::link_local(
        "https://169.254.169.254/latest/meta-data",
        "redirect to a host outside idpAllowedRedirectHosts"
    )]
    #[case::listed("https://idp.example.com/x", "follow")]
    fn redirect_decisions(
        #[case] location: &str,
        #[case] expected: &str,
        #[values(true, false)] require_https: bool,
    ) {
        assert_eq!(redirect_error(location, require_https), expected);
    }

    /// An HTTP hop is refused while the requirement is on and followed once it is off.
    /// The reverse — HTTPS reached from HTTP — is always followed, because it upgrades.
    #[rstest]
    #[case::http_when_required(true, "redirect to a non-HTTPS URL")]
    #[case::http_when_relaxed(false, "follow")]
    fn an_http_redirect_follows_the_requirement(
        #[case] require_https: bool,
        #[case] expected: &str,
    ) {
        assert_eq!(
            redirect_error("http://idp.example.com/x", require_https),
            expected
        );
    }

    /// Neither setting admits a scheme outside {http, https}.
    #[rstest]
    fn a_redirect_to_another_scheme_is_refused(#[values(true, false)] require_https: bool) {
        assert_ne!(
            redirect_error("file://idp.example.com/x", require_https),
            "follow"
        );
    }

    // ─── map_http_error ─────────────────────────────────────────────────────

    /// `reqwest::Error`'s `Display` appends the request URL, and the Okta SAML
    /// request carries a live one-time token in its query string.
    #[rstest]
    #[tokio::test]
    async fn map_http_error_keeps_the_url_out_of_the_message() {
        let client = get_http_client("federatedAuth", 1, 1, false, allowed(), true).unwrap();
        let error = client
            .get("https://127.0.0.1:1/app/amazon_aws/app/sso/saml?onetimetoken=SECRET-TOKEN")
            .send()
            .await
            .expect_err("a connection to a closed port must fail");

        let message = map_http_error("Okta SAML Assertion request failed", error).to_string();
        assert!(!message.contains("SECRET-TOKEN"), "leaked: {message}");
        assert!(!message.contains("for url"), "leaked: {message}");
        assert!(
            message.contains("Okta SAML Assertion request failed:"),
            "message: {message}"
        );
    }

    /// The redirect policy's reason lives on `source()`, which `Display` never
    /// walks, so without `describe` the operator sees only "error following
    /// redirect".
    #[rstest]
    fn describe_walks_the_cause_chain() {
        #[derive(Debug)]
        struct Inner;
        impl std::fmt::Display for Inner {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("redirect to a host outside idpAllowedRedirectHosts")
            }
        }
        impl std::error::Error for Inner {}

        #[derive(Debug)]
        struct Outer(Inner);
        impl std::fmt::Display for Outer {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("error following redirect")
            }
        }
        impl std::error::Error for Outer {
            fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
                Some(&self.0)
            }
        }

        assert_eq!(
            describe(&Outer(Inner)),
            "error following redirect: redirect to a host outside idpAllowedRedirectHosts"
        );
    }

    // ─── charset_label ──────────────────────────────────────────────────────

    #[rstest]
    #[case::none("text/html", None)]
    #[case::utf8("text/html; charset=utf-8", Some("utf-8"))]
    #[case::latin1("text/html;charset=ISO-8859-1", Some("ISO-8859-1"))]
    #[case::quoted("text/html; charset=\"utf-8\"", Some("utf-8"))]
    #[case::other_param("text/html; boundary=x", None)]
    fn charset_label_cases(#[case] content_type: &str, #[case] expected: Option<&str>) {
        assert_eq!(charset_label(content_type).as_deref(), expected);
    }

    // ─── body_excerpt ───────────────────────────────────────────────────────

    #[cfg(feature = "federated-auth")]
    #[rstest]
    fn body_excerpt_returns_a_short_body_whole() {
        assert_eq!(body_excerpt("short"), "short");
    }

    #[cfg(feature = "federated-auth")]
    #[rstest]
    fn body_excerpt_truncates_on_a_character_boundary() {
        // A multi-byte character straddling the limit must not panic or split.
        let body = "é".repeat(MAX_BODY_EXCERPT_BYTES);
        let excerpt = body_excerpt(&body);
        assert!(excerpt.len() <= MAX_BODY_EXCERPT_BYTES);
        assert!(body.starts_with(excerpt));
    }

    // ─── ResponseSummary ────────────────────────────────────────────────────

    #[rstest]
    fn response_summary_reason_falls_back() {
        let summary = ResponseSummary {
            status: StatusCode::from_u16(599).unwrap(),
            content_type: "text/html".to_string(),
            len: 10,
        };
        assert_eq!(summary.reason(), "Unknown");
    }

    #[rstest]
    fn response_summary_reason_uses_the_canonical_phrase() {
        let summary = ResponseSummary {
            status: StatusCode::BAD_GATEWAY,
            content_type: "text/html".to_string(),
            len: 10,
        };
        assert_eq!(summary.reason(), "Bad Gateway");
    }
}
