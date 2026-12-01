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

//! Helpers shared by the SAML federated authentication plugins.

use std::sync::LazyLock;

use regex::Regex;
use url::Url;

use crate::errors::plugin_error::PluginError;
use crate::properties::{Properties, WrapperProperty};

/// Character allowlist for an Identity Provider URL.
///
/// Both schemes are admitted here; which one is permitted is decided by [`validate_url`]
/// from `idpRequireHttps`.
static IDP_URL_PATTERN: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^(https?)://[-a-zA-Z0-9+&@#/%?=~_!:,.']*[-a-zA-Z0-9+&@#/%=~_']").unwrap()
});

/// The scheme to build Identity Provider URLs with.
///
/// With `idpRequireHttps` off the endpoint is assumed to be plaintext, because there is
/// no way to attempt both. A redirect from it to HTTPS is still followed.
pub(crate) fn idp_scheme(require_https: bool) -> &'static str {
    if require_https { "https" } else { "http" }
}

/// Whether a scheme is permitted under the current `idpRequireHttps` setting.
pub(crate) fn scheme_is_allowed(scheme: &str, require_https: bool) -> bool {
    scheme == "https" || (!require_https && scheme == "http")
}

/// The named entities an Identity Provider may use in an attribute value.
pub(crate) const HTML_ENTITIES: &[(&str, char)] = &[
    ("&amp;", '&'),
    ("&apos;", '\''),
    ("&quot;", '"'),
    ("&lt;", '<'),
    ("&gt;", '>'),
];

/// Split an `http://` or `https://` prefix, matched case-insensitively, off a value.
fn split_scheme(value: &str) -> (Option<&'static str>, &str) {
    for scheme in ["https", "http"] {
        let prefix_len = scheme.len() + "://".len();
        if value
            .get(..prefix_len)
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case(&format!("{scheme}://")))
        {
            return (Some(scheme), &value[prefix_len..]);
        }
    }
    (None, value)
}

/// Extract the host from a host or `host:port` value, as `url::Url` parses it.
///
/// An `http://` or `https://` prefix is accepted. Returns `None` for any other
/// scheme, or when the value also has a path, query, fragment or user info,
/// because the request URLs are built by appending to the value.
pub(crate) fn normalize_host(value: &str) -> Option<String> {
    let (_, rest) = split_scheme(value.trim());
    if rest.contains("://") {
        return None;
    }
    let url = Url::parse(&format!("https://{rest}")).ok()?;
    if !url.username().is_empty()
        || url.password().is_some()
        || url.path() != "/"
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return None;
    }
    let host = url.host_str()?;
    Some(host.strip_suffix('.').unwrap_or(host).to_string())
}

/// Read the Identity Provider host from the `idpEndpoint` value.
pub(crate) fn idp_host(endpoint: Option<&str>) -> Result<String, PluginError> {
    let endpoint = endpoint.unwrap_or_default();
    normalize_host(endpoint).ok_or_else(|| {
        PluginError::configuration(format!(
            "The 'idpEndpoint' property must be a host name or host:port, optionally prefixed \
             with http:// or https://, but is '{endpoint}'."
        ))
    })
}

/// The scheme and authority to build Identity Provider URLs on.
///
/// A scheme in `idpEndpoint` is kept rather than replaced, so [`validate_url`] can
/// reject an `http://` endpoint while `idpRequireHttps` is on.
///
/// Surrounding whitespace is trimmed, as [`normalize_host`] does, so the URL is built
/// on the same host that is validated.
pub(crate) fn idp_base_url(endpoint: &str, require_https: bool) -> String {
    let (scheme, rest) = split_scheme(endpoint.trim());
    format!(
        "{}://{}",
        scheme.unwrap_or(idp_scheme(require_https)),
        rest.trim_end_matches('/')
    )
}

/// The port written in the `idpEndpoint` value, if any.
///
/// Parsed under a scheme with no default port, so an explicit `:443` is still
/// reported rather than dropped as the HTTPS default.
#[cfg(feature = "federated-auth")]
pub(crate) fn endpoint_port(endpoint: &str) -> Option<u16> {
    let (_, rest) = split_scheme(endpoint.trim());
    Url::parse(&format!("idp://{}", rest.trim_end_matches('/')))
        .ok()?
        .port()
}

/// Resolve the HTML entities an attribute value may contain.
///
/// Handles the named entities in `entities` plus numeric character references
/// (`&#43;`, `&#x2b;`), which is what an Identity Provider uses to escape `+` and
/// `=` inside a base64 assertion.
///
/// Comparison is on ASCII bytes rather than a lowercased copy of the remainder:
/// lowercasing per match would be quadratic in the value's length, and a
/// lowercased copy cannot be used to index the original because case mapping is
/// not length-preserving.
pub(crate) fn unescape_html_entities(html: &str, entities: &[(&str, char)]) -> String {
    let mut out = String::with_capacity(html.len());
    let mut rest = html;

    while let Some(index) = rest.find('&') {
        out.push_str(&rest[..index]);
        let tail = &rest[index..];

        if let Some((entity, character)) = entities
            .iter()
            .find(|(entity, _)| starts_with_ignore_ascii_case(tail, entity))
        {
            out.push(*character);
            rest = &tail[entity.len()..];
        } else if let Some((character, len)) = numeric_character_reference(tail) {
            out.push(character);
            rest = &tail[len..];
        } else {
            out.push('&');
            rest = &tail['&'.len_utf8()..];
        }
    }

    out.push_str(rest);
    out
}

/// Compare a fixed-length ASCII prefix without allocating.
///
/// A match implies the prefix length is a character boundary in `haystack`,
/// because every byte it covers is ASCII.
fn starts_with_ignore_ascii_case(haystack: &str, prefix: &str) -> bool {
    haystack
        .as_bytes()
        .get(..prefix.len())
        .is_some_and(|candidate| candidate.eq_ignore_ascii_case(prefix.as_bytes()))
}

/// Decode a leading numeric character reference, returning it and its byte length.
fn numeric_character_reference(tail: &str) -> Option<(char, usize)> {
    let digits = tail.strip_prefix("&#")?;
    let (digits, radix) = match digits.strip_prefix(['x', 'X']) {
        Some(hex) => (hex, 16),
        None => (digits, 10),
    };

    let end = digits.find(';')?;
    let code = u32::from_str_radix(&digits[..end], radix).ok()?;
    let character = char::from_u32(code)?;

    // "&#" + optional "x" + the digits + ";", all ASCII.
    let prefix_len = tail.len() - digits.len();
    Some((character, prefix_len + end + 1))
}

/// Parse `idpAllowedRedirectHosts` into normalized hosts.
///
/// `idp_host` is always allowed. Entries are matched exactly, so a wildcard is
/// rejected rather than left to silently match nothing.
pub(crate) fn parse_allowed_redirect_hosts(
    idp_host: &str,
    allowed_redirect_hosts: Option<&str>,
) -> Result<Vec<String>, PluginError> {
    let mut hosts = vec![idp_host.to_string()];

    for entry in allowed_redirect_hosts
        .unwrap_or_default()
        .split(',')
        .map(str::trim)
        .filter(|entry| !entry.is_empty())
    {
        if entry.contains('*') {
            return Err(PluginError::configuration(format!(
                "Invalid 'idpAllowedRedirectHosts' entry '{entry}'. Hosts are matched exactly; \
                 wildcards are not supported."
            )));
        }

        let host = normalize_host(entry).ok_or_else(|| {
            PluginError::configuration(format!(
                "Invalid 'idpAllowedRedirectHosts' entry '{entry}'."
            ))
        })?;

        if !hosts.contains(&host) {
            hosts.push(host);
        }
    }

    Ok(hosts)
}

/// Validate an Identity Provider URL before it is requested.
///
/// `require_https` comes from `idpRequireHttps`. When disabled, http scheme is accepted.
pub(crate) fn validate_url(
    url: &str,
    expected_host: &str,
    require_https: bool,
) -> Result<(), PluginError> {
    let invalid = || {
        PluginError::configuration(format!(
            "Invalid Identity Provider URL: '{url}'. {}",
            if require_https {
                "Only the HTTPS scheme is allowed for the 'idpEndpoint'. Set \
                 'idpRequireHttps=false' to allow HTTP scheme."
            } else {
                "The 'idpEndpoint' host must use either the HTTPS or the HTTP scheme."
            }
        ))
    };

    let parsed = Url::parse(url).map_err(|_| invalid())?;
    let host = parsed
        .host_str()
        .map(|host| host.strip_suffix('.').unwrap_or(host));

    if !scheme_is_allowed(parsed.scheme(), require_https)
        || !parsed.username().is_empty()
        || parsed.password().is_some()
        || host != Some(expected_host)
        || !IDP_URL_PATTERN.is_match(url)
    {
        return Err(invalid());
    }

    Ok(())
}

/// Fall back to the database credentials when the Identity Provider credentials
/// are not set.
pub(crate) fn check_idp_credentials_with_fallback(
    idp_username_property: &WrapperProperty,
    idp_password_property: &WrapperProperty,
    props: &mut Properties,
) {
    use crate::property_definition::{PASSWORD, USER};

    if idp_username_property.get_string(props).is_none()
        && let Some(user) = USER.get_string(props).map(str::to_string)
    {
        idp_username_property.set(props, user);
    }

    if idp_password_property.get_string(props).is_none()
        && let Some(password) = PASSWORD.get_string(props).map(str::to_string)
    {
        idp_password_property.set(props, password);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rstest::*;

    const IDP_USERNAME: WrapperProperty =
        WrapperProperty::new("idpUsername", None, "The federated user name");
    const IDP_PASSWORD: WrapperProperty =
        WrapperProperty::new("idpPassword", None, "The federated user password");

    // ─── normalize_host ─────────────────────────────────────────────────────

    #[rstest]
    #[case::lowercase("idp.example.com", "idp.example.com")]
    #[case::mixed_case("IDP.Example.com", "idp.example.com")]
    #[case::trailing_dot("idp.example.com.", "idp.example.com")]
    #[case::with_port("idp.example.com:8443", "idp.example.com")]
    #[case::ip_literal("10.0.0.7", "10.0.0.7")]
    #[case::single_label("localhost", "localhost")]
    fn normalize_host_cases(#[case] input: &str, #[case] expected: &str) {
        assert_eq!(normalize_host(input).as_deref(), Some(expected));
    }

    #[rstest]
    #[case::http("http://adfs.example.com", "adfs.example.com")]
    #[case::https_with_port("https://adfs.example.com:443", "adfs.example.com")]
    #[case::uppercase_scheme("HTTPS://adfs.example.com", "adfs.example.com")]
    #[case::trailing_slash("adfs.example.com/", "adfs.example.com")]
    #[case::whitespace(" https://adfs.example.com ", "adfs.example.com")]
    fn normalize_host_accepts(#[case] input: &str, #[case] expected: &str) {
        assert_eq!(normalize_host(input).as_deref(), Some(expected));
    }

    #[rstest]
    #[case::other_scheme("ftp://adfs.example.com")]
    #[case::double_scheme("https://http://adfs.example.com")]
    #[case::path("adfs.example.com/adfs")]
    #[case::query("adfs.example.com?a=1")]
    #[case::fragment("adfs.example.com#a")]
    #[case::userinfo("user@adfs.example.com")]
    #[case::empty("")]
    fn normalize_host_rejects(#[case] input: &str) {
        assert_eq!(normalize_host(input), None);
    }

    // ─── idp_host ───────────────────────────────────────────────────────────

    #[rstest]
    #[case::missing(None)]
    #[case::other_scheme(Some("ftp://adfs.example.com"))]
    #[case::path(Some("adfs.example.com/adfs"))]
    fn idp_host_names_the_property_and_the_value(#[case] endpoint: Option<&str>) {
        let err = idp_host(endpoint).unwrap_err().to_string();
        assert!(err.contains("'idpEndpoint'"), "{err}");
        assert!(
            err.contains(&format!("'{}'", endpoint.unwrap_or_default())),
            "{err}"
        );
    }

    #[rstest]
    #[case::bare("adfs.example.com:8443")]
    #[case::with_scheme("http://adfs.example.com")]
    fn idp_host_returns_the_host(#[case] endpoint: &str) {
        assert_eq!(idp_host(Some(endpoint)).unwrap(), "adfs.example.com");
    }

    // ─── idp_base_url ───────────────────────────────────────────────────────

    #[rstest]
    #[case::bare_https("idp.example.com", true, "https://idp.example.com")]
    #[case::bare_http("idp.example.com", false, "http://idp.example.com")]
    #[case::keeps_http("http://idp.example.com", true, "http://idp.example.com")]
    #[case::keeps_https("https://idp.example.com", false, "https://idp.example.com")]
    #[case::trailing_slash("https://idp.example.com/", true, "https://idp.example.com")]
    #[case::whitespace("  https://idp.example.com \t", true, "https://idp.example.com")]
    fn idp_base_url_cases(
        #[case] endpoint: &str,
        #[case] require_https: bool,
        #[case] expected: &str,
    ) {
        assert_eq!(idp_base_url(endpoint, require_https), expected);
    }

    /// A whitespace-padded endpoint builds a URL that passes validation against the
    /// host [`idp_host`] reads from the same value.
    #[rstest]
    fn a_padded_endpoint_builds_a_valid_url() {
        let endpoint = " idp.example.com ";
        let host = idp_host(Some(endpoint)).unwrap();
        let url = format!("{}/api/v1/authn", idp_base_url(endpoint, true));
        assert!(validate_url(&url, &host, true).is_ok(), "{url}");
    }

    // ─── endpoint_port ──────────────────────────────────────────────────────

    #[cfg(feature = "federated-auth")]
    #[rstest]
    #[case::none("idp.example.com", None)]
    #[case::none_with_scheme("https://idp.example.com/", None)]
    #[case::bare("idp.example.com:8443", Some(8443))]
    #[case::explicit_default("https://idp.example.com:443", Some(443))]
    #[case::ipv6("[::1]:8443", Some(8443))]
    #[case::whitespace(" http://idp.example.com:80/ ", Some(80))]
    fn endpoint_port_cases(#[case] endpoint: &str, #[case] expected: Option<u16>) {
        assert_eq!(endpoint_port(endpoint), expected);
    }

    /// The endpoint's own scheme reaches the validation, which enforces
    /// `idpRequireHttps` on it.
    #[rstest]
    fn an_http_endpoint_fails_validation_while_https_is_required() {
        let url = format!(
            "{}/api/v1/authn",
            idp_base_url("http://idp.example.com", true)
        );
        let err = validate_url(&url, "idp.example.com", true)
            .unwrap_err()
            .to_string();
        assert!(err.contains("Set 'idpRequireHttps=false'"), "{err}");
    }

    // ─── unescape_html_entities ─────────────────────────────────────────────

    #[rstest]
    #[case::ampersand("a&amp;b", "a&b")]
    #[case::apostrophe("a&apos;b", "a'b")]
    #[case::quote("a&quot;b", "a\"b")]
    #[case::less_than("a&lt;b", "a<b")]
    #[case::greater_than("a&gt;b", "a>b")]
    #[case::uppercase("a&AMP;b", "a&b")]
    #[case::hex("a&#x2b;b", "a+b")]
    #[case::hex_uppercase("a&#X3D;b", "a=b")]
    #[case::decimal("a&#43;b", "a+b")]
    #[case::bare("a&b", "a&b")]
    #[case::trailing("ab&", "ab&")]
    #[case::unknown("a&nbsp;b", "a&nbsp;b")]
    #[case::unterminated_numeric("a&#43b", "a&#43b")]
    #[case::plain("plain", "plain")]
    fn unescape_html_entities_cases(#[case] input: &str, #[case] expected: &str) {
        assert_eq!(unescape_html_entities(input, HTML_ENTITIES), expected);
    }

    /// A byte-index port of this function panics on any of these.
    #[rstest]
    #[case::before("café&amp;bar", "café&bar")]
    #[case::after("&amp;café", "&café")]
    #[case::multibyte_only("naïve—dash", "naïve—dash")]
    #[case::multibyte_after_bare("a&café", "a&café")]
    fn unescape_html_entities_handles_multibyte(#[case] input: &str, #[case] expected: &str) {
        assert_eq!(unescape_html_entities(input, HTML_ENTITIES), expected);
    }

    /// A value that is almost entirely `&` must stay linear: a per-match copy of
    /// the remainder would make a body this size quadratic.
    #[rstest]
    fn unescape_html_entities_is_linear_in_the_value_length() {
        let input = "&".repeat(200_000);
        assert_eq!(unescape_html_entities(&input, HTML_ENTITIES).len(), 200_000);
    }

    // ─── parse_allowed_redirect_hosts ───────────────────────────────────────

    #[rstest]
    fn allowed_redirect_hosts_defaults_to_the_endpoint() {
        assert_eq!(
            parse_allowed_redirect_hosts("idp.example.com", None).unwrap(),
            vec!["idp.example.com".to_string()]
        );
    }

    #[rstest]
    fn allowed_redirect_hosts_normalizes_and_deduplicates() {
        let hosts = parse_allowed_redirect_hosts(
            "idp.example.com",
            Some("WAP.Example.com, idp.example.com."),
        )
        .unwrap();
        assert_eq!(
            hosts,
            vec!["idp.example.com".to_string(), "wap.example.com".to_string()]
        );
    }

    #[rstest]
    fn allowed_redirect_hosts_rejects_a_wildcard() {
        let err = parse_allowed_redirect_hosts("idp.example.com", Some("*.okta.com")).unwrap_err();
        assert!(err.to_string().contains("wildcards are not supported"));
    }

    // ─── validate_url ───────────────────────────────────────────────────────

    #[rstest]
    fn require_https_defaults_to_true() {
        use crate::plugins::federated_auth::properties::IDP_REQUIRE_HTTPS;
        assert!(IDP_REQUIRE_HTTPS.get_bool(&Properties::new()));
    }

    #[rstest]
    #[case::require(true, "https")]
    #[case::relaxed(false, "http")]
    fn idp_scheme_follows_the_property(#[case] require_https: bool, #[case] expected: &str) {
        assert_eq!(idp_scheme(require_https), expected);
    }

    #[rstest]
    #[case::https_when_required("https", true, true)]
    #[case::https_when_relaxed("https", false, true)]
    #[case::http_when_required("http", true, false)]
    #[case::http_when_relaxed("http", false, true)]
    #[case::other_when_required("file", true, false)]
    #[case::other_when_relaxed("file", false, false)]
    fn scheme_is_allowed_cases(
        #[case] scheme: &str,
        #[case] require_https: bool,
        #[case] expected: bool,
    ) {
        assert_eq!(scheme_is_allowed(scheme, require_https), expected);
    }

    #[rstest]
    #[case::require(true)]
    #[case::relaxed(false)]
    fn validate_url_accepts_https_either_way(#[case] require_https: bool) {
        assert!(
            validate_url(
                "https://idp.example.com:443/adfs/ls/IdpInitiatedSignOn.aspx?loginToRp=urn",
                "idp.example.com",
                require_https
            )
            .is_ok()
        );
    }

    /// The property's whole purpose, and the reason it defaults to `true`.
    #[rstest]
    fn validate_url_admits_http_only_when_the_requirement_is_off() {
        let url = "http://idp.example.com:443/adfs/ls/IdpInitiatedSignOn.aspx?loginToRp=urn";
        assert!(validate_url(url, "idp.example.com", true).is_err());
        assert!(validate_url(url, "idp.example.com", false).is_ok());
    }

    /// Relaxing the scheme must not relax anything else, so every case runs under both
    /// settings and over the scheme that setting permits.
    #[rstest]
    #[case::userinfo("//idp.example.com@attacker.example/adfs")]
    #[case::other_host("//attacker.example/adfs")]
    #[case::link_local("//169.254.169.254/latest/meta-data")]
    fn validate_url_rejects(#[case] suffix: &str, #[values(true, false)] require_https: bool) {
        let url = format!("{}:{suffix}", idp_scheme(require_https));
        let err = validate_url(&url, "idp.example.com", require_https).unwrap_err();
        assert!(
            err.to_string().contains("Invalid Identity Provider URL"),
            "{err}"
        );
    }

    /// A scheme outside {http, https} is refused even with the requirement off.
    #[rstest]
    fn validate_url_rejects_another_scheme(#[values(true, false)] require_https: bool) {
        assert!(
            validate_url(
                "file://idp.example.com/adfs",
                "idp.example.com",
                require_https
            )
            .is_err()
        );
    }

    #[rstest]
    fn validate_url_rejects_a_schemeless_value(#[values(true, false)] require_https: bool) {
        assert!(validate_url("idp.example.com/adfs", "idp.example.com", require_https).is_err());
    }

    /// The character allowlist is anchored but matched as a prefix, so a
    /// disallowed character later in the URL does not reject it. Pinned so the
    /// rejection set stays explicit, and so the `url::Url` checks are
    /// understood to be the real guard.
    #[rstest]
    fn validate_url_character_class_is_prefix_only() {
        assert!(validate_url("https://idp.example.com/<script>", "idp.example.com", true).is_ok());
    }

    #[rstest]
    fn validate_url_rejects_a_leading_disallowed_character() {
        assert!(validate_url("https://", "idp.example.com", true).is_err());
    }

    // ─── check_idp_credentials_with_fallback ────────────────────────────────

    #[rstest]
    fn fallback_fills_from_the_database_credentials() {
        let mut props = Properties::new();
        props.set("user", "db_user");
        props.set("password", "db_password");

        check_idp_credentials_with_fallback(&IDP_USERNAME, &IDP_PASSWORD, &mut props);

        assert_eq!(props.get("idpUsername"), Some("db_user"));
        assert_eq!(props.get("idpPassword"), Some("db_password"));
    }

    #[rstest]
    fn fallback_does_not_override_explicit_values() {
        let mut props = Properties::new();
        props.set("user", "db_user");
        props.set("password", "db_password");
        props.set("idpUsername", "federated_user");
        props.set("idpPassword", "federated_password");

        check_idp_credentials_with_fallback(&IDP_USERNAME, &IDP_PASSWORD, &mut props);

        assert_eq!(props.get("idpUsername"), Some("federated_user"));
        assert_eq!(props.get("idpPassword"), Some("federated_password"));
    }

    #[rstest]
    fn fallback_leaves_unset_keys_absent() {
        let mut props = Properties::new();

        check_idp_credentials_with_fallback(&IDP_USERNAME, &IDP_PASSWORD, &mut props);

        assert!(props.get("idpUsername").is_none());
        assert!(props.get("idpPassword").is_none());
    }
}
