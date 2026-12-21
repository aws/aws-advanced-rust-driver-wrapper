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

//! Connection string parser trait — driver-specific URL parsing and building.
//!
//! Each driver (postgres, mysql, etc.) implements this to convert between
//! its connection string format and the driver-agnostic `Properties` bag.
//!
//! # Properties hold raw values, not URL-encoded ones
//!
//! `user` and `password` in the bag are the **decoded** values. A parser whose
//! format percent-encodes them decodes on the way in and encodes on the way out,
//! using [`decode_userinfo`] and [`encode_userinfo`]; a parser whose format does
//! not, such as libpq `key=value`, passes them through.
//!
//! This is what lets an authentication plugin write a generated token straight
//! into `password` without knowing which driver will consume it. Storing the
//! encoded form instead would send the escaped text as the password on every
//! parser that does not decode.

use std::borrow::Cow;

use percent_encoding::{AsciiSet, CONTROLS, percent_decode_str, utf8_percent_encode};

use crate::database_dialect::DatabaseDialect;
use crate::driver_dialect::DatabaseFamily;
use crate::properties::{Properties, is_masked};

/// Characters escaped inside a URL's userinfo component.
///
/// The WHATWG userinfo percent-encode set, plus two additions:
///
/// - `%` itself, without which a value containing a literal `%` decodes to
///   something else — `a%41b` would come back as `aAb`.
/// - `&`, which the standard permits unescaped here. Escaping it costs nothing on
///   decode and keeps the value intact for a consumer that splits userinfo on it.
const USERINFO: &AsciiSet = &CONTROLS
    // query set
    .add(b' ')
    .add(b'"')
    .add(b'#')
    .add(b'<')
    .add(b'>')
    // path set
    .add(b'?')
    .add(b'`')
    .add(b'{')
    .add(b'}')
    // userinfo set
    .add(b'/')
    .add(b':')
    .add(b';')
    .add(b'=')
    .add(b'@')
    .add(b'[')
    .add(b'\\')
    .add(b']')
    .add(b'^')
    .add(b'|')
    // additions, see above
    .add(b'%')
    .add(b'&');

/// Percent-encode a username or password for a URL's userinfo component.
pub fn encode_userinfo(value: &str) -> Cow<'_, str> {
    utf8_percent_encode(value, USERINFO).into()
}

/// Decode a percent-encoded username or password from a URL's userinfo component.
pub fn decode_userinfo(value: &str) -> Cow<'_, str> {
    percent_decode_str(value).decode_utf8_lossy()
}

/// Render a connection URL for a log line, with its secrets removed.
pub fn redact_connection_url(url: &str) -> String {
    let Ok(parsed) = url::Url::parse(url) else {
        return "<unparseable connection url>".to_string();
    };

    let mut out = String::with_capacity(url.len());
    out.push_str(parsed.scheme());
    out.push_str("://");

    let user = parsed.username();
    if !user.is_empty() || parsed.password().is_some() {
        out.push_str(user);
        if parsed.password().is_some() {
            out.push_str(":***");
        }
        out.push('@');
    }

    if let Some(host) = parsed.host_str() {
        out.push_str(host);
    }
    if let Some(port) = parsed.port() {
        out.push(':');
        out.push_str(&port.to_string());
    }
    out.push_str(parsed.path());

    let token_key = parsed
        .query_pairs()
        .find(|(k, _)| k == "iam_access_token_property_name")
        .map(|(_, v)| v);
    let mut pairs = parsed.query_pairs().peekable();
    if pairs.peek().is_some() {
        out.push('?');
        let mut first = true;
        for (key, value) in pairs {
            if !first {
                out.push('&');
            }
            first = false;
            out.push_str(&key);
            out.push('=');
            if is_masked(&key, token_key.as_deref()) {
                out.push_str("***");
            } else {
                out.push_str(&value);
            }
        }
    }

    out
}

/// Driver-specific connection string parsing and URL building.
///
/// Each driver crate implements this for its URL format (postgres://, mysql://, etc.).
/// The parser converts between driver-specific connection strings and the shared
/// `Properties` key-value bag.
pub trait ConnectionStringParser: Send + Sync + std::fmt::Debug {
    /// Parse a driver-specific connection string into Properties.
    fn parse(&self, url: &str) -> Result<Properties, Box<dyn std::error::Error + Send + Sync>>;

    /// Build a driver-specific connection string for a given host/port.
    ///
    /// Forwards the bag's remaining properties, **except** those
    /// [`crate::property_definition::is_wrapper_only`] reports — wrapper-owned names are
    /// not valid driver parameters, and the libpq `key=value` form rejects an unknown key
    /// outright while sqlx-postgres logs it at `WARN` *with its value*, which for a
    /// secret-valued property means a credential in cleartext. An implementor that
    /// forwards them unfiltered leaks wrapper configuration into the driver.
    fn build_url(&self, props: &Properties, host: &str, port: u16) -> String;

    /// Build a connection string for the host and port the bag already names, using
    /// `default_port` when it names no usable port.
    ///
    /// Use this when the target is whatever the properties say. To aim a connection at
    /// a host the bag does not name — the one a failover or routing plugin chose — call
    /// [`Self::build_url`] with that host instead.
    fn build_url_from_props(&self, props: &Properties, family: DatabaseFamily) -> String {
        let host = crate::property_definition::HOST
            .get_string(props)
            .unwrap_or("localhost");
        let port = crate::property_definition::PORT
            .get_port(props)
            .unwrap_or_else(|| DatabaseDialect::default_port_for(family));
        self.build_url(props, host, port)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::properties::MASKED_PROPERTIES;
    use rstest::*;

    /// The shape of an RDS IAM authentication token: a presigned URL, which is
    /// almost entirely characters that must be escaped inside userinfo.
    const RDS_TOKEN: &str = "db.cluster-abc.us-east-1.rds.amazonaws.com:5432/?Action=connect\
         &DBUser=dbadmin&X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Signature=9f8e%2F7d6";

    // ─── encode_userinfo / decode_userinfo ──────────────────────────────────

    #[rstest]
    #[case::plain("simple", "simple")]
    #[case::at("us@er", "us%40er")]
    #[case::colon("a:b", "a%3Ab")]
    #[case::slash("a/b", "a%2Fb")]
    #[case::percent("a%41b", "a%2541b")]
    #[case::ampersand("a&b", "a%26b")]
    #[case::space("a b", "a%20b")]
    #[case::unreserved_kept("a-b_c.d~e", "a-b_c.d~e")]
    fn encode_userinfo_escapes_what_it_must(#[case] raw: &str, #[case] expected: &str) {
        assert_eq!(encode_userinfo(raw), expected);
    }

    /// The property that makes the whole scheme work. `a%41b` is the case that
    /// fails if `%` is left out of the escape set.
    #[rstest]
    #[case::plain("simple")]
    #[case::at("us@er")]
    #[case::percent("a%41b")]
    #[case::already_escaped_looking("%2F%3A%40")]
    #[case::token(RDS_TOKEN)]
    #[case::quote_and_backslash("it's a \\test")]
    #[case::unicode("pässwörd")]
    fn userinfo_round_trips(#[case] raw: &str) {
        assert_eq!(decode_userinfo(&encode_userinfo(raw)), raw);
    }

    /// An encoded token must survive `Url::parse`, which is what every URL-format
    /// parser puts it through, and come back byte-identical.
    #[rstest]
    fn an_encoded_token_survives_url_parse() {
        let url = format!(
            "postgres://dbadmin:{}@db.example.com:5432/mydb",
            encode_userinfo(RDS_TOKEN)
        );
        let parsed = url::Url::parse(&url).expect("encoded userinfo must parse");
        assert_eq!(
            decode_userinfo(parsed.password().expect("password present")),
            RDS_TOKEN
        );
    }

    // ─── redact_connection_url ──────────────────────────────────────────────

    #[rstest]
    fn redact_removes_the_password_and_keeps_the_target() {
        let redacted = redact_connection_url(
            "postgres://admin:s3cr3t@db.example.com:5432/mydb?sslmode=require",
        );
        assert_eq!(
            redacted,
            "postgres://admin:***@db.example.com:5432/mydb?sslmode=require"
        );
    }

    /// The token is the whole reason this function exists.
    #[rstest]
    fn redact_removes_an_encoded_token() {
        let url = format!(
            "postgres://dbadmin:{}@db.example.com:5432/mydb",
            encode_userinfo(RDS_TOKEN)
        );
        let redacted = redact_connection_url(&url);
        assert!(!redacted.contains("X-Amz-Signature"), "leaked: {redacted}");
        assert!(!redacted.contains("9f8e"), "leaked: {redacted}");
        assert!(redacted.contains("db.example.com:5432"), "{redacted}");
    }

    #[rstest]
    #[case::idp_password("idp_password")]
    #[case::password("password")]
    fn redact_masks_secret_query_parameters(#[case] key: &str) {
        let url = format!("mysql://u@db.example.com:3306/db?{key}=hunter2&sslmode=require");
        let redacted = redact_connection_url(&url);
        assert!(!redacted.contains("hunter2"), "leaked: {redacted}");
        assert!(redacted.contains(&format!("{key}=***")), "{redacted}");
        assert!(redacted.contains("sslmode=require"), "{redacted}");
    }

    /// A secret ARN must not survive: it carries the AWS account id and names
    /// the secret holding the database password.
    #[rstest]
    fn redact_masks_the_secrets_manager_secret_id() {
        let arn = "arn:aws:secretsmanager:us-east-1:123456789012:secret:MySecret-a1b2c3";
        let url = format!(
            "postgres://db.example.com:5432/postgres?wrapper_plugins=aws_secrets_manager\
             &secrets_manager_secret_id={arn}&secrets_manager_region=us-east-1"
        );
        let redacted = redact_connection_url(&url);

        assert!(!redacted.contains("123456789012"), "leaked: {redacted}");
        assert!(!redacted.contains("MySecret"), "leaked: {redacted}");
        assert!(
            redacted.contains("secrets_manager_secret_id=***"),
            "{redacted}"
        );
        // The region stays visible; it keeps a misdirected lookup diagnosable.
        assert!(
            redacted.contains("secrets_manager_region=us-east-1"),
            "{redacted}"
        );
    }

    #[rstest]
    #[case::topology_monitoring_password("topology_monitoring_password")]
    #[case::blue_green_monitoring_password("blue_green_monitoring_password")]
    #[case::ssl_password("sslpassword")]
    #[case::pg_inline_key("sslkey")]
    #[case::mysql_inline_key("ssl-key")]
    #[case::topology_monitoring_secret_id("topology_monitoring_secrets_manager_secret_id")]
    #[case::blue_green_monitoring_secret_id("blue_green_monitoring_secrets_manager_secret_id")]
    fn redact_masks_prefixed_passwords_and_tls_keys(#[case] key: &str) {
        let url = format!("postgres://u@h:5432/db?{key}=SECRETVALUE&sslmode=require");
        let redacted = redact_connection_url(&url);
        assert!(!redacted.contains("SECRETVALUE"), "{key}: {redacted}");
        assert!(redacted.contains("sslmode=require"), "{redacted}");

        let mut props = Properties::new();
        props.set(key, "SECRETVALUE");
        assert!(!format!("{props:?}").contains("SECRETVALUE"), "{key}");
    }

    /// The IAM plugin writes its token to the key named by
    /// `iam_access_token_property_name`, so that key is a secret too.
    #[rstest]
    fn redact_masks_the_configured_iam_token_key() {
        let url =
            "postgres://u@h:5432/db?iam_access_token_property_name=authToken&authToken=SECRETVALUE";
        let redacted = redact_connection_url(url);
        assert!(!redacted.contains("SECRETVALUE"), "{redacted}");
        assert!(
            redacted.contains("iam_access_token_property_name=authToken"),
            "{redacted}"
        );

        let mut props = Properties::new();
        props.set("iam_access_token_property_name", "authToken");
        props.set("authToken", "SECRETVALUE");
        assert!(!format!("{props:?}").contains("SECRETVALUE"));
    }

    /// Every name in the mask list must be masked here too, so adding one to
    /// `MASKED_PROPERTIES` cannot leave this function behind.
    #[rstest]
    fn redact_masks_every_masked_property() {
        for name in MASKED_PROPERTIES {
            let url = format!("postgres://u@h:5432/db?{name}=SECRETVALUE");
            let redacted = redact_connection_url(&url);
            assert!(!redacted.contains("SECRETVALUE"), "{name}: {redacted}");
        }
    }

    #[rstest]
    fn redact_keeps_a_url_without_credentials_intact() {
        assert_eq!(
            redact_connection_url("postgres://db.example.com:5432/mydb"),
            "postgres://db.example.com:5432/mydb"
        );
    }

    /// The failure branch must not echo its input — the reason it would not parse
    /// may be the secret in it.
    #[rstest]
    fn redact_never_echoes_an_unparseable_url() {
        let redacted = redact_connection_url("not a url, password=hunter2");
        assert!(!redacted.contains("hunter2"), "leaked: {redacted}");
        assert_eq!(redacted, "<unparseable connection url>");
    }
}
