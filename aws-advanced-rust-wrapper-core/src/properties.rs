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

//! Connection properties — a driver-agnostic key-value store for all connection
//! and wrapper configuration.
//!
//! Replaces the per-driver `ConnectionProps` structs. All properties (wrapper config,
//! driver-specific settings, credentials) live in a single `Properties` map.
//! `WrapperProperty` provides typed, validated access to known properties.

use std::collections::HashMap;
use std::fmt;

/// Driver-agnostic property bag parsed from a connection string.
///
/// A flat `HashMap<String, String>` that `WrapperProperty` constants read from
/// with typed accessors.
#[derive(Clone, Default)]
pub struct Properties {
    inner: HashMap<String, String>,
}

/// Property names whose values must never be rendered: a credential, or an
/// identifier that locates one.
///
/// Matched whole-key, not by substring: `iam_token_expiration` and
/// `iam_access_token_property_name` both contain "token" but are not secrets, and
/// masking the latter would hide where the auth token was routed.
pub const MASKED_PROPERTIES: &[&str] = &["password", "idp_password", "secrets_manager_secret_id"];

/// Whether a property's value must be masked when rendered: a name in
/// [`MASKED_PROPERTIES`] (also under a monitoring prefix such as
/// `topology-monitoring-`), any key containing "password", a TLS client key,
/// which the sqlx drivers can carry as inline PEM, or `token_key`, the key the
/// IAM plugin writes its token to when `iam_access_token_property_name` is set.
pub(crate) fn is_masked(key: &str, token_key: Option<&str>) -> bool {
    MASKED_PROPERTIES.iter().any(|m| {
        key.strip_suffix(m)
            .is_some_and(|p| p.is_empty() || p.ends_with('-') || p.ends_with('_'))
    }) || key.to_ascii_lowercase().contains("password")
        || matches!(key, "sslkey" | "ssl-key")
        || token_key == Some(key)
}

impl fmt::Debug for Properties {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let token_key = self
            .inner
            .get("iam_access_token_property_name")
            .map(String::as_str);
        let mut map = f.debug_map();
        for (k, v) in &self.inner {
            if is_masked(k, token_key) {
                map.entry(k, &"***");
            } else {
                map.entry(k, v);
            }
        }
        map.finish()
    }
}

impl Properties {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn get(&self, key: &str) -> Option<&str> {
        self.inner.get(key).map(|s| s.as_str())
    }

    pub fn set(&mut self, key: impl Into<String>, value: impl Into<String>) {
        self.inner.insert(key.into(), value.into());
    }

    pub fn remove(&mut self, key: &str) -> Option<String> {
        self.inner.remove(key)
    }

    pub fn contains_key(&self, key: &str) -> bool {
        self.inner.contains_key(key)
    }

    pub fn iter(&self) -> impl Iterator<Item = (&str, &str)> {
        self.inner.iter().map(|(k, v)| (k.as_str(), v.as_str()))
    }

    pub fn len(&self) -> usize {
        self.inner.len()
    }

    pub fn is_empty(&self) -> bool {
        self.inner.is_empty()
    }
}

/// A known wrapper property definition with name, default, description, and optional choices.
///
/// Use the typed accessors (`get_string`, `get_bool`, etc.)
/// to read values from a `Properties` bag with fallback to the default.
#[derive(Debug, Clone)]
pub struct WrapperProperty {
    pub name: &'static str,
    pub default_value: Option<&'static str>,
    pub description: &'static str,
    pub required: bool,
    pub choices: Option<&'static [&'static str]>,
}

impl WrapperProperty {
    pub const fn new(
        name: &'static str,
        default_value: Option<&'static str>,
        description: &'static str,
    ) -> Self {
        Self {
            name,
            default_value,
            description,
            required: false,
            choices: None,
        }
    }

    pub const fn required(
        name: &'static str,
        default_value: Option<&'static str>,
        description: &'static str,
    ) -> Self {
        Self {
            name,
            default_value,
            description,
            required: true,
            choices: None,
        }
    }

    pub const fn with_choices(
        name: &'static str,
        default_value: Option<&'static str>,
        description: &'static str,
        choices: &'static [&'static str],
    ) -> Self {
        Self {
            name,
            default_value,
            description,
            required: false,
            choices: Some(choices),
        }
    }

    pub fn get_string<'a>(&self, props: &'a Properties) -> Option<&'a str> {
        props.get(self.name).or(self.default_value)
    }

    pub fn get_bool(&self, props: &Properties) -> bool {
        props
            .get(self.name)
            .or(self.default_value)
            .map(|v| v.eq_ignore_ascii_case("true"))
            .unwrap_or(false)
    }

    pub fn get_i64(&self, props: &Properties) -> Option<i64> {
        props
            .get(self.name)
            .or(self.default_value)
            .and_then(|v| v.parse().ok())
    }

    pub fn get_u64(&self, props: &Properties) -> Option<u64> {
        props
            .get(self.name)
            .or(self.default_value)
            .and_then(|v| v.parse().ok())
    }

    /// Port value inside the TCP range. `None` when the property is absent, or when
    /// its value is not a number from 1 to 65535. A wider value is rejected rather
    /// than truncated, so a connection never goes to a port nobody asked for.
    pub fn get_port(&self, props: &Properties) -> Option<u16> {
        let raw = props.get(self.name).or(self.default_value)?;
        match raw.parse::<u16>() {
            Ok(port) if port != crate::host_info::NO_PORT => Some(port),
            _ => {
                log::warn!(
                    "Ignoring the '{}' value '{raw}': a port must be a number from 1 to 65535.",
                    self.name
                );
                None
            }
        }
    }

    /// Millisecond value that must be positive. Falls back to `default_ms` when the
    /// property is absent, unparseable, negative, or zero.
    pub fn get_positive_ms(&self, props: &Properties, default_ms: u64) -> u64 {
        self.get_i64(props)
            .and_then(|v| u64::try_from(v).ok())
            .filter(|ms| *ms > 0)
            .unwrap_or(default_ms)
    }

    pub fn set(&self, props: &mut Properties, value: impl Into<String>) {
        props.set(self.name, value);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rstest::*;

    // =========================================================================
    // Properties tests
    // =========================================================================

    #[rstest]
    fn new_properties_is_empty() {
        let props = Properties::new();
        assert!(props.is_empty());
        assert_eq!(props.len(), 0);
    }

    #[rstest]
    fn set_and_get() {
        let mut props = Properties::new();
        props.set("host", "localhost");
        assert_eq!(props.get("host"), Some("localhost"));
    }

    #[rstest]
    fn get_missing_key_returns_none() {
        let props = Properties::new();
        assert_eq!(props.get("nonexistent"), None);
    }

    #[rstest]
    fn set_overwrites_existing_value() {
        let mut props = Properties::new();
        props.set("host", "old.com");
        props.set("host", "new.com");
        assert_eq!(props.get("host"), Some("new.com"));
        assert_eq!(props.len(), 1);
    }

    #[rstest]
    fn remove_returns_value_and_removes_key() {
        let mut props = Properties::new();
        props.set("key", "value");
        assert_eq!(props.remove("key"), Some("value".to_string()));
        assert!(!props.contains_key("key"));
        assert!(props.is_empty());
    }

    #[rstest]
    fn remove_missing_key_returns_none() {
        let mut props = Properties::new();
        assert_eq!(props.remove("missing"), None);
    }

    #[rstest]
    fn contains_key_true_and_false() {
        let mut props = Properties::new();
        props.set("exists", "yes");
        assert!(props.contains_key("exists"));
        assert!(!props.contains_key("nope"));
    }

    #[rstest]
    fn len_tracks_insertions_and_removals() {
        let mut props = Properties::new();
        props.set("a", "1");
        props.set("b", "2");
        assert_eq!(props.len(), 2);
        props.remove("a");
        assert_eq!(props.len(), 1);
    }

    #[rstest]
    fn iter_yields_all_entries() {
        let mut props = Properties::new();
        props.set("host", "localhost");
        props.set("port", "5432");

        let mut entries: Vec<(&str, &str)> = props.iter().collect();
        entries.sort_by_key(|(k, _)| *k);
        assert_eq!(entries, vec![("host", "localhost"), ("port", "5432")]);
    }

    #[rstest]
    fn debug_masks_password() {
        let mut props = Properties::new();
        props.set("user", "admin");
        props.set("password", "secret123");

        let debug = format!("{:?}", props);
        assert!(debug.contains("\"***\""));
        assert!(!debug.contains("secret123"));
        assert!(debug.contains("admin"));
    }

    #[rstest]
    fn debug_does_not_mask_token_named_non_secrets() {
        let mut props = Properties::new();
        props.set("iam_token_expiration", "870");
        props.set("iam_access_token_property_name", "authToken");

        let debug = format!("{:?}", props);
        assert!(debug.contains("870"));
        assert!(debug.contains("authToken"));
    }

    #[rstest]
    fn debug_shows_non_password_values() {
        let mut props = Properties::new();
        props.set("host", "db.example.com");

        let debug = format!("{:?}", props);
        assert!(debug.contains("db.example.com"));
    }

    #[rstest]
    fn clone_is_independent() {
        let mut props = Properties::new();
        props.set("key", "original");

        let mut clone = props.clone();
        clone.set("key", "modified");

        assert_eq!(props.get("key"), Some("original"));
        assert_eq!(clone.get("key"), Some("modified"));
    }

    #[rstest]
    fn default_is_empty() {
        let props = Properties::default();
        assert!(props.is_empty());
    }

    // =========================================================================
    // WrapperProperty tests
    // =========================================================================

    #[fixture]
    fn wrapper_prop() -> WrapperProperty {
        WrapperProperty::new("test_prop", Some("default"), "A test")
    }

    #[fixture]
    fn wrapper_prop_no_default() -> WrapperProperty {
        WrapperProperty::new("test_prop_no_default", None, "No default")
    }

    #[fixture]
    fn bool_wrapper_prop() -> WrapperProperty {
        WrapperProperty::new("bool_prop", Some("true"), "A bool property")
    }

    #[fixture]
    fn int_wrapper_prop() -> WrapperProperty {
        WrapperProperty::new("int_prop", Some("42"), "An int property")
    }

    #[fixture]
    fn port_wrapper_prop() -> WrapperProperty {
        WrapperProperty::new("port_prop", None, "A port property")
    }

    #[fixture]
    fn required_wrapper_prop() -> WrapperProperty {
        WrapperProperty::required("required_prop", None, "A required prop")
    }

    #[fixture]
    fn wrapper_prop_with_choices() -> WrapperProperty {
        WrapperProperty::with_choices("choice_prop", Some("a"), "Pick one", &["a", "b", "c"])
    }
    // -- get_string --

    #[rstest]
    fn get_string_returns_value_from_props() {
        let mut props = Properties::new();
        props.set("test_prop", "override");
        assert_eq!(wrapper_prop().get_string(&props), Some("override"));
    }

    #[rstest]
    fn get_string_falls_back_to_default() {
        let props = Properties::new();
        assert_eq!(wrapper_prop().get_string(&props), Some("default"));
    }

    #[rstest]
    fn get_string_returns_none_when_no_value_or_default() {
        let props = Properties::new();
        assert_eq!(wrapper_prop_no_default().get_string(&props), None);
    }

    // -- get_bool --

    #[rstest]
    #[case::true_lowercase("true", true)]
    #[case::true_uppercase("TRUE", true)]
    #[case::true_mixed("True", true)]
    #[case::false_value("false", false)]
    #[case::non_bool_string("yes", false)]
    #[case::empty("", false)]
    fn get_bool_parses_correctly(#[case] value: &str, #[case] expected: bool) {
        let mut props = Properties::new();
        props.set("bool_prop", value);
        assert_eq!(bool_wrapper_prop().get_bool(&props), expected);
    }

    #[rstest]
    fn get_bool_uses_default_when_not_set() {
        let props = Properties::new();
        assert!(bool_wrapper_prop().get_bool(&props));
    }

    #[rstest]
    fn get_bool_returns_false_when_no_value_or_default() {
        let props = Properties::new();
        assert!(!wrapper_prop_no_default().get_bool(&props));
    }

    // -- get_i64 --

    #[rstest]
    fn get_i64_parses_value_from_props() {
        let mut props = Properties::new();
        props.set("int_prop", "99");
        assert_eq!(int_wrapper_prop().get_i64(&props), Some(99));
    }

    #[rstest]
    fn get_i64_uses_default_when_not_set() {
        let props = Properties::new();
        assert_eq!(int_wrapper_prop().get_i64(&props), Some(42));
    }

    #[rstest]
    fn get_i64_returns_none_for_non_numeric() {
        let mut props = Properties::new();
        props.set("int_prop", "not_a_number");
        assert_eq!(int_wrapper_prop().get_i64(&props), None);
    }

    #[rstest]
    fn get_i64_returns_none_when_no_value_or_default() {
        let props = Properties::new();
        assert_eq!(wrapper_prop_no_default().get_i64(&props), None);
    }

    #[rstest]
    fn get_i64_handles_negative_values() {
        let mut props = Properties::new();
        props.set("int_prop", "-100");
        assert_eq!(int_wrapper_prop().get_i64(&props), Some(-100));
    }

    #[rstest]
    fn get_i64_returns_none_for_overflow() {
        let mut props = Properties::new();
        props.set("int_prop", "99999999999999999999999");
        assert_eq!(int_wrapper_prop().get_i64(&props), None);
    }

    // -- get_port --

    #[rstest]
    #[case::in_range("3306", Some(3306))]
    #[case::highest("65535", Some(65535))]
    #[case::lowest("1", Some(1))]
    #[case::zero("0", None)]
    #[case::negative("-1", None)]
    #[case::above_u16_max("70000", None)]
    #[case::u16_max_plus_one("65536", None)]
    #[case::non_numeric("not_a_number", None)]
    #[case::empty("", None)]
    fn get_port_accepts_only_the_tcp_range(#[case] value: &str, #[case] expected: Option<u16>) {
        let mut props = Properties::new();
        props.set("port_prop", value);
        assert_eq!(port_wrapper_prop().get_port(&props), expected);
    }

    #[rstest]
    fn get_port_returns_none_when_not_set() {
        let props = Properties::new();
        assert_eq!(port_wrapper_prop().get_port(&props), None);
    }

    // -- get_positive_ms --

    #[rstest]
    #[case::positive("5000", 5000)]
    #[case::negative("-100", 42)]
    #[case::zero("0", 42)]
    #[case::non_numeric("not_a_number", 42)]
    #[case::overflow("99999999999999999999999", 42)]
    fn get_positive_ms_falls_back_on_unusable_values(#[case] value: &str, #[case] expected: u64) {
        let mut props = Properties::new();
        props.set("int_prop", value);
        assert_eq!(int_wrapper_prop().get_positive_ms(&props, 42), expected);
    }

    #[rstest]
    fn get_positive_ms_uses_property_default_when_not_set() {
        let props = Properties::new();
        assert_eq!(int_wrapper_prop().get_positive_ms(&props, 7), 42);
    }

    #[rstest]
    fn get_positive_ms_uses_fallback_when_no_value_or_default() {
        let props = Properties::new();
        assert_eq!(wrapper_prop_no_default().get_positive_ms(&props, 7), 7);
    }

    // -- set --

    #[rstest]
    fn wrapper_property_set_writes_to_props() {
        let prop_def = wrapper_prop();
        let mut props = Properties::new();
        prop_def.set(&mut props, "new_value");
        assert_eq!(props.get(prop_def.name), Some("new_value"));
    }

    #[rstest]
    fn wrapper_property_set_overwrites() {
        let prop_def = wrapper_prop();
        let mut props = Properties::new();
        prop_def.set(&mut props, "first");
        prop_def.set(&mut props, "second");
        assert_eq!(props.get(prop_def.name), Some("second"));
    }

    // -- Constructor variants --

    #[rstest]
    fn required_property_has_required_flag() {
        assert!(required_wrapper_prop().required);
        assert!(!wrapper_prop().required);
    }

    #[rstest]
    fn with_choices_stores_choices() {
        let prop = wrapper_prop_with_choices();
        assert_eq!(prop.choices, Some(&["a", "b", "c"] as &[&str]));
        assert_eq!(prop.default_value, Some("a"));
        assert!(!prop.required);
    }

    #[rstest]
    fn new_property_has_no_choices() {
        assert!(wrapper_prop().choices.is_none());
    }

    // -- Properties with String-typed keys/values --

    #[rstest]
    fn set_accepts_string_and_str() {
        let mut props = Properties::new();
        props.set(String::from("key1"), String::from("val1"));
        props.set("key2", "val2");
        assert_eq!(props.get("key1"), Some("val1"));
        assert_eq!(props.get("key2"), Some("val2"));
    }
}
