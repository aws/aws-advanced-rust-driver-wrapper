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
/// Mirrors Java's `Properties` usage: a flat `HashMap<String, String>` that
/// `WrapperProperty` constants read from with typed accessors.
#[derive(Clone, Default)]
pub struct Properties {
    inner: HashMap<String, String>,
}

impl fmt::Debug for Properties {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut map = f.debug_map();
        for (k, v) in &self.inner {
            if k == "password" {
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
/// Mirrors Java's `AwsWrapperProperty`. Use the typed accessors (`get_string`, `get_bool`, etc.)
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

    pub fn set(&self, props: &mut Properties, value: impl Into<String>) {
        props.set(self.name, value);
    }
}
