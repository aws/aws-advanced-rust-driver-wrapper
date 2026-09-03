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

//! Database credentials retrieved from an AWS Secrets Manager secret.

/// Database credentials retrieved from an AWS Secrets Manager secret.
///
/// Holds the username and password parsed from the JSON secret along with the
/// timestamp at which the cached credentials should be considered expired.
///
/// This mirrors the Java `AwsSecretsManagerConnectionPlugin.Secret` inner class.
/// It is shared by every Secrets Manager plugin variant and is the value type
/// stored in the shared `StorageService` secrets cache.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Secret {
    username: String,
    password: String,
    expiration: jiff::Timestamp,
}

impl Secret {
    /// Create a new `Secret` from a username, password, and expiration timestamp.
    pub fn new(
        username: impl Into<String>,
        password: impl Into<String>,
        expiration: jiff::Timestamp,
    ) -> Self {
        Self {
            username: username.into(),
            password: password.into(),
            expiration,
        }
    }

    /// The username for the database connection.
    pub fn username(&self) -> &str {
        &self.username
    }

    /// The password for the database connection.
    pub fn password(&self) -> &str {
        &self.password
    }

    /// The timestamp at which these cached credentials expire.
    pub fn expiration(&self) -> jiff::Timestamp {
        self.expiration
    }

    /// Returns `true` if the current time has passed the secret's expiration.
    pub fn is_expired(&self) -> bool {
        jiff::Timestamp::now() > self.expiration
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use jiff::{Span, Timestamp};

    /// A fixed, arbitrary timestamp used where the exact value does not matter.
    fn fixed_timestamp() -> Timestamp {
        Timestamp::from_second(1_000_000).unwrap()
    }

    #[test]
    fn new_stores_all_fields() {
        let expiration = fixed_timestamp();
        let secret = Secret::new("user", "pass", expiration);

        assert_eq!(secret.username(), "user");
        assert_eq!(secret.password(), "pass");
        assert_eq!(secret.expiration(), expiration);
    }

    #[test]
    fn new_accepts_owned_and_borrowed_strings() {
        let expiration = fixed_timestamp();
        let from_str = Secret::new("user", "pass", expiration);
        let from_string = Secret::new(String::from("user"), String::from("pass"), expiration);

        assert_eq!(from_str, from_string);
    }

    #[test]
    fn accessors_return_expected_values() {
        let expiration = fixed_timestamp();
        let secret = Secret::new("admin", "s3cr3t", expiration);

        assert_eq!(secret.username(), "admin");
        assert_eq!(secret.password(), "s3cr3t");
        assert_eq!(secret.expiration(), expiration);
    }

    #[test]
    fn is_expired_returns_true_for_past_expiration() {
        // A timestamp far in the past is always expired relative to `now()`.
        let secret = Secret::new("user", "pass", fixed_timestamp());
        assert!(secret.is_expired());
    }

    #[test]
    fn is_expired_returns_false_for_future_expiration() {
        let future = Timestamp::now()
            .checked_add(Span::new().hours(1))
            .expect("adding one hour should not overflow");
        let secret = Secret::new("user", "pass", future);
        assert!(!secret.is_expired());
    }

    #[test]
    fn clone_produces_equal_secret() {
        let secret = Secret::new("user", "pass", fixed_timestamp());
        assert_eq!(secret.clone(), secret);
    }

    #[test]
    fn secrets_with_different_fields_are_not_equal() {
        let expiration = fixed_timestamp();
        let base = Secret::new("user", "pass", expiration);

        assert_ne!(base, Secret::new("other", "pass", expiration));
        assert_ne!(base, Secret::new("user", "other", expiration));
        assert_ne!(
            base,
            Secret::new("user", "pass", Timestamp::from_second(2_000_000).unwrap())
        );
    }
}
