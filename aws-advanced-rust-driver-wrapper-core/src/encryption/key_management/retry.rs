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

//! Retry classification and backoff for KMS calls, as pure free functions so
//! they can be unit-tested without a live client or a clock.

use jiff::Span;

/// The largest a single backoff delay may grow to, in seconds. This cap wins even
/// when the configured base delay is larger.
const MAX_BACKOFF_SEC: f64 = 20.0;
/// The fraction of the exponential delay used as the jitter amplitude.
const JITTER_RATIO: f64 = 0.25;

/// A KMS error code worth retrying. These name transient conditions where the
/// same request may succeed on a later attempt.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KmsErrorCode {
    /// The request was throttled.
    Throttling,
    /// A service limit was exceeded.
    LimitExceeded,
    /// An internal KMS error.
    KmsInternal,
    /// The named key was momentarily unavailable.
    KeyUnavailable,
    /// A dependency of KMS timed out.
    DependencyTimeout,
    /// The request timed out.
    RequestTimeout,
    /// KMS was unavailable.
    ServiceUnavailable,
    /// A generic internal failure.
    InternalFailure,
}

impl KmsErrorCode {
    /// Resolves a KMS error code name to a retryable variant, or `None` when the
    /// code is not one of the retryable set.
    pub fn from_code(code: &str) -> Option<Self> {
        let resolved = match code {
            "ThrottlingException" => Self::Throttling,
            "LimitExceededException" => Self::LimitExceeded,
            "KMSInternalException" => Self::KmsInternal,
            "KeyUnavailableException" => Self::KeyUnavailable,
            "DependencyTimeoutException" => Self::DependencyTimeout,
            "RequestTimeout" => Self::RequestTimeout,
            "ServiceUnavailable" => Self::ServiceUnavailable,
            "InternalFailure" => Self::InternalFailure,
            _ => return None,
        };
        Some(resolved)
    }
}

/// A classified KMS failure, used only to decide whether a call is worth
/// retrying. The real SDK error is mapped into one of these by the key manager.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KmsFailure {
    /// A connection-level failure (connection refused, timeout, reset).
    Networking,
    /// An HTTP response carrying a status code.
    HttpStatus(u16),
    /// A recognised retryable KMS error code.
    Code(KmsErrorCode),
    /// Any other failure, including unrecognised error codes.
    Other,
}

/// Whether `failure` is worth retrying.
///
/// Networking failures, HTTP 5xx and 429, and the recognised retryable KMS codes
/// retry. HTTP 400 and any other failure do not.
pub fn is_retryable(failure: &KmsFailure) -> bool {
    match failure {
        KmsFailure::Networking => true,
        KmsFailure::HttpStatus(status) => *status >= 500 || *status == 429,
        KmsFailure::Code(_) => true,
        KmsFailure::Other => false,
    }
}

/// Whether `failure` means KMS throttled the request: a throttling or
/// limit-exceeded code, or HTTP 429.
pub fn is_throttling(failure: &KmsFailure) -> bool {
    matches!(
        failure,
        KmsFailure::Code(KmsErrorCode::Throttling | KmsErrorCode::LimitExceeded)
            | KmsFailure::HttpStatus(429)
    )
}

/// The delay before retry attempt `attempt` (zero-based).
///
/// The delay is `base * 2^attempt`, adjusted by up to a quarter in either
/// direction by `jitter_roll` (expected in `[0.0, 1.0)`), floored at the base
/// delay and capped at twenty seconds. The cap wins even when the base is larger,
/// and the function is fully determined by `jitter_roll`, so the production caller
/// supplies a random roll while tests supply explicit ones.
pub fn backoff(base: Span, attempt: u32, jitter_roll: f64) -> Span {
    let base_sec = span_to_seconds(base);
    let exponential = base_sec * 2f64.powi(attempt as i32);
    let jitter = exponential * JITTER_RATIO * (jitter_roll * 2.0 - 1.0);
    let delay = (exponential + jitter).max(base_sec);
    let delay = delay.min(MAX_BACKOFF_SEC);
    // Preserve sub-second precision by rounding to whole milliseconds.
    let millis = (delay * 1000.0).round() as i64;
    Span::new().milliseconds(millis)
}

/// Converts a span to a floating-point number of seconds. Backoff spans are built
/// from seconds and milliseconds only, so a day-anchored total is unnecessary.
fn span_to_seconds(span: Span) -> f64 {
    let seconds = span.get_seconds() as f64;
    let millis = span.get_milliseconds() as f64;
    let minutes = span.get_minutes() as f64;
    let hours = span.get_hours() as f64;
    hours * 3600.0 + minutes * 60.0 + seconds + millis / 1000.0
}

#[cfg(all(test, feature = "kms"))]
mod tests {
    use super::*;
    use rstest::rstest;

    #[rstest]
    #[case(KmsFailure::Networking, true)]
    #[case(KmsFailure::HttpStatus(500), true)]
    #[case(KmsFailure::HttpStatus(503), true)]
    #[case(KmsFailure::HttpStatus(429), true)]
    #[case(KmsFailure::HttpStatus(400), false)]
    #[case(KmsFailure::HttpStatus(404), false)]
    #[case(KmsFailure::Code(KmsErrorCode::Throttling), true)]
    #[case(KmsFailure::Code(KmsErrorCode::LimitExceeded), true)]
    #[case(KmsFailure::Code(KmsErrorCode::KmsInternal), true)]
    #[case(KmsFailure::Code(KmsErrorCode::KeyUnavailable), true)]
    #[case(KmsFailure::Code(KmsErrorCode::DependencyTimeout), true)]
    #[case(KmsFailure::Code(KmsErrorCode::RequestTimeout), true)]
    #[case(KmsFailure::Code(KmsErrorCode::ServiceUnavailable), true)]
    #[case(KmsFailure::Code(KmsErrorCode::InternalFailure), true)]
    #[case(KmsFailure::Other, false)]
    fn classifies_failures(#[case] failure: KmsFailure, #[case] expected: bool) {
        assert_eq!(is_retryable(&failure), expected);
    }

    #[rstest]
    #[case(KmsFailure::Code(KmsErrorCode::Throttling), true)]
    #[case(KmsFailure::Code(KmsErrorCode::LimitExceeded), true)]
    #[case(KmsFailure::HttpStatus(429), true)]
    #[case(KmsFailure::Networking, false)]
    #[case(KmsFailure::HttpStatus(503), false)]
    #[case(KmsFailure::Code(KmsErrorCode::KmsInternal), false)]
    #[case(KmsFailure::Code(KmsErrorCode::ServiceUnavailable), false)]
    #[case(KmsFailure::HttpStatus(400), false)]
    #[case(KmsFailure::Other, false)]
    fn identifies_throttling(#[case] failure: KmsFailure, #[case] expected: bool) {
        assert_eq!(is_throttling(&failure), expected);
    }

    #[rstest]
    #[case("ThrottlingException", Some(KmsErrorCode::Throttling))]
    #[case("LimitExceededException", Some(KmsErrorCode::LimitExceeded))]
    #[case("KMSInternalException", Some(KmsErrorCode::KmsInternal))]
    #[case("KeyUnavailableException", Some(KmsErrorCode::KeyUnavailable))]
    #[case("DependencyTimeoutException", Some(KmsErrorCode::DependencyTimeout))]
    #[case("RequestTimeout", Some(KmsErrorCode::RequestTimeout))]
    #[case("ServiceUnavailable", Some(KmsErrorCode::ServiceUnavailable))]
    #[case("InternalFailure", Some(KmsErrorCode::InternalFailure))]
    #[case("AccessDeniedException", None)]
    #[case("ValidationException", None)]
    #[case("", None)]
    fn resolves_error_codes(#[case] code: &str, #[case] expected: Option<KmsErrorCode>) {
        assert_eq!(KmsErrorCode::from_code(code), expected);
    }

    fn seconds_of(span: Span) -> f64 {
        super::span_to_seconds(span)
    }

    #[rstest]
    // At jitter_roll 0.5 the jitter term is zero, so the delay is exactly the
    // exponential value.
    #[case(0, 0.5, 1.0)]
    #[case(1, 0.5, 2.0)]
    #[case(2, 0.5, 4.0)]
    fn backoff_at_midpoint_is_the_exponential(
        #[case] attempt: u32,
        #[case] roll: f64,
        #[case] expected_sec: f64,
    ) {
        let base = Span::new().seconds(1);
        let delay = seconds_of(backoff(base, attempt, roll));
        assert!((delay - expected_sec).abs() < 1e-6, "got {delay}");
    }

    #[rstest]
    // At jitter_roll ~1.0 the jitter is +25%, so the delay is exponential * 1.25.
    #[case(1, 2.5)]
    #[case(2, 5.0)]
    fn backoff_near_one_is_the_upper_end(#[case] attempt: u32, #[case] expected_sec: f64) {
        let base = Span::new().seconds(1);
        // Just under 1.0 so the roll stays in range; the delay rounds to the +25% end.
        let delay = seconds_of(backoff(base, attempt, 0.999_999));
        assert!((delay - expected_sec).abs() < 1e-2, "got {delay}");
    }

    #[test]
    fn backoff_at_zero_roll_is_floored_at_base() {
        // At attempt 0 the exponential equals the base; a -25% jitter would drop
        // below the base, so the floor pins it to the base delay.
        let base = Span::new().seconds(1);
        let delay = seconds_of(backoff(base, 0, 0.0));
        assert!((delay - 1.0).abs() < 1e-6, "got {delay}");
    }

    #[test]
    fn backoff_lower_end_tracks_the_minus_quarter_jitter() {
        // At attempt 2 the exponential is 4s; a -25% jitter gives 3s, which is
        // above the 1s base, so the floor does not apply.
        let base = Span::new().seconds(1);
        let delay = seconds_of(backoff(base, 2, 0.0));
        assert!((delay - 3.0).abs() < 1e-6, "got {delay}");
    }

    #[test]
    fn backoff_is_capped_at_twenty_seconds_for_a_high_attempt() {
        let base = Span::new().seconds(1);
        let delay = seconds_of(backoff(base, 10, 0.999_999));
        assert!((delay - 20.0).abs() < 1e-6, "got {delay}");
    }

    #[test]
    fn backoff_cap_wins_over_a_large_base() {
        // The configured base is larger than the cap; the cap still wins.
        let base = Span::new().seconds(60);
        let delay = seconds_of(backoff(base, 0, 0.5));
        assert!((delay - 20.0).abs() < 1e-6, "got {delay}");
    }

    #[test]
    fn backoff_keeps_sub_second_precision() {
        let base = Span::new().milliseconds(1);
        let delay = seconds_of(backoff(base, 0, 0.5));
        assert!((delay - 0.001).abs() < 1e-9, "got {delay}");
    }
}
