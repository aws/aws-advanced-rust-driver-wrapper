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

//! Host and port resolution shared by the plugins that generate RDS IAM tokens.

use crate::host_info::HostSpec;

/// Resolve the host used to generate the token.
/// Priority: the `iamHost` override, then the target host.
pub(crate) fn get_iam_host(iam_host: Option<&str>, host_spec: &HostSpec) -> String {
    match iam_host {
        Some(host) if !host.is_empty() => host.to_string(),
        _ => host_spec.host.clone(),
    }
}

/// Resolve the port used to generate the token.
/// Priority: the `iamDefaultPort` override, then the target port, then the dialect default.
pub(crate) fn get_iam_port(
    iam_default_port: Option<i64>,
    host_spec: &HostSpec,
    dialect_default_port: u16,
) -> u16 {
    if let Some(port) = iam_default_port
        && port > 0
        && port <= u16::MAX as i64
    {
        return port as u16;
    }

    if host_spec.is_port_specified() {
        return host_spec.port;
    }

    dialect_default_port
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::host_info::{HostRole, NO_PORT};
    use rstest::*;

    const DIALECT_DEFAULT_PORT: u16 = 5432;

    fn host_spec(host: &str, port: u16) -> HostSpec {
        HostSpec::new(
            "instance-1".to_string(),
            host.to_string(),
            port,
            HostRole::Writer,
            100,
        )
    }

    #[rstest]
    fn get_iam_host_prefers_the_override() {
        let spec = host_spec("db.us-east-1.rds.amazonaws.com", 5432);
        assert_eq!(
            get_iam_host(Some("override.example.com"), &spec),
            "override.example.com"
        );
    }

    #[rstest]
    #[case::none(None)]
    #[case::empty(Some(""))]
    fn get_iam_host_falls_back_to_the_target_host(#[case] iam_host: Option<&str>) {
        let spec = host_spec("db.us-east-1.rds.amazonaws.com", 5432);
        assert_eq!(
            get_iam_host(iam_host, &spec),
            "db.us-east-1.rds.amazonaws.com"
        );
    }

    #[rstest]
    #[case::override_wins(Some(5432), 3306, 5432)]
    #[case::target_port(None, 3306, 3306)]
    #[case::dialect_default(None, NO_PORT, DIALECT_DEFAULT_PORT)]
    #[case::negative_override(Some(-1), NO_PORT, DIALECT_DEFAULT_PORT)]
    #[case::zero_override(Some(0), NO_PORT, DIALECT_DEFAULT_PORT)]
    #[case::above_u16_max(Some(70000), NO_PORT, DIALECT_DEFAULT_PORT)]
    #[case::u16_max_plus_two(Some(65537), NO_PORT, DIALECT_DEFAULT_PORT)]
    fn get_iam_port_resolution(
        #[case] iam_default_port: Option<i64>,
        #[case] target_port: u16,
        #[case] expected: u16,
    ) {
        let spec = host_spec("db.us-east-1.rds.amazonaws.com", target_port);
        assert_eq!(
            get_iam_port(iam_default_port, &spec, DIALECT_DEFAULT_PORT),
            expected
        );
    }
}
