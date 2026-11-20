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

//! Home region and reachable-region regions for Aurora Global Databases.
//!
//! A global cluster spans regions, so anything choosing a host in one needs to
//! answer three questions: which region is home, which regions can this
//! application reach at all, and where does a given host sit relative to home.
//! [`Regions`] resolves that once per connection and answers them after.
//!
//! The regions deliberately does not know which connection property supplied the
//! home region. Callers pass the value they read, so a plugin family can name its
//! own property without forcing every other family to share it.

use std::collections::HashSet;

use crate::errors::plugin_error::PluginError;
use crate::properties::Properties;
use crate::property_definition::GDB_ACCESSIBLE_REGIONS;
use crate::rds_utils;

/// Where a host sits relative to the home region.
///
/// Absent when the host's region cannot be read from its endpoint, which is a
/// third outcome rather than "not home": a custom-domain or global endpoint
/// carries no region, and treating that as out-of-home would silently route
/// traffic by a guess.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RegionPosition {
    /// The host is in the home region.
    InHome,
    /// The host is in a region other than home.
    OutOfHome,
}

/// The resolved home region and reachable-region restriction for one connection.
#[derive(Debug, Clone)]
pub struct Regions {
    home_region: String,
    /// `None` means no restriction, not "nothing is reachable".
    accessible_regions: Option<HashSet<String>>,
}

impl Regions {
    /// Resolve the regions from configuration.
    ///
    /// `home_region_prop` is the value of whichever property the caller owns, and
    /// wins when set. Otherwise the region is read from `initial_host`, which only
    /// works for endpoints that carry one — notably *not* a global writer cluster
    /// endpoint, where the region slot holds the literal `global`. Connecting
    /// through one of those therefore requires the property.
    pub fn resolve(
        home_region_prop: Option<&str>,
        initial_host: &str,
        props: &Properties,
    ) -> Result<Self, PluginError> {
        let home_region = Self::resolve_home_region(home_region_prop, initial_host)?;
        let accessible_regions = Self::resolve_accessible_regions(props)?;

        if let Some(regions) = &accessible_regions
            && !regions.contains(&home_region.to_lowercase())
        {
            let mut listed: Vec<&str> = regions.iter().map(String::as_str).collect();
            listed.sort_unstable();
            return Err(PluginError::configuration(format!(
                "global database failover: the home region '{home_region}' is not among the \
                 reachable regions [{}] configured in '{}'. Failover could never place the \
                 connection in the home region. Add it to the list, or set a home region the \
                 application can reach.",
                listed.join(", "),
                GDB_ACCESSIBLE_REGIONS.name,
            )));
        }

        Ok(Self {
            home_region,
            accessible_regions,
        })
    }

    fn resolve_home_region(
        home_region_prop: Option<&str>,
        initial_host: &str,
    ) -> Result<String, PluginError> {
        if let Some(configured) = home_region_prop.map(str::trim).filter(|v| !v.is_empty()) {
            // A misspelled region would otherwise be taken at face value and match
            // no host, leaving every failover target classified as out-of-home.
            if !rds_utils::is_valid_region(configured) {
                return Err(PluginError::configuration(format!(
                    "global database failover: '{configured}' is not an AWS region this build \
                     recognizes. Check the spelling, or update the wrapper if the region \
                     launched recently."
                )));
            }
            return Ok(configured.to_string());
        }

        let url_type = rds_utils::identify_rds_type(initial_host);
        if !url_type.has_region() {
            return Err(PluginError::configuration(format!(
                "global database failover: the home region cannot be read from '{initial_host}', \
                 because this kind of endpoint does not carry one. Configure the home region \
                 explicitly."
            )));
        }

        rds_utils::get_rds_region(initial_host).ok_or_else(|| {
            PluginError::configuration(format!(
                "global database failover: no AWS region could be read from '{initial_host}'. \
                 Configure the home region explicitly."
            ))
        })
    }

    fn resolve_accessible_regions(
        props: &Properties,
    ) -> Result<Option<HashSet<String>>, PluginError> {
        let regions = rds_utils::parse_accessible_regions(GDB_ACCESSIBLE_REGIONS.get_string(props));

        if let Some(regions) = &regions {
            let mut invalid: Vec<&str> = regions
                .iter()
                .filter(|region| !rds_utils::is_valid_region(region))
                .map(String::as_str)
                .collect();
            if !invalid.is_empty() {
                invalid.sort_unstable();
                return Err(PluginError::configuration(format!(
                    "global database failover: '{}' lists values that are not AWS regions \
                     this build recognizes: [{}]. Check the spelling, or update the wrapper \
                     if they launched recently.",
                    GDB_ACCESSIBLE_REGIONS.name,
                    invalid.join(", "),
                )));
            }
        }

        Ok(regions)
    }

    /// The resolved home region.
    pub fn home_region(&self) -> &str {
        &self.home_region
    }

    /// Where `host` sits relative to the home region, or `None` when its region
    /// cannot be read from the endpoint.
    pub fn region_position(&self, host: &str) -> Option<RegionPosition> {
        let region = rds_utils::get_rds_region(host)?;
        Some(if region.eq_ignore_ascii_case(&self.home_region) {
            RegionPosition::InHome
        } else {
            RegionPosition::OutOfHome
        })
    }

    /// Whether `host` is in a region the application can reach.
    ///
    /// True for every host when no restriction is configured. Once one is, a host
    /// whose region cannot be read is excluded: the restriction exists because
    /// some regions are unroutable, so an unverifiable host is not worth dialling.
    pub fn is_in_accessible_region(&self, host: &str) -> bool {
        let Some(regions) = &self.accessible_regions else {
            return true;
        };
        rds_utils::get_rds_region(host)
            .is_some_and(|region| regions.contains(&region.to_lowercase()))
    }

    /// The configured reachable regions, if the connection restricts them.
    pub fn accessible_regions(&self) -> Option<&HashSet<String>> {
        self.accessible_regions.as_ref()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rstest::rstest;

    const EAST_WRITER_CLUSTER: &str = "db.cluster-xyz.us-east-1.rds.amazonaws.com";
    const EAST_INSTANCE: &str = "i-1.xyz.us-east-1.rds.amazonaws.com";
    const WEST_INSTANCE: &str = "i-2.abc.us-west-2.rds.amazonaws.com";
    const EU_INSTANCE: &str = "i-3.def.eu-west-1.rds.amazonaws.com";
    const GLOBAL_CLUSTER: &str = "gdb.global-xyz.global.rds.amazonaws.com";
    const CUSTOM_DOMAIN: &str = "db.internal.example.com";

    fn props(pairs: &[(&str, &str)]) -> Properties {
        let mut props = Properties::new();
        for (name, value) in pairs {
            props.set(*name, *value);
        }
        props
    }

    fn resolved(home: Option<&str>, initial_host: &str, pairs: &[(&str, &str)]) -> Regions {
        Regions::resolve(home, initial_host, &props(pairs)).expect("regions resolve")
    }

    // ─── Home region resolution ──────────────────────────────────────────────

    #[test]
    fn the_home_region_is_read_from_the_endpoint() {
        assert_eq!(
            resolved(None, EAST_WRITER_CLUSTER, &[]).home_region(),
            "us-east-1"
        );
    }

    #[test]
    fn an_explicit_home_region_wins_over_the_endpoint() {
        assert_eq!(
            resolved(Some("us-west-2"), EAST_WRITER_CLUSTER, &[]).home_region(),
            "us-west-2"
        );
    }

    #[rstest]
    #[case::blank("")]
    #[case::whitespace("   ")]
    fn a_blank_home_region_falls_back_to_the_endpoint(#[case] configured: &str) {
        assert_eq!(
            resolved(Some(configured), EAST_WRITER_CLUSTER, &[]).home_region(),
            "us-east-1"
        );
    }

    #[test]
    fn surrounding_whitespace_is_trimmed() {
        assert_eq!(
            resolved(Some("  us-west-2  "), EAST_WRITER_CLUSTER, &[]).home_region(),
            "us-west-2"
        );
    }

    #[test]
    fn a_misspelled_home_region_is_rejected() {
        let err = Regions::resolve(Some("us-esat-1"), EAST_WRITER_CLUSTER, &props(&[]))
            .expect_err("a typo cannot be honoured")
            .to_string();

        assert!(err.contains("us-esat-1"), "{err}");
        assert!(
            err.contains("not an AWS region this build recognizes"),
            "{err}"
        );
    }

    #[test]
    fn a_global_endpoint_requires_an_explicit_home_region() {
        // A global writer cluster endpoint carries "global" where a region would be,
        // so there is nothing to infer from.
        let err = Regions::resolve(None, GLOBAL_CLUSTER, &props(&[]))
            .expect_err("the region is not in the endpoint")
            .to_string();

        assert!(err.contains("does not carry one"), "{err}");
    }

    #[test]
    fn a_global_endpoint_works_once_the_home_region_is_configured() {
        assert_eq!(
            resolved(Some("us-east-1"), GLOBAL_CLUSTER, &[]).home_region(),
            "us-east-1"
        );
    }

    #[test]
    fn a_custom_domain_requires_an_explicit_home_region() {
        let err = Regions::resolve(None, CUSTOM_DOMAIN, &props(&[]))
            .expect_err("a custom domain carries no region")
            .to_string();

        assert!(err.contains("does not carry one"), "{err}");
    }

    // ─── Reachable regions ───────────────────────────────────────────────────

    #[test]
    fn no_restriction_means_every_region_is_reachable() {
        let regions = resolved(None, EAST_WRITER_CLUSTER, &[]);

        assert!(regions.accessible_regions().is_none());
        assert!(regions.is_in_accessible_region(WEST_INSTANCE));
        assert!(regions.is_in_accessible_region(EU_INSTANCE));
        // Even a host with no readable region, since nothing is being excluded.
        assert!(regions.is_in_accessible_region(CUSTOM_DOMAIN));
    }

    #[test]
    fn a_restriction_excludes_other_regions() {
        let regions = resolved(
            None,
            EAST_WRITER_CLUSTER,
            &[(GDB_ACCESSIBLE_REGIONS.name, "us-east-1,us-west-2")],
        );

        assert!(regions.is_in_accessible_region(EAST_INSTANCE));
        assert!(regions.is_in_accessible_region(WEST_INSTANCE));
        assert!(!regions.is_in_accessible_region(EU_INSTANCE));
    }

    #[test]
    fn a_restriction_excludes_hosts_with_no_readable_region() {
        // The restriction exists because some regions are unroutable, so a host
        // that cannot be placed is not worth an attempt.
        let regions = resolved(
            None,
            EAST_WRITER_CLUSTER,
            &[(GDB_ACCESSIBLE_REGIONS.name, "us-east-1")],
        );

        assert!(!regions.is_in_accessible_region(CUSTOM_DOMAIN));
    }

    #[test]
    fn a_restriction_ignores_case_and_spacing() {
        let regions = resolved(
            None,
            EAST_WRITER_CLUSTER,
            &[(GDB_ACCESSIBLE_REGIONS.name, " US-EAST-1 , us-west-2 ")],
        );

        assert!(regions.is_in_accessible_region(EAST_INSTANCE));
        assert!(regions.is_in_accessible_region(WEST_INSTANCE));
    }

    #[test]
    fn a_misspelled_reachable_region_is_rejected() {
        let err = Regions::resolve(
            None,
            EAST_WRITER_CLUSTER,
            &props(&[(GDB_ACCESSIBLE_REGIONS.name, "us-east-1,us-wset-2")]),
        )
        .expect_err("a typo cannot be honoured")
        .to_string();

        assert!(err.contains("us-wset-2"), "{err}");
    }

    #[test]
    fn the_home_region_must_be_reachable() {
        // Otherwise failover could never return the connection to the home region,
        // and every mode that prefers home would spin until it timed out.
        let err = Regions::resolve(
            Some("us-east-1"),
            EAST_WRITER_CLUSTER,
            &props(&[(GDB_ACCESSIBLE_REGIONS.name, "us-west-2,eu-west-1")]),
        )
        .expect_err("home is unreachable")
        .to_string();

        assert!(err.contains("us-east-1"), "{err}");
        assert!(err.contains("not among the reachable regions"), "{err}");
    }

    #[test]
    fn the_home_region_membership_check_ignores_case() {
        let resolved = Regions::resolve(
            Some("US-EAST-1"),
            EAST_WRITER_CLUSTER,
            &props(&[(GDB_ACCESSIBLE_REGIONS.name, "us-east-1")]),
        );

        assert!(resolved.is_ok(), "{:?}", resolved.err());
    }

    // ─── Position relative to home ───────────────────────────────────────────

    #[rstest]
    #[case::home(EAST_INSTANCE, Some(RegionPosition::InHome))]
    #[case::other_region(WEST_INSTANCE, Some(RegionPosition::OutOfHome))]
    #[case::far_region(EU_INSTANCE, Some(RegionPosition::OutOfHome))]
    #[case::no_readable_region(CUSTOM_DOMAIN, None)]
    #[case::global_endpoint(GLOBAL_CLUSTER, None)]
    fn region_position_places_a_host(#[case] host: &str, #[case] expected: Option<RegionPosition>) {
        assert_eq!(
            resolved(Some("us-east-1"), EAST_WRITER_CLUSTER, &[]).region_position(host),
            expected
        );
    }

    #[test]
    fn home_region_comparison_ignores_case() {
        let regions = resolved(Some("US-East-1"), EAST_WRITER_CLUSTER, &[]);
        assert_eq!(
            regions.region_position(EAST_INSTANCE),
            Some(RegionPosition::InHome)
        );
    }
}
