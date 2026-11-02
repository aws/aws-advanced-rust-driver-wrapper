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

//! Which hosts count as an acceptable failover target in a global cluster.
//!
//! Single-region failover only has to filter by role. A global cluster's topology
//! spans regions, so eligibility gains a second axis, and the modes are the
//! meaningful combinations of the two:
//!
//! |              | home only                  | outside home only                 | any region             |
//! |--------------|----------------------------|-----------------------------------|------------------------|
//! | writer only  | [`StrictWriter`] covers every region, see below                                        |||
//! | reader only  | [`StrictHomeReader`]       | [`StrictOutOfHomeReader`]         | [`StrictAnyReader`]    |
//! | either role  | [`HomeReaderOrWriter`]     | [`OutOfHomeReaderOrWriter`]       | [`AnyReaderOrWriter`]  |
//!
//! The writer row has a single entry because a global cluster has exactly one
//! writer, in one region. Whether to take it is a choice; which region to take it
//! in is not.
//!
//! [`StrictWriter`]: GdbFailoverMode::StrictWriter
//! [`StrictHomeReader`]: GdbFailoverMode::StrictHomeReader
//! [`StrictOutOfHomeReader`]: GdbFailoverMode::StrictOutOfHomeReader
//! [`StrictAnyReader`]: GdbFailoverMode::StrictAnyReader
//! [`HomeReaderOrWriter`]: GdbFailoverMode::HomeReaderOrWriter
//! [`OutOfHomeReaderOrWriter`]: GdbFailoverMode::OutOfHomeReaderOrWriter
//! [`AnyReaderOrWriter`]: GdbFailoverMode::AnyReaderOrWriter

use crate::errors::plugin_error::PluginError;
use crate::gdb::RegionPosition;
use crate::host_info::HostRole;

/// An acceptable failover target, as a role filter crossed with a region filter.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GdbFailoverMode {
    /// Only the writer, in whichever region it was elected.
    StrictWriter,
    /// Only a reader in the home region.
    StrictHomeReader,
    /// Only a reader outside the home region. The mode to pick when losing the
    /// home region is the scenario being planned for.
    StrictOutOfHomeReader,
    /// Only a reader, in any region.
    StrictAnyReader,
    /// The writer, or a reader in the home region.
    HomeReaderOrWriter,
    /// The writer, or a reader outside the home region.
    OutOfHomeReaderOrWriter,
    /// Any host in any region.
    AnyReaderOrWriter,
}

impl GdbFailoverMode {
    /// Every mode, in the order the documentation presents them.
    pub const ALL: &'static [GdbFailoverMode] = &[
        GdbFailoverMode::StrictWriter,
        GdbFailoverMode::StrictHomeReader,
        GdbFailoverMode::StrictOutOfHomeReader,
        GdbFailoverMode::StrictAnyReader,
        GdbFailoverMode::HomeReaderOrWriter,
        GdbFailoverMode::OutOfHomeReaderOrWriter,
        GdbFailoverMode::AnyReaderOrWriter,
    ];

    /// The canonical spelling, as it appears in configuration and documentation.
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::StrictWriter => "strict-writer",
            Self::StrictHomeReader => "strict-home-reader",
            Self::StrictOutOfHomeReader => "strict-out-of-home-reader",
            Self::StrictAnyReader => "strict-any-reader",
            Self::HomeReaderOrWriter => "home-reader-or-writer",
            Self::OutOfHomeReaderOrWriter => "out-of-home-reader-or-writer",
            Self::AnyReaderOrWriter => "any-reader-or-writer",
        }
    }

    /// Parse a configured value.
    ///
    /// `None` means the property was not set, leaving the mode to be inferred from
    /// the endpoint. Separators and case are not significant, so `strict-any-reader`,
    /// `strict_any_reader`, and `StrictAnyReader` are all the same mode; an
    /// unrecognized value is an error rather than a silent fallback.
    pub fn parse(value: Option<&str>) -> Result<Option<Self>, PluginError> {
        let Some(value) = value else {
            return Ok(None);
        };
        if value.trim().is_empty() {
            return Ok(None);
        }

        let normalized = squash(value);
        Self::ALL
            .iter()
            .find(|mode| squash(mode.as_str()) == normalized)
            .copied()
            .map(Some)
            .ok_or_else(|| {
                let names: Vec<&str> = Self::ALL.iter().map(|mode| mode.as_str()).collect();
                PluginError::configuration(format!(
                    "global database failover: '{}' is not a failover mode. Valid modes are: {}.",
                    value.trim(),
                    names.join(", "),
                ))
            })
    }

    /// Whether this mode accepts only the writer, which is also what decides if a
    /// read-only error is worth failing over for.
    pub fn is_writer_only(&self) -> bool {
        matches!(self, Self::StrictWriter)
    }

    /// The role to confirm with a live query once a candidate connects.
    ///
    /// Only the reader-only modes need it: topology roles can be stale right after
    /// an election, and landing on the writer would defeat the mode. The modes that
    /// accept either role have nothing to verify.
    pub fn verify_role(&self) -> Option<HostRole> {
        match self {
            Self::StrictHomeReader | Self::StrictOutOfHomeReader | Self::StrictAnyReader => {
                Some(HostRole::Reader)
            }
            Self::StrictWriter
            | Self::HomeReaderOrWriter
            | Self::OutOfHomeReaderOrWriter
            | Self::AnyReaderOrWriter => None,
        }
    }

    /// Whether a host with this role, sitting at this position relative to the home
    /// region, is an acceptable target.
    ///
    /// `position` is `None` when the host's region could not be read from its
    /// endpoint. Such a host is accepted only by the modes that do not consider
    /// region at all, rather than being guessed onto one side.
    ///
    /// [`StrictWriter`](Self::StrictWriter) does not route through here in practice
    /// — it goes after the elected writer directly — but its row is defined so the
    /// table is total.
    pub fn accepts(&self, role: HostRole, position: Option<RegionPosition>) -> bool {
        let in_home = position == Some(RegionPosition::InHome);
        let out_of_home = position == Some(RegionPosition::OutOfHome);

        match self {
            Self::StrictWriter => role == HostRole::Writer,
            Self::StrictHomeReader => role == HostRole::Reader && in_home,
            Self::StrictOutOfHomeReader => role == HostRole::Reader && out_of_home,
            Self::StrictAnyReader => role == HostRole::Reader,
            Self::HomeReaderOrWriter => {
                role == HostRole::Writer || (role == HostRole::Reader && in_home)
            }
            Self::OutOfHomeReaderOrWriter => {
                role == HostRole::Writer || (role == HostRole::Reader && out_of_home)
            }
            Self::AnyReaderOrWriter => true,
        }
    }
}

impl std::fmt::Display for GdbFailoverMode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Reduce a mode name to its significant characters, so the separators and casing
/// a user happens to write do not matter.
fn squash(value: &str) -> String {
    value
        .chars()
        .filter(|c| c.is_ascii_alphanumeric())
        .map(|c| c.to_ascii_lowercase())
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use rstest::rstest;

    // ─── Parsing ─────────────────────────────────────────────────────────────

    #[test]
    fn every_mode_parses_from_its_canonical_name() {
        for mode in GdbFailoverMode::ALL {
            assert_eq!(
                GdbFailoverMode::parse(Some(mode.as_str())).unwrap(),
                Some(*mode),
                "{mode}"
            );
        }
    }

    #[rstest]
    #[case::kebab("strict-any-reader")]
    #[case::snake("strict_any_reader")]
    #[case::squashed("strictanyreader")]
    #[case::pascal("StrictAnyReader")]
    #[case::shouted("STRICT-ANY-READER")]
    #[case::padded("  strict-any-reader  ")]
    #[case::mixed_separators("strict_any-reader")]
    fn separators_and_case_are_not_significant(#[case] value: &str) {
        assert_eq!(
            GdbFailoverMode::parse(Some(value)).unwrap(),
            Some(GdbFailoverMode::StrictAnyReader)
        );
    }

    #[rstest]
    #[case::unset(None)]
    #[case::empty(Some(""))]
    #[case::whitespace(Some("   "))]
    fn an_absent_value_leaves_the_mode_to_be_inferred(#[case] value: Option<&str>) {
        assert_eq!(GdbFailoverMode::parse(value).unwrap(), None);
    }

    #[rstest]
    #[case::nonsense("sideways")]
    #[case::single_region_mode("strict-reader")]
    #[case::partial("strict")]
    #[case::invented("writer-reelected")]
    fn an_unrecognized_mode_is_rejected(#[case] value: &str) {
        let err = GdbFailoverMode::parse(Some(value))
            .expect_err("an unknown mode cannot be honoured")
            .to_string();

        assert!(err.contains(value), "{err}");
        // The message lists the alternatives, since the names are not guessable.
        assert!(err.contains("strict-out-of-home-reader"), "{err}");
    }

    #[test]
    fn the_single_region_reader_mode_is_not_accepted() {
        // `strict-reader` is the single-region spelling. In a global cluster it is
        // ambiguous about region, so the user has to say which they meant.
        assert!(GdbFailoverMode::parse(Some("strict-reader")).is_err());
    }

    // ─── Role verification ───────────────────────────────────────────────────

    #[rstest]
    #[case::strict_writer(GdbFailoverMode::StrictWriter, None)]
    #[case::strict_home_reader(GdbFailoverMode::StrictHomeReader, Some(HostRole::Reader))]
    #[case::strict_out_of_home_reader(
        GdbFailoverMode::StrictOutOfHomeReader,
        Some(HostRole::Reader)
    )]
    #[case::strict_any_reader(GdbFailoverMode::StrictAnyReader, Some(HostRole::Reader))]
    #[case::home_reader_or_writer(GdbFailoverMode::HomeReaderOrWriter, None)]
    #[case::out_of_home_reader_or_writer(GdbFailoverMode::OutOfHomeReaderOrWriter, None)]
    #[case::any_reader_or_writer(GdbFailoverMode::AnyReaderOrWriter, None)]
    fn only_reader_only_modes_verify_the_role(
        #[case] mode: GdbFailoverMode,
        #[case] expected: Option<HostRole>,
    ) {
        assert_eq!(mode.verify_role(), expected);
    }

    #[test]
    fn only_strict_writer_is_writer_only() {
        for mode in GdbFailoverMode::ALL {
            assert_eq!(
                mode.is_writer_only(),
                *mode == GdbFailoverMode::StrictWriter,
                "{mode}"
            );
        }
    }

    // ─── Eligibility ─────────────────────────────────────────────────────────

    #[rstest]
    // The writer is eligible wherever it sits, for every mode that takes a writer.
    #[case(
        GdbFailoverMode::StrictWriter,
        HostRole::Writer,
        Some(RegionPosition::InHome),
        true
    )]
    #[case(
        GdbFailoverMode::StrictWriter,
        HostRole::Writer,
        Some(RegionPosition::OutOfHome),
        true
    )]
    #[case(
        GdbFailoverMode::StrictWriter,
        HostRole::Reader,
        Some(RegionPosition::InHome),
        false
    )]
    // Reader-only modes never take the writer.
    #[case(
        GdbFailoverMode::StrictHomeReader,
        HostRole::Writer,
        Some(RegionPosition::InHome),
        false
    )]
    #[case(
        GdbFailoverMode::StrictHomeReader,
        HostRole::Reader,
        Some(RegionPosition::InHome),
        true
    )]
    #[case(
        GdbFailoverMode::StrictHomeReader,
        HostRole::Reader,
        Some(RegionPosition::OutOfHome),
        false
    )]
    #[case(
        GdbFailoverMode::StrictOutOfHomeReader,
        HostRole::Reader,
        Some(RegionPosition::InHome),
        false
    )]
    #[case(
        GdbFailoverMode::StrictOutOfHomeReader,
        HostRole::Reader,
        Some(RegionPosition::OutOfHome),
        true
    )]
    #[case(
        GdbFailoverMode::StrictAnyReader,
        HostRole::Reader,
        Some(RegionPosition::InHome),
        true
    )]
    #[case(
        GdbFailoverMode::StrictAnyReader,
        HostRole::Reader,
        Some(RegionPosition::OutOfHome),
        true
    )]
    #[case(
        GdbFailoverMode::StrictAnyReader,
        HostRole::Writer,
        Some(RegionPosition::InHome),
        false
    )]
    // Mixed modes take the writer regardless of region, readers only on their side.
    #[case(
        GdbFailoverMode::HomeReaderOrWriter,
        HostRole::Writer,
        Some(RegionPosition::OutOfHome),
        true
    )]
    #[case(
        GdbFailoverMode::HomeReaderOrWriter,
        HostRole::Reader,
        Some(RegionPosition::InHome),
        true
    )]
    #[case(
        GdbFailoverMode::HomeReaderOrWriter,
        HostRole::Reader,
        Some(RegionPosition::OutOfHome),
        false
    )]
    #[case(
        GdbFailoverMode::OutOfHomeReaderOrWriter,
        HostRole::Writer,
        Some(RegionPosition::InHome),
        true
    )]
    #[case(
        GdbFailoverMode::OutOfHomeReaderOrWriter,
        HostRole::Reader,
        Some(RegionPosition::OutOfHome),
        true
    )]
    #[case(
        GdbFailoverMode::OutOfHomeReaderOrWriter,
        HostRole::Reader,
        Some(RegionPosition::InHome),
        false
    )]
    // The unrestricted mode takes anything.
    #[case(
        GdbFailoverMode::AnyReaderOrWriter,
        HostRole::Reader,
        Some(RegionPosition::OutOfHome),
        true
    )]
    #[case(GdbFailoverMode::AnyReaderOrWriter, HostRole::Unknown, None, true)]
    fn eligibility_crosses_role_with_region(
        #[case] mode: GdbFailoverMode,
        #[case] role: HostRole,
        #[case] position: Option<RegionPosition>,
        #[case] expected: bool,
    ) {
        assert_eq!(mode.accepts(role, position), expected, "{mode}");
    }

    #[test]
    fn a_host_with_no_readable_region_is_dropped_by_region_sensitive_modes() {
        // Guessing which side of the home region it falls on would route traffic
        // on a coin flip, so it is excluded instead.
        for mode in [
            GdbFailoverMode::StrictHomeReader,
            GdbFailoverMode::StrictOutOfHomeReader,
        ] {
            assert!(!mode.accepts(HostRole::Reader, None), "{mode}");
        }
    }

    #[test]
    fn a_host_with_no_readable_region_is_kept_by_region_blind_modes() {
        assert!(GdbFailoverMode::StrictAnyReader.accepts(HostRole::Reader, None));
        assert!(GdbFailoverMode::AnyReaderOrWriter.accepts(HostRole::Reader, None));
        // A writer is taken wherever it is, so an unreadable region is no obstacle.
        assert!(GdbFailoverMode::StrictWriter.accepts(HostRole::Writer, None));
        assert!(GdbFailoverMode::HomeReaderOrWriter.accepts(HostRole::Writer, None));
    }

    #[test]
    fn an_unknown_role_is_only_accepted_where_role_is_not_considered() {
        // A host whose role has not been established yet satisfies no role filter.
        for mode in GdbFailoverMode::ALL {
            let accepted = mode.accepts(HostRole::Unknown, Some(RegionPosition::InHome));
            assert_eq!(
                accepted,
                *mode == GdbFailoverMode::AnyReaderOrWriter,
                "{mode}"
            );
        }
    }

    // ─── Round trip ──────────────────────────────────────────────────────────

    #[test]
    fn canonical_names_are_distinct() {
        let mut names: Vec<&str> = GdbFailoverMode::ALL.iter().map(|m| m.as_str()).collect();
        let count = names.len();
        names.sort_unstable();
        names.dedup();
        assert_eq!(names.len(), count, "two modes share a name");
    }

    #[test]
    fn display_matches_the_configured_spelling() {
        assert_eq!(
            GdbFailoverMode::OutOfHomeReaderOrWriter.to_string(),
            "out-of-home-reader-or-writer"
        );
    }
}
