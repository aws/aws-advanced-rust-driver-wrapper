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

// Presets family A, B, C - no connection pool
// Presets family D, E ,F - internal connection pool
// Presets family G, H, I - external connection pool

// Presets family SF_D, SF_E ,SF_F - internal connection pool; optimized for Spring Framework / Spring Boot

use std::sync::LazyLock;

use dashmap::DashSet;

pub const A0: &str = "A0"; // Normal
pub const A1: &str = "A1"; // Easy
pub const A2: &str = "A2"; // Aggressive
pub const B: &str = "B"; // Normal

pub const C0: &str = "C0"; // Normal
pub const C1: &str = "C1"; // Aggressive

pub const D0: &str = "D0"; // Normal
pub const D1: &str = "D1"; // Easy

pub const E: &str = "E"; // Normal

pub const F0: &str = "F0"; // Normal
pub const F1: &str = "F1"; // Aggressive

pub const G0: &str = "G0"; // Normal
pub const G1: &str = "G1"; // Easy

pub const H: &str = "H"; // Normal

pub const I0: &str = "I0"; // Normal
pub const I1: &str = "I1"; // Aggressive

pub const SF_D0: &str = "SF_D0"; // Normal
pub const SF_D1: &str = "SF_D1"; // Easy

pub const SF_E: &str = "SF_E"; // Normal

pub const SF_F0: &str = "SF_F0"; // Normal
pub const SF_F1: &str = "SF_F1"; // Aggressive

static KNOWN_PRESETS: LazyLock<DashSet<String>> = LazyLock::new(register_properties);

pub fn is_known_preset(preset_name: &str) -> bool {
    KNOWN_PRESETS.contains(preset_name)
}

fn register_properties() -> DashSet<String> {
    let props = DashSet::new();
    props.insert(A0.to_string());
    props.insert(A1.to_string());
    props.insert(A2.to_string());
    props.insert(B.to_string());
    props.insert(C0.to_string());
    props.insert(C1.to_string());
    props.insert(D0.to_string());
    props.insert(D1.to_string());
    props.insert(E.to_string());
    props.insert(F0.to_string());
    props.insert(F1.to_string());
    props.insert(G0.to_string());
    props.insert(G1.to_string());
    props.insert(H.to_string());
    props.insert(I0.to_string());
    props.insert(I1.to_string());
    props.insert(SF_D0.to_string());
    props.insert(SF_D1.to_string());
    props.insert(SF_E.to_string());
    props.insert(SF_F0.to_string());
    props.insert(SF_F1.to_string());
    props
}
