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

use crate::PluginError;

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum FailoverMode {
    StrictWriter,
    StrictReader,
    ReaderOrWriter,
}

pub fn name_to_value(name: &str) -> Option<FailoverMode> {
    match name {
        "strict-writer" => Some(FailoverMode::StrictWriter),
        "strict-reader" => Some(FailoverMode::StrictReader),
        "reader-or-writer" => Some(FailoverMode::ReaderOrWriter),
        _ => None,
    }
}

impl TryFrom<&str> for FailoverMode {
    type Error = PluginError;

    fn try_from(name: &str) -> Result<FailoverMode, PluginError> {
        name_to_value(&name.to_ascii_lowercase())
            .ok_or_else(|| PluginError::from(format!("Invalid FailoverMode value: {}", name)))
    }
}
