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

// Transaction isolation levels, as tracked in `SessionState::transaction_isolation`.
// The values match JDBC's `Connection.TRANSACTION_*` constants.
pub const TRANSACTION_READ_UNCOMMITTED: u32 = 1;
pub const TRANSACTION_READ_COMMITTED: u32 = 2;
pub const TRANSACTION_REPEATABLE_READ: u32 = 4;
pub const TRANSACTION_SERIALIZABLE: u32 = 8;

#[derive(Debug, Clone, Default)]
pub struct SessionStateField<T> {
    pub value: Option<T>,
    pub pristine_value: Option<T>,
}

impl<T: Eq> SessionStateField<T> {
    pub fn reset_value(&mut self) {
        self.value = None
    }

    pub fn reset_pristine_value(&mut self) {
        self.pristine_value = None
    }

    pub fn reset(&mut self) {
        self.reset_value();
        self.reset_pristine_value();
    }

    pub fn is_pristine(&self) -> bool {
        match (&self.value, &self.pristine_value) {
            // the value has never been set up so the session state has pristine value
            (None, _) => true,
            // the pristine value isn't setup, so it's inconclusive.
            // take the safest path
            (_, None) => false,
            (Some(value), Some(pristine_value)) => value == pristine_value,
        }
    }

    pub fn can_restore_pristine(&self) -> bool {
        match (&self.value, &self.pristine_value) {
            (_, None) => false,
            // it's necessary to restore pristine value only if current session value is not the same as pristine value.
            (Some(value), Some(pristine_value)) => value != pristine_value,
            // it's inconclusive if the current value is the same as pristine value, so we need to take the safest path.
            _ => true,
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct SessionState {
    pub auto_commit: SessionStateField<bool>,
    pub read_only: SessionStateField<bool>,
    pub catalog: SessionStateField<String>,
    pub schema: SessionStateField<String>,
    pub transaction_isolation: SessionStateField<u32>,
}
