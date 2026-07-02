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

#[derive(Debug, PartialEq, Eq, Hash)]
pub enum MethodName {
    // Only "id", "methodName" and "alwaysUsePipeline" are applicable for the following call desciptions.
    // Other fields are ignored in the code.
    Connect,
    ForceConnect,
    AcceptsStrategy,
    GetHostSpecByStrategy,
    InitHostProvider,
    NotifyConnectionChanged,
    NotifyNodeListChanged,
    All,
}

impl std::fmt::Display for MethodName {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> Result<(), std::fmt::Error> {
        write!(
            f,
            "{}",
            match self {
                MethodName::Connect => "connect",
                MethodName::ForceConnect => "forceConnect",
                MethodName::AcceptsStrategy => "acceptsStrategy",
                MethodName::GetHostSpecByStrategy => "getHostSpecByStrategy",
                MethodName::InitHostProvider => "initHostProvider",
                MethodName::NotifyConnectionChanged => "notifyConnectionChanged",
                MethodName::NotifyNodeListChanged => "notifyNodeListChanged",
                MethodName::All => "*",
            }
        )
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct DBMethod {
    method_name: MethodName,
    always_use_pipeline: bool,
    wrap_results: bool,
    should_lock_connection: bool,
    check_bounded_connection: bool,
}

impl std::fmt::Display for DBMethod {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> Result<(), std::fmt::Error> {
        write!(f, "{}", self.method_name)
    }
}

impl DBMethod {
    pub fn new(method_name: MethodName) -> Self {
        match method_name {
            MethodName::Connect => Self {
                method_name,
                always_use_pipeline: true,
                wrap_results: false,
                should_lock_connection: false,
                check_bounded_connection: false,
            },
            MethodName::ForceConnect => Self {
                method_name,
                always_use_pipeline: true,
                wrap_results: false,
                should_lock_connection: false,
                check_bounded_connection: false,
            },
            MethodName::AcceptsStrategy => Self {
                method_name,
                always_use_pipeline: true,
                wrap_results: false,
                should_lock_connection: true,
                check_bounded_connection: false,
            },
            MethodName::GetHostSpecByStrategy => Self {
                method_name,
                always_use_pipeline: true,
                wrap_results: false,
                should_lock_connection: true,
                check_bounded_connection: false,
            },
            MethodName::InitHostProvider => Self {
                method_name,
                always_use_pipeline: true,
                wrap_results: false,
                should_lock_connection: true,
                check_bounded_connection: false,
            },
            MethodName::NotifyConnectionChanged => Self {
                method_name,
                always_use_pipeline: true,
                wrap_results: false,
                should_lock_connection: true,
                check_bounded_connection: false,
            },
            MethodName::NotifyNodeListChanged => Self {
                method_name,
                always_use_pipeline: true,
                wrap_results: false,
                should_lock_connection: true,
                check_bounded_connection: false,
            },
            MethodName::All => Self {
                method_name,
                always_use_pipeline: false,
                wrap_results: false,
                should_lock_connection: true,
                check_bounded_connection: false,
            },
        }
    }
}
