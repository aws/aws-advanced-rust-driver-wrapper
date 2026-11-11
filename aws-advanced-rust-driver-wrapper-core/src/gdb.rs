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

//! Support shared by everything that has to choose a host inside an Aurora
//! Global Database.
//!
//! A global cluster's topology spans regions, so host selection gains a second
//! axis the single-region path does not have. This module holds the part of that
//! which is not specific to any one plugin, so a plugin family does not have to
//! re-derive it.

pub mod regions;

pub use regions::{RegionPosition, Regions};
