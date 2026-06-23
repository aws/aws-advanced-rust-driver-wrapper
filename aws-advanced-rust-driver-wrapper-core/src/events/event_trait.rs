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

//! Event trait — interface for all events flowing through the publisher.

use super::event_envelope::EventEnvelope;

/// Trait for events that flow through the publisher.
///
/// Implementors must also implement `Into<EventEnvelope>` so the publisher
/// can wrap them for storage and delivery.
pub trait Event: Send + Sync + Into<EventEnvelope> {
    /// Whether this event requires immediate (synchronous) delivery.
    fn is_immediate_delivery(&self) -> bool;
}
