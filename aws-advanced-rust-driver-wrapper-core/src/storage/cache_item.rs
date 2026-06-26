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

use std::time::{Duration, Instant};

pub(crate) struct CacheItem<V> {
    pub(crate) item: V,
    pub(crate) expiration_time: Instant,
    pub(crate) should_dispose_func: fn(&V) -> bool,
}

impl<V> CacheItem<V> {
    pub fn new(item: V, expiration_time: Instant) -> Self {
        Self {
            item,
            expiration_time,
            should_dispose_func: |_| true,
        }
    }

    pub fn with_dispose_func(
        item: V,
        expiration_time: Instant,
        should_dispose_func: fn(&V) -> bool,
    ) -> Self {
        Self {
            item,
            expiration_time,
            should_dispose_func,
        }
    }

    pub fn is_expired(&self) -> bool {
        Instant::now() > self.expiration_time
    }

    pub fn extend_expiration(&mut self, time_to_live: Duration) {
        self.expiration_time = Instant::now() + time_to_live;
    }

    pub fn should_cleanup(&self) -> bool {
        self.is_expired() && (self.should_dispose_func)(&self.item)
    }
}
