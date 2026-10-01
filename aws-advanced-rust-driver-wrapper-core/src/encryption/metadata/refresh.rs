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

//! A background task that refreshes the metadata index on an interval.
//!
//! The loop refreshes every interval until signalled to stop, taking an executor
//! from the connection source for each refresh and closing it afterward (the
//! source decides the lifecycle). A refresh failure is logged and the loop
//! continues, so a transient read error does not tear the task down. The task
//! stops promptly when its shutdown signal fires.

use std::sync::Arc;

use jiff::Span;

use crate::encryption::metadata::connection_source::MetadataConnectionSource;
use crate::encryption::metadata::manager::MetadataManager;

/// Converts a jiff span to a std duration, flooring negatives at zero.
fn span_to_duration(span: Span) -> std::time::Duration {
    let millis = span.get_milliseconds().max(0) as u64
        + span.get_seconds().max(0) as u64 * 1000
        + span.get_minutes().max(0) as u64 * 60_000
        + span.get_hours().max(0) as u64 * 3_600_000;
    std::time::Duration::from_millis(millis)
}

/// A handle to a running background refresh task.
///
/// Call [`RefreshHandle::shutdown`] to signal a stop and await the task's exit,
/// or [`RefreshHandle::signal_stop`] to signal without awaiting.
pub struct RefreshHandle {
    stop: tokio::sync::watch::Sender<bool>,
    join: tokio::task::JoinHandle<()>,
}

impl RefreshHandle {
    /// Signals the task to stop and waits for it to finish.
    pub async fn shutdown(self) {
        let _ = self.stop.send(true);
        let _ = self.join.await;
    }

    /// Signals the task to stop without awaiting it.
    pub fn signal_stop(&self) {
        let _ = self.stop.send(true);
    }
}

/// Spawns a task that refreshes `manager` through `source` every `interval`
/// until signalled to stop.
///
/// The interval is driven by `tokio::time`, so under a paused test clock the
/// loop advances with no wall-clock wait.
pub fn spawn_refresh<S>(
    manager: Arc<MetadataManager>,
    source: Arc<S>,
    interval: Span,
) -> RefreshHandle
where
    S: MetadataConnectionSource + Send + Sync + 'static,
{
    let (stop_tx, mut stop_rx) = tokio::sync::watch::channel(false);
    let period = span_to_duration(interval);

    let join = tokio::spawn(async move {
        let mut ticker = tokio::time::interval(period);
        // The first immediate tick is consumed so the first refresh happens one
        // full interval after start, not at start.
        ticker.tick().await;
        loop {
            tokio::select! {
                biased;
                _ = stop_rx.changed() => {
                    if *stop_rx.borrow() {
                        break;
                    }
                }
                _ = ticker.tick() => {
                    refresh_once(&manager, source.as_ref()).await;
                }
            }
        }
    });

    RefreshHandle {
        stop: stop_tx,
        join,
    }
}

/// Runs one refresh, logging and swallowing any error.
async fn refresh_once<S>(manager: &MetadataManager, source: &S)
where
    S: MetadataConnectionSource,
{
    let result = match source.acquire().await {
        Ok(mut guard) => manager.refresh(&mut *guard).await,
        Err(e) => Err(e),
    };
    if let Err(e) = result {
        log::warn!("background metadata refresh failed: {e}");
    }
}
