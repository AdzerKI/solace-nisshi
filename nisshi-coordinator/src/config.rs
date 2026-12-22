// Copyright (c) Solace Corporation
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::time::Duration;

// Kafka's own `group.max.session.timeout.ms` default. There is no corresponding
// nisshi config, so we hardcode it. We deliberately do NOT enforce Kafka's
// `group.min.session.timeout.ms` default (6000): librdkafka's own compat test
// suite (e.g. 0106-cgrp_sess_timeout.c, 0113-cooperative_rebalance.cpp) uses
// session.timeout.ms as low as 5000. The actual bug class is non-positive
// values, so the floor here is simply "greater than zero".
const MAX_SESSION_TIMEOUT_MS: i32 = 1_800_000;

/// The settings of the group coordinator.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct GroupCoordinatorConfig {
    /// How long the first join phase of an empty group lasts, so that other members can join the
    /// same generation, as Kafka's `group.initial.rebalance.delay.ms` sets it.
    pub initial_rebalance_delay: Duration,

    /// How long a held `JoinGroup` or `SyncGroup` waits at most before it reads the group from
    /// storage again. A broker can wake the request on a local change, but needs this read to
    /// detect a change by another broker. The state machine in this crate ignores this setting.
    pub poll_interval: Duration,
}

impl GroupCoordinatorConfig {
    /// Returns whether the coordinator accepts a `JoinGroup` that asks for `session_timeout_ms`:
    /// a value above zero and at most `MAX_SESSION_TIMEOUT_MS`.
    pub fn accepts_session_timeout(&self, session_timeout_ms: i32) -> bool {
        session_timeout_ms > 0 && session_timeout_ms <= MAX_SESSION_TIMEOUT_MS
    }
}

impl Default for GroupCoordinatorConfig {
    fn default() -> Self {
        Self {
            initial_rebalance_delay: Duration::from_secs(3),
            poll_interval: Duration::from_millis(500),
        }
    }
}
