// -------------------------------------------------------------------------------------------------
//  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
//  https://nautechsystems.io
//
//  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
//  You may not use this file except in compliance with the License.
//  You may obtain a copy of the License at https://www.gnu.org/licenses/lgpl-3.0.en.html
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.
// -------------------------------------------------------------------------------------------------

//! The names of a venue's event release alerts: a pool, each name reused once its alert fired.
//!
//! A clock keeps a name's callback after its alert fires (a later alert of the same name set
//! without a callback fires through it), and interns every name it is handed for the life of the
//! process. One name per release instant therefore held a callback, its cancellation wrapper and
//! an interned string for every instant an order event was ever released. A pooled name's
//! re-arming replaces its own callback, so the pool holds as many names as alerts are in flight
//! at once: those within one event latency of the clock.
//!
//! The release itself is unchanged: one alert per instant, at the release; an instant whose alert
//! is still set is not armed again. Every name shares the venue's prefix, so the clock's order of
//! one instant's alerts against any other timer's, by name, is the order it was.

use std::collections::{BTreeMap, BTreeSet};

use nautilus_common::clock::Clock;
use nautilus_core::UnixNanos;

/// A venue's event release alert names in flight.
#[derive(Debug)]
pub(crate) struct ReleaseAlerts {
    prefix: String,
    /// Whether the alerts the clock already holds (a resumed engine's) have been read.
    loaded: bool,
    /// The pool's size: the names `<prefix>0` to `<prefix><names - 1>` exist.
    names: u32,
    /// Each armed instant and the slot its alert holds, until the clock passes the instant and
    /// holds no alert under the slot's name.
    armed: BTreeMap<u64, u32>,
    /// The slots no armed instant holds, the lowest taken first.
    free: BTreeSet<u32>,
}

impl ReleaseAlerts {
    /// An empty pool of names starting with `prefix`.
    pub(crate) fn new(prefix: String) -> Self {
        Self {
            prefix,
            loaded: false,
            names: 0,
            armed: BTreeMap::new(),
            free: BTreeSet::new(),
        }
    }

    fn name(&self, slot: u32) -> String {
        format!("{}{slot}", self.prefix)
    }

    /// The pool's alerts the clock already holds: a resumed engine's clock imports the saved
    /// run's, under their names.
    fn load(&mut self, clock: &dyn Clock) {
        for name in clock.timer_names() {
            let Some(slot) = name
                .strip_prefix(self.prefix.as_str())
                .and_then(|slot| slot.parse::<u32>().ok())
            else {
                continue;
            };
            if let Some(due) = clock.next_time_ns(name) {
                self.armed.insert(due.as_u64(), slot);
                self.names = self.names.max(slot + 1);
            }
        }
        let held: BTreeSet<u32> = self.armed.values().copied().collect();
        self.free = (0..self.names).filter(|slot| !held.contains(slot)).collect();
        self.loaded = true;
    }

    /// The name to arm the release instant `release` under, or `None` when an alert is still set
    /// for it.
    ///
    /// # Errors
    ///
    /// A free name whose alert the clock still holds: the pool and the clock disagree.
    pub(crate) fn name_for(
        &mut self,
        release: UnixNanos,
        clock: &dyn Clock,
    ) -> anyhow::Result<Option<String>> {
        if !self.loaded {
            self.load(clock);
        }
        let now = clock.timestamp_ns().as_u64();
        while let Some((&due, &slot)) = self.armed.first_key_value()
            && due < now
            && clock.next_time_ns(&self.name(slot)).is_none()
        {
            self.armed.remove(&due);
            self.free.insert(slot);
        }
        let due = release.as_u64();
        if let Some(&slot) = self.armed.get(&due) {
            let name = self.name(slot);
            return Ok(clock.next_time_ns(&name).is_none().then_some(name));
        }
        let slot = self.free.pop_first().unwrap_or_else(|| {
            self.names += 1;
            self.names - 1
        });
        let name = self.name(slot);
        if let Some(held) = clock.next_time_ns(&name) {
            anyhow::bail!(
                "the free event release alert {name} is still set for {held}: the pool and the \
                 clock disagree"
            );
        }
        self.armed.insert(due, slot);
        Ok(Some(name))
    }
}

#[cfg(test)]
mod tests {
    use std::rc::Rc;

    use nautilus_common::{clock::VirtualClock, timer::TimeEvent};
    use rstest::rstest;

    use super::*;

    const PREFIX: &str = "SimulatedExchange.event_release.SIM.";

    fn arm(pool: &mut ReleaseAlerts, clock: &mut VirtualClock, at: u64) -> Option<String> {
        let release = UnixNanos::from(at);
        let name = pool.name_for(release, clock).expect("a name")?;
        let noop: Rc<dyn Fn(TimeEvent)> = Rc::new(|_event: TimeEvent| {});
        clock
            .set_time_alert_ns(&name, release, Some(noop.into()), Some(true))
            .expect("armed");
        Some(name)
    }

    #[rstest]
    fn test_a_fired_release_alerts_name_is_reused() {
        let mut clock = VirtualClock::new();
        let mut pool = ReleaseAlerts::new(PREFIX.to_string());
        assert_eq!(arm(&mut pool, &mut clock, 25), Some(format!("{PREFIX}0")));
        assert_eq!(arm(&mut pool, &mut clock, 25), None, "one alert per instant");
        assert_eq!(arm(&mut pool, &mut clock, 30), Some(format!("{PREFIX}1")));
        assert_eq!(clock.advance_time(UnixNanos::from(26), true).len(), 1);
        assert_eq!(arm(&mut pool, &mut clock, 51), Some(format!("{PREFIX}0")));
        for k in 0..1_000_u64 {
            clock.advance_time(UnixNanos::from(100 + k * 10), true);
            arm(&mut pool, &mut clock, 100 + k * 10 + 5).expect("a new instant arms");
        }
        assert_eq!(pool.names, 2);

        let now = clock.timestamp_ns().as_u64();
        let named = arm(&mut pool, &mut clock, now + 1).expect("armed");
        clock.advance_time(UnixNanos::from(now + 1), true);
        assert_eq!(
            arm(&mut pool, &mut clock, now + 1),
            Some(named),
            "fired at the clock's own instant: armed again under its name"
        );
    }

    #[rstest]
    fn test_a_resumed_clocks_release_alerts_are_read_into_the_pool() {
        let mut clock = VirtualClock::new();
        let mut first = ReleaseAlerts::new(PREFIX.to_string());
        for at in [10, 20, 30] {
            arm(&mut first, &mut clock, at);
        }
        let mut resumed = ReleaseAlerts::new(PREFIX.to_string());
        assert_eq!(arm(&mut resumed, &mut clock, 20), None, "still set");
        assert_eq!(arm(&mut resumed, &mut clock, 40), Some(format!("{PREFIX}3")));
        clock.advance_time(UnixNanos::from(15), true);
        assert_eq!(arm(&mut resumed, &mut clock, 50), Some(format!("{PREFIX}0")));
    }
}
