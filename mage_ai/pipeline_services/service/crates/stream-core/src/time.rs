//! Event time: when a message's event happened, not when the stream read it. Each partition
//! has a watermark, the latest event time it has seen less the allowed lateness: the stream
//! takes it that no event before the watermark is still to come, and a message older than
//! it is late. Watermarks are partition-local, as streams are (ADR-0037): a partition that
//! moves to another instance starts its watermark again there.
//!
//! A partition that goes quiet keeps its watermark until its next event, so its last windows
//! and timers wait for that event. With an idle limit, a partition quiet that long moves its
//! latest event time on with the clock ([`idle_latest`]).
//!
//! Times are milliseconds since the Unix epoch.

use std::collections::BTreeMap;

use crate::ids::PartitionId;

#[derive(Debug, Clone, Default)]
pub struct EventClock {
    /// How far behind the latest event time an event may arrive and still be on time.
    lateness_ms: i64,
    /// Per partition, the latest event time seen.
    latest: BTreeMap<PartitionId, i64>,
    /// After how long without a message a partition's event time moves on with the clock.
    idle_ms: Option<i64>,
    /// Per partition, the clock time of its last message and its latest event time then.
    arrived: BTreeMap<PartitionId, (i64, i64)>,
}

/// A quiet partition's latest event time at clock time `now`: `arrived` holds the clock time
/// of its last message and its latest event time then. Once it has been quiet for
/// `idle_ms`, its event time moves on with the clock from that last message; before, and
/// when that is behind `latest`, it is `latest`.
pub fn idle_latest(latest: i64, arrived: (i64, i64), now: i64, idle_ms: i64) -> i64 {
    let (at, then) = arrived;
    let quiet = now.saturating_sub(at);
    if quiet < idle_ms {
        latest
    } else {
        latest.max(then.saturating_add(quiet))
    }
}

impl EventClock {
    pub fn new(lateness_ms: i64) -> EventClock {
        EventClock {
            lateness_ms: lateness_ms.max(0),
            latest: BTreeMap::new(),
            idle_ms: None,
            arrived: BTreeMap::new(),
        }
    }

    /// A partition without a message for `idle_ms` moves its event time on with the clock.
    pub fn with_idle(mut self, idle_ms: Option<i64>) -> EventClock {
        self.idle_ms = idle_ms.map(|i| i.max(0));
        self
    }

    /// Moves the partition's latest event time on with the clock when it has been quiet for
    /// the idle limit (none set: nothing moves).
    pub fn idle(&mut self, partition: PartitionId, now: i64) {
        let Some(idle_ms) = self.idle_ms else { return };
        if let (Some(latest), Some(arrived)) = (
            self.latest.get_mut(&partition),
            self.arrived.get(&partition),
        ) {
            *latest = idle_latest(*latest, *arrived, now, idle_ms);
        }
    }

    /// [`EventClock::idle`] for every partition.
    pub fn idle_all(&mut self, now: i64) {
        let partitions: Vec<PartitionId> = self.arrived.keys().copied().collect();
        for partition in partitions {
            self.idle(partition, now);
        }
    }

    /// [`EventClock::observe`] for events that arrive at clock time `now`: a quiet
    /// partition's event time moves on first, so they are judged against it.
    pub fn observe_at(
        &mut self,
        partition: PartitionId,
        times: &[Option<i64>],
        now: i64,
    ) -> Vec<Option<i64>> {
        self.idle(partition, now);
        let judged = self.observe(partition, times);
        if self.idle_ms.is_some()
            && let Some(latest) = self.latest.get(&partition)
        {
            self.arrived.insert(partition, (now, *latest));
        }
        judged
    }

    /// The partition's watermark; None before its first event.
    pub fn watermark(&self, partition: PartitionId) -> Option<i64> {
        self.latest
            .get(&partition)
            .map(|latest| latest.saturating_sub(self.lateness_ms))
    }

    /// Whether an event at `time` arrives after the partition's watermark passed it.
    pub fn is_late(&self, partition: PartitionId, time: i64) -> bool {
        self.watermark(partition)
            .is_some_and(|watermark| time < watermark)
    }

    /// Takes the events of a batch, in order: each is judged against the watermark as it
    /// stands when the event arrives, then moves it. Returns, per event, the watermark it was
    /// judged against when it was late, None when it was on time. A late event never moves
    /// the watermark back.
    pub fn observe(&mut self, partition: PartitionId, times: &[Option<i64>]) -> Vec<Option<i64>> {
        times
            .iter()
            .map(|time| match time {
                Some(time) => {
                    let late = self
                        .watermark(partition)
                        .filter(|watermark| *time < *watermark);
                    let latest = self.latest.entry(partition).or_insert(*time);
                    if *time > *latest {
                        *latest = *time;
                    }
                    late
                }
                None => None,
            })
            .collect()
    }

    /// Forgets a partition this instance no longer reads.
    pub fn forget(&mut self, partition: PartitionId) {
        self.latest.remove(&partition);
        self.arrived.remove(&partition);
    }

    /// Each partition's watermark.
    pub fn watermarks(&self) -> BTreeMap<PartitionId, i64> {
        self.latest
            .keys()
            .filter_map(|p| Some((*p, self.watermark(*p)?)))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    const P: PartitionId = PartitionId(0);

    #[test]
    fn an_event_older_than_the_lateness_allows_is_late() {
        let mut clock = EventClock::new(1_000);
        assert_eq!(clock.watermark(P), None);
        // 5,000 moves the watermark to 4,000: 4,500 is on time, 3,999 is late.
        assert_eq!(
            clock.observe(P, &[Some(5_000), Some(4_500), Some(3_999), Some(6_000)]),
            [None, None, Some(4_000), None]
        );
        assert_eq!(clock.watermark(P), Some(5_000));
        // A partition has its own watermark.
        assert_eq!(clock.observe(PartitionId(1), &[Some(10)]), [None]);
        assert_eq!(clock.watermarks().len(), 2);
        clock.forget(PartitionId(1));
        assert_eq!(clock.watermark(PartitionId(1)), None);
        // An event without a time is never late and moves nothing.
        assert_eq!(clock.observe(P, &[None]), [None]);
        assert_eq!(clock.watermark(P), Some(5_000));
    }

    #[test]
    fn a_quiet_partition_moves_its_event_time_on_with_the_clock_after_the_idle_limit() {
        let mut clock = EventClock::new(1_000).with_idle(Some(60_000));
        // Events up to 5,000 arrive at clock time 1,000,000.
        clock.observe_at(P, &[Some(5_000)], 1_000_000);
        clock.idle(P, 1_059_999);
        assert_eq!(
            clock.watermark(P),
            Some(4_000),
            "not quiet for the limit yet"
        );
        clock.idle_all(1_060_000);
        assert_eq!(
            clock.watermark(P),
            Some(64_000),
            "5,000 plus 60 s quiet, less 1 s"
        );
        clock.idle(P, 1_090_000);
        assert_eq!(clock.watermark(P), Some(94_000));
        // An event behind the moved watermark is late, and it moves nothing back.
        assert_eq!(
            clock.observe_at(P, &[Some(50_000)], 1_090_000),
            [Some(94_000)]
        );
        assert_eq!(clock.watermark(P), Some(94_000));
        // The clock counts from that message now.
        clock.idle(P, 1_100_000);
        assert_eq!(clock.watermark(P), Some(94_000));
        // Without an idle limit nothing moves.
        let mut plain = EventClock::new(0);
        plain.observe_at(P, &[Some(5_000)], 0);
        plain.idle(P, 10_000_000);
        assert_eq!(plain.watermark(P), Some(5_000));
    }

    #[test]
    fn idle_latest_follows_the_clock_from_the_last_message() {
        assert_eq!(idle_latest(500, (100, 500), 150, 60), 500);
        assert_eq!(idle_latest(500, (100, 500), 160, 60), 560);
        // An event time already past the clock's stays.
        assert_eq!(idle_latest(900, (100, 500), 160, 60), 900);
        assert_eq!(idle_latest(i64::MAX, (0, i64::MAX), i64::MAX, 0), i64::MAX);
    }

    proptest! {
        /// The watermark never goes back, and an event is late exactly when it is older
        /// than the latest event before it, less the lateness.
        #[test]
        fn watermarks_only_move_forward(
            lateness in 0i64..10_000,
            times in proptest::collection::vec(proptest::option::of(0i64..1_000_000), 0..200),
        ) {
            let mut clock = EventClock::new(lateness);
            let mut latest: Option<i64> = None;
            let mut last_watermark: Option<i64> = None;
            for time in &times {
                let [judged] = clock.observe(P, &[*time])[..] else { unreachable!() };
                let late = judged.is_some();
                let expected = match (time, latest) {
                    (Some(t), Some(l)) => *t < l - lateness,
                    _ => false,
                };
                prop_assert_eq!(late, expected);
                if let Some(t) = time {
                    latest = Some(latest.map_or(*t, |l| l.max(*t)));
                }
                let watermark = clock.watermark(P);
                prop_assert!(watermark >= last_watermark);
                last_watermark = watermark;
            }
        }
    }
}
