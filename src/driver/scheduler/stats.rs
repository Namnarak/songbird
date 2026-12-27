use std::{
    sync::atomic::{AtomicU64, Ordering},
    time::{Duration, Instant},
};

use super::{Mode, ParkedMixer, RESCHEDULE_THRESHOLD};

/// Aggregated counters for a `Scheduler`.
#[derive(Debug, Clone, Copy, Default)]
pub struct SchedulerMetrics {
    /// Total idle and live mixers registered on the scheduler.
    pub total_mixers: u64,
    /// Currently live mixers actively running on worker threads.
    pub live_mixers: u64,
    /// Live worker threads currently running.
    pub worker_threads: u64,
    /// Total expensive mixer migrations across worker threads.
    pub migrations: u64,
    /// Total 20 ms worker ticks executed.
    pub ticks: u64,
    /// Total worker ticks whose compute cost reached the reschedule threshold.
    pub tick_overruns: u64,
    /// Total RTP audio packets successfully sent over UDP.
    pub packets_sent: u64,
    /// Total RTP audio packets dropped on non-blocking `WouldBlock`.
    pub packets_wouldblock: u64,
    /// Total UDP send errors encountered.
    pub packet_errors: u64,
    /// Total UDP keepalive packets sent.
    pub keepalives_sent: u64,
    /// Total native Opus passthrough frames sent without re-encoding.
    pub frames_passthrough: u64,
    /// Total PCM mixed/filtered/Opus-encoded frames sent.
    pub frames_mixed: u64,
    /// Total trailing silence frames sent.
    pub frames_silence: u64,
    /// Total nulled/underrun ticks while a playing track was not ready.
    pub frames_nulled: u64,
    /// Total frame build/encode/encrypt errors.
    pub frame_errors: u64,
    /// Total DAVE frame encryption failures.
    pub dave_encrypt_errors: u64,
}

#[derive(Debug, Default)]
pub(crate) struct TickBatch {
    pub(crate) ticks: u64,
    pub(crate) tick_overruns: u64,
    pub(crate) packets_sent: u64,
    pub(crate) packets_wouldblock: u64,
    pub(crate) packet_errors: u64,
    pub(crate) keepalives_sent: u64,
    pub(crate) frames_passthrough: u64,
    pub(crate) frames_mixed: u64,
    pub(crate) frames_silence: u64,
    pub(crate) frames_nulled: u64,
    pub(crate) frame_errors: u64,
    pub(crate) dave_encrypt_errors: u64,
}

/// Statistics shared by an entire `Scheduler`.
#[derive(Debug)]
pub struct StatBlock {
    epoch: Instant,
    total: AtomicU64,
    live: AtomicU64,
    threads: AtomicU64,
    migrations: AtomicU64,
    ticks: AtomicU64,
    tick_overruns: AtomicU64,
    packets_sent: AtomicU64,
    packets_wouldblock: AtomicU64,
    packet_errors: AtomicU64,
    keepalives_sent: AtomicU64,
    frames_passthrough: AtomicU64,
    frames_mixed: AtomicU64,
    frames_silence: AtomicU64,
    frames_nulled: AtomicU64,
    frame_errors: AtomicU64,
    dave_encrypt_errors: AtomicU64,
}

impl Default for StatBlock {
    fn default() -> Self {
        Self {
            epoch: Instant::now(),
            total: AtomicU64::new(0),
            live: AtomicU64::new(0),
            threads: AtomicU64::new(0),
            migrations: AtomicU64::new(0),
            ticks: AtomicU64::new(0),
            tick_overruns: AtomicU64::new(0),
            packets_sent: AtomicU64::new(0),
            packets_wouldblock: AtomicU64::new(0),
            packet_errors: AtomicU64::new(0),
            keepalives_sent: AtomicU64::new(0),
            frames_passthrough: AtomicU64::new(0),
            frames_mixed: AtomicU64::new(0),
            frames_silence: AtomicU64::new(0),
            frames_nulled: AtomicU64::new(0),
            frame_errors: AtomicU64::new(0),
            dave_encrypt_errors: AtomicU64::new(0),
        }
    }
}

#[allow(missing_docs)]
impl StatBlock {
    pub(crate) fn initial_deadline(&self) -> Instant {
        let cores =
            std::thread::available_parallelism().map_or(1, std::num::NonZeroUsize::get) as u128;
        let period = crate::constants::TIMESTEP_LENGTH.as_nanos();
        let phase = period * (u128::from(self.worker_threads()) % cores) / cores;
        let now = Instant::now();
        let elapsed = now.duration_since(self.epoch).as_nanos() % period;
        let wait = (phase + period - elapsed) % period;
        now + Duration::from_nanos(wait as u64)
    }

    pub(crate) fn record_migration(&self) {
        self.migrations.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn migrations(&self) -> u64 {
        self.migrations.load(Ordering::Relaxed)
    }

    pub(crate) fn record_tick(&self, batch: &TickBatch) {
        if batch.ticks != 0 {
            self.ticks.fetch_add(batch.ticks, Ordering::Relaxed);
        }
        if batch.tick_overruns != 0 {
            self.tick_overruns
                .fetch_add(batch.tick_overruns, Ordering::Relaxed);
        }
        if batch.packets_sent != 0 {
            self.packets_sent
                .fetch_add(batch.packets_sent, Ordering::Relaxed);
        }
        if batch.packets_wouldblock != 0 {
            self.packets_wouldblock
                .fetch_add(batch.packets_wouldblock, Ordering::Relaxed);
        }
        if batch.packet_errors != 0 {
            self.packet_errors
                .fetch_add(batch.packet_errors, Ordering::Relaxed);
        }
        if batch.keepalives_sent != 0 {
            self.keepalives_sent
                .fetch_add(batch.keepalives_sent, Ordering::Relaxed);
        }
        if batch.frames_passthrough != 0 {
            self.frames_passthrough
                .fetch_add(batch.frames_passthrough, Ordering::Relaxed);
        }
        if batch.frames_mixed != 0 {
            self.frames_mixed
                .fetch_add(batch.frames_mixed, Ordering::Relaxed);
        }
        if batch.frames_silence != 0 {
            self.frames_silence
                .fetch_add(batch.frames_silence, Ordering::Relaxed);
        }
        if batch.frames_nulled != 0 {
            self.frames_nulled
                .fetch_add(batch.frames_nulled, Ordering::Relaxed);
        }
        if batch.frame_errors != 0 {
            self.frame_errors
                .fetch_add(batch.frame_errors, Ordering::Relaxed);
        }
        if batch.dave_encrypt_errors != 0 {
            self.dave_encrypt_errors
                .fetch_add(batch.dave_encrypt_errors, Ordering::Relaxed);
        }
    }

    #[must_use]
    pub fn snapshot(&self) -> SchedulerMetrics {
        SchedulerMetrics {
            total_mixers: self.total.load(Ordering::Relaxed),
            live_mixers: self.live.load(Ordering::Relaxed),
            worker_threads: self.threads.load(Ordering::Relaxed),
            migrations: self.migrations.load(Ordering::Relaxed),
            ticks: self.ticks.load(Ordering::Relaxed),
            tick_overruns: self.tick_overruns.load(Ordering::Relaxed),
            packets_sent: self.packets_sent.load(Ordering::Relaxed),
            packets_wouldblock: self.packets_wouldblock.load(Ordering::Relaxed),
            packet_errors: self.packet_errors.load(Ordering::Relaxed),
            keepalives_sent: self.keepalives_sent.load(Ordering::Relaxed),
            frames_passthrough: self.frames_passthrough.load(Ordering::Relaxed),
            frames_mixed: self.frames_mixed.load(Ordering::Relaxed),
            frames_silence: self.frames_silence.load(Ordering::Relaxed),
            frames_nulled: self.frames_nulled.load(Ordering::Relaxed),
            frame_errors: self.frame_errors.load(Ordering::Relaxed),
            dave_encrypt_errors: self.dave_encrypt_errors.load(Ordering::Relaxed),
        }
    }

    #[inline]
    pub fn total_mixers(&self) -> u64 {
        self.total.load(Ordering::Relaxed)
    }

    #[inline]
    pub fn live_mixers(&self) -> u64 {
        self.live.load(Ordering::Relaxed)
    }

    #[inline]
    pub fn worker_threads(&self) -> u64 {
        self.threads.load(Ordering::Relaxed)
    }

    #[inline]
    pub fn add_idle_mixer(&self) {
        self.total.fetch_add(1, Ordering::Relaxed);
    }

    #[inline]
    pub fn remove_idle_mixers(&self, n: u64) {
        self.total.fetch_sub(n, Ordering::Relaxed);
    }

    #[inline]
    pub fn move_mixer_to_live(&self) {
        self.live.fetch_add(1, Ordering::Relaxed);
    }

    #[inline]
    pub fn move_mixer_to_idle(&self) {
        self.move_mixers_to_idle(1);
    }

    #[inline]
    pub fn move_mixers_to_idle(&self, n: u64) {
        self.live.fetch_sub(n, Ordering::Relaxed);
    }

    #[inline]
    pub fn remove_live_mixer(&self) {
        self.remove_live_mixers(1);
    }

    #[inline]
    pub fn remove_live_mixers(&self, n: u64) {
        self.move_mixers_to_idle(n);
        self.remove_idle_mixers(n);
    }

    #[inline]
    pub fn add_worker(&self) {
        self.threads.fetch_add(1, Ordering::Relaxed);
    }

    #[inline]
    pub fn remove_worker(&self) {
        self.threads.fetch_sub(1, Ordering::Relaxed);
    }
}

/// Runtime statistics for an individual worker.
///
/// Individual statistics are measured atomically -- the worker thread
/// may have been cleaned up, or its mixer count may not match the
/// count when [`Self::last_compute_cost_ns`] was set.
#[derive(Debug, Default)]
pub struct LiveStatBlock {
    live: AtomicU64,
    last_ns: AtomicU64,
}

impl LiveStatBlock {
    /// Returns the number of mixer tasks scheduled on this worker thread.
    #[inline]
    pub fn live_mixers(&self) -> u64 {
        self.live.load(Ordering::Relaxed)
    }

    #[inline]
    pub(crate) fn add_mixer(&self) {
        self.live.fetch_add(1, Ordering::Relaxed);
    }

    #[inline]
    pub(crate) fn remove_mixer(&self) {
        self.live.fetch_sub(1, Ordering::Relaxed);
    }

    #[inline]
    pub(crate) fn store_compute_cost(&self, work: Duration) -> u64 {
        let cost = work.as_nanos() as u64;
        self.last_ns.store(cost, Ordering::Relaxed);
        cost
    }

    /// Returns the number of nanoseconds required to process all worker threads'
    /// packet transmission, mixing, encoding, and encryption in the last tick.
    #[inline]
    pub fn last_compute_cost_ns(&self) -> u64 {
        self.last_ns.load(Ordering::Relaxed)
    }

    #[inline]
    pub(crate) fn has_room(&self, strategy: &Mode, task: &ParkedMixer) -> bool {
        let task_room = strategy
            .task_limit()
            .is_none_or(|limit| self.live_mixers() < limit as u64);

        let exec_room = task.last_cost.is_none_or(|cost| {
            cost.as_nanos() as u64 + self.last_compute_cost_ns() < RESCHEDULE_THRESHOLD
        });

        task_room && exec_room
    }
}
