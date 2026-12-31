use std::{
    cmp::Ordering,
    collections::BinaryHeap,
    sync::Arc,
    time::{Duration, Instant},
};

use parking_lot::Mutex;
use rusty_pool::ThreadPool;

const MAX_PENDING_SOURCE_JOBS: usize = 1024;

struct SourceJob {
    deadline: Instant,
    run: Box<dyn FnOnce() + Send>,
}

impl PartialEq for SourceJob {
    fn eq(&self, other: &Self) -> bool {
        self.deadline == other.deadline
    }
}
impl Eq for SourceJob {}
impl PartialOrd for SourceJob {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for SourceJob {
    fn cmp(&self, other: &Self) -> Ordering {
        other.deadline.cmp(&self.deadline)
    }
}

#[derive(Default)]
struct SourceQueue {
    pending: BinaryHeap<SourceJob>,
    running: usize,
    waiting: usize,
}

pub(super) struct SourceJobs {
    queue: Mutex<SourceQueue>,
    threads: ThreadPool,
    parallelism: usize,
}

impl SourceJobs {
    pub(super) fn new(parallelism: usize) -> Arc<Self> {
        Arc::new(Self {
            queue: Mutex::default(),
            threads: ThreadPool::new(0, parallelism * 2, Duration::from_secs(5)),
            parallelism,
        })
    }

    pub(super) fn enqueue(
        self: &Arc<Self>,
        deadline: Instant,
        run: impl FnOnce() + Send + 'static,
    ) -> bool {
        let mut queue = self.queue.lock();
        if queue.pending.len() >= MAX_PENDING_SOURCE_JOBS {
            return false;
        }
        queue.pending.push(SourceJob {
            deadline,
            run: Box::new(run),
        });
        drop(queue);
        self.dispatch();
        true
    }

    fn dispatch(self: &Arc<Self>) {
        let job = {
            let mut queue = self.queue.lock();
            if queue.running - queue.waiting >= self.parallelism {
                return;
            }
            let Some(job) = queue.pending.pop() else {
                return;
            };
            queue.running += 1;
            job
        };
        let jobs = Arc::clone(self);
        self.threads.execute(move || {
            let _running = RunningJob(Arc::clone(&jobs));
            crate::input::with_read_wait_hook(move |enter| jobs.set_waiting(enter), job.run);
        });
    }

    fn set_waiting(self: &Arc<Self>, enter: bool) -> bool {
        let mut queue = self.queue.lock();
        if !enter {
            queue.waiting -= 1;
            return true;
        }
        if queue.waiting == self.parallelism {
            return false;
        }
        queue.waiting += 1;
        drop(queue);
        self.dispatch();
        true
    }
}

struct RunningJob(Arc<SourceJobs>);

impl Drop for RunningJob {
    fn drop(&mut self) {
        self.0.queue.lock().running -= 1;
        self.0.dispatch();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_new_jobs_at_the_pending_limit() {
        let jobs = SourceJobs::new(1);
        let (release, blocked) = flume::bounded::<()>(0);
        assert!(jobs.enqueue(Instant::now(), move || {
            let _ = blocked.recv();
        }));
        for _ in 0..MAX_PENDING_SOURCE_JOBS {
            assert!(jobs.enqueue(Instant::now(), || {}));
        }
        assert!(!jobs.enqueue(Instant::now(), || {}));
        drop(release);
    }
}
