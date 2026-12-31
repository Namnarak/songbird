use std::{cell::RefCell, time::Duration};

type ReadWaitHook = Box<dyn Fn(bool) -> bool>;

thread_local! {
    static READ_WAIT: RefCell<Option<ReadWaitHook>> = const { RefCell::new(None) };
}

pub(crate) fn with_read_wait_hook<R>(
    hook: impl Fn(bool) -> bool + 'static,
    job: impl FnOnce() -> R,
) -> R {
    struct Restore(Option<ReadWaitHook>);
    impl Drop for Restore {
        fn drop(&mut self) {
            READ_WAIT.with(|hook| hook.replace(self.0.take()));
        }
    }
    let _restore = Restore(READ_WAIT.with(|current| current.replace(Some(Box::new(hook)))));
    job()
}

pub(super) fn with_wait_slot<R>(timeout: Duration, wait: impl FnOnce(Duration) -> R) -> R {
    struct OccupiedSlot;
    impl Drop for OccupiedSlot {
        fn drop(&mut self) {
            READ_WAIT.with(|hook| {
                if let Some(hook) = hook.borrow().as_ref() {
                    hook(false);
                }
            });
        }
    }

    match READ_WAIT.with(|hook| hook.borrow().as_ref().map(|hook| hook(true))) {
        Some(true) => {
            let _slot = OccupiedSlot;
            wait(timeout)
        },
        // Bound a wait that would otherwise remove a regular worker under saturation.
        Some(false) => wait(timeout.min(Duration::from_millis(250))),
        None => wait(timeout),
    }
}
