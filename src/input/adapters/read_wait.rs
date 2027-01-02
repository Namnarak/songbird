use std::cell::RefCell;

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

pub(super) fn with_wait_slot<R>(wait: impl FnOnce() -> R) -> R {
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

    let occupied = READ_WAIT.with(|hook| hook.borrow().as_ref().is_some_and(|hook| hook(true)));
    let _slot = if occupied { Some(OccupiedSlot) } else { None };
    wait()
}
