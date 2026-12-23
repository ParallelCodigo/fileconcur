//! Bounded retry for replay-safe operations only.
use std::{io, thread, time::Duration};

/// Idempotent I/O retry budget. By default errors are returned immediately.
/// This is separate from the lock acquisition timeout.
#[derive(Clone, Copy, Debug, Default)]
pub struct RetryPolicy {
    retries: u8,
    delay: Duration,
}
impl RetryPolicy {
    /// Retry transient busy, timed-out or interrupted operations at a fixed interval.
    /// Storage exhaustion and permission failures are returned immediately.
    pub const fn new(retries: u8, delay: Duration) -> Self {
        Self { retries, delay }
    }
    pub(crate) fn run<T>(self, mut op: impl FnMut() -> io::Result<T>) -> io::Result<T> {
        let mut left = self.retries;
        loop {
            match op() {
                Err(e)
                    if left > 0
                        && matches!(
                            e.kind(),
                            io::ErrorKind::WouldBlock
                                | io::ErrorKind::Interrupted
                                | io::ErrorKind::TimedOut
                                | io::ErrorKind::ResourceBusy
                        ) =>
                {
                    left -= 1;
                    thread::sleep(self.delay);
                }
                other => return other,
            }
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn budget_and_permanent_errors() {
        for (kind, want) in [
            (io::ErrorKind::TimedOut, 3),
            (io::ErrorKind::StorageFull, 1),
            (io::ErrorKind::PermissionDenied, 1),
        ] {
            let mut n = 0;
            let err = RetryPolicy::new(2, Duration::ZERO)
                .run::<()>(|| {
                    n += 1;
                    Err(kind.into())
                })
                .unwrap_err();
            assert_eq!((err.kind(), n), (kind, want));
        }
    }
}
