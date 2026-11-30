//! Sleep to specified [`jiff::Timestamp`] in tokio, by using timerfd.
use std::io::Result as IoResult;
use std::os::fd::{AsFd, OwnedFd};
use std::pin::Pin;
use std::task::{Context, Poll, ready};
use std::time::Duration;

use jiff::Timestamp;
use rustix::time::TimerfdClockId::Realtime;
use rustix::time::{
    ClockId, Itimerspec, TimerfdFlags, TimerfdTimerFlags, Timespec, clock_gettime, timerfd_create,
    timerfd_settime,
};
use tokio::io::Interest;
use tokio::io::unix::AsyncFd;

/// Future returned by [`sleep`] and [`sleep_until`].
#[derive(Debug)]
pub struct Sleep {
    timerfd: AsyncFd<OwnedFd>,
    deadline: Timestamp,
    initialized: bool,
}

fn now() -> Timestamp {
    let now = clock_gettime(ClockId::Realtime);
    Timestamp::constant(now.tv_sec, now.tv_nsec as i32)
}

impl Sleep {
    /// create `Sleep` without ignoring error.
    pub fn new(deadline: Timestamp) -> IoResult<Self> {
        let flags = TimerfdFlags::NONBLOCK | TimerfdFlags::CLOEXEC;
        let timerfd = timerfd_create(Realtime, flags)?;
        let timerfd = unsafe { AsyncFd::register_with_interest(timerfd, Interest::READABLE)? };
        Ok(Sleep {
            timerfd,
            deadline,
            initialized: false,
        })
    }

    /// Returns the instant at which the future will complete.
    pub fn deadline(&self) -> Timestamp {
        self.deadline
    }

    /// Returns `true` if `Sleep` has elapsed.
    ///
    /// A `Sleep` instance is elapsed when the requested duration has elapsed.
    pub fn is_elapsed(&self) -> bool {
        now() >= self.deadline
    }

    /// Resets the `Sleep` instance to a new deadline.
    pub fn reset(&mut self, deadline: Timestamp) {
        self.deadline = deadline;
        self.initialized = false;
    }

    /// poll sleep without unwrap error, to avoid undocumented error.
    pub fn poll_elapsed(&mut self, cx: &mut Context<'_>) -> Poll<IoResult<()>> {
        const ZERO_INTERVAL: Timespec = Timespec {
            tv_sec: 0,
            tv_nsec: 0,
        };
        let it_value = Timespec {
            tv_sec: self.deadline.as_second(),
            tv_nsec: self.deadline.subsec_nanosecond() as i64,
        };
        if !self.initialized {
            timerfd_settime(
                self.timerfd.as_fd(),
                TimerfdTimerFlags::ABSTIME,
                &Itimerspec {
                    it_interval: ZERO_INTERVAL,
                    it_value,
                },
            )?;
            self.initialized = true;
        }
        let mut buf = [0u8; 8];
        loop {
            let mut guard = ready!(self.timerfd.poll_read_ready(cx))?;
            match guard.try_io(|fd| Ok(rustix::io::read(fd, &mut buf)?)) {
                Ok(n) => {
                    let n = n?;
                    assert_eq!(n, 8);
                    return Poll::Ready(Ok(()));
                }
                Err(_) => continue,
            }
        }
    }

    /// sleep without unwrap error, to avoid undocumented error.
    pub async fn elapsed(&mut self) -> IoResult<()> {
        std::future::poll_fn(|cx| self.poll_elapsed(cx)).await
    }
}

impl Future for Sleep {
    type Output = ();
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        match ready!(self.poll_elapsed(cx)) {
            Ok(()) => Poll::Ready(()),
            Err(e) => panic!("timerfd error: {e}"),
        }
    }
}

/// Waits until `duration` has elapsed.
///
/// Equivalent to `sleep_until(Timestamp::now() + duration)`. An asynchronous
/// analog to [`std::thread::sleep`].
pub fn sleep(duration: Duration) -> Sleep {
    let deadline = now().saturating_add(duration).unwrap();
    Sleep::new(deadline).unwrap()
}

/// Waits until `deadline` is reached.
///
/// No work is performed while awaiting on the sleep future to complete.
pub fn sleep_until(deadline: Timestamp) -> Sleep {
    Sleep::new(deadline).unwrap()
}

#[cfg(test)]
mod tests {
    use jiff::SignedDuration;

    use super::*;

    #[tokio::test]
    async fn it_works() {
        let duration = SignedDuration::from_millis(200);
        let start = now();
        sleep_until(start + duration).await;
        let elapsed = now().duration_since(start);
        println!("duration elapsed: {elapsed:#}");
        let delta = elapsed - duration;
        assert!(delta.abs() <= SignedDuration::from_millis(1));
    }
}
