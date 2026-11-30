//! Thread-local handle to the replay client for the duration of a run.

use std::cell::RefCell;
use std::sync::Arc;
use std::thread::{self, ThreadId};

use crate::backtester::client::BacktestClient;

/// The replay client, tagged with the thread that installed it.
pub struct ReplaySession {
    client: Arc<BacktestClient>,
    thread: ThreadId,
}

impl ReplaySession {
    /// Wraps `client` for the calling thread.
    pub fn new(client: Arc<BacktestClient>) -> Self {
        Self {
            client,
            thread: thread::current().id(),
        }
    }

    /// The client installed for this session.
    pub fn client(&self) -> &Arc<BacktestClient> {
        &self.client
    }

    /// Panics when the session is read from a thread other than its own.
    pub fn assert_local(&self) {
        assert_eq!(
            self.thread,
            thread::current().id(),
            "replay session read off its owning thread"
        );
    }
}

thread_local! {
    static CURRENT: RefCell<Option<Arc<ReplaySession>>> = const { RefCell::new(None) };
}

/// Installs `session` for the calling thread until the guard drops.
///
/// Restoring the previous value makes nested runs safe and keeps a panic from
/// leaking the session to the catch site.
pub fn install(session: Arc<ReplaySession>) -> SessionGuard {
    let previous = CURRENT.with(|cell| cell.replace(Some(session)));
    SessionGuard { previous }
}

/// The session installed on the calling thread, if any.
pub fn current() -> Option<Arc<ReplaySession>> {
    CURRENT.with(|cell| cell.borrow().clone())
}

/// Restores the previously installed session when dropped.
pub struct SessionGuard {
    previous: Option<Arc<ReplaySession>>,
}

impl Drop for SessionGuard {
    fn drop(&mut self) {
        CURRENT.with(|cell| *cell.borrow_mut() = self.previous.take());
    }
}
