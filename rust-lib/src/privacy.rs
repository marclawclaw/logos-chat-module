//! Keeping a temporary account out of what this module writes down.
//!
//! Every line this module logs goes to a file, and to a stderr the host may
//! keep, so a line about a temporary account is dropped before it reaches
//! either. Which account a line is about is a property of the thread: a thread
//! [`enter`](Scope::enter)s the [`Scope`] of the account it works for. libchat
//! runs each client on threads of its own, which enter nothing, so while a
//! temporary account exists the lines of such threads are dropped too, whoever
//! they are for.

use std::cell::Cell;
use std::marker::PhantomData;
use std::sync::atomic::{AtomicUsize, Ordering};

use tracing_core::{Event, Subscriber};
use tracing_subscriber::layer::{Context, Layer};

/// What the current thread works for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Scope {
    /// Nobody said. Logged only while no temporary account exists.
    Unknown,
    /// The module itself, or an account kept on disk. Always logged.
    Kept,
    /// A temporary account. Never logged.
    Temporary,
}

thread_local! {
    static CURRENT: Cell<Scope> = const { Cell::new(Scope::Unknown) };
}

/// How many [`Presence`]s are held.
static TEMPORARY: AtomicUsize = AtomicUsize::new(0);

impl Scope {
    /// Work for this scope on the current thread until the guard is dropped.
    #[must_use = "the scope ends when the guard is dropped"]
    pub(crate) fn enter(self) -> Entered {
        Entered {
            outer: CURRENT.replace(self),
            _thread: PhantomData,
        }
    }
}

/// Puts the thread's earlier [`Scope`] back when dropped.
pub(crate) struct Entered {
    outer: Scope,
    /// Not `Send`: it restores the scope of the thread it was made on.
    _thread: PhantomData<*const ()>,
}

impl Drop for Entered {
    fn drop(&mut self) {
        CURRENT.set(self.outer);
    }
}

/// Held for as long as a temporary account or one of its threads exists.
pub(crate) struct Presence(());

impl Presence {
    pub(crate) fn new() -> Self {
        TEMPORARY.fetch_add(1, Ordering::SeqCst);
        Self(())
    }
}

/// A [`Presence`] for work that may be a temporary account's, as long as one
/// exists, so that it stays unlogged should the account go first.
pub(crate) fn witness() -> Option<Presence> {
    (TEMPORARY.load(Ordering::SeqCst) > 0).then(Presence::new)
}

impl Drop for Presence {
    fn drop(&mut self) {
        TEMPORARY.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Whether what the current thread has to say may be written down.
pub(crate) fn may_log() -> bool {
    match CURRENT.get() {
        Scope::Kept => true,
        Scope::Temporary => false,
        Scope::Unknown => TEMPORARY.load(Ordering::SeqCst) == 0,
    }
}

/// Drops every event the current thread [may not log](may_log), for all the
/// layers it is stacked with.
pub(crate) struct KeepTemporaryOut;

impl<S: Subscriber> Layer<S> for KeepTemporaryOut {
    fn event_enabled(&self, _: &Event<'_>, _: Context<'_, S>) -> bool {
        may_log()
    }
}

/// Whether a thread that entered no scope may log, as [`may_log`] says there.
#[cfg(test)]
pub(crate) fn may_log_unattributed() -> bool {
    let _unknown = Scope::Unknown.enter();
    may_log()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_scope_lasts_until_its_guard_is_dropped() {
        let kept = Scope::Kept.enter();
        assert!(may_log());
        {
            let _temporary = Scope::Temporary.enter();
            assert!(!may_log());
        }
        assert!(may_log());
        drop(kept);
        assert_eq!(CURRENT.get(), Scope::Unknown);
    }

    #[test]
    fn a_thread_that_entered_nothing_is_quiet_beside_a_temporary_account() {
        let _presence = Presence::new();

        assert!(!may_log());
        let _kept = Scope::Kept.enter();
        assert!(may_log(), "a kept account goes on being logged");
    }
}
