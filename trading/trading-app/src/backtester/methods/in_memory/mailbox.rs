//! Realized-fill mailbox for pooled orders: a fill emitted on behalf of
//! another sleeve lands here, and that sleeve drains it at its next flush so
//! pooled fills keep bypassing the emitting strategy's hooks.
//!
//! Thread-local because the reconciler and the sleeves run on the replayer's
//! thread; it is cleared per run by the replay.

/// One routed realized fill (engine-side record; the sleeve layer converts
/// to its [`RealisedFill`](crate::strategy_wrappers::payload)).
#[derive(Debug, Clone)]
pub struct MailFill {
    pub sym: String,
    /// Signed: +buy / −sell.
    pub qty: i64,
    pub px: f64,
    pub date: chrono::NaiveDate,
    /// Engine order-id counter value — mailbox id == the execution.order_id
    /// the own-path stamp convention carries (HYBRID_ROLLOUT.md §1).
    pub order_id: i64,
    /// OCA group carried from the emitted Order ("" = none).
    pub oca_group: String,
}

use std::cell::RefCell;
use std::collections::HashMap;

thread_local! {
    static FILLED_MAILBOX: RefCell<HashMap<String, Vec<MailFill>>> =
        RefCell::new(HashMap::new());
}


/// Record a realized fill for the OWNING strategy's mailbox (pooled fills;
/// the owning sleeve drains at its next flush).
pub fn mailbox_push(owner: &str, f: MailFill) {
    FILLED_MAILBOX.with(|m| m.borrow_mut().entry(owner.to_string()).or_default().push(f));
}

/// Drain ALL realized fills recorded for `name` (owning sleeve, next flush).
pub fn mailbox_drain(name: &str) -> Vec<MailFill> {
    FILLED_MAILBOX.with(|m| m.borrow_mut().remove(name).unwrap_or_default())
}
