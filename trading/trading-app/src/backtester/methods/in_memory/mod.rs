//! In-memory replay: bracket construction, the fill mailbox, the per-bar
//! reconcile and the replay loop that drives them.

pub mod bracket;
pub mod mailbox;
pub mod reconcile;
pub mod replay;

pub use replay::{InMemoryMultiContext, InMemoryReplay, InMemoryRunContext, MultiRunOutput};
