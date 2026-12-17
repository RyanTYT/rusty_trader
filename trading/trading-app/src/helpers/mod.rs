//! Small cross-cutting utilities shared by the rest of the crate.
//!
//! - [`memoise`](crate::helpers::memoise) — TTL memoisation with shared
//!   in-flight computations;
//! - [`sync_timeout`](crate::helpers::sync_timeout) — legacy blocking-call
//!   timeout helper, kept as a test helper (production awaits futures inside
//!   `tokio::time::timeout`);
//! - [`sentinel`](crate::helpers::sentinel) — placeholder values for fixed-size
//!   buffers;
//! - [`allocator`](crate::helpers::allocator) — bounded mpsc-based queue
//!   helpers for strategies.

/// Bounded queue helpers for strategies.
pub mod allocator;
/// TTL memoisation (`Memoized`) used by the consolidator.
pub mod memoise;
/// Placeholder values for fixed-size buffers and streams.
pub mod sentinel;
/// Worker-thread execution with optional timeouts.
pub mod sync_timeout;
pub mod cpu_affinity;
pub mod thread_name;
