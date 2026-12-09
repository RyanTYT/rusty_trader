//! Thread names that survive Linux.
//!
//! The kernel stores a thread's `comm` in 16 bytes including the NUL, so
//! `pthread_setname_np` — and therefore every `/proc/self/task/<tid>/comm`
//! reader, hotpath included — sees at most **15 bytes**. A 24-byte strategy
//! name therefore arrives truncated at 15: the `_strat` suffix is gone, and
//! two strategies sharing a 15-byte prefix collapse onto one name, so a
//! name-derived liveness check cannot strip a suffix or match `*_strat`.
//!
//! Strategy threads are named through [`strategy_thread`] instead: short names
//! keep the readable `_strat` suffix; longer ones become
//! `<first 9 bytes, trailing '_' trimmed>~<5 hex of FNV-1a>` (14-15 bytes), which
//! is unique per full name. `APP/alert` mirrors this function byte for byte so
//! the bot can derive the same names from the Postgres roster.

const MAX_COMM: usize = 15;

/// FNV-1a, 64-bit. Chosen because it is five lines and trivially mirrorable in
/// the bot crate; std's `DefaultHasher` is not guaranteed stable across
/// toolchains.
fn fnv1a(bytes: &[u8]) -> u64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in bytes {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}

/// Name for the OS thread that runs `strategy`, also used as the `name` label of
/// the thread's hotpath CPU series.
pub fn strategy_thread(strategy: &str) -> String {
    let readable = format!("{strategy}_strat");
    if readable.len() <= MAX_COMM {
        return readable;
    }
    let mut prefix = String::new();
    for ch in strategy.chars() {
        if prefix.len() + ch.len_utf8() > 9 {
            break;
        }
        prefix.push(ch);
    }
    while prefix.ends_with('_') {
        prefix.pop();
    }
    format!("{prefix}~{:05x}", fnv1a(strategy.as_bytes()) & 0x000f_ffff)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn short_names_keep_the_suffix() {
        assert_eq!(strategy_thread("manual"), "manual_strat");
        assert_eq!(strategy_thread("orb"), "orb_strat");
    }

    #[test]
    fn long_names_are_bounded_unique_and_stable() {
        // All three share the first 9 bytes, so only the hash separates them.
        let names = [
            "example_strategy_one",
            "example_strategy_two",
            "example_strategy_three",
        ];
        let mut seen = std::collections::HashSet::new();
        for name in names {
            let thread = strategy_thread(name);
            assert!(thread.len() <= MAX_COMM, "{thread}");
            assert!(thread.starts_with("example_s~"), "{thread}");
            assert!(seen.insert(thread.clone()), "collision on {thread}");
            assert_eq!(strategy_thread(name), thread, "unstable for {name}");
        }
    }

    #[test]
    fn differences_beyond_the_prefix_do_not_collide() {
        assert_ne!(
            strategy_thread("example_strategy_one"),
            strategy_thread("example_strategy_1"),
        );
    }
}
