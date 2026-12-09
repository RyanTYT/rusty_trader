//! Mirrors `APP/trading/trading-app/src/helpers/thread_name.rs`.
//!
//! Linux stores a thread's `comm` in 15 bytes, so hotpath's `name` label is the
//! *truncated* name: `blended5_connors_strat` arrives as `blended5_connor`, with
//! the suffix gone and all four blended5 sleeves colliding. The app therefore
//! names strategy threads via `strategy_thread()` and this copy lets the bot
//! derive the same names from the Postgres roster. Keep the two in lockstep —
//! the pinned test vectors below are the contract.

const MAX_COMM: usize = 15;

fn fnv1a(bytes: &[u8]) -> u64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in bytes {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}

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

#[test]
fn mirrors_the_app() {
    assert_eq!(strategy_thread("manual"), "manual_strat");
    assert_eq!(strategy_thread("blended5_connors"), "blended5~da8e3");
    assert_eq!(strategy_thread("blended5_macd"), "blended5~7be70");
    assert_eq!(strategy_thread("blended5_rsi"), "blended5~b06a5");
    assert_eq!(strategy_thread("blended5_tc1"), "blended5~a37cf");
    assert_eq!(strategy_thread("two_regime_hurst"), "two_regim~a01ca");
}
