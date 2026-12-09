//! CPU affinity for the long-lived OS threads.
//!
//! One plan per process, computed from the calling thread's affinity mask at
//! boot — the container cpuset in production, never `num_cpus`, which can name
//! CPUs the kernel refuses to pin.
//!
//! Layout:
//!
//! - the **main thread** and the **order-update stream** share the first CPU;
//! - the **HTTP server** takes the last CPU, as far from main as possible;
//! - the **market-data producer** takes the second CPU and the grouped **db
//!   consumer** the third;
//! - **strategy threads** fan out round-robin over the middle CPUs.
//!
//! Small boxes collapse the producer and the db consumer onto one CPU *before*
//! any strategy has to share with the spinning producer; [`log_plan`] and
//! [`pin_strategy`] report every resulting share.
//!
//! Linux only. On other platforms the plan is degenerate (core 0 for every
//! role) and every pin is a no-op, so call sites need no `cfg`.

use std::collections::HashMap;
use std::fmt;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Mutex, OnceLock};

/// The fixed roles that own a core outright (or as the first claimant).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Role {
    /// The main OS thread and, by design, the order-update stream thread.
    Main,
    /// The dedicated HTTP server thread.
    Http,
    /// The market-data producer (`grp_prod`) thread.
    Producer,
    /// The grouped db consumer thread.
    DbConsumer,
}

/// Where every role runs. Built once by [`plan`].
#[derive(Debug)]
pub struct CpuPlan {
    pub main: u32,
    pub http: u32,
    pub producer: u32,
    pub db: u32,
    /// CPUs strategy threads fan out over, in assignment order.
    pub strategies: Vec<u32>,
    /// Role collisions forced by the CPU count, for the boot warning.
    pub shared: Vec<String>,
}

impl fmt::Display for CpuPlan {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "main+order_update_stream=cpu{}, producer=cpu{}, db=cpu{}, http=cpu{}, strategies={:?}",
            self.main, self.producer, self.db, self.http, self.strategies
        )
    }
}

/// The process-wide plan, computed from the first caller's affinity mask.
///
/// Call from the main thread before spawning anything else so the mask is the
/// kernel's view of the whole process.
pub fn plan() -> &'static CpuPlan {
    static PLAN: OnceLock<CpuPlan> = OnceLock::new();
    PLAN.get_or_init(|| plan_from(&available_cpus()))
}

/// Logs the plan once at boot; warns when cores had to be shared.
pub fn log_plan() {
    #[cfg(not(target_os = "linux"))]
    {
        tracing::info!("cpu affinity: not supported on this platform; threads stay unpinned");
    }
    #[cfg(target_os = "linux")]
    {
        let plan = plan();
        if plan.shared.is_empty() {
            tracing::info!(plan = %plan, "cpu affinity: pinned");
        } else {
            tracing::warn!(
                plan = %plan,
                shares = %plan.shared.join("; "),
                "cpu affinity: pinned, but the CPU count forces sharing"
            );
        }
    }
}

/// Pins the calling thread to the core reserved for `role`.
///
/// Must be called from inside the thread it pins — Linux only allows a
/// thread to change its own affinity.
pub fn pin_current(role: Role) {
    let plan = plan();
    let cpu = match role {
        Role::Main => plan.main,
        Role::Http => plan.http,
        Role::Producer => plan.producer,
        Role::DbConsumer => plan.db,
    };
    pin_to(cpu, match role {
        Role::Main => "main",
        Role::Http => "http",
        Role::Producer => "producer",
        Role::DbConsumer => "db_consumer",
    });
}

/// Pins the calling strategy thread, round-robin over the strategy CPUs.
///
/// The assignment is sticky per strategy name: a re-spawned strategy returns
/// to the core it had, and a brand-new name takes the next CPU in the fan-out,
/// so N strategies get N distinct cores whenever the plan has N of them.
pub fn pin_strategy(name: &str) {
    let plan = plan();
    let cpu = {
        let assigned = ASSIGNED.get_or_init(|| Mutex::new(HashMap::new()));
        let mut assigned = assigned.lock().unwrap_or_else(|e| e.into_inner());
        match assigned.get(name) {
            Some(cpu) => *cpu,
            None => {
                let index = CURSOR.fetch_add(1, Ordering::Relaxed);
                let cpu = plan.strategies[index % plan.strategies.len()];
                if let Some((other, _)) = assigned.iter().find(|(_, c)| **c == cpu) {
                    tracing::warn!(
                        strategy = name,
                        other = other.as_str(),
                        cpu,
                        "cpu affinity: strategy shares a core"
                    );
                }
                assigned.insert(name.to_string(), cpu);
                cpu
            }
        }
    };
    pin_to(cpu, name);
}

/// Name → CPU, so a strategy that is re-spawned keeps its core.
static ASSIGNED: OnceLock<Mutex<HashMap<String, u32>>> = OnceLock::new();
/// Next strategy CPU to hand out.
static CURSOR: AtomicUsize = AtomicUsize::new(0);
/// One warning per process if `sched_setaffinity` is refused.
#[cfg(target_os = "linux")]
static PIN_WARNED: std::sync::Once = std::sync::Once::new();

/// Pure placement rule: `cpus` must be sorted and unique.
///
/// | n | main | http | producer | db | strategies |
/// |---|------|------|----------|----|------------|
/// | 1 | 0 | 0 | 0 | 0 | `[0]` |
/// | 2 | 0 | 1 | 0 | 0 | `[0]` |
/// | 3 | 0 | 2 | 1 | 1 | `[1]` |
/// | 4 | 0 | 3 | 1 | 1 | `[2]` |
/// | ≥5 | 0 | n-1 | 1 | 2 | `[3 ..= n-2]` |
fn plan_from(cpus: &[u32]) -> CpuPlan {
    let n = cpus.len();
    if n == 0 {
        return CpuPlan {
            main: 0,
            http: 0,
            producer: 0,
            db: 0,
            strategies: vec![0],
            shared: vec!["no CPUs visible; everything on cpu0".to_string()],
        };
    }

    let main = cpus[0];

    let plan = |http: u32, producer: u32, db: u32, strategies: Vec<u32>| {
        let mut shared = Vec::new();
        if producer == db {
            shared.push(format!("producer and db consumer share cpu{producer}"));
        }
        if main == producer || main == db {
            shared.push(format!("producer or db consumer shares cpu{main} with main"));
        }
        CpuPlan {
            main,
            http,
            producer,
            db,
            strategies,
            shared,
        }
    };

    match n {
        1 => CpuPlan {
            main,
            http: main,
            producer: main,
            db: main,
            strategies: vec![main],
            shared: vec!["single CPU: every role shares cpu0".to_string()],
        },
        2 => plan(cpus[1], main, main, vec![main]),
        3 => plan(cpus[2], cpus[1], cpus[1], vec![cpus[1]]),
        4 => plan(cpus[3], cpus[1], cpus[1], vec![cpus[2]]),
        _ => plan(cpus[n - 1], cpus[1], cpus[2], cpus[3..=n - 2].to_vec()),
    }
}

#[cfg(target_os = "linux")]
fn available_cpus() -> Vec<u32> {
    let mut set: libc::cpu_set_t = unsafe { std::mem::zeroed() };
    let ok = unsafe {
        libc::sched_getaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &mut set)
    } == 0;
    if !ok {
        return vec![0];
    }
    (0..libc::CPU_SETSIZE as u32)
        .filter(|cpu| unsafe { libc::CPU_ISSET(*cpu as usize, &set) })
        .collect()
}

#[cfg(not(target_os = "linux"))]
fn available_cpus() -> Vec<u32> {
    vec![0]
}

#[cfg(target_os = "linux")]
fn pin_to(cpu: u32, label: &str) {
    let mut set: libc::cpu_set_t = unsafe { std::mem::zeroed() };
    unsafe {
        libc::CPU_ZERO(&mut set);
        libc::CPU_SET(cpu as usize, &mut set);
        let rc = libc::sched_setaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &set);
        if rc != 0 {
            let error = std::io::Error::last_os_error();
            PIN_WARNED.call_once(|| {
                tracing::warn!(
                    cpu,
                    label,
                    %error,
                    "cpu affinity: sched_setaffinity refused; leaving threads unpinned"
                );
            });
            return;
        }
    }
    tracing::debug!(cpu, label, "cpu affinity: pinned");
}

#[cfg(not(target_os = "linux"))]
fn pin_to(_cpu: u32, _label: &str) {}

#[cfg(test)]
mod tests {
    use super::*;

    fn cpus(n: u32) -> Vec<u32> {
        (0..n).collect()
    }

    #[test]
    fn single_cpu_puts_everything_on_core_zero() {
        let plan = plan_from(&cpus(1));
        assert_eq!(
            (plan.main, plan.http, plan.producer, plan.db),
            (0, 0, 0, 0)
        );
        assert_eq!(plan.strategies, vec![0]);
        assert!(!plan.shared.is_empty());
    }

    #[test]
    fn two_cpus_split_main_and_http() {
        let plan = plan_from(&cpus(2));
        assert_eq!((plan.main, plan.http), (0, 1));
        assert_eq!((plan.producer, plan.db), (0, 0));
        assert_eq!(plan.strategies, vec![0]);
        assert!(!plan.shared.is_empty());
    }

    #[test]
    fn three_cpus_collapse_producer_and_db() {
        let plan = plan_from(&cpus(3));
        assert_eq!((plan.main, plan.http), (0, 2));
        assert_eq!((plan.producer, plan.db), (1, 1));
        assert_eq!(plan.strategies, vec![1]);
    }

    #[test]
    fn four_cpus_protect_the_producer_from_strategies() {
        let plan = plan_from(&cpus(4));
        assert_eq!((plan.main, plan.http), (0, 3));
        assert_eq!((plan.producer, plan.db), (1, 1));
        assert_eq!(plan.strategies, vec![2]);
    }

    #[test]
    fn five_plus_cpus_give_every_role_its_own_core() {
        for n in 5..=8u32 {
            let plan = plan_from(&cpus(n));
            assert_eq!(plan.main, 0, "n={n}");
            assert_eq!(plan.http, n - 1, "n={n}");
            assert_eq!(plan.producer, 1, "n={n}");
            assert_eq!(plan.db, 2, "n={n}");
            assert_eq!(plan.strategies, (3..=n - 2).collect::<Vec<_>>(), "n={n}");
            assert!(plan.shared.is_empty(), "n={n}: {:?}", plan.shared);
        }
    }

    #[test]
    fn non_contiguous_mask_maps_through_positions() {
        let plan = plan_from(&[0, 2, 3, 4, 7]);
        assert_eq!((plan.main, plan.http), (0, 7));
        assert_eq!((plan.producer, plan.db), (2, 3));
        assert_eq!(plan.strategies, vec![4]);
    }

    #[test]
    fn display_names_every_role() {
        let text = plan_from(&cpus(6)).to_string();
        assert!(text.contains("main+order_update_stream=cpu0"), "{text}");
        assert!(text.contains("http=cpu5"), "{text}");
        assert!(text.contains("strategies=[3, 4]"), "{text}");
    }

    #[test]
    fn strategies_get_distinct_cores_and_keep_them() {
        let strategies = plan().strategies.clone();
        if strategies.len() < 2 {
            return;
        }
        std::thread::spawn(move || {
            pin_strategy("affinity_test_alpha");
            pin_strategy("affinity_test_beta");
            pin_strategy("affinity_test_alpha");

            let assigned = ASSIGNED.get().expect("map created by pin_strategy");
            let assigned = assigned.lock().unwrap();
            let alpha = assigned["affinity_test_alpha"];
            let beta = assigned["affinity_test_beta"];
            assert!(strategies.contains(&alpha), "{alpha} not in {strategies:?}");
            assert!(strategies.contains(&beta), "{beta} not in {strategies:?}");
            assert_ne!(alpha, beta, "two strategies must not share while cores remain");
        })
        .join()
        .unwrap();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn pinning_restricts_the_thread_to_one_cpu() {
        let before = available_cpus();
        if before.len() < 2 {
            return; // a single-CPU container cannot demonstrate a move
        }
        let target = before[before.len() - 1];
        pin_to(target, "test");
        assert_eq!(available_cpus(), vec![target]);

        // Restore so the rest of the test binary is not pinned.
        let mut set: libc::cpu_set_t = unsafe { std::mem::zeroed() };
        unsafe {
            libc::CPU_ZERO(&mut set);
            for cpu in &before {
                libc::CPU_SET(*cpu as usize, &mut set);
            }
            libc::sched_setaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &set);
        }
        assert_eq!(available_cpus(), before);
    }
}
