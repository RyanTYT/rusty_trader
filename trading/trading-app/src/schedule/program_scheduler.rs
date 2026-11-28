//! Top-level supervisor loop for the live program.
//!
//! [`run_program`] alternates between the broker being available and
//! unavailable:
//!
//! - **Available** — initialise the app behind
//!   `with_gateway_retry("/tmp/ibc.log", 3)`, publish the weak state to the
//!   HTTP server, then park until the next maintenance window, connection
//!   alert or signal;
//! - **Unavailable** — sleep until the next maintenance window opens (or a
//!   signal arrives).
//!
//! Every teardown publishes `None` to the server and drops the app with
//! `arc_drop_async!` before deciding what to do next. SIGINT/SIGTERM are
//! terminal; every other reason restarts the loop.

use std::{
    sync::{Arc, Weak},
    time::Duration,
};

use chrono::{DateTime, Utc};
use chrono_tz::Tz;
use tokio::time::sleep;

use crate::{
    arc_drop_async,
    ibc::with_gateway_retry,
    init_app::ApplicationState,
    logger::ConnectionAlert,
    schedule::broker_scheduler::{
        BrokerScheduler, BrokerState, BrokerStateChecker, IbkrRegion, IbkrStateService,
    },
};

// #[derive(Debug, Clone)]
// enum IBCState {
//     Stopped,
//     AutoRestarting,
//     Running,
// }

/// Sleep until `dt`, returning immediately when it is already in the past.
///
/// A duration that cannot be represented as a `std::time::Duration` is logged
/// and treated as "do not sleep".
async fn sleep_until(dt: &DateTime<Utc>) {
    let now = Utc::now();
    if now > *dt {
        return;
    }
    let sleep_duration_td = *dt - now;
    tracing::info!("Sleeping for {sleep_duration_td:?}");
    match sleep_duration_td.to_std() {
        Ok(sleep_duration) => sleep(sleep_duration).await,
        Err(e) => {
            tracing::warn!("Could not convert sleep duration timedelta to actual duration: {e:?}");
            return;
        }
    }
}

use tokio::signal::unix::{SignalKind, signal};

/// Why one supervision iteration ended; drives restart vs exit.
pub enum AppReturnState {
    /// The broker maintenance window began.
    BrokerDown,
    /// Application initialisation failed; the message is logged.
    InitAppErr(String),
    /// The broker schedule could not be resolved (logged, then panics in `AppReturnState::log_state`).
    NoBrokerSchedule(String),
    /// Unstable connection during market hours that timed out.
    UnstableConnMktHours,
    /// Unstable connection outside market hours, carrying the first event time.
    UnstableConnOutsideHours(DateTime<Tz>),
    /// The gateway connection hit a broken pipe.
    UnstableConnBrokenPipe,
    /// APAC session reset.
    UnstableConnAPAC,
    /// SIGINT received — terminal.
    SigintTerminalSignal,
    /// SIGTERM received — terminal.
    SigtermTerminalSignal,
}

impl AppReturnState {
    /// Log the reason at the severity it deserves.
    ///
    /// # Panics
    ///
    /// [`AppReturnState::NoBrokerSchedule`] logs and then panics: without a
    /// broker schedule the supervisor cannot decide when to sleep.
    fn log_state(&self) {
        match self {
            Self::BrokerDown => {
                tracing::info!("IBKR system maintenance reached, tearing down now")
            }
            Self::InitAppErr(e) => {
                tracing::error!("Error trying to initialise application state: {e:?}")
            }
            Self::NoBrokerSchedule(e) => {
                tracing::error!("No broker schedule for some reason OR dateoverflow: {e:?}");
                panic!("No broker schedule for some reason OR dateoverflow: {e:?}")
            }
            Self::UnstableConnMktHours => {
                tracing::warn!(
                    "🚨 CRITICAL: Unstable connection during market hours and timeout occurred! Restarting now!"
                )
            }
            Self::UnstableConnOutsideHours(first_event_time) => {
                tracing::warn!(
                    "🚨 Unstable connection outside market hours at {first_event_time:?}, restarting just in case"
                )
            }
            Self::UnstableConnBrokenPipe => {
                tracing::warn!("🚨 Unstable connection because of broken pipe: restarting now")
            }
            Self::UnstableConnAPAC => {
                tracing::warn!("🚨 Unstable connection due to APACRESET! Restarting now!")
            }
            Self::SigintTerminalSignal => {
                tracing::error!("Received SIGNINT terminal signal: Shutting down now!")
            }
            Self::SigtermTerminalSignal => {
                tracing::error!("Received SIGTERM terminal signal: Shutting down now!")
            }
        }
    }

    /// `true` only for the two terminal signals; every other reason restarts.
    fn is_terminal_state(&self) -> bool {
        match self {
            Self::SigintTerminalSignal | Self::SigtermTerminalSignal => true,
            _ => false,
        }
    }
}

/// Run the live supervisor until a terminal signal.
///
/// # Arguments
///
/// - `init_application` — async factory producing a fresh [`ApplicationState`](crate::init_app);
///   invoked once per available-broker iteration behind
///   `with_gateway_retry("/tmp/ibc.log", 3)`;
/// - `interrupt_rcx` — connection alerts from the logger/connection monitor;
/// - `sender` — pushes `Some(weak state)` to the HTTP server on boot and
///   `None` on every teardown.
///
/// # Behaviour
///
/// The loop asks the region scheduler whether the broker is available:
///
/// - available → retry-wrapped init, publish the state, then `select!` on the
///   next maintenance window, alerts and signals. A timeout during market
///   hours, an outside-hours instability, a broken pipe or an APAC reset
///   tears down and restarts; a market-hours alert without a timeout and an
///   `AutoRestarting` notice continue waiting (the latter after 3 minutes);
/// - unavailable → sleep until the next window, still honouring signals.
///
/// A failed init inside the retry wrapper is logged and the loop continues;
/// `NoBrokerSchedule` panics in `AppReturnState::log_state`.
///
/// # Panics
///
/// If the SIGTERM/SIGINT handlers cannot be installed, or when the broker
/// schedule is missing (see above).
pub async fn run_program<F, Fut>(
    init_application: F,
    interrupt_rcx: &mut tokio::sync::mpsc::Receiver<ConnectionAlert>,
    sender: tokio::sync::mpsc::Sender<Option<Weak<ApplicationState>>>,
) where
    F: Fn() -> Fut,
    Fut: Future<Output = Result<ApplicationState, String>>,
{
    let scheduler = IbkrStateService {
        ibkr_region: IbkrRegion::Apac,
    };

    // Register once outside the loop so we never miss a signal between iterations.
    let mut sigterm = signal(SignalKind::terminate()).expect("failed to install SIGTERM handler");
    let mut sigint = signal(SignalKind::interrupt()).expect("failed to install SIGINT handler");

    'outer: loop {
        match scheduler.get_current_state() {
            BrokerState::Available => {
                let cloned_scheduler = scheduler.clone();

                // Borrow references before passing into the closure to prevent moving values out of 'outer loop
                let init_application = &init_application;
                let sender = &sender;
                let interrupt_rcx = &mut *interrupt_rcx;
                let sigterm = &mut sigterm;
                let sigint = &mut sigint;
                macro_rules! update_server {
                    ($opt_app_state:expr) => {
                        if let Err(e) = sender.send($opt_app_state).await {
                            tracing::warn!(
                                "Failed to send general optional app state to server for use: {e:?}"
                            );
                        }
                    };
                }

                let app_return_state_res = with_gateway_retry("/tmp/ibc.log", 3, |_| async {
                    let app_state: Arc<ApplicationState> = match init_application().await {
                        Ok(app_state_res) => Arc::new(app_state_res),
                        Err(e) => {
                            return AppReturnState::InitAppErr(e.to_string());
                        }
                    };

                    update_server!(Some(Arc::downgrade(&app_state)));

                    loop {
                        let next_unavailable = match cloned_scheduler.get_next_broker_unavailable() {
                            Ok(next_dt) => next_dt,
                            Err(e) => {
                                update_server!(None);
                                arc_drop_async!(app_state);
                                return AppReturnState::NoBrokerSchedule(e.to_string());
                            }
                        };

                        let next_unavailable_utc = next_unavailable.to_utc();
                        tokio::select! {
                            // Window expires
                            _ = sleep_until(&next_unavailable_utc) => {
                                update_server!(None);
                                arc_drop_async!(app_state);
                                return AppReturnState::BrokerDown;
                            }

                            // External interruption
                            Some(connection_alert) = interrupt_rcx.recv() => {
                                tracing::warn!("Interrupt Received: {connection_alert:?}");
                                match connection_alert {
                                    ConnectionAlert::UnstableConnectionDuringMarketHours {
                                        timeout_occurred,
                                        first_event_time: _
                                    } => {
                                        if timeout_occurred {
                                            update_server!(None);
                                            arc_drop_async!(app_state);
                                            return AppReturnState::UnstableConnMktHours;
                                        } else {
                                            tracing::warn!("🚨 Unstable connection during market hours but no timeout occurred so cautiously proceeding!");
                                            continue;
                                        }
                                    }
                                    ConnectionAlert::UnstableConnectionOutsideMarketHours { first_event_time } => {
                                        update_server!(None);
                                        arc_drop_async!(app_state);
                                        return AppReturnState::UnstableConnOutsideHours(first_event_time);
                                    }
                                    ConnectionAlert::BrokenPipe { first_event_time: _ } => {
                                        update_server!(None);
                                        arc_drop_async!(app_state);
                                        return AppReturnState::UnstableConnBrokenPipe;
                                    }
                                    ConnectionAlert::APACRESET { first_event_time: _ } => {
                                        update_server!(None);
                                        arc_drop_async!(app_state);
                                        return AppReturnState::UnstableConnAPAC;
                                    }
                                    ConnectionAlert::AutoRestarting => {
                                        tracing::warn!("IBKR is autorestarting! sleeping for a bit before continuing");
                                        sleep(Duration::from_secs(3 * 60)).await;
                                        continue;
                                    }
                                }
                            }

                            // Graceful shutdown
                            _ = sigterm.recv() => {
                                tracing::info!("SIGTERM received, producing final metrics report before exit");
                                update_server!(None);
                                arc_drop_async!(app_state);
                                return AppReturnState::SigtermTerminalSignal;
                            }
                            _ = sigint.recv() => {
                                tracing::info!("SIGINT received, producing final metrics report before exit");
                                update_server!(None);
                                arc_drop_async!(app_state);
                                return AppReturnState::SigintTerminalSignal;
                            }
                        };
                    }
                }).await;

                let app_return_state = {
                    match app_return_state_res {
                        Ok(v) => v,
                        Err(e) => {
                            tracing::error!("Failed to initialise IBC: {e:?}");
                            continue;
                        }
                    }
                };

                app_return_state.log_state();
                if app_return_state.is_terminal_state() {
                    break 'outer;
                }
            }
            BrokerState::Unavailable => match scheduler.get_next_broker_available() {
                Ok(next_available) => {
                    let deadline = next_available.to_utc();
                    tokio::select! {
                        _ = sleep_until(&deadline) => {}
                        _ = sigterm.recv() => {
                            tracing::info!("SIGTERM received while broker unavailable, no state to report, exiting");
                            break 'outer;
                        }
                        _ = sigint.recv() => {
                            break 'outer;
                        }
                    }
                }
                Err(e) => {
                    tracing::error!("Error trying to get seconds to sleep for: {e:?}");
                    continue;
                }
            },
        }
    }

    tracing::info!("run_program exited cleanly after graceful shutdown");
}
