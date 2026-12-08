//! Tests for `src/schedule/contract_scheduler.rs`.
//!
//! The scheduler asks a [`ContractBroker`] for a contract's details and turns
//! the returned hours into UTC intervals. [`FakeClient`] serves those details,
//! so parsing, the interval queue and the session queries all run offline.
//!
//! NOT covered: the live `Arc<Client>` implementation of `ContractBroker`
//! (network round trip), and the 10 s detail timeout it owns.

use std::mem::{align_of, size_of};

use chrono::{DateTime, Duration, Timelike, Utc};
use chrono_tz::America::New_York;
use ibapi::contracts::{Contract, ContractDetails};
use trading_app::contract::build_contract_from_stock;
use trading_app::schedule::contract_scheduler::{
    ContractScheduler, IbkrContractScheduler, Interval,
};

use crate::common::fake_client::FakeClient;

fn assert_copy_clone_debug<T: Copy + Clone + std::fmt::Debug>() {}

/// `Interval` is a plain `{ i64, i64 }` pair with `Debug/Clone/Copy` derives.
///
/// Pins the layout the private open/close arithmetic depends on.
#[tokio::test]
async fn interval_is_copy_clone_debug_pair_of_i64() {
    assert_copy_clone_debug::<Interval>();
    assert_eq!(size_of::<Interval>(), 2 * size_of::<i64>());
    assert_eq!(align_of::<Interval>(), align_of::<i64>());
}

fn contract(id: i32, symbol: &str) -> Contract {
    let mut contract = build_contract_from_stock(
        &symbol.to_string(),
        &"NASDAQ".to_string(),
        &"USD".to_string(),
    );
    contract.contract_id = id;
    contract
}

fn details(time_zone_id: &str, liquid_hours: &[&str], trading_hours: &[&str]) -> ContractDetails {
    ContractDetails {
        time_zone_id: time_zone_id.to_string(),
        liquid_hours: liquid_hours.iter().map(|h| h.to_string()).collect(),
        trading_hours: trading_hours.iter().map(|h| h.to_string()).collect(),
        ..Default::default()
    }
}

/// Minute-truncated now, so a formatted hour string round-trips exactly.
fn now() -> DateTime<Utc> {
    Utc::now()
        .with_second(0)
        .unwrap()
        .with_nanosecond(0)
        .unwrap()
}

/// An IBKR hours string covering `[now + from, now + to)` in New York time.
fn window_at(now: DateTime<Utc>, from_hours: i64, to_hours: i64) -> String {
    format!(
        "{}-{}",
        (now + Duration::hours(from_hours))
            .with_timezone(&New_York)
            .format("%Y%m%d:%H%M"),
        (now + Duration::hours(to_hours))
            .with_timezone(&New_York)
            .format("%Y%m%d:%H%M"),
    )
}

/// A scheduler that serves `hours` for `contract_id`.
fn scheduler_for(
    contract_id: i32,
    details: ContractDetails,
) -> (FakeClient, IbkrContractScheduler<FakeClient>) {
    let client = FakeClient::new().with_contract_details(contract_id, details);
    let scheduler = IbkrContractScheduler::new(client.clone());
    (client, scheduler)
}

#[tokio::test]
async fn add_schedule_registers_the_contract_and_fetches_once() {
    let now = now();
    let apple = contract(1, "AAPL");
    let (client, mut scheduler) = scheduler_for(
        1,
        details("America/New_York", &[&window_at(now, 1, 3)], &[]),
    );

    assert!(!scheduler.contains_contract(&apple));
    scheduler.add_schedule(&apple).await.unwrap();
    assert!(scheduler.contains_contract(&apple));

    scheduler.add_schedule(&apple).await.unwrap();
    assert_eq!(client.contract_details_calls().len(), 1);
}

#[tokio::test]
async fn add_all_schedules_fetches_each_contract_once() {
    let now = now();
    let contracts = [
        contract(1, "AAPL"),
        contract(2, "MSFT"),
        contract(3, "NVDA"),
    ];
    let client = contracts
        .iter()
        .fold(FakeClient::new(), |client, contract| {
            client.with_contract_details(
                contract.contract_id,
                details("America/New_York", &[&window_at(now, 1, 3)], &[]),
            )
        });
    let mut scheduler = IbkrContractScheduler::new(client.clone());

    scheduler.add_all_schedules(contracts.clone()).await.unwrap();
    assert!(contracts.iter().all(|c| scheduler.contains_contract(c)));
    assert_eq!(client.contract_details_calls().len(), 3);

    scheduler.add_all_schedules(contracts.clone()).await.unwrap();
    assert_eq!(client.contract_details_calls().len(), 3);
}

#[tokio::test]
async fn add_all_schedules_reports_a_failing_contract_and_keeps_the_rest() {
    let now = now();
    let good = [contract(1, "AAPL"), contract(3, "NVDA")];
    let empty = contract(2, "MSFT");
    let client = good
        .iter()
        .fold(FakeClient::new(), |client, contract| {
            client.with_contract_details(
                contract.contract_id,
                details("America/New_York", &[&window_at(now, 1, 3)], &[]),
            )
        })
        .with_contract_details(2, details("America/New_York", &[], &[]));
    let mut scheduler = IbkrContractScheduler::new(client);

    let err = scheduler
        .add_all_schedules(good.iter().chain([&empty]).cloned()).await
        .unwrap_err();

    assert!(err.contains("Empty schedule returned!"), "{err}");
    assert!(good.iter().all(|c| scheduler.contains_contract(c)));
}

#[tokio::test]
async fn is_trading_is_true_inside_the_current_window() {
    let now = now();
    let apple = contract(1, "AAPL");
    let (_client, mut scheduler) = scheduler_for(
        1,
        details("America/New_York", &[&window_at(now, -1, 1)], &[]),
    );
    scheduler.add_schedule(&apple).await.unwrap();

    assert!(scheduler.is_trading(&apple).unwrap());
}

#[tokio::test]
async fn is_trading_is_false_before_the_window_opens() {
    let now = now();
    let apple = contract(1, "AAPL");
    let (_client, mut scheduler) = scheduler_for(
        1,
        details("America/New_York", &[&window_at(now, 2, 4)], &[]),
    );
    scheduler.add_schedule(&apple).await.unwrap();

    assert!(!scheduler.is_trading(&apple).unwrap());
}

#[tokio::test]
async fn an_expired_window_is_dropped_and_the_next_one_is_used() {
    let now = now();
    let apple = contract(1, "AAPL");
    let hours = [window_at(now, -6, -4), window_at(now, -1, 1)];
    let (_client, mut scheduler) =
        scheduler_for(1, details("America/New_York", &[&hours[0], &hours[1]], &[]));
    scheduler.add_schedule(&apple).await.unwrap();

    assert!(scheduler.is_trading(&apple).unwrap());
    assert_eq!(
        scheduler
            .get_next_latest_unavailable_data(std::iter::once(&apple))
            .unwrap(),
        now + Duration::hours(1)
    );
}

#[tokio::test]
async fn closed_and_empty_entries_are_skipped() {
    let now = now();
    let apple = contract(1, "AAPL");
    let future = window_at(now, 2, 4);
    let (_client, mut scheduler) = scheduler_for(
        1,
        details("America/New_York", &["", "20240101:CLOSED", &future], &[]),
    );
    scheduler.add_schedule(&apple).await.unwrap();

    assert_eq!(
        scheduler
            .get_next_earliest_available_data(std::iter::once(&apple))
            .unwrap(),
        now + Duration::hours(2)
    );
}

#[tokio::test]
async fn liquid_hours_win_over_trading_hours() {
    let now = now();
    let apple = contract(1, "AAPL");
    let (_client, mut scheduler) = scheduler_for(
        1,
        details(
            "America/New_York",
            &[&window_at(now, 2, 4)],
            &[&window_at(now, 1, 6)],
        ),
    );
    scheduler.add_schedule(&apple).await.unwrap();

    assert_eq!(
        scheduler
            .get_next_earliest_available_data(std::iter::once(&apple))
            .unwrap(),
        now + Duration::hours(2)
    );
}

#[tokio::test]
async fn trading_hours_are_used_when_liquid_hours_are_empty() {
    let now = now();
    let apple = contract(1, "AAPL");
    let (_client, mut scheduler) = scheduler_for(
        1,
        details("America/New_York", &[], &[&window_at(now, 2, 4)]),
    );
    scheduler.add_schedule(&apple).await.unwrap();

    assert_eq!(
        scheduler
            .get_next_earliest_available_data(std::iter::once(&apple))
            .unwrap(),
        now + Duration::hours(2)
    );
}

#[tokio::test]
async fn hours_are_converted_from_the_contract_timezone() {
    let now = now();
    let open_utc = now + Duration::days(1);
    let local = open_utc.with_timezone(&New_York).naive_local();
    let hours = format!(
        "{}-{}",
        local.format("%Y%m%d:%H%M"),
        (local + Duration::hours(7)).format("%Y%m%d:%H%M")
    );

    let apple = contract(1, "AAPL");
    let (_client, mut scheduler) = scheduler_for(1, details("America/New_York", &[&hours], &[]));
    scheduler.add_schedule(&apple).await.unwrap();

    assert_eq!(
        scheduler
            .get_next_earliest_available_data(std::iter::once(&apple))
            .unwrap(),
        open_utc
    );
}

#[tokio::test]
async fn a_contract_without_details_is_an_error() {
    let apple = contract(9, "AAPL");
    let (_client, mut scheduler) = scheduler_for(9, ContractDetails::default());
    assert!(scheduler.add_schedule(&apple).await.is_err());
}

#[tokio::test]
async fn an_unknown_timezone_is_an_error() {
    let now = now();
    let apple = contract(1, "AAPL");
    let (_client, mut scheduler) =
        scheduler_for(1, details("Mars/Olympus", &[&window_at(now, 1, 3)], &[]));

    let err = scheduler.add_schedule(&apple).await.unwrap_err();
    assert!(err.contains("time_zone_id"), "{err}");
}

#[tokio::test]
async fn a_malformed_timestamp_is_an_error() {
    let apple = contract(1, "AAPL");
    let (_client, mut scheduler) =
        scheduler_for(1, details("America/New_York", &["20240102:0930-bad"], &[]));

    let err = scheduler.add_schedule(&apple).await.unwrap_err();
    assert!(err.contains("closing datetime"), "{err}");
}

#[tokio::test]
async fn get_next_latest_unavailable_data_returns_the_latest_close_among_open_windows() {
    let now = now();
    let apple = contract(1, "AAPL");
    let msft = contract(2, "MSFT");
    let client = FakeClient::new()
        .with_contract_details(
            1,
            details("America/New_York", &[&window_at(now, -1, 2)], &[]),
        )
        .with_contract_details(
            2,
            details("America/New_York", &[&window_at(now, -1, 4)], &[]),
        );
    let mut scheduler = IbkrContractScheduler::new(client);
    scheduler
        .add_all_schedules([apple.clone(), msft.clone()]).await
        .unwrap();

    assert_eq!(
        scheduler
            .get_next_latest_unavailable_data([&apple, &msft])
            .unwrap(),
        now + Duration::hours(4)
    );
}

#[tokio::test]
async fn get_next_latest_unavailable_data_returns_now_when_nothing_is_open() {
    let now = now();
    let apple = contract(1, "AAPL");
    let (_client, mut scheduler) = scheduler_for(
        1,
        details("America/New_York", &[&window_at(now, 2, 4)], &[]),
    );
    scheduler.add_schedule(&apple).await.unwrap();

    let before = Utc::now();
    let latest = scheduler
        .get_next_latest_unavailable_data(std::iter::once(&apple))
        .unwrap();
    assert!(latest.timestamp() >= before.timestamp());
    assert!(latest.timestamp() < (Utc::now() + Duration::seconds(2)).timestamp());
}

#[tokio::test]
async fn get_next_earliest_available_data_returns_now_when_a_window_is_open() {
    let now = now();
    let apple = contract(1, "AAPL");
    let (_client, mut scheduler) = scheduler_for(
        1,
        details("America/New_York", &[&window_at(now, -1, 1)], &[]),
    );
    scheduler.add_schedule(&apple).await.unwrap();

    let before = Utc::now();
    let earliest = scheduler
        .get_next_earliest_available_data(std::iter::once(&apple))
        .unwrap();
    assert!(earliest >= before);
    assert!(earliest < Utc::now() + Duration::seconds(2));
}

#[tokio::test]
async fn get_next_earliest_available_data_returns_the_minimum_open_when_all_are_closed() {
    let now = now();
    let apple = contract(1, "AAPL");
    let msft = contract(2, "MSFT");
    let client = FakeClient::new()
        .with_contract_details(
            1,
            details("America/New_York", &[&window_at(now, 2, 4)], &[]),
        )
        .with_contract_details(
            2,
            details("America/New_York", &[&window_at(now, 3, 4)], &[]),
        );
    let mut scheduler = IbkrContractScheduler::new(client);
    scheduler
        .add_all_schedules([apple.clone(), msft.clone()]).await
        .unwrap();

    assert_eq!(
        scheduler
            .get_next_earliest_available_data([&apple, &msft])
            .unwrap(),
        now + Duration::hours(2)
    );
}

#[tokio::test]
#[should_panic(expected = "Expected contract id entry to be in contract scheduler")]
async fn querying_an_unregistered_contract_panics() {
    let (_client, scheduler) = scheduler_for(1, ContractDetails::default());
    let _ = scheduler.is_trading(&contract(2, "MSFT"));
}

#[tokio::test]
#[should_panic(expected = "called `Option::unwrap()` on a `None` value")]
async fn a_schedule_whose_windows_have_all_closed_panics() {
    let now = now();
    let apple = contract(1, "AAPL");
    let (_client, mut scheduler) = scheduler_for(
        1,
        details("America/New_York", &[&window_at(now, -6, -4)], &[]),
    );
    scheduler.add_schedule(&apple).await.unwrap();
}

#[tokio::test]
#[should_panic(expected = "Expected Datetime utc to be constructible")]
async fn an_empty_contract_list_panics() {
    let (_client, scheduler) = scheduler_for(1, ContractDetails::default());
    let _ = scheduler.get_next_earliest_available_data(std::iter::empty());
}

#[tokio::test]
async fn concurrent_is_trading_calls_see_a_consistent_window() {
    let now = now();
    let apple = contract(1, "AAPL");
    let (_client, mut scheduler) = scheduler_for(
        1,
        details("America/New_York", &[&window_at(now, -1, 1)], &[]),
    );
    scheduler.add_schedule(&apple).await.unwrap();

    std::thread::scope(|scope| {
        for _ in 0..8 {
            scope.spawn(|| {
                for _ in 0..100 {
                    assert!(scheduler.is_trading(&apple).unwrap());
                }
            });
        }
    });
}

#[tokio::test]
async fn add_all_schedules_registers_every_contract() {
    let now = now();
    let contracts: Vec<Contract> = (1..=16).map(|id| contract(id, &format!("S{id}"))).collect();
    let client = contracts
        .iter()
        .fold(FakeClient::new(), |client, contract| {
            client.with_contract_details(
                contract.contract_id,
                details("America/New_York", &[&window_at(now, 1, 3)], &[]),
            )
        });
    let mut scheduler = IbkrContractScheduler::new(client.clone());

    scheduler.add_all_schedules(contracts.clone()).await.unwrap();

    assert!(contracts.iter().all(|c| scheduler.contains_contract(c)));
    assert_eq!(client.contract_details_calls().len(), 16);
}
