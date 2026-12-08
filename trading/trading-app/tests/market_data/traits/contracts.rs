//! Tests for `src/market_data/traits/contracts.rs`.
//!
//! Covered: `impl<T> ContractBroker for Arc<T>` (:14), driven by the shared
//! [`FakeClient`](crate::common::fake_client::FakeClient).
//! Not covered: the `ContractBroker for Consolidator` impl (:23) and
//! `Consolidator::_get_contract_details` (:59) — both require a live
//! `ibapi::Client` (contract-details round trip), i.e. integration-only.

use std::sync::Arc;

use ibapi::contracts::Contract;
use trading_app::broker::contract_broker::ContractBroker;

use crate::common::fake_client::FakeClient;

fn stock(symbol: &str) -> Contract {
    Contract {
        symbol: symbol.into(),
        ..Default::default()
    }
}

#[tokio::test]
async fn contract_broker_forwards_some_result_to_inner() {
    let validated = Contract {
        contract_id: 265598,
        ..stock("AAPL")
    };
    let inner = Arc::new(FakeClient::new().with_contract(validated.clone()));
    let input = stock("AAPL");

    let out = <FakeClient as ContractBroker>::get_validated_contract(&inner, &input).await;

    assert_eq!(out, Some(validated));
    assert_eq!(inner.validated(), vec![input]);
}

#[tokio::test]
async fn contract_broker_forwards_none_result_to_inner() {
    let inner = Arc::new(FakeClient::new().without_validation());
    let input = stock("NOT_REAL");

    let out = <FakeClient as ContractBroker>::get_validated_contract(&inner, &input).await;

    assert_eq!(out, None);
    assert_eq!(inner.validated(), vec![input]);
}

#[tokio::test]
async fn contract_broker_forwards_every_call() {
    let validated = Contract {
        contract_id: 7,
        ..stock("MSFT")
    };
    let inner = Arc::new(FakeClient::new().with_contract(validated.clone()));

    let first =
        <FakeClient as ContractBroker>::get_validated_contract(&inner, &stock("MSFT")).await;
    let second =
        <FakeClient as ContractBroker>::get_validated_contract(&inner, &stock("MSFT")).await;

    assert_eq!(first, Some(validated.clone()));
    assert_eq!(second, Some(validated));
    // No caching or short-circuiting at the Arc layer.
    assert_eq!(inner.validated().len(), 2);
}
