//! [`ContractBroker`] for the replay client: every contract is already known.

use std::sync::Arc;

use ibapi::contracts::{Contract, ContractDetails};

use crate::backtester::client::BacktestClient;
use crate::broker::contract_broker::ContractBroker;

#[async_trait::async_trait(?Send)]
impl ContractBroker for Arc<BacktestClient> {
    async fn get_validated_contract(&self, contract: &Contract) -> Option<Contract> {
        Some(contract.clone())
    }

    async fn get_contract_details(&self, contract: &Contract) -> Option<ContractDetails> {
        let _ = contract;
        None
    }
}

#[async_trait::async_trait(?Send)]
impl ContractBroker for BacktestClient {
    async fn get_validated_contract(&self, contract: &Contract) -> Option<Contract> {
        Some(contract.clone())
    }

    async fn get_contract_details(&self, contract: &Contract) -> Option<ContractDetails> {
        let _ = contract;
        None
    }
}
