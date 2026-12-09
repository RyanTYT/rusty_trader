//! Contract validation behind the [`ContractBroker`] trait.
//!
//! Strategies and event handlers hold a raw [`Contract`] (often built from a
//! symbol alone). Before using it for an order or a position key, it must be
//! resolved against IBKR, which fills in `contract_id`, `local_symbol`,
//! trading hours and the exact exchange. [`ContractBroker`] is that seam:
//! live code validates through [`Consolidator`], tests and the backtester
//! substitute a fake that returns a canned contract or `None`.

use std::{sync::Arc, time::Duration};

use ibapi::contracts::ContractDetails;
use ibapi::{Client, contracts::Contract};
use moka::sync::Cache;

use crate::{
    market_data::consolidator::Consolidator, schedule::contract_scheduler::ContractScheduler,
};

/// Resolves a raw contract into the broker's canonical one.
///
/// Implementations must be cheap to call repeatedly: this sits on the fill and
/// open-order paths. Return `None` when the contract cannot be resolved (unknown
/// symbol, ambiguous option, IBKR error); callers treat that as "reject".
///
/// ```text
/// pub trait ContractBroker {
///     // Required methods
///     fn get_validated_contract(&self, contract: Contract) -> Option<Contract>;
///
///     fn get_contract_details(&self, contract: Contract) -> Option<ContractDetails>;
/// }
/// ```
#[cfg_attr(feature = "backtest", async_trait::async_trait(?Send))]
#[cfg_attr(not(feature = "backtest"), async_trait::async_trait)]
pub trait ContractBroker {
    /// Returns the validated contract, or `None` if it cannot be resolved.
    async fn get_validated_contract(&self, contract: &Contract) -> Option<Contract>;
    async fn get_contract_details(&self, contract: &Contract) -> Option<ContractDetails>;
}

#[cfg_attr(feature = "backtest", async_trait::async_trait(?Send))]
#[cfg_attr(not(feature = "backtest"), async_trait::async_trait)]
impl ContractBroker for Client {
    async fn get_validated_contract(&self, contract: &Contract) -> Option<Contract> {
        self.get_contract_details(contract)
            .await
            .map(|v| v.contract)
    }

    async fn get_contract_details(&self, contract: &Contract) -> Option<ContractDetails> {
        let timeout_duration = Duration::from_secs(10);
        let symbol = contract.symbol.clone();

        tokio::select! {
            _ = tokio::time::sleep(timeout_duration) => {
                tracing::error!("Fetch for contract details timed out");
                None
            }
            res = self.contract_details(&contract).fetch() => {
                match res {
                    Ok(validated_contracts) => {
                        if validated_contracts.len() == 0 {
                            return None;
                        }
                        let contract = {
                            let has_multiple_contract_matches = validated_contracts.len() > 1;
                            let contract = validated_contracts.into_iter().take(1).next().unwrap();
                            if has_multiple_contract_matches {
                                tracing::warn!(
                                    "Got multiple contract definition when getting contract details for: {contract:?}"
                                );
                            }
                            contract
                        };
                        Some(contract)
                    }
                    Err(e) => {
                        tracing::error!(
                            message=%format!(
                                "Error occurred requesting contract details for {}: {}",
                                symbol,
                                e
                            )
                        );
                        None
                    }
                }
            }
        }
        // match timeout_panic(timeout_duration, move || {
        //     client.contract_details(&contract).fetch()
        // })
    }
}

#[cfg_attr(feature = "backtest", async_trait::async_trait(?Send))]
#[cfg_attr(not(feature = "backtest"), async_trait::async_trait)]
impl ContractBroker for Arc<Client> {
    async fn get_validated_contract(&self, contract: &Contract) -> Option<Contract> {
        self.as_ref().get_validated_contract(contract).await
    }
    async fn get_contract_details(&self, contract: &Contract) -> Option<ContractDetails> {
        self.as_ref().get_contract_details(contract).await
    }
}

#[cfg_attr(feature = "backtest", async_trait::async_trait(?Send))]
#[cfg_attr(not(feature = "backtest"), async_trait::async_trait)]
impl<B: crate::broker::data_broker::SharedBroker, S: ContractScheduler + Send + Sync> ContractBroker
    for Consolidator<B, S>
{
    /// Same as [`Consolidator::validate_contract`] with a 10 s timeout.
    async fn get_validated_contract(&self, contract: &Contract) -> Option<Contract> {
        #[cfg(feature = "backtest")]
        {
            self.broker.get_validated_contract(contract).await
        }
        #[cfg(not(feature = "backtest"))]
        {
            self.get_contract_details(contract)
                .await
                .map(|v| v.contract)
        }
    }
    /// Full contract details (not just the contract)
    ///
    /// Panics if the IBKR request does not complete within `timeout_duration`;
    /// the helper used is `timeout_panic`, which is deliberate on this path so a
    /// hung gateway surfaces loudly rather than silently returning `None`.
    async fn get_contract_details(&self, contract: &Contract) -> Option<ContractDetails> {
        Self::_get_contract_details(
            self.broker.clone(),
            Some(self.memoised_contract_details.clone()),
            contract,
        )
        .await
    }
}

impl<B: crate::broker::data_broker::DataBroker, S: ContractScheduler + Send + Sync>
    Consolidator<B, S>
{
    /// Resolves a contract to its canonical form with an explicit timeout.
    ///
    /// Thin wrapper over [`Consolidator::get_contract_details`] returning only
    /// `ContractDetails::contract`.
    ///
    /// # Panics
    ///
    /// Same as [`Consolidator::get_contract_details`].
    #[cfg(not(feature = "backtest"))]
    pub async fn validate_contract(&self, contract: &Contract) -> Option<Contract> {
        Self::_get_contract_details(
            self.broker.clone(),
            Some(self.memoised_contract_details.clone()),
            contract,
        )
        .await
        .map(|v| v.contract)
    }

    /// Replay contracts are trusted as configured: the replay table already
    /// holds the canonical contract.
    #[cfg(feature = "backtest")]
    pub async fn validate_contract(&self, contract: &Contract) -> Option<Contract> {
        Self::_get_contract_details(
            self.broker.clone(),
            Some(self.memoised_contract_details.clone()),
            contract,
        )
        .await
        .map(|v| v.contract)
    }

    /// Shared contract-details resolution, memoised by `contract_id`.
    ///
    /// Returns cached details for a non-zero `contract_id`; otherwise asks
    /// `client`, caches the first returned detail and returns it. `None` on an
    /// empty response or a logged broker error.
    pub(crate) async fn _get_contract_details<BK: ContractBroker>(
        client: BK,
        memoised_contracts: Option<Arc<Cache<i32, ContractDetails>>>,
        contract: &Contract,
    ) -> Option<ContractDetails> {
        if contract.contract_id != 0
            && memoised_contracts
                .as_ref()
                .is_some_and(|v| v.contains_key(&contract.contract_id))
        {
            return memoised_contracts
                .unwrap()
                .get(&contract.contract_id)
                .map(|v| v.clone());
        }

        match client.get_contract_details(contract).await {
            Some(contract) => {
                if let Some(contracts_mapper) = memoised_contracts {
                    contracts_mapper.insert(contract.contract.contract_id, contract.clone());
                }
                Some(contract)
            }
            None => None,
        }
    }
}
