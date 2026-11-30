//! [`DataBroker`] for the replay client: it is the whole data port.

use std::sync::Arc;

use crate::backtester::client::BacktestClient;
use crate::broker::data_broker::DataBroker;

impl DataBroker for Arc<BacktestClient> {}
