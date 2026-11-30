//! [`OrderRouter`] for the replay client: orders enter the client's own book.

use crate::backtester::client::BacktestClient;
use crate::broker::order_router::OrderRouter;
use crate::execution::order_engine::OrderIBKR;

impl OrderRouter for BacktestClient {
    fn place_local_order(&self, order_ibkr: &OrderIBKR) -> i32 {
        let order_id = self.next_order_id();
        self.submit_order(order_id, order_ibkr);
        order_id
    }

    fn cancel_local_order(&self, order_id: i32) {
        self.cancel_order(order_id);
    }
}
