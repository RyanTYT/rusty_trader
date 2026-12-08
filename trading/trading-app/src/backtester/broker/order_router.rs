//! [`OrderRouter`] for the replay client: orders enter the client's own book.

use crate::backtester::client::BacktestClient;
use crate::broker::order_router::OrderRouter;
use crate::execution::order_engine::OrderIBKR;

#[async_trait::async_trait(?Send)]
impl OrderRouter for BacktestClient {
    async fn place_local_order(&self, order_ibkr: &OrderIBKR) -> i32 {
        self.book_order(order_ibkr).await
    }

    async fn cancel_local_order(&self, order_id: i32) {
        self.cancel_order(order_id).await;
    }
}
