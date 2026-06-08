use shared::types::order::{OrderRequest, OrderResponse};

#[derive(Debug, Clone)]
pub struct ConnectorMetadata {
    pub exchange: String,
    pub rest_base_url: String,
    pub market_ws_url: String,
    pub trading_ws_url: String,
}

pub trait ExchangeConnector {
    fn metadata(&self) -> &ConnectorMetadata;

    fn place_order_blueprint(&self, order: &OrderRequest) -> String {
        format!(
            "exchange={} symbol={} client_order_id={}",
            self.metadata().exchange,
            order.symbol,
            order.client_order_id
        )
    }

    fn parse_response_blueprint(&self, response: &OrderResponse) -> String {
        format!(
            "order_id={} status={:?}",
            response.order_id, response.status
        )
    }
}
