use std::{
    collections::{HashMap, VecDeque},
    time::{Duration, Instant},
};

use chrono::Utc;
use shared::types::order::{OrderRequest, OrderResponse, OrderStatus};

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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OrderDispatchMode {
    WebSocket,
    RestFallback,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WsState {
    Disconnected,
    Connecting,
    Authenticating,
    Ready,
    Reconnecting { attempt: u32, next_delay_secs: u64 },
    CircuitOpen { until: Instant },
}

#[derive(Debug, Clone)]
pub struct OrderDispatchResult {
    pub mode: OrderDispatchMode,
    pub response: OrderResponse,
    pub reused_idempotency_key: bool,
}

#[derive(Debug)]
pub struct MockExchangeConnector {
    metadata: ConnectorMetadata,
    ws_state: WsState,
    disconnect_events: VecDeque<Instant>,
    responses_by_client_order_id: HashMap<String, OrderResponse>,
    disconnect_window: Duration,
    disconnect_threshold: usize,
    circuit_open_for: Duration,
}

impl MockExchangeConnector {
    pub fn new(metadata: ConnectorMetadata) -> Self {
        Self {
            metadata,
            ws_state: WsState::Disconnected,
            disconnect_events: VecDeque::new(),
            responses_by_client_order_id: HashMap::new(),
            disconnect_window: Duration::from_secs(5 * 60),
            disconnect_threshold: 5,
            circuit_open_for: Duration::from_secs(5 * 60),
        }
    }

    pub fn ws_state(&self) -> &WsState {
        &self.ws_state
    }

    pub fn mark_ws_ready(&mut self) {
        self.ws_state = WsState::Ready;
    }

    pub fn mark_ws_disconnected(&mut self, now: Instant) {
        self.prune_disconnect_events(now);
        self.disconnect_events.push_back(now);

        if self.disconnect_events.len() > self.disconnect_threshold {
            self.ws_state = WsState::CircuitOpen {
                until: now + self.circuit_open_for,
            };
        } else {
            self.ws_state = WsState::Reconnecting {
                attempt: self.disconnect_events.len() as u32,
                next_delay_secs: 5,
            };
        }
    }

    pub fn place_order(&mut self, order: &OrderRequest, now: Instant) -> OrderDispatchResult {
        if let Some(existing_response) = self
            .responses_by_client_order_id
            .get(&order.client_order_id)
            .cloned()
        {
            return OrderDispatchResult {
                mode: self.current_dispatch_mode(now),
                response: existing_response,
                reused_idempotency_key: true,
            };
        }

        self.refresh_circuit_state(now);
        let dispatch_mode = self.current_dispatch_mode(now);
        let response = OrderResponse {
            request_id: order.request_id,
            order_id: format!(
                "{}-{}",
                match dispatch_mode {
                    OrderDispatchMode::WebSocket => "ws",
                    OrderDispatchMode::RestFallback => "rest",
                },
                order.client_order_id
            ),
            client_order_id: order.client_order_id.clone(),
            status: OrderStatus::Accepted,
            exchange_timestamp: Utc::now(),
            executed_price: order.price,
            executed_qty: Some(order.quantity),
            message: Some(match dispatch_mode {
                OrderDispatchMode::WebSocket => {
                    "accepted via websocket trading channel".to_string()
                }
                OrderDispatchMode::RestFallback => "accepted via rest fallback".to_string(),
            }),
        };
        self.responses_by_client_order_id
            .insert(order.client_order_id.clone(), response.clone());

        OrderDispatchResult {
            mode: dispatch_mode,
            response,
            reused_idempotency_key: false,
        }
    }

    fn current_dispatch_mode(&self, now: Instant) -> OrderDispatchMode {
        match self.ws_state {
            WsState::Ready => OrderDispatchMode::WebSocket,
            WsState::CircuitOpen { until } if until <= now => OrderDispatchMode::WebSocket,
            WsState::CircuitOpen { .. }
            | WsState::Disconnected
            | WsState::Connecting
            | WsState::Authenticating
            | WsState::Reconnecting { .. } => OrderDispatchMode::RestFallback,
        }
    }

    fn refresh_circuit_state(&mut self, now: Instant) {
        if let WsState::CircuitOpen { until } = self.ws_state {
            if now >= until {
                self.ws_state = WsState::Ready;
                self.disconnect_events.clear();
            }
        }
    }

    fn prune_disconnect_events(&mut self, now: Instant) {
        while let Some(timestamp) = self.disconnect_events.front() {
            if now.duration_since(*timestamp) > self.disconnect_window {
                self.disconnect_events.pop_front();
            } else {
                break;
            }
        }
    }
}

impl ExchangeConnector for MockExchangeConnector {
    fn metadata(&self) -> &ConnectorMetadata {
        &self.metadata
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use rust_decimal::Decimal;

    use super::{ConnectorMetadata, MockExchangeConnector, OrderDispatchMode, WsState};
    use shared::types::order::{OrderRequest, OrderSide, OrderType};

    fn sample_metadata() -> ConnectorMetadata {
        ConnectorMetadata {
            exchange: "binance".to_string(),
            rest_base_url: "https://api.binance.com".to_string(),
            market_ws_url: "wss://stream.binance.com".to_string(),
            trading_ws_url: "wss://ws-api.binance.com".to_string(),
        }
    }

    fn sample_order(client_order_id: &str) -> OrderRequest {
        OrderRequest {
            request_id: uuid::Uuid::new_v4(),
            bot_id: uuid::Uuid::new_v4(),
            user_id: uuid::Uuid::new_v4(),
            exchange: "binance".to_string(),
            symbol: "BTCUSDT".to_string(),
            side: OrderSide::Buy,
            order_type: OrderType::Market,
            quantity: Decimal::ONE,
            price: Some(Decimal::from(100u32)),
            leverage: Some(5),
            reduce_only: false,
            client_order_id: client_order_id.to_string(),
            signal_timestamp_ms: 0,
        }
    }

    #[test]
    fn websocket_ready_prefers_websocket_dispatch() {
        let mut connector = MockExchangeConnector::new(sample_metadata());
        connector.mark_ws_ready();

        let result = connector.place_order(&sample_order("order-1"), Instant::now());

        assert_eq!(result.mode, OrderDispatchMode::WebSocket);
        assert_eq!(
            result.response.status,
            shared::types::order::OrderStatus::Accepted
        );
    }

    #[test]
    fn disconnected_state_uses_rest_fallback() {
        let mut connector = MockExchangeConnector::new(sample_metadata());

        let result = connector.place_order(&sample_order("order-2"), Instant::now());

        assert_eq!(result.mode, OrderDispatchMode::RestFallback);
        assert!(
            result
                .response
                .message
                .expect("message should exist")
                .contains("rest fallback")
        );
    }

    #[test]
    fn repeated_client_order_id_reuses_previous_response() {
        let mut connector = MockExchangeConnector::new(sample_metadata());
        connector.mark_ws_ready();
        let now = Instant::now();

        let first = connector.place_order(&sample_order("order-3"), now);
        let second = connector.place_order(&sample_order("order-3"), now + Duration::from_secs(1));

        assert!(!first.reused_idempotency_key);
        assert!(second.reused_idempotency_key);
        assert_eq!(first.response.order_id, second.response.order_id);
    }

    #[test]
    fn circuit_opens_after_repeated_disconnects() {
        let mut connector = MockExchangeConnector::new(sample_metadata());
        let start = Instant::now();

        for offset in 0..=5 {
            connector.mark_ws_disconnected(start + Duration::from_secs(offset));
        }

        assert!(matches!(connector.ws_state(), WsState::CircuitOpen { .. }));

        let result =
            connector.place_order(&sample_order("order-4"), start + Duration::from_secs(10));
        assert_eq!(result.mode, OrderDispatchMode::RestFallback);
    }
}
