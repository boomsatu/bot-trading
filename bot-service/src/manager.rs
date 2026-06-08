use dashmap::DashMap;
use rust_decimal::Decimal;
use shared::{
    AppError, AppResult,
    types::{
        bot::{BotConfig, BotLifecycleStatus, BotState, BotStatus},
        market::MarketTick,
        order::OrderRequest,
    },
};

use crate::strategy::{StrategyEngine, build_order_signal};

#[derive(Debug)]
struct BotRuntime {
    config: BotConfig,
    strategy: StrategyEngine,
    state: BotState,
}

#[derive(Debug, Default)]
pub struct BotManager {
    runtimes: DashMap<uuid::Uuid, BotRuntime>,
}

impl BotManager {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register_bot(&self, config: BotConfig) -> AppResult<()> {
        self.upsert_bot(config)
    }

    pub fn upsert_bot(&self, config: BotConfig) -> AppResult<()> {
        let strategy = StrategyEngine::from_bot_config(&config)?;
        let state = self
            .runtimes
            .get(&config.id)
            .map(|runtime| {
                let mut state = runtime.state.clone();
                state.last_updated_at = config.updated_at;
                state
            })
            .unwrap_or_else(|| BotState {
                bot_id: config.id,
                status: BotLifecycleStatus::Configured,
                position_qty: Decimal::ZERO,
                average_entry_price: None,
                realized_pnl: Decimal::ZERO,
                unrealized_pnl: Decimal::ZERO,
                last_signal: None,
                last_updated_at: config.updated_at,
                pending_orders: vec![],
            });

        self.runtimes.insert(
            config.id,
            BotRuntime {
                config,
                strategy,
                state,
            },
        );
        Ok(())
    }

    pub fn remove_bot(&self, bot_id: uuid::Uuid) -> AppResult<()> {
        self.runtimes
            .remove(&bot_id)
            .map(|_| ())
            .ok_or_else(|| AppError::NotFound(format!("bot {bot_id} not registered")))
    }

    pub fn start_bot(&self, bot_id: uuid::Uuid) -> AppResult<()> {
        let mut runtime = self
            .runtimes
            .get_mut(&bot_id)
            .ok_or_else(|| AppError::NotFound(format!("bot {bot_id} not registered")))?;
        runtime.state.status = BotLifecycleStatus::Running;
        Ok(())
    }

    pub fn pause_bot(&self, bot_id: uuid::Uuid, reason: impl Into<String>) -> AppResult<()> {
        let mut runtime = self
            .runtimes
            .get_mut(&bot_id)
            .ok_or_else(|| AppError::NotFound(format!("bot {bot_id} not registered")))?;
        runtime.state.status = BotLifecycleStatus::Paused;
        runtime.state.last_signal = Some(reason.into());
        Ok(())
    }

    pub fn stop_bot(&self, bot_id: uuid::Uuid, reason: impl Into<String>) -> AppResult<()> {
        let mut runtime = self
            .runtimes
            .get_mut(&bot_id)
            .ok_or_else(|| AppError::NotFound(format!("bot {bot_id} not registered")))?;
        runtime.state.status = BotLifecycleStatus::Stopped;
        runtime.state.last_signal = Some(reason.into());
        runtime.state.pending_orders.clear();
        Ok(())
    }

    pub fn list_running(&self) -> Vec<BotStatus> {
        let mut statuses = self
            .runtimes
            .iter()
            .filter(|entry| entry.state.status == BotLifecycleStatus::Running)
            .map(|entry| BotStatus {
                bot_id: entry.config.id,
                status: entry.state.status,
                pnl_today: entry.state.realized_pnl,
                drawdown_pct: Decimal::ZERO,
                reason: entry.state.last_signal.clone(),
            })
            .collect::<Vec<_>>();
        statuses.sort_by_key(|status| status.bot_id);
        statuses
    }

    pub fn get_state(&self, bot_id: uuid::Uuid) -> Option<BotState> {
        self.runtimes.get(&bot_id).map(|entry| entry.state.clone())
    }

    pub fn get_config(&self, bot_id: uuid::Uuid) -> Option<BotConfig> {
        self.runtimes.get(&bot_id).map(|entry| entry.config.clone())
    }

    pub fn process_tick(
        &self,
        bot_id: uuid::Uuid,
        tick: &MarketTick,
    ) -> AppResult<Option<OrderRequest>> {
        let mut runtime = self
            .runtimes
            .get_mut(&bot_id)
            .ok_or_else(|| AppError::NotFound(format!("bot {bot_id} not registered")))?;

        if runtime.state.status != BotLifecycleStatus::Running {
            return Ok(None);
        }

        if tick.symbol != runtime.config.symbol || tick.exchange != runtime.config.exchange {
            return Ok(None);
        }

        runtime.state.last_updated_at = tick.timestamp;
        update_unrealized_pnl(&mut runtime.state, tick.price);

        let state_snapshot = runtime.state.clone();
        let signal = runtime.strategy.evaluate(tick, &state_snapshot);
        if let Some(signal) = signal {
            runtime.state.last_signal = Some(signal.reason.clone());
            let order_request = build_order_signal(&runtime.config, tick, signal)?;
            runtime
                .state
                .pending_orders
                .push(order_request.client_order_id.clone());
            return Ok(Some(order_request));
        }

        Ok(None)
    }

    pub fn apply_fill(
        &self,
        bot_id: uuid::Uuid,
        price: Decimal,
        quantity_delta: Decimal,
        realized_pnl_delta: Decimal,
    ) -> AppResult<()> {
        let mut runtime = self
            .runtimes
            .get_mut(&bot_id)
            .ok_or_else(|| AppError::NotFound(format!("bot {bot_id} not registered")))?;

        runtime.state.position_qty += quantity_delta;
        runtime.state.realized_pnl += realized_pnl_delta;
        runtime.state.average_entry_price = if runtime.state.position_qty > Decimal::ZERO {
            Some(price)
        } else {
            None
        };
        runtime.state.pending_orders.clear();
        update_unrealized_pnl(&mut runtime.state, price);
        Ok(())
    }
}

fn update_unrealized_pnl(state: &mut BotState, price: Decimal) {
    state.unrealized_pnl = match state.average_entry_price {
        Some(entry_price) if state.position_qty > Decimal::ZERO => {
            (price - entry_price) * state.position_qty
        }
        _ => Decimal::ZERO,
    };
}

#[cfg(test)]
mod tests {
    use chrono::{TimeZone, Utc};
    use rust_decimal::Decimal;
    use serde_json::json;
    use shared::types::{
        bot::{BotConfig, BotLifecycleStatus, StrategyKind},
        market::MarketTick,
        order::OrderSide,
    };

    use super::BotManager;

    fn sample_bot_config() -> BotConfig {
        let now = Utc
            .with_ymd_and_hms(2026, 6, 8, 10, 0, 0)
            .single()
            .expect("valid timestamp");
        BotConfig {
            id: uuid::Uuid::new_v4(),
            user_id: uuid::Uuid::new_v4(),
            exchange_key_id: uuid::Uuid::new_v4(),
            name: "grid-bot".to_string(),
            exchange: "binance".to_string(),
            symbol: "BTCUSDT".to_string(),
            strategy: StrategyKind::Grid,
            config: json!({
                "lower_price": "90",
                "upper_price": "110",
                "grid_count": 3,
                "quantity_per_order": "1"
            }),
            risk_config: json!({}),
            pause_on_ws_disconnect: true,
            created_at: now,
            updated_at: now,
        }
    }

    fn tick(price: i64) -> MarketTick {
        MarketTick {
            exchange: "binance".to_string(),
            symbol: "BTCUSDT".to_string(),
            price: Decimal::from(price),
            volume: Decimal::ONE,
            bid: Some(Decimal::from(price - 1)),
            ask: Some(Decimal::from(price + 1)),
            timestamp: Utc
                .with_ymd_and_hms(2026, 6, 8, 10, 0, 0)
                .single()
                .expect("valid timestamp"),
        }
    }

    #[test]
    fn manager_starts_and_lists_running_bots() {
        let manager = BotManager::new();
        let bot_config = sample_bot_config();
        manager
            .register_bot(bot_config.clone())
            .expect("bot should register");

        manager.start_bot(bot_config.id).expect("bot should start");
        let running = manager.list_running();

        assert_eq!(running.len(), 1);
        assert_eq!(running[0].bot_id, bot_config.id);
    }

    #[test]
    fn manager_upsert_preserves_runtime_state() {
        let manager = BotManager::new();
        let mut bot_config = sample_bot_config();
        manager
            .register_bot(bot_config.clone())
            .expect("bot should register");
        manager.start_bot(bot_config.id).expect("bot should start");

        bot_config.name = "grid-bot-updated".to_string();
        manager
            .upsert_bot(bot_config.clone())
            .expect("upsert should work");

        let state = manager
            .get_state(bot_config.id)
            .expect("state should remain");
        assert_eq!(state.status, BotLifecycleStatus::Running);
    }

    #[test]
    fn manager_remove_bot_unregisters_runtime() {
        let manager = BotManager::new();
        let bot_config = sample_bot_config();
        manager
            .register_bot(bot_config.clone())
            .expect("bot should register");

        manager
            .remove_bot(bot_config.id)
            .expect("remove should work");

        assert!(manager.get_state(bot_config.id).is_none());
    }

    #[test]
    fn manager_generates_order_from_tick_for_running_bot() {
        let manager = BotManager::new();
        let bot_config = sample_bot_config();
        manager
            .register_bot(bot_config.clone())
            .expect("bot should register");
        manager.start_bot(bot_config.id).expect("bot should start");

        assert!(
            manager
                .process_tick(bot_config.id, &tick(100))
                .expect("processing should work")
                .is_none()
        );

        let order = manager
            .process_tick(bot_config.id, &tick(89))
            .expect("processing should work")
            .expect("order should be generated");

        assert_eq!(order.side, OrderSide::Buy);
    }

    #[test]
    fn manager_ignores_ticks_when_bot_is_not_running() {
        let manager = BotManager::new();
        let bot_config = sample_bot_config();
        manager
            .register_bot(bot_config.clone())
            .expect("bot should register");

        let order = manager
            .process_tick(bot_config.id, &tick(89))
            .expect("processing should work");
        assert!(order.is_none());

        assert_eq!(
            manager
                .get_state(bot_config.id)
                .expect("state should exist")
                .status,
            BotLifecycleStatus::Configured
        );
    }

    #[test]
    fn manager_apply_fill_updates_position_and_pnl() {
        let manager = BotManager::new();
        let bot_config = sample_bot_config();
        manager
            .register_bot(bot_config.clone())
            .expect("bot should register");
        manager.start_bot(bot_config.id).expect("bot should start");
        manager
            .apply_fill(
                bot_config.id,
                Decimal::from(100u32),
                Decimal::from(2u32),
                Decimal::from(10u32),
            )
            .expect("fill should apply");

        let state = manager
            .get_state(bot_config.id)
            .expect("state should exist");
        assert_eq!(state.position_qty, Decimal::from(2u32));
        assert_eq!(state.realized_pnl, Decimal::from(10u32));
    }
}
