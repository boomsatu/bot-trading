use rust_decimal::Decimal;
use serde::Deserialize;
use shared::{
    AppError, AppResult,
    types::{
        bot::{BotConfig, BotState, StrategyKind},
        market::MarketTick,
        order::{OrderSide, OrderType},
    },
};

const ONE_HUNDRED: Decimal = Decimal::from_parts(100, 0, 0, false, 0);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SignalIntent {
    pub side: OrderSide,
    pub quantity: Decimal,
    pub order_type: OrderType,
    pub price: Option<Decimal>,
    pub reduce_only: bool,
    pub reason: String,
}

pub trait Strategy: Send + Sync {
    fn name(&self) -> &'static str;
    fn evaluate(&mut self, tick: &MarketTick, state: &BotState) -> Option<SignalIntent>;
}

#[derive(Debug)]
pub enum StrategyEngine {
    Grid(GridStrategy),
    Dca(DcaStrategy),
    Scalping(ScalpingStrategy),
    Arbitrage(ArbitrageStrategy),
}

impl StrategyEngine {
    pub fn from_bot_config(bot_config: &BotConfig) -> AppResult<Self> {
        match bot_config.strategy {
            StrategyKind::Grid => Ok(Self::Grid(GridStrategy::new(serde_json::from_value(
                bot_config.config.clone(),
            )?))),
            StrategyKind::Dca => Ok(Self::Dca(DcaStrategy::new(serde_json::from_value(
                bot_config.config.clone(),
            )?))),
            StrategyKind::Scalping => Ok(Self::Scalping(ScalpingStrategy::new(
                serde_json::from_value(bot_config.config.clone())?,
            ))),
            StrategyKind::Arbitrage => Ok(Self::Arbitrage(ArbitrageStrategy::new(
                serde_json::from_value(bot_config.config.clone())?,
            ))),
        }
    }

    pub fn name(&self) -> &'static str {
        match self {
            Self::Grid(strategy) => strategy.name(),
            Self::Dca(strategy) => strategy.name(),
            Self::Scalping(strategy) => strategy.name(),
            Self::Arbitrage(strategy) => strategy.name(),
        }
    }

    pub fn evaluate(&mut self, tick: &MarketTick, state: &BotState) -> Option<SignalIntent> {
        match self {
            Self::Grid(strategy) => strategy.evaluate(tick, state),
            Self::Dca(strategy) => strategy.evaluate(tick, state),
            Self::Scalping(strategy) => strategy.evaluate(tick, state),
            Self::Arbitrage(strategy) => strategy.evaluate(tick, state),
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
struct GridConfig {
    lower_price: Decimal,
    upper_price: Decimal,
    grid_count: u32,
    quantity_per_order: Decimal,
}

#[derive(Debug)]
pub struct GridStrategy {
    config: GridConfig,
    levels: Vec<Decimal>,
    last_index: Option<usize>,
}

impl GridStrategy {
    fn new(config: GridConfig) -> Self {
        let levels = build_grid_levels(&config);
        Self {
            config,
            levels,
            last_index: None,
        }
    }
}

impl Strategy for GridStrategy {
    fn name(&self) -> &'static str {
        "grid"
    }

    fn evaluate(&mut self, tick: &MarketTick, _state: &BotState) -> Option<SignalIntent> {
        let current_index = grid_level_index(&self.levels, tick.price);
        let previous_index = self.last_index.replace(current_index);

        match previous_index {
            None => None,
            Some(previous) if current_index < previous => Some(SignalIntent {
                side: OrderSide::Buy,
                quantity: self.config.quantity_per_order,
                order_type: OrderType::Limit,
                price: Some(self.levels[current_index]),
                reduce_only: false,
                reason: format!("grid_buy_level_{current_index}"),
            }),
            Some(previous) if current_index > previous => Some(SignalIntent {
                side: OrderSide::Sell,
                quantity: self.config.quantity_per_order,
                order_type: OrderType::Limit,
                price: Some(self.levels[current_index]),
                reduce_only: false,
                reason: format!("grid_sell_level_{current_index}"),
            }),
            Some(_) => None,
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
struct DcaConfig {
    reference_price: Decimal,
    drop_pct_trigger: Decimal,
    amount_per_buy: Decimal,
    take_profit_pct: Decimal,
    max_orders: u32,
}

#[derive(Debug)]
pub struct DcaStrategy {
    config: DcaConfig,
    executed_orders: u32,
}

impl DcaStrategy {
    fn new(config: DcaConfig) -> Self {
        Self {
            config,
            executed_orders: 0,
        }
    }
}

impl Strategy for DcaStrategy {
    fn name(&self) -> &'static str {
        "dca"
    }

    fn evaluate(&mut self, tick: &MarketTick, state: &BotState) -> Option<SignalIntent> {
        if state.position_qty > Decimal::ZERO {
            if let Some(average_entry_price) = state.average_entry_price {
                let target_price = apply_percent(average_entry_price, self.config.take_profit_pct);
                if tick.price >= target_price {
                    self.executed_orders = 0;
                    return Some(SignalIntent {
                        side: OrderSide::Sell,
                        quantity: state.position_qty,
                        order_type: OrderType::Market,
                        price: None,
                        reduce_only: true,
                        reason: "dca_take_profit".to_string(),
                    });
                }
            }
            return None;
        }

        if self.executed_orders >= self.config.max_orders {
            return None;
        }

        let buy_trigger = apply_percent(self.config.reference_price, -self.config.drop_pct_trigger);
        if tick.price <= buy_trigger {
            self.executed_orders += 1;
            return Some(SignalIntent {
                side: OrderSide::Buy,
                quantity: self.config.amount_per_buy,
                order_type: OrderType::Market,
                price: None,
                reduce_only: false,
                reason: format!("dca_drop_order_{}", self.executed_orders),
            });
        }

        None
    }
}

#[derive(Debug, Clone, Deserialize)]
struct ScalpingConfig {
    quantity: Decimal,
    min_momentum_pct: Decimal,
    take_profit_pct: Decimal,
    stop_loss_pct: Decimal,
    max_hold_ticks: u32,
}

#[derive(Debug)]
pub struct ScalpingStrategy {
    config: ScalpingConfig,
    last_price: Option<Decimal>,
    hold_ticks: u32,
}

impl ScalpingStrategy {
    fn new(config: ScalpingConfig) -> Self {
        Self {
            config,
            last_price: None,
            hold_ticks: 0,
        }
    }
}

impl Strategy for ScalpingStrategy {
    fn name(&self) -> &'static str {
        "scalping"
    }

    fn evaluate(&mut self, tick: &MarketTick, state: &BotState) -> Option<SignalIntent> {
        if state.position_qty > Decimal::ZERO {
            self.hold_ticks += 1;
            if let Some(entry_price) = state.average_entry_price {
                let take_profit_price = apply_percent(entry_price, self.config.take_profit_pct);
                let stop_loss_price = apply_percent(entry_price, -self.config.stop_loss_pct);
                if tick.price >= take_profit_price {
                    self.hold_ticks = 0;
                    self.last_price = Some(tick.price);
                    return Some(exit_signal(state.position_qty, "scalping_take_profit"));
                }
                if tick.price <= stop_loss_price {
                    self.hold_ticks = 0;
                    self.last_price = Some(tick.price);
                    return Some(exit_signal(state.position_qty, "scalping_stop_loss"));
                }
            }
            if self.hold_ticks >= self.config.max_hold_ticks {
                self.hold_ticks = 0;
                self.last_price = Some(tick.price);
                return Some(exit_signal(state.position_qty, "scalping_max_hold"));
            }
        } else if let Some(last_price) = self.last_price {
            let entry_trigger = apply_percent(last_price, self.config.min_momentum_pct);
            if tick.price >= entry_trigger {
                self.last_price = Some(tick.price);
                return Some(SignalIntent {
                    side: OrderSide::Buy,
                    quantity: self.config.quantity,
                    order_type: OrderType::Market,
                    price: None,
                    reduce_only: false,
                    reason: "scalping_momentum_entry".to_string(),
                });
            }
        }

        self.last_price = Some(tick.price);
        None
    }
}

#[derive(Debug, Clone, Deserialize)]
struct ArbitrageConfig {
    quantity: Decimal,
    min_spread_pct: Decimal,
}

#[derive(Debug)]
pub struct ArbitrageStrategy {
    config: ArbitrageConfig,
}

impl ArbitrageStrategy {
    fn new(config: ArbitrageConfig) -> Self {
        Self { config }
    }
}

impl Strategy for ArbitrageStrategy {
    fn name(&self) -> &'static str {
        "arbitrage"
    }

    fn evaluate(&mut self, tick: &MarketTick, state: &BotState) -> Option<SignalIntent> {
        let (Some(bid), Some(ask)) = (tick.bid, tick.ask) else {
            return None;
        };
        if bid <= Decimal::ZERO {
            return None;
        }

        let spread_pct = ((ask - bid) / bid) * ONE_HUNDRED;
        if state.position_qty <= Decimal::ZERO && spread_pct >= self.config.min_spread_pct {
            return Some(SignalIntent {
                side: OrderSide::Buy,
                quantity: self.config.quantity,
                order_type: OrderType::Market,
                price: None,
                reduce_only: false,
                reason: "arbitrage_spread_entry".to_string(),
            });
        }

        if state.position_qty > Decimal::ZERO
            && spread_pct <= self.config.min_spread_pct / Decimal::from(2u32)
        {
            return Some(exit_signal(state.position_qty, "arbitrage_spread_exit"));
        }

        None
    }
}

fn build_grid_levels(config: &GridConfig) -> Vec<Decimal> {
    if config.grid_count <= 1 || config.upper_price <= config.lower_price {
        return vec![config.lower_price];
    }

    let segments = Decimal::from(config.grid_count - 1);
    let step = (config.upper_price - config.lower_price) / segments;

    (0..config.grid_count)
        .map(|index| config.lower_price + step * Decimal::from(index))
        .collect()
}

fn grid_level_index(levels: &[Decimal], price: Decimal) -> usize {
    levels
        .iter()
        .enumerate()
        .take_while(|(_, level)| price >= **level)
        .map(|(index, _)| index)
        .last()
        .unwrap_or(0)
}

fn apply_percent(base: Decimal, pct: Decimal) -> Decimal {
    base * (Decimal::ONE + (pct / ONE_HUNDRED))
}

fn exit_signal(quantity: Decimal, reason: &str) -> SignalIntent {
    SignalIntent {
        side: OrderSide::Sell,
        quantity,
        order_type: OrderType::Market,
        price: None,
        reduce_only: true,
        reason: reason.to_string(),
    }
}

pub fn build_order_signal(
    bot_config: &BotConfig,
    tick: &MarketTick,
    signal: SignalIntent,
) -> AppResult<shared::types::order::OrderRequest> {
    if signal.quantity <= Decimal::ZERO {
        return Err(AppError::InvalidInput(format!(
            "strategy {} produced non-positive quantity",
            bot_config.name
        )));
    }

    Ok(shared::types::order::OrderRequest {
        request_id: uuid::Uuid::new_v4(),
        bot_id: bot_config.id,
        user_id: bot_config.user_id,
        exchange: bot_config.exchange.clone(),
        symbol: bot_config.symbol.clone(),
        side: signal.side,
        order_type: signal.order_type,
        quantity: signal.quantity,
        price: signal.price,
        leverage: None,
        reduce_only: signal.reduce_only,
        client_order_id: format!(
            "{}-{}",
            bot_config.id.as_simple(),
            tick.timestamp.timestamp_millis()
        ),
        signal_timestamp_ms: tick.timestamp.timestamp_millis(),
    })
}

#[cfg(test)]
mod tests {
    use chrono::{TimeZone, Utc};
    use rust_decimal::Decimal;
    use serde_json::json;
    use shared::types::{
        bot::{BotConfig, BotLifecycleStatus, BotState, StrategyKind},
        market::MarketTick,
        order::OrderSide,
    };

    use super::{StrategyEngine, build_order_signal};

    fn sample_bot_config(strategy: StrategyKind, config: serde_json::Value) -> BotConfig {
        let now = Utc
            .with_ymd_and_hms(2026, 6, 8, 10, 0, 0)
            .single()
            .expect("valid timestamp");
        BotConfig {
            id: uuid::Uuid::new_v4(),
            user_id: uuid::Uuid::new_v4(),
            exchange_key_id: uuid::Uuid::new_v4(),
            name: "bot-sample".to_string(),
            exchange: "binance".to_string(),
            symbol: "BTCUSDT".to_string(),
            strategy,
            config,
            risk_config: json!({}),
            pause_on_ws_disconnect: true,
            created_at: now,
            updated_at: now,
        }
    }

    fn idle_state(bot_id: uuid::Uuid) -> BotState {
        BotState {
            bot_id,
            status: BotLifecycleStatus::Running,
            position_qty: Decimal::ZERO,
            average_entry_price: None,
            realized_pnl: Decimal::ZERO,
            unrealized_pnl: Decimal::ZERO,
            last_signal: None,
            last_updated_at: Utc
                .with_ymd_and_hms(2026, 6, 8, 10, 0, 0)
                .single()
                .expect("valid timestamp"),
            pending_orders: vec![],
        }
    }

    fn tick(price: i64) -> MarketTick {
        MarketTick {
            exchange: "binance".to_string(),
            symbol: "BTCUSDT".to_string(),
            price: Decimal::from(price),
            volume: Decimal::from(10u32),
            bid: Some(Decimal::from(price - 1)),
            ask: Some(Decimal::from(price + 1)),
            timestamp: Utc
                .with_ymd_and_hms(2026, 6, 8, 10, 0, 0)
                .single()
                .expect("valid timestamp"),
        }
    }

    #[test]
    fn grid_strategy_emits_buy_when_price_crosses_lower_level() {
        let bot_config = sample_bot_config(
            StrategyKind::Grid,
            json!({
                "lower_price": "90",
                "upper_price": "110",
                "grid_count": 3,
                "quantity_per_order": "1"
            }),
        );
        let mut strategy =
            StrategyEngine::from_bot_config(&bot_config).expect("strategy should build");
        let state = idle_state(bot_config.id);

        assert!(strategy.evaluate(&tick(100), &state).is_none());
        let signal = strategy
            .evaluate(&tick(89), &state)
            .expect("grid signal should exist");
        assert_eq!(signal.side, OrderSide::Buy);
    }

    #[test]
    fn dca_strategy_buys_on_drop_and_sells_on_take_profit() {
        let bot_config = sample_bot_config(
            StrategyKind::Dca,
            json!({
                "reference_price": "100",
                "drop_pct_trigger": "5",
                "amount_per_buy": "2",
                "take_profit_pct": "3",
                "max_orders": 2
            }),
        );
        let mut strategy =
            StrategyEngine::from_bot_config(&bot_config).expect("strategy should build");
        let mut state = idle_state(bot_config.id);

        let buy_signal = strategy
            .evaluate(&tick(94), &state)
            .expect("buy signal should exist");
        assert_eq!(buy_signal.side, OrderSide::Buy);

        state.position_qty = Decimal::from(2u32);
        state.average_entry_price = Some(Decimal::from(94u32));
        let sell_signal = strategy
            .evaluate(&tick(97), &state)
            .expect("sell signal should exist");
        assert_eq!(sell_signal.side, OrderSide::Sell);
    }

    #[test]
    fn scalping_strategy_enters_on_momentum_and_exits_on_take_profit() {
        let bot_config = sample_bot_config(
            StrategyKind::Scalping,
            json!({
                "quantity": "1",
                "min_momentum_pct": "1",
                "take_profit_pct": "1.5",
                "stop_loss_pct": "1",
                "max_hold_ticks": 5
            }),
        );
        let mut strategy =
            StrategyEngine::from_bot_config(&bot_config).expect("strategy should build");
        let mut state = idle_state(bot_config.id);

        assert!(strategy.evaluate(&tick(100), &state).is_none());
        let entry_signal = strategy
            .evaluate(&tick(102), &state)
            .expect("entry signal should exist");
        assert_eq!(entry_signal.side, OrderSide::Buy);

        state.position_qty = Decimal::ONE;
        state.average_entry_price = Some(Decimal::from(102u32));
        let exit_signal = strategy
            .evaluate(&tick(104), &state)
            .expect("exit signal should exist");
        assert_eq!(exit_signal.side, OrderSide::Sell);
    }

    #[test]
    fn arbitrage_strategy_uses_bid_ask_spread() {
        let bot_config = sample_bot_config(
            StrategyKind::Arbitrage,
            json!({
                "quantity": "1",
                "min_spread_pct": "1"
            }),
        );
        let mut strategy =
            StrategyEngine::from_bot_config(&bot_config).expect("strategy should build");
        let state = idle_state(bot_config.id);

        let signal = strategy
            .evaluate(
                &MarketTick {
                    exchange: "binance".to_string(),
                    symbol: "BTCUSDT".to_string(),
                    price: Decimal::from(100u32),
                    volume: Decimal::ONE,
                    bid: Some(Decimal::from(100u32)),
                    ask: Some(Decimal::from(102u32)),
                    timestamp: Utc
                        .with_ymd_and_hms(2026, 6, 8, 10, 0, 0)
                        .single()
                        .expect("valid timestamp"),
                },
                &state,
            )
            .expect("arbitrage signal should exist");

        assert_eq!(signal.side, OrderSide::Buy);
    }

    #[test]
    fn build_order_signal_maps_strategy_output_to_order_request() {
        let bot_config = sample_bot_config(
            StrategyKind::Grid,
            json!({
                "lower_price": "90",
                "upper_price": "110",
                "grid_count": 3,
                "quantity_per_order": "1"
            }),
        );
        let order = build_order_signal(
            &bot_config,
            &tick(100),
            super::SignalIntent {
                side: OrderSide::Buy,
                quantity: Decimal::ONE,
                order_type: shared::types::order::OrderType::Market,
                price: None,
                reduce_only: false,
                reason: "test".to_string(),
            },
        )
        .expect("order signal should build");

        assert_eq!(order.bot_id, bot_config.id);
        assert_eq!(order.side, OrderSide::Buy);
    }
}
