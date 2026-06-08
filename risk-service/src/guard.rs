use std::collections::VecDeque;

use broker::TopicName;
use chrono::{DateTime, Timelike, Utc};
use dashmap::DashMap;
use rust_decimal::Decimal;
use serde_json::json;
use shared::{
    AppError, AppResult,
    types::{
        order::{OrderFill, OrderRequest, OrderSide},
        risk::{RiskAction, RiskAlert, RiskConfig},
    },
};

const ONE_HUNDRED: Decimal = Decimal::from_parts(100, 0, 0, false, 0);
const DRAWDOWN_WARNING_NUMERATOR: Decimal = Decimal::from_parts(8, 0, 0, false, 0);
const DRAWDOWN_WARNING_DENOMINATOR: Decimal = Decimal::from_parts(10, 0, 0, false, 0);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RiskDecisionStatus {
    Pass,
    Reject,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RiskDecision {
    pub status: RiskDecisionStatus,
    pub forward_topic: Option<TopicName>,
    pub command_topics: Vec<TopicName>,
}

#[derive(Debug, Clone)]
pub struct RiskEvaluation {
    pub decision: RiskDecision,
    pub alert: Option<RiskAlert>,
    pub state: RiskState,
}

#[derive(Debug, Clone)]
pub struct RiskState {
    pub bot_id: uuid::Uuid,
    pub user_id: uuid::Uuid,
    pub initial_equity: Decimal,
    pub current_equity: Decimal,
    pub daily_realized_pnl: Decimal,
    pub open_position_size: Decimal,
    recent_orders: VecDeque<DateTime<Utc>>,
}

impl RiskState {
    pub fn new(bot_id: uuid::Uuid, user_id: uuid::Uuid, initial_equity: Decimal) -> Self {
        Self {
            bot_id,
            user_id,
            initial_equity,
            current_equity: initial_equity,
            daily_realized_pnl: Decimal::ZERO,
            open_position_size: Decimal::ZERO,
            recent_orders: VecDeque::new(),
        }
    }

    pub fn drawdown_pct(&self) -> Decimal {
        if self.initial_equity <= Decimal::ZERO {
            return Decimal::ZERO;
        }

        let loss = (self.initial_equity - self.current_equity).max(Decimal::ZERO);
        (loss / self.initial_equity) * ONE_HUNDRED
    }

    pub fn daily_loss_abs(&self) -> Decimal {
        if self.daily_realized_pnl.is_sign_negative() {
            self.daily_realized_pnl.abs()
        } else {
            Decimal::ZERO
        }
    }

    fn prune_recent_orders(&mut self, now: DateTime<Utc>) {
        while let Some(timestamp) = self.recent_orders.front() {
            if now.signed_duration_since(*timestamp).num_seconds() >= 60 {
                self.recent_orders.pop_front();
            } else {
                break;
            }
        }
    }

    fn push_recent_order(&mut self, now: DateTime<Utc>) {
        self.prune_recent_orders(now);
        self.recent_orders.push_back(now);
    }

    fn order_count_last_minute(&mut self, now: DateTime<Utc>) -> usize {
        self.prune_recent_orders(now);
        self.recent_orders.len()
    }
}

#[derive(Debug, Default)]
pub struct RiskGuard {
    states: DashMap<uuid::Uuid, RiskState>,
}

impl RiskGuard {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn upsert_state(&self, state: RiskState) {
        self.states.insert(state.bot_id, state);
    }

    pub fn get_state(&self, bot_id: uuid::Uuid) -> Option<RiskState> {
        self.states.get(&bot_id).map(|entry| entry.clone())
    }

    pub fn remove_state(&self, bot_id: uuid::Uuid) -> Option<RiskState> {
        self.states.remove(&bot_id).map(|(_, state)| state)
    }

    pub fn validate_order(
        &self,
        order: &OrderRequest,
        risk_config: &RiskConfig,
        now: DateTime<Utc>,
    ) -> AppResult<RiskEvaluation> {
        let mut state = self.states.get_mut(&order.bot_id).ok_or_else(|| {
            AppError::NotFound(format!("risk state for bot {} not found", order.bot_id))
        })?;

        if is_symbol_blacklisted(order.symbol.as_str(), risk_config) {
            return Ok(reject(
                &state,
                order,
                "blacklist_symbols",
                Decimal::ONE,
                Decimal::ZERO,
                RiskAction::Reject,
                vec![],
                Some(json!({ "symbol": order.symbol })),
            ));
        }

        if let Some(leverage) = order.leverage {
            if leverage > risk_config.max_leverage {
                return Ok(reject(
                    &state,
                    order,
                    "max_leverage",
                    Decimal::from(leverage),
                    Decimal::from(risk_config.max_leverage),
                    RiskAction::Reject,
                    vec![],
                    None,
                ));
            }
        }

        if order.quantity > risk_config.max_position_size {
            return Ok(reject(
                &state,
                order,
                "max_position_size",
                order.quantity,
                risk_config.max_position_size,
                RiskAction::Reject,
                vec![],
                None,
            ));
        }

        if !is_hour_allowed(now, &risk_config.allowed_hours_utc)? {
            return Ok(reject(
                &state,
                order,
                "allowed_hours_utc",
                Decimal::from(now.hour()),
                Decimal::ZERO,
                RiskAction::Reject,
                vec![],
                Some(json!({ "timestamp": now.to_rfc3339() })),
            ));
        }

        let drawdown_pct = state.drawdown_pct();
        if drawdown_pct >= risk_config.max_drawdown_pct {
            return Ok(reject(
                &state,
                order,
                "max_drawdown_pct",
                drawdown_pct,
                risk_config.max_drawdown_pct,
                RiskAction::StopBot,
                vec![TopicName::BotStop],
                None,
            ));
        }

        let warning_threshold = risk_config.max_drawdown_pct * DRAWDOWN_WARNING_NUMERATOR
            / DRAWDOWN_WARNING_DENOMINATOR;
        if drawdown_pct >= warning_threshold {
            return Ok(reject(
                &state,
                order,
                "drawdown_warning",
                drawdown_pct,
                warning_threshold,
                RiskAction::PauseBot,
                vec![TopicName::BotPause],
                None,
            ));
        }

        let daily_loss_abs = state.daily_loss_abs();
        if daily_loss_abs >= risk_config.daily_loss_limit {
            return Ok(reject(
                &state,
                order,
                "daily_loss_limit",
                daily_loss_abs,
                risk_config.daily_loss_limit,
                RiskAction::StopAllBots,
                vec![TopicName::UserStopAll],
                None,
            ));
        }

        let order_count_last_minute = state.order_count_last_minute(now);
        if order_count_last_minute >= risk_config.max_order_frequency as usize {
            return Ok(reject(
                &state,
                order,
                "max_order_frequency",
                Decimal::from(order_count_last_minute as u64),
                Decimal::from(risk_config.max_order_frequency),
                RiskAction::Reject,
                vec![],
                None,
            ));
        }

        state.push_recent_order(now);

        Ok(RiskEvaluation {
            decision: RiskDecision {
                status: RiskDecisionStatus::Pass,
                forward_topic: Some(TopicName::OrderCmdValidated),
                command_topics: vec![],
            },
            alert: None,
            state: state.clone(),
        })
    }

    pub fn apply_fill(
        &self,
        fill: &OrderFill,
        risk_config: &RiskConfig,
    ) -> AppResult<RiskEvaluation> {
        let mut state = self.states.get_mut(&fill.bot_id).ok_or_else(|| {
            AppError::NotFound(format!("risk state for bot {} not found", fill.bot_id))
        })?;

        let signed_qty = match fill.side {
            OrderSide::Buy => fill.quantity,
            OrderSide::Sell => -fill.quantity,
        };
        state.open_position_size += signed_qty;

        if let Some(realized_pnl) = fill.realized_pnl {
            state.daily_realized_pnl += realized_pnl;
            state.current_equity += realized_pnl;
        }
        state.current_equity -= fill.fee;

        let drawdown_pct = state.drawdown_pct();
        if drawdown_pct >= risk_config.max_drawdown_pct {
            return Ok(reject(
                &state,
                &order_from_fill(fill),
                "max_drawdown_pct",
                drawdown_pct,
                risk_config.max_drawdown_pct,
                RiskAction::StopBot,
                vec![TopicName::BotStop],
                Some(json!({ "source": "order_fill" })),
            ));
        }

        let daily_loss_abs = state.daily_loss_abs();
        if daily_loss_abs >= risk_config.daily_loss_limit {
            return Ok(reject(
                &state,
                &order_from_fill(fill),
                "daily_loss_limit",
                daily_loss_abs,
                risk_config.daily_loss_limit,
                RiskAction::StopAllBots,
                vec![TopicName::UserStopAll],
                Some(json!({ "source": "order_fill" })),
            ));
        }

        Ok(RiskEvaluation {
            decision: RiskDecision {
                status: RiskDecisionStatus::Pass,
                forward_topic: None,
                command_topics: vec![],
            },
            alert: None,
            state: state.clone(),
        })
    }
}

fn reject(
    state: &RiskState,
    order: &OrderRequest,
    rule: &str,
    value: Decimal,
    threshold: Decimal,
    action: RiskAction,
    command_topics: Vec<TopicName>,
    detail: Option<serde_json::Value>,
) -> RiskEvaluation {
    RiskEvaluation {
        decision: RiskDecision {
            status: RiskDecisionStatus::Reject,
            forward_topic: None,
            command_topics,
        },
        alert: Some(RiskAlert {
            id: uuid::Uuid::new_v4(),
            bot_id: order.bot_id,
            user_id: order.user_id,
            rule: rule.to_string(),
            value,
            threshold,
            action,
            detail,
            occurred_at: Utc::now(),
        }),
        state: state.clone(),
    }
}

fn is_symbol_blacklisted(symbol: &str, risk_config: &RiskConfig) -> bool {
    risk_config
        .blacklist_symbols
        .iter()
        .any(|item| item.eq_ignore_ascii_case(symbol))
}

fn is_hour_allowed(now: DateTime<Utc>, allowed_ranges: &[String]) -> AppResult<bool> {
    if allowed_ranges.is_empty() {
        return Ok(true);
    }

    let minutes = now.hour() * 60 + now.minute();
    for range in allowed_ranges {
        let (start, end) = parse_time_range(range)?;
        if start <= end {
            if minutes >= start && minutes <= end {
                return Ok(true);
            }
        } else if minutes >= start || minutes <= end {
            return Ok(true);
        }
    }

    Ok(false)
}

fn parse_time_range(value: &str) -> AppResult<(u32, u32)> {
    let (start, end) = value
        .split_once('-')
        .ok_or_else(|| AppError::Config(format!("invalid allowed_hours_utc range: {value}")))?;
    Ok((parse_hhmm(start)?, parse_hhmm(end)?))
}

fn parse_hhmm(value: &str) -> AppResult<u32> {
    let (hours, minutes) = value
        .split_once(':')
        .ok_or_else(|| AppError::Config(format!("invalid allowed_hours_utc time: {value}")))?;
    let hours = hours
        .parse::<u32>()
        .map_err(|_| AppError::Config(format!("invalid hour in allowed_hours_utc: {value}")))?;
    let minutes = minutes
        .parse::<u32>()
        .map_err(|_| AppError::Config(format!("invalid minute in allowed_hours_utc: {value}")))?;

    if hours > 23 || minutes > 59 {
        return Err(AppError::Config(format!(
            "allowed_hours_utc time out of range: {value}"
        )));
    }

    Ok(hours * 60 + minutes)
}

fn order_from_fill(fill: &OrderFill) -> OrderRequest {
    OrderRequest {
        request_id: uuid::Uuid::new_v4(),
        bot_id: fill.bot_id,
        user_id: fill.user_id,
        exchange: fill.exchange.clone(),
        symbol: fill.symbol.clone(),
        side: fill.side,
        order_type: shared::types::order::OrderType::Market,
        quantity: fill.quantity,
        price: Some(fill.price),
        leverage: None,
        reduce_only: false,
        client_order_id: fill.client_order_id.clone(),
        signal_timestamp_ms: fill.filled_at.timestamp_millis(),
    }
}

#[cfg(test)]
mod tests {
    use chrono::{TimeZone, Utc};
    use rust_decimal::Decimal;

    use super::{RiskDecisionStatus, RiskGuard, RiskState};
    use shared::types::{
        order::{OrderFill, OrderRequest, OrderSide, OrderType},
        risk::RiskConfig,
    };

    fn sample_risk_config() -> RiskConfig {
        RiskConfig {
            max_drawdown_pct: Decimal::from(5u32),
            daily_loss_limit: Decimal::from(100u32),
            max_position_size: Decimal::from(1_000u32),
            max_order_frequency: 2,
            max_leverage: 10,
            blacklist_symbols: vec!["DOGEUSDT".to_string()],
            allowed_hours_utc: vec!["09:00-17:00".to_string()],
        }
    }

    fn sample_order() -> OrderRequest {
        OrderRequest {
            request_id: uuid::Uuid::new_v4(),
            bot_id: uuid::Uuid::new_v4(),
            user_id: uuid::Uuid::new_v4(),
            exchange: "binance".to_string(),
            symbol: "BTCUSDT".to_string(),
            side: OrderSide::Buy,
            order_type: OrderType::Market,
            quantity: Decimal::from(100u32),
            price: None,
            leverage: Some(5),
            reduce_only: false,
            client_order_id: "order-1".to_string(),
            signal_timestamp_ms: 0,
        }
    }

    #[test]
    fn risk_state_calculates_drawdown_and_daily_loss() {
        let mut state = RiskState::new(
            uuid::Uuid::new_v4(),
            uuid::Uuid::new_v4(),
            Decimal::from(1_000u32),
        );
        state.current_equity = Decimal::from(940u32);
        state.daily_realized_pnl = Decimal::from(-25i32);

        assert_eq!(state.drawdown_pct(), Decimal::from(6u32));
        assert_eq!(state.daily_loss_abs(), Decimal::from(25u32));
    }

    #[test]
    fn validate_order_passes_and_records_frequency() {
        let guard = RiskGuard::new();
        let order = sample_order();
        guard.upsert_state(RiskState::new(
            order.bot_id,
            order.user_id,
            Decimal::from(1_000u32),
        ));

        let evaluation = guard
            .validate_order(
                &order,
                &sample_risk_config(),
                Utc.with_ymd_and_hms(2026, 6, 8, 10, 0, 0)
                    .single()
                    .expect("valid timestamp"),
            )
            .expect("validation should succeed");

        assert_eq!(evaluation.decision.status, RiskDecisionStatus::Pass);
        assert!(evaluation.alert.is_none());
        assert_eq!(
            guard
                .get_state(order.bot_id)
                .expect("state should exist")
                .order_count_last_minute(
                    Utc.with_ymd_and_hms(2026, 6, 8, 10, 0, 30)
                        .single()
                        .expect("valid timestamp")
                ),
            1
        );
    }

    #[test]
    fn validate_order_rejects_blacklisted_symbol() {
        let guard = RiskGuard::new();
        let mut order = sample_order();
        order.symbol = "DOGEUSDT".to_string();
        guard.upsert_state(RiskState::new(
            order.bot_id,
            order.user_id,
            Decimal::from(1_000u32),
        ));

        let evaluation = guard
            .validate_order(
                &order,
                &sample_risk_config(),
                Utc.with_ymd_and_hms(2026, 6, 8, 10, 0, 0)
                    .single()
                    .expect("valid timestamp"),
            )
            .expect("validation should succeed");

        assert_eq!(evaluation.decision.status, RiskDecisionStatus::Reject);
        assert_eq!(
            evaluation.alert.expect("alert should exist").rule,
            "blacklist_symbols"
        );
    }

    #[test]
    fn validate_order_requests_pause_when_drawdown_is_near_limit() {
        let guard = RiskGuard::new();
        let order = sample_order();
        let mut state = RiskState::new(order.bot_id, order.user_id, Decimal::from(1_000u32));
        state.current_equity = Decimal::from(959u32);
        guard.upsert_state(state);

        let evaluation = guard
            .validate_order(
                &order,
                &sample_risk_config(),
                Utc.with_ymd_and_hms(2026, 6, 8, 10, 0, 0)
                    .single()
                    .expect("valid timestamp"),
            )
            .expect("validation should succeed");

        assert_eq!(evaluation.decision.status, RiskDecisionStatus::Reject);
        assert_eq!(
            evaluation.alert.expect("alert should exist").action,
            shared::types::risk::RiskAction::PauseBot
        );
        assert_eq!(
            evaluation.decision.command_topics,
            vec![broker::TopicName::BotPause]
        );
    }

    #[test]
    fn validate_order_stops_bot_when_drawdown_limit_is_breached() {
        let guard = RiskGuard::new();
        let order = sample_order();
        let mut state = RiskState::new(order.bot_id, order.user_id, Decimal::from(1_000u32));
        state.current_equity = Decimal::from(900u32);
        guard.upsert_state(state);

        let evaluation = guard
            .validate_order(
                &order,
                &sample_risk_config(),
                Utc.with_ymd_and_hms(2026, 6, 8, 10, 0, 0)
                    .single()
                    .expect("valid timestamp"),
            )
            .expect("validation should succeed");

        assert_eq!(evaluation.decision.status, RiskDecisionStatus::Reject);
        assert_eq!(
            evaluation.alert.expect("alert should exist").action,
            shared::types::risk::RiskAction::StopBot
        );
        assert_eq!(
            evaluation.decision.command_topics,
            vec![broker::TopicName::BotStop]
        );
    }

    #[test]
    fn validate_order_stops_all_bots_when_daily_loss_limit_is_hit() {
        let guard = RiskGuard::new();
        let order = sample_order();
        let mut state = RiskState::new(order.bot_id, order.user_id, Decimal::from(1_000u32));
        state.daily_realized_pnl = Decimal::from(-100i32);
        guard.upsert_state(state);

        let evaluation = guard
            .validate_order(
                &order,
                &sample_risk_config(),
                Utc.with_ymd_and_hms(2026, 6, 8, 10, 0, 0)
                    .single()
                    .expect("valid timestamp"),
            )
            .expect("validation should succeed");

        assert_eq!(evaluation.decision.status, RiskDecisionStatus::Reject);
        assert_eq!(
            evaluation.alert.expect("alert should exist").action,
            shared::types::risk::RiskAction::StopAllBots
        );
        assert_eq!(
            evaluation.decision.command_topics,
            vec![broker::TopicName::UserStopAll]
        );
    }

    #[test]
    fn apply_fill_updates_equity_and_returns_stop_command_when_needed() {
        let guard = RiskGuard::new();
        let order = sample_order();
        guard.upsert_state(RiskState::new(
            order.bot_id,
            order.user_id,
            Decimal::from(1_000u32),
        ));
        let fill = OrderFill {
            fill_id: uuid::Uuid::new_v4(),
            order_id: "exchange-order-1".to_string(),
            client_order_id: order.client_order_id.clone(),
            bot_id: order.bot_id,
            user_id: order.user_id,
            exchange: order.exchange.clone(),
            symbol: order.symbol.clone(),
            side: OrderSide::Buy,
            quantity: Decimal::from(100u32),
            price: Decimal::from(100u32),
            fee: Decimal::from(1u32),
            fee_asset: "USDT".to_string(),
            realized_pnl: Some(Decimal::from(-60i32)),
            filled_at: Utc
                .with_ymd_and_hms(2026, 6, 8, 10, 0, 0)
                .single()
                .expect("valid timestamp"),
        };

        let evaluation = guard
            .apply_fill(&fill, &sample_risk_config())
            .expect("fill should be processed");

        assert_eq!(evaluation.decision.status, RiskDecisionStatus::Reject);
        assert_eq!(
            evaluation.alert.expect("alert should exist").action,
            shared::types::risk::RiskAction::StopBot
        );
    }
}
