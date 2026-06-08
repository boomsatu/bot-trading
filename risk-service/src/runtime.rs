use std::{str::FromStr, sync::Arc};

use broker::{Broker, MessageEnvelope, TopicName};
use chrono::Utc;
use dashmap::DashMap;
use rust_decimal::Decimal;
use serde_json::{Value, json};
use shared::{
    AppError, AppResult,
    types::{
        bot::{BotCommand, BotCommandAction},
        order::{OrderFill, OrderRequest},
        risk::{RiskAlert, RiskConfig},
    },
};
use tokio::task::JoinHandle;
use uuid::Uuid;

use crate::{RiskEvaluation, RiskGuard, RiskState};

const SERVICE_SOURCE: &str = "risk-service";

#[derive(Debug, Clone)]
struct ManagedRiskBot {
    risk_config: RiskConfig,
}

#[derive(Debug)]
pub struct RiskRuntime {
    broker: Arc<Broker>,
    guard: Arc<RiskGuard>,
    bot_configs: DashMap<Uuid, ManagedRiskBot>,
}

impl RiskRuntime {
    pub fn new(broker: Arc<Broker>, guard: Arc<RiskGuard>) -> Self {
        Self {
            broker,
            guard,
            bot_configs: DashMap::new(),
        }
    }

    pub fn guard(&self) -> &Arc<RiskGuard> {
        &self.guard
    }

    pub fn spawn_consumers(self: Arc<Self>) -> AppResult<Vec<JoinHandle<()>>> {
        let mut bot_command_receiver = self.broker.subscribe(TopicName::BotCommand)?;
        let bot_command_runtime = Arc::clone(&self);
        let bot_command_task = tokio::spawn(async move {
            loop {
                match bot_command_receiver.recv().await {
                    Ok(message) => {
                        if let Err(error) = bot_command_runtime.handle_bot_command_message(message)
                        {
                            tracing::error!(?error, "failed to handle risk bot command");
                        }
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(skipped)) => {
                        tracing::warn!(skipped, "risk bot command consumer lagged behind");
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                }
            }
        });

        let mut order_receiver = self.broker.subscribe(TopicName::OrderCmd)?;
        let order_runtime = Arc::clone(&self);
        let order_task = tokio::spawn(async move {
            loop {
                match order_receiver.recv().await {
                    Ok(message) => {
                        if let Err(error) = order_runtime.handle_order_message(message).await {
                            tracing::error!(?error, "failed to validate order command");
                        }
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(skipped)) => {
                        tracing::warn!(skipped, "risk order consumer lagged behind");
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                }
            }
        });

        let mut fill_receiver = self.broker.subscribe(TopicName::OrderFill)?;
        let fill_runtime = Arc::clone(&self);
        let fill_task = tokio::spawn(async move {
            loop {
                match fill_receiver.recv().await {
                    Ok(message) => {
                        if let Err(error) = fill_runtime.handle_fill_message(message).await {
                            tracing::error!(?error, "failed to apply order fill to risk runtime");
                        }
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(skipped)) => {
                        tracing::warn!(skipped, "risk fill consumer lagged behind");
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                }
            }
        });

        Ok(vec![bot_command_task, order_task, fill_task])
    }

    fn handle_bot_command_message(&self, message: MessageEnvelope) -> AppResult<()> {
        let command: BotCommand = serde_json::from_value(message.payload)?;
        self.handle_bot_command(command)
    }

    fn handle_bot_command(&self, command: BotCommand) -> AppResult<()> {
        match command.action {
            BotCommandAction::Create | BotCommandAction::Update => self.upsert_bot(command),
            BotCommandAction::Delete => {
                self.bot_configs.remove(&command.bot_id);
                self.guard.remove_state(command.bot_id);
                Ok(())
            }
            BotCommandAction::Start | BotCommandAction::Stop => Ok(()),
        }
    }

    async fn handle_order_message(&self, message: MessageEnvelope) -> AppResult<()> {
        let order: OrderRequest = serde_json::from_value(message.payload)?;
        let risk_config = self
            .bot_configs
            .get(&order.bot_id)
            .map(|entry| entry.risk_config.clone())
            .ok_or_else(|| {
                AppError::NotFound(format!("risk config for bot {} not found", order.bot_id))
            })?;
        let evaluation = self
            .guard
            .validate_order(&order, &risk_config, Utc::now())?;
        self.publish_evaluation(&evaluation).await?;

        if let Some(topic) = evaluation.decision.forward_topic {
            self.broker
                .publish(topic, SERVICE_SOURCE, serde_json::to_value(&order)?)
                .await?;
        }

        Ok(())
    }

    async fn handle_fill_message(&self, message: MessageEnvelope) -> AppResult<()> {
        let fill: OrderFill = serde_json::from_value(message.payload)?;
        let risk_config = self
            .bot_configs
            .get(&fill.bot_id)
            .map(|entry| entry.risk_config.clone())
            .ok_or_else(|| {
                AppError::NotFound(format!("risk config for bot {} not found", fill.bot_id))
            })?;
        let evaluation = self.guard.apply_fill(&fill, &risk_config)?;
        self.publish_evaluation(&evaluation).await?;
        Ok(())
    }

    fn upsert_bot(&self, command: BotCommand) -> AppResult<()> {
        let risk_config_value = command.risk_config.clone().ok_or_else(|| {
            AppError::InvalidInput("risk_config wajib ada pada bot command".to_string())
        })?;
        let risk_config: RiskConfig = serde_json::from_value(risk_config_value)?;
        let initial_equity = extract_initial_equity(command.config.as_ref(), &risk_config);

        let mut state = self
            .guard
            .get_state(command.bot_id)
            .unwrap_or_else(|| RiskState::new(command.bot_id, command.user_id, initial_equity));
        state.bot_id = command.bot_id;
        state.user_id = command.user_id;
        if state.initial_equity <= Decimal::ZERO {
            state.initial_equity = initial_equity;
        }
        if state.current_equity <= Decimal::ZERO {
            state.current_equity = state.initial_equity;
        }

        self.guard.upsert_state(state);
        self.bot_configs
            .insert(command.bot_id, ManagedRiskBot { risk_config });
        Ok(())
    }

    async fn publish_evaluation(&self, evaluation: &RiskEvaluation) -> AppResult<()> {
        if let Some(alert) = evaluation.alert.as_ref() {
            self.broker
                .publish(
                    TopicName::RiskAlert,
                    SERVICE_SOURCE,
                    serde_json::to_value(alert)?,
                )
                .await?;

            for topic in &evaluation.decision.command_topics {
                self.broker
                    .publish(*topic, SERVICE_SOURCE, command_payload(*topic, alert))
                    .await?;
            }
        }

        Ok(())
    }
}

fn extract_initial_equity(config: Option<&Value>, risk_config: &RiskConfig) -> Decimal {
    config
        .and_then(|value| {
            [
                "initial_equity",
                "starting_equity",
                "total_capital_usdt",
                "total_capital",
                "equity",
            ]
            .into_iter()
            .find_map(|key| value.get(key).and_then(parse_decimal_value))
        })
        .unwrap_or_else(|| {
            risk_config
                .max_position_size
                .max(risk_config.daily_loss_limit)
                .max(Decimal::ONE)
        })
}

fn parse_decimal_value(value: &Value) -> Option<Decimal> {
    match value {
        Value::Number(number) => Decimal::from_str(&number.to_string()).ok(),
        Value::String(text) => Decimal::from_str(text).ok(),
        _ => None,
    }
}

fn command_payload(topic: TopicName, alert: &RiskAlert) -> Value {
    let reason = match topic {
        TopicName::BotPause => format!("bot dipause oleh risk rule {}", alert.rule),
        TopicName::BotStop => format!("bot dihentikan oleh risk rule {}", alert.rule),
        TopicName::UserStopAll => {
            format!("semua bot user dihentikan oleh risk rule {}", alert.rule)
        }
        _ => format!("risk command dipicu oleh rule {}", alert.rule),
    };

    json!({
        "alert_id": alert.id,
        "bot_id": alert.bot_id,
        "user_id": alert.user_id,
        "rule": alert.rule,
        "action": alert.action,
        "reason": reason,
        "occurred_at": alert.occurred_at,
    })
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use broker::{Broker, BrokerConfig, TopicName};
    use chrono::{TimeZone, Utc};
    use rust_decimal::Decimal;
    use serde_json::json;
    use shared::types::{
        bot::{BotCommand, BotCommandAction, StrategyKind},
        order::{OrderFill, OrderRequest, OrderSide, OrderType},
        risk::RiskAlert,
    };
    use tokio::time::{Duration, sleep, timeout};
    use uuid::Uuid;

    use super::RiskRuntime;
    use crate::RiskGuard;

    fn sample_risk_config() -> serde_json::Value {
        json!({
            "max_drawdown_pct": "5",
            "daily_loss_limit": "100",
            "max_position_size": "1000",
            "max_order_frequency": 3,
            "max_leverage": 10,
            "blacklist_symbols": [],
            "allowed_hours_utc": ["00:00-23:59"]
        })
    }

    fn sample_create_command() -> BotCommand {
        BotCommand {
            command_id: Uuid::new_v4(),
            action: BotCommandAction::Create,
            bot_id: Uuid::new_v4(),
            user_id: Uuid::new_v4(),
            exchange_key_id: Some(Uuid::new_v4()),
            name: Some("risk-bot".to_string()),
            exchange: Some("binance".to_string()),
            symbol: Some("BTCUSDT".to_string()),
            strategy: Some(StrategyKind::Grid),
            config: Some(json!({
                "lower_price": "90",
                "upper_price": "110",
                "grid_count": 3,
                "quantity_per_order": "1",
                "total_capital_usdt": "1000"
            })),
            risk_config: Some(sample_risk_config()),
            pause_on_ws_disconnect: Some(false),
            requested_at: Utc
                .with_ymd_and_hms(2026, 6, 8, 10, 0, 0)
                .single()
                .expect("valid timestamp"),
            reason: None,
        }
    }

    fn sample_order(bot_id: Uuid, user_id: Uuid) -> OrderRequest {
        OrderRequest {
            request_id: Uuid::new_v4(),
            bot_id,
            user_id,
            exchange: "binance".to_string(),
            symbol: "BTCUSDT".to_string(),
            side: OrderSide::Buy,
            order_type: OrderType::Market,
            quantity: Decimal::from(10u32),
            price: None,
            leverage: Some(5),
            reduce_only: false,
            client_order_id: "risk-order-1".to_string(),
            signal_timestamp_ms: 0,
        }
    }

    fn sample_fill(bot_id: Uuid, user_id: Uuid) -> OrderFill {
        OrderFill {
            fill_id: Uuid::new_v4(),
            order_id: "exchange-fill-1".to_string(),
            client_order_id: "risk-order-1".to_string(),
            bot_id,
            user_id,
            exchange: "binance".to_string(),
            symbol: "BTCUSDT".to_string(),
            side: OrderSide::Buy,
            quantity: Decimal::from(1u32),
            price: Decimal::from(100u32),
            fee: Decimal::ZERO,
            fee_asset: "USDT".to_string(),
            realized_pnl: Some(Decimal::from(-100i32)),
            filled_at: Utc
                .with_ymd_and_hms(2026, 6, 8, 10, 1, 0)
                .single()
                .expect("valid timestamp"),
        }
    }

    #[tokio::test]
    async fn runtime_forwards_validated_orders_after_bot_is_registered() {
        let broker = Arc::new(Broker::new(BrokerConfig::default()));
        let guard = Arc::new(RiskGuard::new());
        let runtime = Arc::new(RiskRuntime::new(Arc::clone(&broker), Arc::clone(&guard)));
        let _tasks = runtime
            .clone()
            .spawn_consumers()
            .expect("runtime consumers should start");
        let mut validated_receiver = broker
            .subscribe(TopicName::OrderCmdValidated)
            .expect("validated receiver should subscribe");

        let command = sample_create_command();
        let order = sample_order(command.bot_id, command.user_id);

        broker
            .publish(
                TopicName::BotCommand,
                "test-suite",
                serde_json::to_value(&command).expect("command should serialize"),
            )
            .await
            .expect("bot command publish should work");
        sleep(Duration::from_millis(50)).await;

        broker
            .publish(
                TopicName::OrderCmd,
                "test-suite",
                serde_json::to_value(&order).expect("order should serialize"),
            )
            .await
            .expect("order publish should work");

        let message = timeout(Duration::from_secs(1), validated_receiver.recv())
            .await
            .expect("validated order should arrive")
            .expect("validated order should be delivered");
        let forwarded: OrderRequest =
            serde_json::from_value(message.payload).expect("payload should deserialize");
        assert_eq!(forwarded.bot_id, order.bot_id);
        assert_eq!(forwarded.client_order_id, order.client_order_id);
        assert!(guard.get_state(order.bot_id).is_some());
    }

    #[tokio::test]
    async fn runtime_publishes_alert_and_pause_command_when_drawdown_warning_hits() {
        let broker = Arc::new(Broker::new(BrokerConfig::default()));
        let guard = Arc::new(RiskGuard::new());
        let runtime = Arc::new(RiskRuntime::new(Arc::clone(&broker), Arc::clone(&guard)));
        let _tasks = runtime
            .clone()
            .spawn_consumers()
            .expect("runtime consumers should start");
        let mut alert_receiver = broker
            .subscribe(TopicName::RiskAlert)
            .expect("risk alert receiver should subscribe");
        let mut pause_receiver = broker
            .subscribe(TopicName::BotPause)
            .expect("bot pause receiver should subscribe");

        let command = sample_create_command();
        let order = sample_order(command.bot_id, command.user_id);
        broker
            .publish(
                TopicName::BotCommand,
                "test-suite",
                serde_json::to_value(&command).expect("command should serialize"),
            )
            .await
            .expect("bot command publish should work");
        sleep(Duration::from_millis(50)).await;

        let mut state = guard
            .get_state(order.bot_id)
            .expect("risk state should exist after registration");
        state.current_equity = Decimal::from(959u32);
        guard.upsert_state(state);

        broker
            .publish(
                TopicName::OrderCmd,
                "test-suite",
                serde_json::to_value(&order).expect("order should serialize"),
            )
            .await
            .expect("order publish should work");

        let alert_message = timeout(Duration::from_secs(1), alert_receiver.recv())
            .await
            .expect("risk alert should arrive")
            .expect("risk alert should be delivered");
        let alert: RiskAlert =
            serde_json::from_value(alert_message.payload).expect("alert payload should parse");
        assert_eq!(alert.rule, "drawdown_warning");

        let pause_message = timeout(Duration::from_secs(1), pause_receiver.recv())
            .await
            .expect("pause command should arrive")
            .expect("pause command should be delivered");
        assert_eq!(pause_message.payload["bot_id"], order.bot_id.to_string());
        assert_eq!(pause_message.payload["action"], "pause_bot");
    }

    #[tokio::test]
    async fn runtime_applies_fill_and_publishes_stop_all_when_daily_loss_limit_hits() {
        let broker = Arc::new(Broker::new(BrokerConfig::default()));
        let guard = Arc::new(RiskGuard::new());
        let runtime = Arc::new(RiskRuntime::new(Arc::clone(&broker), Arc::clone(&guard)));
        let _tasks = runtime
            .clone()
            .spawn_consumers()
            .expect("runtime consumers should start");
        let mut alert_receiver = broker
            .subscribe(TopicName::RiskAlert)
            .expect("risk alert receiver should subscribe");
        let mut stop_all_receiver = broker
            .subscribe(TopicName::UserStopAll)
            .expect("user stop-all receiver should subscribe");

        let mut command = sample_create_command();
        command.config = Some(json!({
            "lower_price": "90",
            "upper_price": "110",
            "grid_count": 3,
            "quantity_per_order": "1",
            "total_capital_usdt": "5000"
        }));
        let fill = sample_fill(command.bot_id, command.user_id);
        broker
            .publish(
                TopicName::BotCommand,
                "test-suite",
                serde_json::to_value(&command).expect("command should serialize"),
            )
            .await
            .expect("bot command publish should work");
        sleep(Duration::from_millis(50)).await;

        broker
            .publish(
                TopicName::OrderFill,
                "test-suite",
                serde_json::to_value(&fill).expect("fill should serialize"),
            )
            .await
            .expect("fill publish should work");

        let alert_message = timeout(Duration::from_secs(1), alert_receiver.recv())
            .await
            .expect("risk alert should arrive")
            .expect("risk alert should be delivered");
        let alert: RiskAlert =
            serde_json::from_value(alert_message.payload).expect("alert payload should parse");
        assert_eq!(alert.rule, "daily_loss_limit");

        let stop_all_message = timeout(Duration::from_secs(1), stop_all_receiver.recv())
            .await
            .expect("stop-all command should arrive")
            .expect("stop-all command should be delivered");
        assert_eq!(
            stop_all_message.payload["user_id"],
            fill.user_id.to_string()
        );
        assert_eq!(stop_all_message.payload["action"], "stop_all_bots");
    }
}
