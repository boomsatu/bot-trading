use std::sync::Arc;

use broker::{Broker, MessageEnvelope, TopicName};
use shared::{
    AppError, AppResult,
    types::bot::{BotCommand, BotCommandAction, BotConfig, StrategyKind},
};
use tokio::task::JoinHandle;

use crate::manager::BotManager;

#[derive(Debug, Clone)]
pub struct BotCommandRuntime {
    manager: Arc<BotManager>,
}

impl BotCommandRuntime {
    pub fn new(manager: Arc<BotManager>) -> Self {
        Self { manager }
    }

    pub fn manager(&self) -> &Arc<BotManager> {
        &self.manager
    }

    pub async fn handle_message(&self, message: MessageEnvelope) -> AppResult<()> {
        let command: BotCommand = serde_json::from_value(message.payload)?;
        self.handle_command(command)
    }

    pub fn handle_command(&self, command: BotCommand) -> AppResult<()> {
        match command.action {
            BotCommandAction::Create | BotCommandAction::Update => {
                self.manager.upsert_bot(bot_config_from_command(command)?)
            }
            BotCommandAction::Start => self.manager.start_bot(command.bot_id),
            BotCommandAction::Stop => self.manager.stop_bot(
                command.bot_id,
                command
                    .reason
                    .unwrap_or_else(|| "bot stop command received".to_string()),
            ),
            BotCommandAction::Delete => self.manager.remove_bot(command.bot_id),
        }
    }

    pub fn spawn_consumer(self: Arc<Self>, broker: Arc<Broker>) -> AppResult<JoinHandle<()>> {
        let mut receiver = broker.subscribe(TopicName::BotCommand)?;
        Ok(tokio::spawn(async move {
            loop {
                match receiver.recv().await {
                    Ok(message) => {
                        if let Err(error) = self.handle_message(message).await {
                            tracing::error!(?error, "failed to handle bot command");
                        }
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(skipped)) => {
                        tracing::warn!(skipped, "bot command consumer lagged behind");
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                }
            }
        }))
    }
}

fn bot_config_from_command(command: BotCommand) -> AppResult<BotConfig> {
    let strategy = command.strategy.ok_or_else(|| {
        AppError::InvalidInput("strategy bot wajib ada pada bot command".to_string())
    })?;
    Ok(BotConfig {
        id: command.bot_id,
        user_id: command.user_id,
        exchange_key_id: command.exchange_key_id.ok_or_else(|| {
            AppError::InvalidInput("exchange_key_id wajib ada pada bot command".to_string())
        })?,
        name: command
            .name
            .ok_or_else(|| AppError::InvalidInput("name wajib ada pada bot command".to_string()))?,
        exchange: command.exchange.ok_or_else(|| {
            AppError::InvalidInput("exchange wajib ada pada bot command".to_string())
        })?,
        symbol: command.symbol.ok_or_else(|| {
            AppError::InvalidInput("symbol wajib ada pada bot command".to_string())
        })?,
        strategy,
        config: command.config.ok_or_else(|| {
            AppError::InvalidInput("config wajib ada pada bot command".to_string())
        })?,
        risk_config: command.risk_config.ok_or_else(|| {
            AppError::InvalidInput("risk_config wajib ada pada bot command".to_string())
        })?,
        pause_on_ws_disconnect: command
            .pause_on_ws_disconnect
            .unwrap_or_else(|| default_pause_on_ws_disconnect(strategy)),
        created_at: command.requested_at,
        updated_at: command.requested_at,
    })
}

fn default_pause_on_ws_disconnect(strategy: StrategyKind) -> bool {
    matches!(strategy, StrategyKind::Scalping | StrategyKind::Arbitrage)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use broker::{Broker, BrokerConfig, TopicName};
    use chrono::{TimeZone, Utc};
    use serde_json::json;
    use shared::types::bot::{BotCommand, BotCommandAction, BotLifecycleStatus, StrategyKind};
    use uuid::Uuid;

    use super::BotCommandRuntime;
    use crate::BotManager;

    fn sample_command(action: BotCommandAction, strategy: StrategyKind) -> BotCommand {
        BotCommand {
            command_id: Uuid::new_v4(),
            action,
            bot_id: Uuid::new_v4(),
            user_id: Uuid::new_v4(),
            exchange_key_id: Some(Uuid::new_v4()),
            name: Some("bot-command".to_string()),
            exchange: Some("binance".to_string()),
            symbol: Some("BTCUSDT".to_string()),
            strategy: Some(strategy),
            config: Some(config_for_strategy(strategy)),
            risk_config: Some(json!({ "max_drawdown_pct": 5 })),
            pause_on_ws_disconnect: None,
            requested_at: Utc
                .with_ymd_and_hms(2026, 6, 8, 10, 0, 0)
                .single()
                .expect("valid timestamp"),
            reason: None,
        }
    }

    fn config_for_strategy(strategy: StrategyKind) -> serde_json::Value {
        match strategy {
            StrategyKind::Grid => json!({
                "lower_price": "90",
                "upper_price": "110",
                "grid_count": 3,
                "quantity_per_order": "1"
            }),
            StrategyKind::Dca => json!({
                "reference_price": "100",
                "step_pct": "2",
                "max_orders": 3,
                "quantity_per_order": "1",
                "take_profit_pct": "1.5"
            }),
            StrategyKind::Scalping => json!({
                "quantity": "1",
                "min_momentum_pct": "0.5",
                "take_profit_pct": "0.4",
                "stop_loss_pct": "0.3",
                "max_hold_ticks": 3
            }),
            StrategyKind::Arbitrage => json!({
                "min_spread_pct": "0.5",
                "quantity": "1"
            }),
        }
    }

    #[test]
    fn command_runtime_handles_create_start_stop_delete() {
        let manager = Arc::new(BotManager::new());
        let runtime = BotCommandRuntime::new(Arc::clone(&manager));
        let create = sample_command(BotCommandAction::Create, StrategyKind::Grid);
        let bot_id = create.bot_id;

        runtime
            .handle_command(create)
            .expect("create command should work");
        runtime
            .handle_command(BotCommand {
                action: BotCommandAction::Start,
                bot_id,
                ..sample_command(BotCommandAction::Start, StrategyKind::Grid)
            })
            .expect("start command should work");
        assert_eq!(
            manager
                .get_state(bot_id)
                .expect("state should exist")
                .status,
            BotLifecycleStatus::Running
        );

        runtime
            .handle_command(BotCommand {
                action: BotCommandAction::Stop,
                bot_id,
                reason: Some("manual stop".to_string()),
                ..sample_command(BotCommandAction::Stop, StrategyKind::Grid)
            })
            .expect("stop command should work");
        assert_eq!(
            manager
                .get_state(bot_id)
                .expect("state should exist")
                .status,
            BotLifecycleStatus::Stopped
        );

        runtime
            .handle_command(BotCommand {
                action: BotCommandAction::Delete,
                bot_id,
                ..sample_command(BotCommandAction::Delete, StrategyKind::Grid)
            })
            .expect("delete command should work");
        assert!(manager.get_state(bot_id).is_none());
    }

    #[test]
    fn command_runtime_applies_strategy_default_pause_behavior() {
        let manager = Arc::new(BotManager::new());
        let runtime = BotCommandRuntime::new(Arc::clone(&manager));
        let command = sample_command(BotCommandAction::Create, StrategyKind::Scalping);
        let bot_id = command.bot_id;

        runtime
            .handle_command(command)
            .expect("create command should work");

        assert!(
            manager
                .get_config(bot_id)
                .expect("config should exist")
                .pause_on_ws_disconnect
        );
    }

    #[tokio::test]
    async fn consumer_reads_commands_from_broker_topic() {
        let broker = Arc::new(Broker::new(BrokerConfig::default()));
        let manager = Arc::new(BotManager::new());
        let runtime = Arc::new(BotCommandRuntime::new(Arc::clone(&manager)));
        let _task = runtime
            .clone()
            .spawn_consumer(Arc::clone(&broker))
            .expect("consumer should start");

        let command = sample_command(BotCommandAction::Create, StrategyKind::Grid);
        let bot_id = command.bot_id;
        broker
            .publish(
                TopicName::BotCommand,
                "test-suite",
                serde_json::to_value(command).expect("payload should serialize"),
            )
            .await
            .expect("publish should work");

        tokio::time::sleep(std::time::Duration::from_millis(50)).await;

        assert!(manager.get_state(bot_id).is_some());
    }
}
