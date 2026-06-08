use std::sync::Arc;

use async_trait::async_trait;
use broker::{Broker, PublishResult, TopicName};
use shared::{AppResult, types::bot::BotCommand};

#[async_trait]
pub trait BotCommandPublisher: Send + Sync {
    async fn publish(&self, command: &BotCommand) -> AppResult<PublishResult>;
}

#[derive(Debug, Clone)]
pub struct BrokerBotCommandPublisher {
    broker: Arc<Broker>,
    source: String,
}

impl BrokerBotCommandPublisher {
    pub fn new(broker: Arc<Broker>, source: impl Into<String>) -> Self {
        let mut sink = broker
            .subscribe(TopicName::BotCommand)
            .expect("bot.command topic should always be registered");
        tokio::spawn(async move {
            loop {
                match sink.recv().await {
                    Ok(_message) => {}
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                }
            }
        });

        Self {
            broker,
            source: source.into(),
        }
    }

    pub fn broker(&self) -> &Arc<Broker> {
        &self.broker
    }
}

#[async_trait]
impl BotCommandPublisher for BrokerBotCommandPublisher {
    async fn publish(&self, command: &BotCommand) -> AppResult<PublishResult> {
        self.broker
            .publish(
                TopicName::BotCommand,
                self.source.clone(),
                serde_json::to_value(command)?,
            )
            .await
    }
}
