use chrono::Utc;
use dashmap::DashMap;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::broadcast;
use uuid::Uuid;

use crate::{config::BrokerConfig, topic::TopicName};
use shared::error::{AppError, AppResult};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MessageEnvelope {
    pub id: Uuid,
    pub topic: TopicName,
    pub source: String,
    pub timestamp_ms: i64,
    pub payload: Value,
}

#[derive(Debug)]
pub struct Broker {
    topics: DashMap<TopicName, broadcast::Sender<MessageEnvelope>>,
}

impl Broker {
    pub fn new(config: BrokerConfig) -> Self {
        let broker = Self {
            topics: DashMap::new(),
        };

        for (topic, capacity) in [
            (TopicName::OrderCmd, config.order_cmd_capacity),
            (TopicName::OrderCmdValidated, config.order_fill_capacity),
            (TopicName::MarketData, config.market_data_capacity),
            (TopicName::BotSignal, config.bot_signal_capacity),
            (TopicName::RiskAlert, config.risk_alert_capacity),
            (TopicName::OrderFill, config.order_fill_capacity),
            (TopicName::SystemEvent, config.system_event_capacity),
            (TopicName::PaymentEvent, config.payment_event_capacity),
            (TopicName::BotPause, config.system_event_capacity),
            (TopicName::BotStop, config.system_event_capacity),
            (TopicName::UserStopAll, config.system_event_capacity),
        ] {
            let (sender, _) = broadcast::channel(capacity);
            broker.topics.insert(topic, sender);
        }

        broker
    }

    pub fn subscribe(&self, topic: TopicName) -> AppResult<broadcast::Receiver<MessageEnvelope>> {
        self.topics
            .get(&topic)
            .map(|sender| sender.subscribe())
            .ok_or_else(|| AppError::Broker(format!("topic {} is not registered", topic.as_str())))
    }

    pub fn publish(
        &self,
        topic: TopicName,
        source: impl Into<String>,
        payload: Value,
    ) -> AppResult<usize> {
        let envelope = MessageEnvelope {
            id: Uuid::new_v4(),
            topic,
            source: source.into(),
            timestamp_ms: Utc::now().timestamp_millis(),
            payload,
        };

        self.topics
            .get(&topic)
            .ok_or_else(|| AppError::Broker(format!("topic {} is not registered", topic.as_str())))?
            .send(envelope)
            .map_err(|error| AppError::Broker(error.to_string()))
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::Broker;
    use crate::{config::BrokerConfig, topic::TopicName};

    #[tokio::test]
    async fn publish_then_receive_message() {
        let broker = Broker::new(BrokerConfig::default());
        let mut receiver = broker
            .subscribe(TopicName::SystemEvent)
            .expect("receiver should subscribe");

        broker
            .publish(
                TopicName::SystemEvent,
                "test-suite",
                json!({ "status": "ok" }),
            )
            .expect("publish should work");

        let message = receiver.recv().await.expect("message should arrive");
        assert_eq!(message.source, "test-suite");
        assert_eq!(message.payload["status"], "ok");
    }
}
