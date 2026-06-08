use chrono::Utc;
use dashmap::DashMap;
use futures_util::StreamExt;
use redis::Client;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::broadcast;
use tokio::time::{Duration, sleep};
use uuid::Uuid;

use crate::{config::BrokerConfig, topic::TopicName};
use shared::error::{AppError, AppResult};
use std::sync::{
    Arc, RwLock,
    atomic::{AtomicU64, Ordering},
};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MessageEnvelope {
    pub id: Uuid,
    pub topic: TopicName,
    #[serde(default = "Uuid::nil")]
    pub origin_instance_id: Uuid,
    pub source: String,
    pub timestamp_ms: i64,
    pub payload: Value,
}

#[derive(Debug)]
struct TopicRuntime {
    sender: broadcast::Sender<MessageEnvelope>,
    metrics: TopicMetrics,
    spec: crate::topic::TopicSpec,
}

#[derive(Debug)]
struct TopicMetrics {
    messages_total: AtomicU64,
}

#[derive(Debug, Clone)]
struct RedisRelayPublisher {
    client: Client,
    channel_namespace: String,
}

impl RedisRelayPublisher {
    fn new(redis_url: &str, channel_namespace: String) -> AppResult<Self> {
        Ok(Self {
            client: Client::open(redis_url).map_err(|error| AppError::Cache(error.to_string()))?,
            channel_namespace,
        })
    }

    async fn publish(&self, envelope: &MessageEnvelope) -> AppResult<()> {
        let mut connection = self
            .client
            .get_multiplexed_async_connection()
            .await
            .map_err(|error| AppError::Cache(error.to_string()))?;
        let payload = serde_json::to_string(envelope)?;
        let _: usize = redis::cmd("PUBLISH")
            .arg(redis_channel_name(&self.channel_namespace, envelope.topic))
            .arg(payload)
            .query_async(&mut connection)
            .await
            .map_err(|error| AppError::Cache(error.to_string()))?;
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PublishResult {
    Published { receivers: usize },
    DroppedNewest,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BrokerTopicMetrics {
    pub messages_total: u64,
    pub queue_depth: usize,
    pub receiver_count: usize,
    pub capacity: usize,
    pub drop_policy: crate::topic::DropPolicy,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BrokerMetricSample {
    pub topic: TopicName,
    pub messages_total: u64,
    pub queue_depth: usize,
    pub receiver_count: usize,
    pub capacity: usize,
    pub drop_policy: crate::topic::DropPolicy,
}

#[derive(Debug)]
pub struct Broker {
    topics: DashMap<TopicName, TopicRuntime>,
    instance_id: Uuid,
    redis_relay: RwLock<Option<RedisRelayPublisher>>,
}

impl Broker {
    pub fn new(config: BrokerConfig) -> Self {
        let broker = Self {
            topics: DashMap::new(),
            instance_id: Uuid::new_v4(),
            redis_relay: RwLock::new(None),
        };

        for spec in config.all_topic_specs() {
            let (sender, _) = broadcast::channel(spec.capacity);
            broker.topics.insert(
                spec.topic,
                TopicRuntime {
                    sender,
                    metrics: TopicMetrics {
                        messages_total: AtomicU64::new(0),
                    },
                    spec,
                },
            );
        }

        broker
    }

    pub fn instance_id(&self) -> Uuid {
        self.instance_id
    }

    pub async fn enable_redis_bridge(
        self: &Arc<Self>,
        redis_url: impl AsRef<str>,
        channel_namespace: impl Into<String>,
    ) -> AppResult<()> {
        let channel_namespace = channel_namespace.into();
        {
            let mut relay = self
                .redis_relay
                .write()
                .expect("redis relay lock should not be poisoned");
            if relay.is_some() {
                return Ok(());
            }
            *relay = Some(RedisRelayPublisher::new(
                redis_url.as_ref(),
                channel_namespace.clone(),
            )?);
        }

        let client =
            Client::open(redis_url.as_ref()).map_err(|error| AppError::Cache(error.to_string()))?;
        let broker = Arc::clone(self);
        let channel_names = TopicName::all()
            .into_iter()
            .map(|topic| redis_channel_name(&channel_namespace, topic))
            .collect::<Vec<_>>();

        tokio::spawn(async move {
            loop {
                let result = async {
                    let mut pubsub = client
                        .get_async_pubsub()
                        .await
                        .map_err(|error| AppError::Cache(error.to_string()))?;

                    for channel_name in &channel_names {
                        pubsub
                            .subscribe(channel_name)
                            .await
                            .map_err(|error| AppError::Cache(error.to_string()))?;
                    }

                    let mut messages = pubsub.on_message();
                    while let Some(message) = messages.next().await {
                        let payload = message
                            .get_payload::<String>()
                            .map_err(|error| AppError::Cache(error.to_string()))?;
                        let envelope: MessageEnvelope = serde_json::from_str(&payload)?;
                        if envelope.origin_instance_id == broker.instance_id() {
                            continue;
                        }
                        broker.publish_remote_envelope(envelope)?;
                    }

                    Ok::<(), AppError>(())
                }
                .await;

                if let Err(error) = result {
                    tracing::warn!(?error, "redis broker bridge interrupted; retrying");
                    sleep(Duration::from_secs(1)).await;
                }
            }
        });

        Ok(())
    }

    pub fn subscribe(&self, topic: TopicName) -> AppResult<broadcast::Receiver<MessageEnvelope>> {
        self.topics
            .get(&topic)
            .map(|runtime| runtime.sender.subscribe())
            .ok_or_else(|| AppError::Broker(format!("topic {} is not registered", topic.as_str())))
    }

    pub async fn publish(
        &self,
        topic: TopicName,
        source: impl Into<String>,
        payload: Value,
    ) -> AppResult<PublishResult> {
        let envelope = MessageEnvelope {
            id: Uuid::new_v4(),
            topic,
            origin_instance_id: self.instance_id,
            source: source.into(),
            timestamp_ms: Utc::now().timestamp_millis(),
            payload,
        };

        let publish_result = self.publish_envelope_with_policy(&envelope).await?;
        if let PublishResult::Published { .. } = publish_result {
            let relay = self
                .redis_relay
                .read()
                .expect("redis relay lock should not be poisoned")
                .clone();
            if let Some(relay) = relay {
                relay.publish(&envelope).await?;
            }
        }
        Ok(publish_result)
    }

    pub fn topic_metrics(&self, topic: TopicName) -> AppResult<BrokerTopicMetrics> {
        let runtime = self.topics.get(&topic).ok_or_else(|| {
            AppError::Broker(format!("topic {} is not registered", topic.as_str()))
        })?;

        Ok(BrokerTopicMetrics {
            messages_total: runtime.metrics.messages_total.load(Ordering::Relaxed),
            queue_depth: runtime.sender.len(),
            receiver_count: runtime.sender.receiver_count(),
            capacity: runtime.spec.capacity,
            drop_policy: runtime.spec.drop_policy,
        })
    }

    pub fn metrics_snapshot(&self) -> Vec<BrokerMetricSample> {
        let mut metrics = self
            .topics
            .iter()
            .map(|entry| BrokerMetricSample {
                topic: *entry.key(),
                messages_total: entry.metrics.messages_total.load(Ordering::Relaxed),
                queue_depth: entry.sender.len(),
                receiver_count: entry.sender.receiver_count(),
                capacity: entry.spec.capacity,
                drop_policy: entry.spec.drop_policy,
            })
            .collect::<Vec<_>>();
        metrics.sort_by_key(|sample| sample.topic.as_str());
        metrics
    }

    pub fn prometheus_metrics(&self) -> String {
        let metrics = self.metrics_snapshot();
        let mut output = String::from(
            "# HELP broker_messages_total Total messages successfully published per broker topic.\n\
# TYPE broker_messages_total counter\n",
        );

        for sample in &metrics {
            output.push_str(&format!(
                "broker_messages_total{{topic=\"{}\"}} {}\n",
                sample.topic.as_str(),
                sample.messages_total
            ));
        }

        output.push_str(
            "# HELP broker_queue_depth Current buffered message count per broker topic.\n\
# TYPE broker_queue_depth gauge\n",
        );

        for sample in &metrics {
            output.push_str(&format!(
                "broker_queue_depth{{topic=\"{}\"}} {}\n",
                sample.topic.as_str(),
                sample.queue_depth
            ));
        }

        output
    }

    fn publish_remote_envelope(&self, envelope: MessageEnvelope) -> AppResult<usize> {
        let runtime = self.topics.get(&envelope.topic).ok_or_else(|| {
            AppError::Broker(format!(
                "topic {} is not registered",
                envelope.topic.as_str()
            ))
        })?;
        publish_into_runtime(&runtime, envelope)
    }

    async fn publish_envelope_with_policy(
        &self,
        envelope: &MessageEnvelope,
    ) -> AppResult<PublishResult> {
        loop {
            let runtime = self.topics.get(&envelope.topic).ok_or_else(|| {
                AppError::Broker(format!(
                    "topic {} is not registered",
                    envelope.topic.as_str()
                ))
            })?;

            match runtime.spec.drop_policy {
                crate::topic::DropPolicy::DropNewest
                    if runtime.sender.len() >= runtime.spec.capacity =>
                {
                    return Ok(PublishResult::DroppedNewest);
                }
                crate::topic::DropPolicy::Block
                    if runtime.sender.len() >= runtime.spec.capacity =>
                {
                    drop(runtime);
                    sleep(Duration::from_millis(5)).await;
                }
                _ => {
                    let receivers = publish_into_runtime(&runtime, envelope.clone())?;
                    return Ok(PublishResult::Published { receivers });
                }
            }
        }
    }
}

fn publish_into_runtime(runtime: &TopicRuntime, envelope: MessageEnvelope) -> AppResult<usize> {
    let receivers = runtime.sender.receiver_count();
    runtime
        .metrics
        .messages_total
        .fetch_add(1, Ordering::Relaxed);
    if receivers == 0 {
        return Ok(0);
    }

    let receivers = runtime
        .sender
        .send(envelope)
        .map_err(|error| AppError::Broker(error.to_string()))?;
    Ok(receivers)
}

fn redis_channel_name(channel_namespace: &str, topic: TopicName) -> String {
    format!("{channel_namespace}:{}", topic.as_str())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use mini_redis::server;
    use serde_json::json;
    use tokio::{
        net::TcpListener,
        sync::oneshot,
        time::{Duration, sleep, timeout},
    };

    use super::{Broker, PublishResult};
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
            .await
            .expect("publish should work");

        let message = receiver.recv().await.expect("message should arrive");
        assert_eq!(message.source, "test-suite");
        assert_eq!(message.payload["status"], "ok");
    }

    #[tokio::test]
    async fn drop_newest_policy_rejects_when_buffer_is_full() {
        let broker = Broker::new(BrokerConfig {
            bot_signal_capacity: 1,
            ..BrokerConfig::default()
        });
        let _receiver = broker
            .subscribe(TopicName::BotSignal)
            .expect("receiver should subscribe");

        let first = broker
            .publish(TopicName::BotSignal, "test-suite", json!({ "index": 1 }))
            .await
            .expect("first publish should work");
        assert!(matches!(first, PublishResult::Published { .. }));

        let second = broker
            .publish(TopicName::BotSignal, "test-suite", json!({ "index": 2 }))
            .await
            .expect("second publish should resolve");
        assert_eq!(second, PublishResult::DroppedNewest);
    }

    #[tokio::test]
    async fn block_policy_waits_until_consumer_frees_capacity() {
        let broker = Arc::new(Broker::new(BrokerConfig {
            order_cmd_capacity: 1,
            ..BrokerConfig::default()
        }));
        let mut receiver = broker
            .subscribe(TopicName::OrderCmd)
            .expect("receiver should subscribe");

        let first = broker
            .publish(TopicName::OrderCmd, "test-suite", json!({ "index": 1 }))
            .await
            .expect("first publish should work");
        assert!(matches!(first, PublishResult::Published { .. }));

        let broker_ref = Arc::clone(&broker);
        let publisher = tokio::spawn(async move {
            broker_ref
                .publish(TopicName::OrderCmd, "test-suite", json!({ "index": 2 }))
                .await
        });

        sleep(Duration::from_millis(25)).await;
        let _ = receiver.recv().await.expect("first message should arrive");

        let publish_result = timeout(Duration::from_secs(1), publisher)
            .await
            .expect("publisher should unblock in time")
            .expect("task should join")
            .expect("publish should work");
        assert!(matches!(publish_result, PublishResult::Published { .. }));
    }

    #[tokio::test]
    async fn topic_metrics_track_messages_and_depth() {
        let broker = Broker::new(BrokerConfig::default());
        let _receiver = broker
            .subscribe(TopicName::MarketData)
            .expect("receiver should subscribe");

        broker
            .publish(TopicName::MarketData, "test-suite", json!({ "price": 10 }))
            .await
            .expect("publish should work");

        let metrics = broker
            .topic_metrics(TopicName::MarketData)
            .expect("metrics should exist");
        assert_eq!(metrics.messages_total, 1);
        assert_eq!(metrics.receiver_count, 1);
        assert_eq!(
            metrics.capacity,
            BrokerConfig::default().market_data_capacity
        );
    }

    #[tokio::test]
    async fn prometheus_metrics_export_contains_expected_counters_and_gauges() {
        let broker = Broker::new(BrokerConfig::default());
        let _receiver = broker
            .subscribe(TopicName::SystemEvent)
            .expect("receiver should subscribe");

        broker
            .publish(
                TopicName::SystemEvent,
                "test-suite",
                json!({ "status": "ok" }),
            )
            .await
            .expect("publish should work");

        let metrics = broker.prometheus_metrics();
        assert!(metrics.contains("broker_messages_total{topic=\"system.event\"} 1"));
        assert!(metrics.contains("broker_queue_depth{topic=\"system.event\"} 1"));
    }

    #[tokio::test]
    async fn redis_bridge_relays_messages_between_broker_instances() {
        let (redis_url, shutdown_tx, server_handle) = spawn_redis_server().await;
        let namespace = "broker-integration";

        let publisher = Arc::new(Broker::new(BrokerConfig::default()));
        let subscriber = Arc::new(Broker::new(BrokerConfig::default()));
        publisher
            .enable_redis_bridge(&redis_url, namespace)
            .await
            .expect("publisher bridge should start");
        subscriber
            .enable_redis_bridge(&redis_url, namespace)
            .await
            .expect("subscriber bridge should start");

        let mut receiver = subscriber
            .subscribe(TopicName::SystemEvent)
            .expect("receiver should subscribe");
        sleep(Duration::from_millis(50)).await;

        publisher
            .publish(
                TopicName::SystemEvent,
                "test-suite",
                json!({ "status": "bridged" }),
            )
            .await
            .expect("publish should work");

        let message = timeout(Duration::from_secs(1), receiver.recv())
            .await
            .expect("message should arrive in time")
            .expect("message should be delivered");
        assert_eq!(message.payload["status"], "bridged");
        assert_eq!(message.source, "test-suite");
        assert_eq!(message.origin_instance_id, publisher.instance_id());

        let _ = shutdown_tx.send(());
        server_handle.await.expect("mini redis should stop cleanly");
    }

    async fn spawn_redis_server() -> (String, oneshot::Sender<()>, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("listener should bind");
        let address = listener
            .local_addr()
            .expect("listener should expose address");
        let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();

        let handle = tokio::spawn(async move {
            server::run(listener, async {
                let _ = shutdown_rx.await;
            })
            .await
            .expect("mini redis server should run");
        });

        (format!("redis://{address}"), shutdown_tx, handle)
    }
}
