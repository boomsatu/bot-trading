use broker::{Broker, BrokerConfig, TopicName};
use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use serde_json::json;
use std::sync::Arc;
use tokio::runtime::Runtime;
use tokio::sync::Mutex;

fn bench_publish_throughput(c: &mut Criterion) {
    let runtime = Runtime::new().expect("tokio runtime should initialize");
    let mut group = c.benchmark_group("broker_publish_per_topic");

    for topic in [
        TopicName::OrderCmd,
        TopicName::OrderCmdValidated,
        TopicName::MarketData,
        TopicName::BotSignal,
        TopicName::RiskAlert,
        TopicName::OrderFill,
        TopicName::SystemEvent,
        TopicName::PaymentEvent,
        TopicName::BotPause,
        TopicName::BotStop,
        TopicName::UserStopAll,
    ] {
        let broker = Arc::new(Broker::new(BrokerConfig::default()));
        let receiver = Arc::new(Mutex::new(
            broker
                .subscribe(topic)
                .expect("receiver should subscribe for benchmark"),
        ));
        group.throughput(Throughput::Elements(1));
        group.bench_with_input(
            BenchmarkId::from_parameter(topic.as_str()),
            &topic,
            |b, &topic| {
                let broker = Arc::clone(&broker);
                let receiver = Arc::clone(&receiver);
                b.to_async(&runtime).iter(move || {
                    let broker = Arc::clone(&broker);
                    let receiver = Arc::clone(&receiver);
                    async move {
                        let publish_result = broker
                            .publish(
                                topic,
                                "criterion",
                                json!({ "price": 42, "topic": topic.as_str() }),
                            )
                            .await
                            .expect("publish should work");
                        let mut receiver = receiver.lock().await;
                        let message = receiver
                            .recv()
                            .await
                            .expect("receiver should drain message");
                        criterion::black_box((publish_result, message));
                    }
                });
            },
        );
    }

    group.finish();
}

criterion_group!(benches, bench_publish_throughput);
criterion_main!(benches);
