use crate::topic::{DropPolicy, TopicName, TopicSpec};

#[derive(Debug, Clone)]
pub struct BrokerConfig {
    pub bot_command_capacity: usize,
    pub order_cmd_capacity: usize,
    pub market_data_capacity: usize,
    pub bot_signal_capacity: usize,
    pub risk_alert_capacity: usize,
    pub order_fill_capacity: usize,
    pub system_event_capacity: usize,
    pub payment_event_capacity: usize,
}

impl Default for BrokerConfig {
    fn default() -> Self {
        Self {
            bot_command_capacity: 10_000,
            order_cmd_capacity: 10_000,
            market_data_capacity: 100_000,
            bot_signal_capacity: 50_000,
            risk_alert_capacity: 5_000,
            order_fill_capacity: 10_000,
            system_event_capacity: 1_000,
            payment_event_capacity: 2_000,
        }
    }
}

impl BrokerConfig {
    pub fn spec_for(&self, topic: TopicName) -> TopicSpec {
        match topic {
            TopicName::BotCommand => TopicSpec {
                topic,
                capacity: self.bot_command_capacity,
                drop_policy: DropPolicy::Block,
            },
            TopicName::OrderCmd => TopicSpec {
                topic,
                capacity: self.order_cmd_capacity,
                drop_policy: DropPolicy::Block,
            },
            TopicName::OrderCmdValidated => TopicSpec {
                topic,
                capacity: self.order_fill_capacity,
                drop_policy: DropPolicy::Block,
            },
            TopicName::MarketData => TopicSpec {
                topic,
                capacity: self.market_data_capacity,
                drop_policy: DropPolicy::DropOldest,
            },
            TopicName::BotSignal => TopicSpec {
                topic,
                capacity: self.bot_signal_capacity,
                drop_policy: DropPolicy::DropNewest,
            },
            TopicName::RiskAlert => TopicSpec {
                topic,
                capacity: self.risk_alert_capacity,
                drop_policy: DropPolicy::Block,
            },
            TopicName::OrderFill => TopicSpec {
                topic,
                capacity: self.order_fill_capacity,
                drop_policy: DropPolicy::Block,
            },
            TopicName::SystemEvent
            | TopicName::BotPause
            | TopicName::BotStop
            | TopicName::UserStopAll => TopicSpec {
                topic,
                capacity: self.system_event_capacity,
                drop_policy: DropPolicy::DropOldest,
            },
            TopicName::PaymentEvent => TopicSpec {
                topic,
                capacity: self.payment_event_capacity,
                drop_policy: DropPolicy::Block,
            },
        }
    }

    pub fn all_topic_specs(&self) -> [TopicSpec; 12] {
        [
            self.spec_for(TopicName::BotCommand),
            self.spec_for(TopicName::OrderCmd),
            self.spec_for(TopicName::OrderCmdValidated),
            self.spec_for(TopicName::MarketData),
            self.spec_for(TopicName::BotSignal),
            self.spec_for(TopicName::RiskAlert),
            self.spec_for(TopicName::OrderFill),
            self.spec_for(TopicName::SystemEvent),
            self.spec_for(TopicName::PaymentEvent),
            self.spec_for(TopicName::BotPause),
            self.spec_for(TopicName::BotStop),
            self.spec_for(TopicName::UserStopAll),
        ]
    }
}
