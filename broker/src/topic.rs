use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TopicName {
    OrderCmd,
    OrderCmdValidated,
    MarketData,
    BotSignal,
    RiskAlert,
    OrderFill,
    SystemEvent,
    PaymentEvent,
    BotPause,
    BotStop,
    UserStopAll,
}

impl TopicName {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::OrderCmd => "order.cmd",
            Self::OrderCmdValidated => "order.cmd.validated",
            Self::MarketData => "market.data",
            Self::BotSignal => "bot.signal",
            Self::RiskAlert => "risk.alert",
            Self::OrderFill => "order.fill",
            Self::SystemEvent => "system.event",
            Self::PaymentEvent => "payment.event",
            Self::BotPause => "bot.pause",
            Self::BotStop => "bot.stop",
            Self::UserStopAll => "user.stop_all",
        }
    }
}
