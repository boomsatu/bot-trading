#[derive(Debug, Clone)]
pub struct BrokerConfig {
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
