use chrono::{DateTime, Utc};

pub fn now_utc() -> DateTime<Utc> {
    Utc::now()
}

pub fn now_timestamp_millis() -> i64 {
    now_utc().timestamp_millis()
}

#[cfg(test)]
mod tests {
    use super::now_timestamp_millis;

    #[test]
    fn timestamp_is_positive() {
        assert!(now_timestamp_millis() > 0);
    }
}
