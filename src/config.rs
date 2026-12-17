use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Config {
    pub database_url: String,
    pub listen_addr: String,
    #[serde(default = "default_shutdown_drain_timeout_secs")]
    pub shutdown_drain_timeout_secs: u64,
    #[serde(default = "default_shutdown_deregistration_delay_secs")]
    pub shutdown_deregistration_delay_secs: u64,
    #[serde(default = "default_event_broadcast_capacity")]
    pub event_broadcast_capacity: usize,
}

fn default_shutdown_drain_timeout_secs() -> u64 {
    25
}

fn default_shutdown_deregistration_delay_secs() -> u64 {
    5
}

fn default_event_broadcast_capacity() -> usize {
    1024
}

impl Default for Config {
    fn default() -> Self {
        Self {
            database_url: String::new(),
            listen_addr: "0.0.0.0:8080".to_string(),
            shutdown_drain_timeout_secs: default_shutdown_drain_timeout_secs(),
            shutdown_deregistration_delay_secs: default_shutdown_deregistration_delay_secs(),
            event_broadcast_capacity: default_event_broadcast_capacity(),
        }
    }
}

impl Config {
    pub fn shutdown_drain_timeout(&self) -> std::time::Duration {
        std::time::Duration::from_secs(self.shutdown_drain_timeout_secs)
    }

    pub fn shutdown_deregistration_delay(&self) -> std::time::Duration {
        std::time::Duration::from_secs(self.shutdown_deregistration_delay_secs)
    }

    pub fn event_broadcast_capacity(&self) -> usize {
        self.event_broadcast_capacity
    }
}
