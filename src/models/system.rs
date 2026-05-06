use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize)]
pub struct PresencePayload {
    pub device_id: String,
    pub status: String,
    pub timestamp: Option<String>,
    pub session_id: Option<String>,
    pub reason: Option<String>,
    pub agent_version: Option<String>,
    pub ip_address: Option<String>,
    pub hostname: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct TelemetryPayload {
    pub device_id: String,
    pub metric_type: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tenant_id: Option<String>,
    pub payload: serde_json::Value,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub received_at: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct InventoryPayload {
    pub device_id: String,
    pub timestamp: Option<String>,
    pub hostname: Option<String>,
    pub agent_version: Option<String>,
    pub os_name: Option<String>,
    pub os_version: Option<String>,
    pub os_build: Option<String>,
    pub manufacturer: Option<String>,
    pub model: Option<String>,
    pub cpu_model: Option<String>,
    pub cpu_cores: Option<usize>,
    pub ram_total_mb: Option<u64>,
    pub storage_total_gb: Option<u64>,
    pub storage_free_gb: Option<u64>,
    pub mac_address: Option<String>,
    pub ip_address: Option<String>,
    pub last_boot_time: Option<String>,
    pub health: Option<serde_json::Value>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct CommandPayload {
    pub command_id: String,
    pub device_id: String,
    #[serde(rename = "type")]
    pub command_type: String,
    pub payload: serde_json::Value,
    pub issued_at: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct CommandAckPayload {
    pub command_id: String,
    pub device_id: String,
    pub status: String,
    pub message: String,
    pub timestamp: String,
    pub payload: Option<serde_json::Value>,
}

#[derive(Debug, Clone, Serialize)]
pub struct CommandResultPayload {
    pub command_id: String,
    pub device_id: String,
    pub status: String,
    pub output: Option<String>,
    pub error: Option<String>,
    pub timestamp: String,
    pub payload: Option<serde_json::Value>,
}
