use thiserror::Error;

#[derive(Debug, Error)]
pub enum AgentError {
    #[error("session already active: {0}")]
    SessionAlreadyActive(String),

    #[error("session not found: {0}")]
    SessionNotFound(String),

    #[error("device_id mismatch, expected={expected}, got={actual}")]
    DeviceIdMismatch {
        expected: String,
        actual: String,
    },

    #[error("invalid payload: {0}")]
    InvalidPayload(String),
}