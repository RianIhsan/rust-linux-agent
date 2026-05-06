use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IceServer {
    pub urls: Vec<String>,
    pub username: Option<String>,
    pub credential: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RemoteSessionStartPayload {
    pub session_id: String,
    pub device_id: String,
    pub operator_id: String,
    #[serde(default)]
    pub transport_type: Option<String>,
    pub action: String,
    #[serde(rename = "type")]
    pub session_type: String,
    pub status: String,
    pub requested_at: Option<String>,
    pub expires_at: Option<String>,
    pub metadata: Option<serde_json::Value>,
    pub ice_servers: Option<Vec<IceServer>>,
    pub ice_expires_at: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RemoteSessionTerminatePayload {
    pub session_id: String,
    pub device_id: String,
    pub operator_id: Option<String>,
    pub action: String,
    #[serde(rename = "type")]
    pub session_type: String,
    pub status: String,
    pub reason: Option<String>,
    pub requested_at: Option<String>,
    pub ended_at: Option<String>,
    pub expires_at: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IceCandidatePayload {
    pub candidate: String,
    pub sdp_mid: Option<String>,
    pub sdp_mline_index: Option<u16>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SignalingMessagePayload {
    pub session_id: String,
    pub device_id: String,
    pub signal_type: String,
    pub origin: Option<String>,
    pub sdp: Option<String>,
    pub candidate: Option<IceCandidatePayload>,
    pub timestamp: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SessionStatusPublishPayload {
    pub session_id: String,
    pub device_id: String,
    pub status: String,
    pub message: String,
    pub timestamp: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SignalingStatePublishPayload {
    pub session_id: String,
    pub device_id: String,
    pub signaling_state: String,
    pub timestamp: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConnectionStatePublishPayload {
    pub session_id: String,
    pub device_id: String,
    pub connection_state: String,
    pub turn_relay_used: Option<bool>,
    pub timestamp: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ControlMessageEnvelope {
    #[serde(rename = "type")]
    pub message_type: String,
    pub timestamp: Option<i64>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "type")]
pub enum ControlMessagePayload {
    #[serde(rename = "keyboard.key_down", alias = "keyboard.down", alias = "key.down")]
    KeyboardKeyDown(KeyboardControlPayload),
    #[serde(rename = "keyboard.key_up", alias = "keyboard.up", alias = "key.up")]
    KeyboardKeyUp(KeyboardControlPayload),
    #[serde(rename = "mouse.move", alias = "pointer.move")]
    MouseMove(MouseMovePayload),
    #[serde(rename = "mouse.down", alias = "pointer.down")]
    MouseDown(MouseButtonPayload),
    #[serde(rename = "mouse.up", alias = "pointer.up")]
    MouseUp(MouseButtonPayload),
    #[serde(rename = "mouse.click", alias = "pointer.click")]
    MouseClick(MouseButtonPayload),
    #[serde(rename = "mouse.wheel", alias = "mouse.scroll", alias = "pointer.wheel")]
    MouseWheel(MouseWheelPayload),
    #[serde(rename = "control.ready")]
    ControlReady(ControlReadyPayload),
}

#[derive(Debug, Clone, Deserialize)]
pub struct KeyboardControlPayload {
    pub key: String,
    pub code: String,
    pub ctrl: Option<bool>,
    pub alt: Option<bool>,
    pub shift: Option<bool>,
    pub meta: Option<bool>,
    pub repeat: Option<bool>,
    pub timestamp: Option<i64>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct MouseMovePayload {
    pub x: f64,
    pub y: f64,
    pub timestamp: Option<i64>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct MouseButtonPayload {
    pub button: u8,
    pub x: f64,
    pub y: f64,
    pub timestamp: Option<i64>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct MouseWheelPayload {
    #[serde(alias = "deltaX")]
    pub delta_x: i64,
    #[serde(alias = "deltaY")]
    pub delta_y: i64,
    pub x: f64,
    pub y: f64,
    pub timestamp: Option<i64>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ControlReadyPayload {
    pub timestamp: Option<i64>,
}
