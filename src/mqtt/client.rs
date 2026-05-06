use std::{
    collections::{HashSet, VecDeque},
    fs,
    sync::Arc,
    time::{Duration, Instant},
};

use anyhow::Context;
use chrono::Utc;
use dbus::blocking::{
    Connection as DbusConnection,
    stdintf::org_freedesktop_dbus::Properties,
};
use reqwest::Client;
use rumqttc::{AsyncClient, Event, EventLoop, Incoming, LastWill, MqttOptions, QoS};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::Mutex;
use tokio::process::Command;
use tracing::{debug, error, info, warn};
use webrtc::{
    data_channel::{data_channel_message::DataChannelMessage, RTCDataChannel},
    ice_transport::ice_candidate::RTCIceCandidateInit,
    peer_connection::peer_connection_state::RTCPeerConnectionState,
};

use crate::{
    capture::screen::ScreenCaptureHandle,
    config::AppConfig,
    input::linux::LinuxInputController,
    models::remote_desktop::{
        ConnectionStatePublishPayload, ControlMessageEnvelope, ControlMessagePayload,
        RemoteSessionStartPayload, RemoteSessionTerminatePayload, SessionStatusPublishPayload,
        SignalingMessagePayload, SignalingStatePublishPayload,
    },
    models::system::{
        CommandAckPayload, CommandPayload, CommandResultPayload, InventoryPayload,
        PresencePayload, TelemetryPayload,
    },
    session::manager::SessionManager,
    webrtc::peer::{PeerCallbacks, PeerManager},
};

#[derive(Debug)]
enum SignalingPayloadParseError {
    InvalidJson(serde_json::Error),
    MissingField(&'static str),
    InvalidField(&'static str),
    UnknownEvent(String),
}

impl std::fmt::Display for SignalingPayloadParseError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SignalingPayloadParseError::InvalidJson(err) => {
                write!(f, "invalid json: {err}")
            }
            SignalingPayloadParseError::MissingField(field) => {
                write!(f, "missing field: {field}")
            }
            SignalingPayloadParseError::InvalidField(field) => {
                write!(f, "invalid field: {field}")
            }
            SignalingPayloadParseError::UnknownEvent(event) => {
                write!(f, "unknown event: {event}")
            }
        }
    }
}

pub struct MqttRuntime {
    client: AsyncClient,
    eventloop: EventLoop,
    config: AppConfig,
    session_manager: Arc<SessionManager>,
    peer: Arc<Mutex<Option<PeerManager>>>,
    capture: Arc<Mutex<Option<ScreenCaptureHandle>>>,
    input_controller: Arc<LinuxInputController>,
    processed_commands: Arc<Mutex<ProcessedCommandCache>>,
    published_signaling: Arc<Mutex<PublishedSignalingCache>>,
    session_flow: Arc<Mutex<Option<SessionFlowDiagnostics>>>,
    last_ip_address: Arc<Mutex<Option<String>>>,
    last_network_sample: Arc<Mutex<Option<NetworkCounterSample>>>,
    geolocation_client: Client,
    geolocation_cache: Arc<Mutex<Option<GeolocationCache>>>,
}

const PROCESSED_COMMAND_CACHE_LIMIT: usize = 256;
const PUBLISHED_SIGNALING_CACHE_LIMIT: usize = 256;
const MQTT_EVENT_QUEUE_CAPACITY: usize = 128;
const GEOLOCATION_CACHE_TTL_SECONDS: u64 = 900;
const GEOLOCATION_WIFI_AP_LIMIT: usize = 10;

struct ProcessedCommandCache {
    order: VecDeque<String>,
    seen: HashSet<String>,
}

struct PublishedSignalingCache {
    order: VecDeque<String>,
    seen: HashSet<String>,
}

#[derive(Debug, Clone, Copy)]
struct NetworkCounterSample {
    timestamp: Instant,
    received_bytes: u64,
    sent_bytes: u64,
}

#[derive(Debug, Clone)]
struct HeartbeatHealth {
    battery_status: String,
    battery_percent: Option<u8>,
    storage_free_gb: Option<u64>,
    cpu_temp_celsius: Option<f64>,
    network_recv_per_sec: u64,
    network_sent_per_sec: u64,
    signal_dbm: Option<i32>,
    is_connected: bool,
    network_type: String,
    signal_strength_percent: Option<u8>,
    wifi_ssid: Option<String>,
}

#[derive(Debug, Clone)]
struct GeolocationCache {
    wifi_fingerprint: String,
    lat: String,
    long: String,
    timestamp: Instant,
}

#[derive(Debug, Clone)]
struct WifiGeoAccessPoint {
    mac_address: String,
    signal_strength: i32,
    channel: Option<u16>,
    in_use: bool,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct GeolocationRequest<'a> {
    consider_ip: bool,
    wifi_access_points: &'a [GeolocationWifiAccessPoint],
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct GeolocationWifiAccessPoint {
    mac_address: String,
    signal_strength: i32,
    #[serde(skip_serializing_if = "Option::is_none")]
    channel: Option<u16>,
}

#[derive(Debug, Deserialize)]
struct GeolocationResponse {
    location: Option<GeolocationResponseLocation>,
}

#[derive(Debug, Deserialize)]
struct GeolocationResponseLocation {
    lat: f64,
    lng: f64,
}

#[derive(Debug, Clone)]
struct SessionFlowDiagnostics {
    session_id: String,
    device_id: String,
    offer_received: bool,
    answer_sent: bool,
    remote_answer_received: bool,
    local_ice_candidates_published: usize,
    remote_ice_candidates_received: usize,
    last_local_candidate: Option<String>,
    last_remote_candidate: Option<String>,
    selected_candidate_pair: Option<String>,
    turn_relay_used: Option<bool>,
    connection_state: String,
}

impl ProcessedCommandCache {
    fn new() -> Self {
        Self {
            order: VecDeque::new(),
            seen: HashSet::new(),
        }
    }

    fn remember(&mut self, command_id: &str) -> bool {
        if self.seen.contains(command_id) {
            return false;
        }

        let command_id = command_id.to_string();
        self.order.push_back(command_id.clone());
        self.seen.insert(command_id);

        while self.order.len() > PROCESSED_COMMAND_CACHE_LIMIT {
            if let Some(evicted) = self.order.pop_front() {
                self.seen.remove(&evicted);
            }
        }

        true
    }
}

impl PublishedSignalingCache {
    fn new() -> Self {
        Self {
            order: VecDeque::new(),
            seen: HashSet::new(),
        }
    }

    fn remember(&mut self, fingerprint: String) {
        if self.seen.contains(&fingerprint) {
            return;
        }

        self.order.push_back(fingerprint.clone());
        self.seen.insert(fingerprint);

        while self.order.len() > PUBLISHED_SIGNALING_CACHE_LIMIT {
            if let Some(evicted) = self.order.pop_front() {
                self.seen.remove(&evicted);
            }
        }
    }

    fn contains(&self, fingerprint: &str) -> bool {
        self.seen.contains(fingerprint)
    }
}

impl SessionFlowDiagnostics {
    fn new(session_id: String, device_id: String) -> Self {
        Self {
            session_id,
            device_id,
            offer_received: false,
            answer_sent: false,
            remote_answer_received: false,
            local_ice_candidates_published: 0,
            remote_ice_candidates_received: 0,
            last_local_candidate: None,
            last_remote_candidate: None,
            selected_candidate_pair: None,
            turn_relay_used: None,
            connection_state: "new".to_string(),
        }
    }
}

impl MqttRuntime {
    pub fn new(config: AppConfig, session_manager: Arc<SessionManager>) -> anyhow::Result<Self> {
        let geolocation_client = Client::builder()
            .timeout(Duration::from_secs(10))
            .build()
            .context("failed to create geolocation http client")?;

        let mut options = MqttOptions::new(
            config.mqtt_client_id.clone(),
            config.mqtt_host.clone(),
            config.mqtt_port,
        );

        let will_payload = serde_json::to_vec(&PresencePayload {
            device_id: config.device_id.clone(),
            status: "offline".to_string(),
            timestamp: None,
            session_id: None,
            reason: Some("mqtt_connection_lost".to_string()),
            agent_version: Some(env!("CARGO_PKG_VERSION").to_string()),
            ip_address: None,
            hostname: resolve_hostname(),
        })?;
        let will = LastWill::new(config.presence_topic(), will_payload, qos_from_u8(config.mqtt_qos), false);
        options.set_last_will(will);

        let keep_alive_secs = config.heartbeat_interval_seconds.max(30);
        options.set_keep_alive(Duration::from_secs(keep_alive_secs));

        if let (Some(username), Some(password)) =
            (config.mqtt_username.clone(), config.mqtt_password.clone())
        {
            options.set_credentials(username, password);
        }

        let (client, eventloop) = AsyncClient::new(options, MQTT_EVENT_QUEUE_CAPACITY);

        Ok(Self {
            client,
            eventloop,
            config,
            session_manager,
            peer: Arc::new(Mutex::new(None)),
            capture: Arc::new(Mutex::new(None)),
            input_controller: Arc::new(LinuxInputController::detect()),
            processed_commands: Arc::new(Mutex::new(ProcessedCommandCache::new())),
            published_signaling: Arc::new(Mutex::new(PublishedSignalingCache::new())),
            session_flow: Arc::new(Mutex::new(None)),
            last_ip_address: Arc::new(Mutex::new(None)),
            last_network_sample: Arc::new(Mutex::new(None)),
            geolocation_client,
            geolocation_cache: Arc::new(Mutex::new(None)),
        })
    }

    pub async fn run(mut self) -> anyhow::Result<()> {
        let commands_topic = self.commands_topic();
        let remote_session_topic = self.remote_session_topic();
        let remote_signaling_topic = self.remote_signaling_topic();
        let qos = self.qos();

        self.client
            .subscribe(commands_topic.clone(), qos)
            .await
            .context("failed to subscribe commands topic")?;

        self.client
            .subscribe(remote_session_topic.clone(), qos)
            .await
            .context("failed to subscribe remote-session topic")?;

        self.client
            .subscribe(remote_signaling_topic.clone(), qos)
            .await
            .context("failed to subscribe remote-signaling topic")?;

        info!(
            commands_topic = %commands_topic,
            remote_session_topic = %remote_session_topic,
            remote_signaling_topic = %remote_signaling_topic,
            qos = ?qos,
            "mqtt subscribed"
        );

        self.publish_presence_online().await;
        self.publish_inventory().await;
        let mut heartbeat_interval = tokio::time::interval(Duration::from_secs(self.config.heartbeat_interval_seconds));
        heartbeat_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        loop {
            tokio::select! {
                _ = heartbeat_interval.tick() => {
                    self.publish_heartbeat().await;
                }
                event = self.eventloop.poll() => {
                    match event {
                        Err(err) => {
                            // Network hiccups are expected; keep polling so rumqttc can reconnect.
                            warn!(error = %err, "mqtt poll failed; retrying");
                            tokio::time::sleep(Duration::from_millis(500)).await;
                            continue;
                        }
                        Ok(event) => match event {
                        Event::Incoming(Incoming::Publish(publish)) => {
                            let topic = publish.topic.clone();
                            let payload = String::from_utf8_lossy(&publish.payload).to_string();

                            info!(topic = %topic, payload = %payload, "mqtt message received");

                            if topic == commands_topic {
                                self.handle_command(&payload).await;
                            } else if topic == remote_session_topic {
                                self.handle_remote_session(&payload).await;
                            } else if topic == remote_signaling_topic {
                                self.handle_remote_signaling(&payload).await;
                            } else {
                                warn!(topic = %topic, "message received on unexpected topic");
                            }
                        }
                        Event::Incoming(other) => {
                            info!(incoming = ?other, "mqtt incoming event");
                        }
                        Event::Outgoing(other) => {
                            info!(outgoing = ?other, "mqtt outgoing event");
                        }
                    }
                    }
                }
            }
        }
    }

    fn qos(&self) -> QoS {
        match self.config.mqtt_qos {
            0 => QoS::AtMostOnce,
            2 => QoS::ExactlyOnce,
            _ => QoS::AtLeastOnce,
        }
    }

    fn remote_session_topic(&self) -> String {
        self.config.remote_session_topic()
    }

    fn commands_topic(&self) -> String {
        self.config.commands_topic()
    }

    fn remote_signaling_topic(&self) -> String {
        self.config.remote_signaling_topic()
    }

    fn now_rfc3339(&self) -> String {
        Utc::now().to_rfc3339()
    }

    async fn publish_presence_online(&self) {
        let payload = PresencePayload {
            device_id: self.config.device_id.clone(),
            status: "online".to_string(),
            timestamp: Some(self.now_rfc3339()),
            session_id: Some(self.config.mqtt_client_id.clone()),
            reason: None,
            agent_version: Some(env!("CARGO_PKG_VERSION").to_string()),
            ip_address: None,
            hostname: resolve_hostname(),
        };

        self.publish_json(self.config.presence_topic(), &payload, "presence_online")
            .await;
    }

    async fn publish_heartbeat(&self) {
        let ip_address = resolve_primary_ip_address();
        let ip_changed = {
            let mut last_ip = self.last_ip_address.lock().await;
            let changed = match (&*last_ip, &ip_address) {
                (Some(previous), Some(current)) => previous != current,
                (None, Some(_)) => false,
                (Some(_), None) => false,
                (None, None) => false,
            };

            if let Some(current) = ip_address.clone() {
                *last_ip = Some(current);
            }

            changed
        };

        let (network_recv_per_sec, network_sent_per_sec) = self.network_rates_per_second().await;
        let health = collect_heartbeat_health(network_recv_per_sec, network_sent_per_sec);

        let manual_lat = std::env::var("AGENT_LAT")
            .ok()
            .or_else(|| std::env::var("AGENT_LATITUDE").ok())
            .unwrap_or_default();
        let manual_long = std::env::var("AGENT_LONG")
            .ok()
            .or_else(|| std::env::var("AGENT_LONGITUDE").ok())
            .unwrap_or_default();

        let geo_coords = if manual_lat.trim().is_empty() || manual_long.trim().is_empty() {
            self.resolve_geolocation_from_wifi().await
        } else {
            None
        };

        let lat = if manual_lat.trim().is_empty() {
            geo_coords
                .as_ref()
                .map(|coords| coords.0.clone())
                .unwrap_or_default()
        } else {
            manual_lat
        };
        let long = if manual_long.trim().is_empty() {
            geo_coords
                .as_ref()
                .map(|coords| coords.1.clone())
                .unwrap_or_default()
        } else {
            manual_long
        };

        let payload = TelemetryPayload {
            device_id: self.config.device_id.clone(),
            metric_type: "heartbeat".to_string(),
            tenant_id: None,
            payload: serde_json::json!({
                "source": "agent linux RUST",
                "hostname": resolve_hostname().unwrap_or_default(),
                "ip_address": ip_address,
                "ip_changed": ip_changed,
                "lat": lat,
                "long": long,
                "health": {
                    "battery_status": health.battery_status,
                    "battery_percent": health.battery_percent,
                    "storage_free_gb": health.storage_free_gb,
                    "cpu_temp_celsius": health.cpu_temp_celsius,
                    "network_recv_per_sec": health.network_recv_per_sec,
                    "network_sent_per_sec": health.network_sent_per_sec,
                    "signal_dbm": health.signal_dbm,
                    "is_connected": health.is_connected,
                    "network_type": health.network_type,
                    "signal_strength_percent": health.signal_strength_percent,
                    "wifi_ssid": health.wifi_ssid,
                }
            }),
            received_at: None,
        };

        self.publish_json(self.config.telemetry_topic(), &payload, "telemetry_heartbeat")
            .await;
    }

    async fn publish_inventory(&self) {
        let hostname = resolve_hostname();
        let ip_address = resolve_primary_ip_address();
        let os_info = read_os_info();
        let cpu_model = read_cpu_model();
        let cpu_cores = std::thread::available_parallelism().ok().map(usize::from);
        let ram_total_mb = read_ram_total_mb();
        let (storage_total_gb, storage_free_gb) = read_root_storage_totals_gb();
        let default_iface = resolve_active_interface();
        let mac_address = default_iface
            .as_deref()
            .and_then(read_mac_address_for_interface)
            .or_else(read_first_physical_mac_address)
            .map(|mac| mac.to_ascii_uppercase());
        let last_boot_time = compute_last_boot_time_rfc3339();
        let manufacturer = read_manufacturer();
        let model = read_model().or_else(|| self.config.device_name.clone());
        let screens = read_screens_inventory();
        let cameras = read_cameras_inventory();
        let has_wifi = detect_has_wifi();
        let has_lan = detect_has_lan();
        let has_bluetooth = detect_has_bluetooth();
        let has_touchscreen = detect_has_touchscreen();
        let network_interfaces = read_network_interfaces_inventory();
        let health = collect_heartbeat_health(0, 0);

        let payload = InventoryPayload {
            device_id: self.config.device_id.clone(),
            timestamp: Some(self.now_rfc3339()),
            hostname,
            agent_version: Some(env!("CARGO_PKG_VERSION").to_string()),
            os_name: os_info.name,
            os_version: os_info.version,
            os_build: os_info.build,
            manufacturer,
            model,
            cpu_model,
            cpu_cores,
            ram_total_mb,
            storage_total_gb,
            storage_free_gb,
            mac_address,
            ip_address,
            last_boot_time,
            health: Some(serde_json::json!({
                "collected_at": self.now_rfc3339(),
                "battery": {
                    "present": health.battery_percent.is_some(),
                    "percentage": health.battery_percent,
                    "status": health.battery_status,
                    "estimated_runtime_minutes": serde_json::Value::Null,
                    "design_capacity_mwh": serde_json::Value::Null,
                    "full_charge_capacity_mwh": serde_json::Value::Null,
                    "health_percent": serde_json::Value::Null,
                },
                "temperature": {
                    "cpu_celsius": health.cpu_temp_celsius,
                    "gpu_celsius": serde_json::Value::Null,
                    "battery_celsius": serde_json::Value::Null,
                    "zones": serde_json::Value::Array(vec![]),
                },
                "network_interfaces": network_interfaces,
                "features": {
                    "has_camera": !cameras.is_empty(),
                    "has_bluetooth": has_bluetooth,
                    "has_lan": has_lan,
                    "has_touchscreen": has_touchscreen,
                    "has_wifi": has_wifi,
                    "cameras": cameras,
                    "screens": screens,
                }
            })),
        };

        self.publish_json(self.config.inventory_topic(), &payload, "inventory")
            .await;
    }

    async fn publish_command_ack(
        &self,
        command_id: &str,
        device_id: &str,
        status: &str,
        message: &str,
        payload: Option<serde_json::Value>,
    ) {
        let ack = CommandAckPayload {
            command_id: command_id.to_string(),
            device_id: device_id.to_string(),
            status: status.to_string(),
            message: message.to_string(),
            timestamp: self.now_rfc3339(),
            payload,
        };

        self.publish_json(self.config.command_acks_topic(), &ack, "command_ack")
            .await;
    }

    async fn publish_command_result(
        &self,
        command_id: &str,
        device_id: &str,
        status: &str,
        output: Option<String>,
        error: Option<String>,
        payload: Option<serde_json::Value>,
    ) {
        let result = CommandResultPayload {
            command_id: command_id.to_string(),
            device_id: device_id.to_string(),
            status: status.to_string(),
            output,
            error,
            timestamp: self.now_rfc3339(),
            payload,
        };

        self.publish_json(
            self.config.command_results_topic(),
            &result,
            "command_result",
        )
        .await;
    }

    async fn publish_json<T>(&self, topic: String, payload: &T, log_label: &str)
    where
        T: serde::Serialize,
    {
        Self::publish_json_with_client(self.client.clone(), self.qos(), topic, payload, log_label).await;
    }

    async fn publish_json_with_client<T>(
        client: AsyncClient,
        qos: QoS,
        topic: String,
        payload: &T,
        log_label: &str,
    ) where
        T: serde::Serialize,
    {
        match serde_json::to_vec(payload) {
            Ok(bytes) => {
                if let Err(err) = client.publish(topic.clone(), qos, false, bytes).await {
                    error!(
                        topic = %topic,
                        error = %err,
                        label = %log_label,
                        "failed to publish mqtt payload"
                    );
                    return;
                }

                info!(topic = %topic, label = %log_label, "published mqtt payload");
            }
            Err(err) => {
                error!(
                    error = %err,
                    label = %log_label,
                    "failed to serialize mqtt payload"
                );
            }
        }
    }

    async fn publish_session_status(
        &self,
        session_id: &str,
        device_id: &str,
        status: &str,
        message: &str,
    ) {
        let payload = SessionStatusPublishPayload {
            session_id: session_id.to_string(),
            device_id: device_id.to_string(),
            status: status.to_string(),
            message: message.to_string(),
            timestamp: self.now_rfc3339(),
        };

        self.publish_json(self.remote_session_topic(), &payload, "session_status")
            .await;
    }

    async fn publish_signaling_state(
        &self,
        session_id: &str,
        device_id: &str,
        signaling_state: &str,
    ) {
        let payload = SignalingStatePublishPayload {
            session_id: session_id.to_string(),
            device_id: device_id.to_string(),
            signaling_state: signaling_state.to_string(),
            timestamp: self.now_rfc3339(),
        };

        self.publish_json(self.remote_signaling_topic(), &payload, "signaling_state")
            .await;
    }

    async fn publish_connection_state(
        &self,
        session_id: &str,
        device_id: &str,
        connection_state: &str,
        turn_relay_used: Option<bool>,
    ) {
        let payload = ConnectionStatePublishPayload {
            session_id: session_id.to_string(),
            device_id: device_id.to_string(),
            connection_state: connection_state.to_string(),
            turn_relay_used,
            timestamp: self.now_rfc3339(),
        };

        self.publish_json(self.remote_signaling_topic(), &payload, "connection_state")
            .await;
    }

    pub async fn publish_failed(&self, session_id: &str, device_id: &str, message: &str) {
        self.log_session_flow_summary(message, session_id, device_id)
            .await;
        self.publish_connection_state(session_id, device_id, "failed", None)
            .await;

        self.publish_session_status(session_id, device_id, "failed", message)
            .await;
    }

    async fn fail_session_and_cleanup(&self, session_id: &str, device_id: &str, message: &str) {
        let existing_peer = {
            let mut guard = self.peer.lock().await;
            guard.take()
        };

        let existing_capture = {
            let mut guard = self.capture.lock().await;
            guard.take()
        };

        if let Some(peer) = existing_peer {
            if let Err(err) = peer.close().await {
                warn!(
                    session_id = %session_id,
                    device_id = %device_id,
                    error = %err,
                    "failed to close peer during failure cleanup"
                );
            }
        }

        if let Some(capture) = existing_capture {
            capture.stop().await;
        }

        if let Err(err) = self
            .session_manager
            .clear_active_session(session_id, device_id)
            .await
        {
            warn!(
                session_id = %session_id,
                device_id = %device_id,
                error = %err,
                "failed to clear active session during failure cleanup"
            );
        }

        self.publish_failed(session_id, device_id, message).await;
        self.clear_session_flow().await;
    }

    fn resolve_transport_type(payload: &RemoteSessionStartPayload) -> Option<String> {
        payload
            .transport_type
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(|value| value.to_ascii_lowercase())
            .or_else(|| {
                payload
                    .metadata
                    .as_ref()
                    .and_then(|metadata| metadata.get("transport_type"))
                    .and_then(|value| value.as_str())
                    .map(str::trim)
                    .filter(|value| !value.is_empty())
                    .map(|value| value.to_ascii_lowercase())
            })
    }

    async fn reset_session_flow(&self, session_id: String, device_id: String) {
        let mut guard = self.session_flow.lock().await;
        *guard = Some(SessionFlowDiagnostics::new(session_id, device_id));
    }

    async fn clear_session_flow(&self) {
        let mut guard = self.session_flow.lock().await;
        *guard = None;
    }

    async fn mark_offer_received(&self, session_id: &str, device_id: &str) {
        let mut guard = self.session_flow.lock().await;
        if let Some(flow) = guard.as_mut() {
            if flow.session_id == session_id && flow.device_id == device_id {
                flow.offer_received = true;
            }
        }
    }

    async fn mark_answer_sent(&self, session_id: &str, device_id: &str) {
        let mut guard = self.session_flow.lock().await;
        if let Some(flow) = guard.as_mut() {
            if flow.session_id == session_id && flow.device_id == device_id {
                flow.answer_sent = true;
            }
        }
    }

    async fn mark_remote_answer_received(&self, session_id: &str, device_id: &str) {
        let mut guard = self.session_flow.lock().await;
        if let Some(flow) = guard.as_mut() {
            if flow.session_id == session_id && flow.device_id == device_id {
                flow.remote_answer_received = true;
            }
        }
    }

    async fn note_remote_ice_candidate(&self, session_id: &str, device_id: &str, candidate: &str) {
        let mut guard = self.session_flow.lock().await;
        if let Some(flow) = guard.as_mut() {
            if flow.session_id == session_id && flow.device_id == device_id {
                flow.remote_ice_candidates_received += 1;
                flow.last_remote_candidate = Some(Self::candidate_summary(candidate));
            }
        }
    }

    async fn log_session_flow_summary(&self, reason: &str, session_id: &str, device_id: &str) {
        let snapshot = {
            let guard = self.session_flow.lock().await;
            guard.clone()
        };

        if let Some(flow) = snapshot {
            if flow.session_id == session_id && flow.device_id == device_id {
                warn!(
                    session_id = %flow.session_id,
                    device_id = %flow.device_id,
                    reason = %reason,
                    offer_received = flow.offer_received,
                    answer_sent = flow.answer_sent,
                    remote_answer_received = flow.remote_answer_received,
                    local_ice_candidates_published = flow.local_ice_candidates_published,
                    remote_ice_candidates_received = flow.remote_ice_candidates_received,
                    last_local_candidate = ?flow.last_local_candidate,
                    last_remote_candidate = ?flow.last_remote_candidate,
                    connection_state = %flow.connection_state,
                    "session flow summary"
                );
            }
        }
    }

    fn candidate_summary(candidate: &str) -> String {
        let parts = candidate.split_whitespace().collect::<Vec<_>>();
        let address = parts.get(4).copied().unwrap_or("?");
        let port = parts.get(5).copied().unwrap_or("?");
        let candidate_type = parts
            .windows(2)
            .find_map(|window| (window[0] == "typ").then_some(window[1]))
            .unwrap_or("?");
        let protocol = parts.get(2).copied().unwrap_or("?");
        format!("{candidate_type}/{protocol}/{address}:{port}")
    }

    async fn handle_remote_session(&self, raw: &str) {
        let value = match serde_json::from_str::<Value>(raw) {
            Ok(value) => value,
            Err(err) => {
                warn!(error = %err, payload = %raw, "failed to parse remote-session payload as json");
                return;
            }
        };

        let action = value.get("action").and_then(Value::as_str);
        let status = value.get("status").and_then(Value::as_str);
        let session_id = value.get("session_id").and_then(Value::as_str).unwrap_or("-");
        let device_id = value.get("device_id").and_then(Value::as_str).unwrap_or("-");

        if action.is_none() {
            info!(
                session_id = %session_id,
                device_id = %device_id,
                status = ?status,
                "ignoring remote-session status payload without actionable command"
            );
            return;
        }

        match action {
            Some("start") => {
                if let Ok(payload) = serde_json::from_str::<RemoteSessionStartPayload>(raw) {
                    self.handle_start_session(payload).await;
                    return;
                }
            }
            Some("terminate") => {
                if let Ok(payload) = serde_json::from_str::<RemoteSessionTerminatePayload>(raw) {
                    self.handle_terminate_session(payload).await;
                    return;
                }
            }
            _ => {}
        }

        warn!(
            session_id = %session_id,
            device_id = %device_id,
            action = ?action,
            status = ?status,
            "failed to parse actionable remote-session payload as start or terminate"
        );
    }

    async fn handle_command(&self, raw: &str) {
        let payload = match serde_json::from_str::<CommandPayload>(raw) {
            Ok(payload) => payload,
            Err(err) => {
                error!(error = %err, "failed to parse command payload");
                return;
            }
        };

        if payload.device_id != self.config.device_id {
            warn!(
                command_id = %payload.command_id,
                payload_device_id = %payload.device_id,
                expected_device_id = %self.config.device_id,
                "ignoring command for different device"
            );
            return;
        }

        if payload.command_id.trim().is_empty() {
            warn!("ignoring command with empty command_id");
            return;
        }

        let action = payload
            .payload
            .get("action")
            .and_then(|value| value.as_str())
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(ToOwned::to_owned);

        let Some(action) = action else {
            self.publish_command_ack(
                &payload.command_id,
                &payload.device_id,
                "rejected",
                "payload.action is required",
                Some(serde_json::json!({
                    "type": payload.command_type,
                    "issued_at": payload.issued_at,
                })),
            )
            .await;
            return;
        };

        let is_new_command = {
            let mut cache = self.processed_commands.lock().await;
            cache.remember(&payload.command_id)
        };

        if !is_new_command {
            info!(
                command_id = %payload.command_id,
                command_type = %payload.command_type,
                action = %action,
                "ignoring duplicate command"
            );
            return;
        }

        info!(
            command_id = %payload.command_id,
            device_id = %payload.device_id,
            command_type = %payload.command_type,
            action = %action,
            issued_at = ?payload.issued_at,
            "received device command"
        );

        self.publish_command_ack(
            &payload.command_id,
            &payload.device_id,
            "received",
            "command received",
            Some(serde_json::json!({
                "type": payload.command_type,
                "action": action,
            })),
        )
        .await;

        self.execute_command(payload, action).await;
    }

    async fn execute_command(&self, payload: CommandPayload, action: String) {
        self.publish_command_ack(
            &payload.command_id,
            &payload.device_id,
            "accepted",
            "command accepted",
            Some(serde_json::json!({
                "type": payload.command_type,
                "action": action,
            })),
        )
        .await;

        match (payload.command_type.as_str(), action.as_str()) {
            ("agent", "ping") => {
                self.publish_command_result(
                    &payload.command_id,
                    &payload.device_id,
                    "succeeded",
                    Some("pong".to_string()),
                    None,
                    Some(serde_json::json!({
                        "agent_version": env!("CARGO_PKG_VERSION"),
                        "device_id": payload.device_id,
                    })),
                )
                .await;
            }
            ("agent", "inventory") => {
                let snapshot = serde_json::json!({
                    "hostname": resolve_hostname(),
                    "agent_version": env!("CARGO_PKG_VERSION"),
                    "os": std::env::consts::OS,
                    "arch": std::env::consts::ARCH,
                    "cpu_cores": std::thread::available_parallelism().ok().map(usize::from),
                    "device_name": self.config.device_name,
                    "tenant_id": self.config.tenant_id,
                });

                self.publish_inventory().await;
                self.publish_command_result(
                    &payload.command_id,
                    &payload.device_id,
                    "succeeded",
                    Some("inventory snapshot published".to_string()),
                    None,
                    Some(snapshot),
                )
                .await;
            }
            ("power", "lock") => {
                match self.execute_power_lock().await {
                    Ok(command_used) => {
                        self.publish_command_result(
                            &payload.command_id,
                            &payload.device_id,
                            "succeeded",
                            Some("workstation lock requested".to_string()),
                            None,
                            Some(serde_json::json!({
                                "command_used": command_used,
                            })),
                        )
                        .await;
                    }
                    Err(err) => {
                        self.publish_command_result(
                            &payload.command_id,
                            &payload.device_id,
                            "failed",
                            None,
                            Some(err.to_string()),
                            Some(serde_json::json!({
                                "supported_methods": [
                                    ["loginctl", "lock-session"],
                                    ["xdg-screensaver", "lock"],
                                    ["dm-tool", "lock"],
                                    ["gnome-screensaver-command", "--lock"]
                                ]
                            })),
                        )
                        .await;
                    }
                }
            }
            ("power", "shutdown") => {
                let delay_seconds = extract_delay_seconds(&payload.payload);

                match self.execute_power_state("shutdown", delay_seconds).await {
                    Ok(command_used) => {
                        self.publish_command_result(
                            &payload.command_id,
                            &payload.device_id,
                            "succeeded",
                            Some("shutdown scheduled".to_string()),
                            None,
                            Some(serde_json::json!({
                                "command_used": command_used,
                                "delaySeconds": delay_seconds,
                            })),
                        )
                        .await;
                    }
                    Err(err) => {
                        self.publish_command_result(
                            &payload.command_id,
                            &payload.device_id,
                            "failed",
                            None,
                            Some(err.to_string()),
                            Some(serde_json::json!({
                                "delaySeconds": delay_seconds,
                                "supported_methods": [
                                    ["shutdown", "-h", "now|+minutes"],
                                    ["systemctl", "poweroff", "--no-wall"]
                                ]
                            })),
                        )
                        .await;
                    }
                }
            }
            ("power", "reboot") => {
                let delay_seconds = extract_delay_seconds(&payload.payload);

                match self.execute_power_state("reboot", delay_seconds).await {
                    Ok(command_used) => {
                        self.publish_command_result(
                            &payload.command_id,
                            &payload.device_id,
                            "succeeded",
                            Some("reboot scheduled".to_string()),
                            None,
                            Some(serde_json::json!({
                                "command_used": command_used,
                                "delaySeconds": delay_seconds,
                            })),
                        )
                        .await;
                    }
                    Err(err) => {
                        self.publish_command_result(
                            &payload.command_id,
                            &payload.device_id,
                            "failed",
                            None,
                            Some(err.to_string()),
                            Some(serde_json::json!({
                                "delaySeconds": delay_seconds,
                                "supported_methods": [
                                    ["shutdown", "-r", "now|+minutes"],
                                    ["systemctl", "reboot", "--no-wall"]
                                ]
                            })),
                        )
                        .await;
                    }
                }
            }
            _ => {
                let error_message = format!(
                    "unsupported command type/action: {}/{}",
                    payload.command_type, action
                );

                warn!(
                    command_id = %payload.command_id,
                    command_type = %payload.command_type,
                    action = %action,
                    "unsupported device command"
                );

                self.publish_command_result(
                    &payload.command_id,
                    &payload.device_id,
                    "failed",
                    None,
                    Some(error_message),
                    Some(serde_json::json!({
                        "supported_commands": [
                            {"type": "agent", "action": "ping"},
                            {"type": "agent", "action": "inventory"},
                            {"type": "power", "action": "lock"},
                            {"type": "power", "action": "shutdown"},
                            {"type": "power", "action": "reboot"}
                        ]
                    })),
                )
                .await;
            }
        }
    }

    async fn execute_power_lock(&self) -> anyhow::Result<String> {
        // 1. DBus logind LockSessions — works without DISPLAY or root on any systemd distro.
        if is_command_available("busctl") {
            match run_system_command(&[
                "busctl".to_string(),
                "call".to_string(),
                "--system".to_string(),
                "org.freedesktop.login1".to_string(),
                "/org/freedesktop/login1".to_string(),
                "org.freedesktop.login1.Manager".to_string(),
                "LockSessions".to_string(),
            ])
            .await
            {
                Ok(()) => return Ok("busctl LockSessions".to_string()),
                Err(err) => warn!(error = %err, "busctl LockSessions failed"),
            }
        }

        if is_command_available("dbus-send") {
            match run_system_command(&[
                "dbus-send".to_string(),
                "--system".to_string(),
                "--print-reply".to_string(),
                "--dest=org.freedesktop.login1".to_string(),
                "/org/freedesktop/login1".to_string(),
                "org.freedesktop.login1.Manager.LockSessions".to_string(),
            ])
            .await
            {
                Ok(()) => return Ok("dbus-send LockSessions".to_string()),
                Err(err) => warn!(error = %err, "dbus-send LockSessions failed"),
            }
        }

        // 2. loginctl lock-sessions (no session-id needed, locks all sessions).
        if is_command_available("loginctl") {
            match run_system_command(&["loginctl".to_string(), "lock-sessions".to_string()])
                .await
            {
                Ok(()) => return Ok("loginctl lock-sessions".to_string()),
                Err(err) => warn!(error = %err, "loginctl lock-sessions failed"),
            }
        }

        // 3. Session-scoped loginctl lock-session (needs XDG_SESSION_ID in env).
        let session_id = std::env::var("XDG_SESSION_ID")
            .ok()
            .filter(|v| !v.trim().is_empty());

        let mut candidates: Vec<(String, Vec<String>)> = Vec::new();
        if let Some(sid) = session_id {
            candidates.push((
                "loginctl lock-session".to_string(),
                vec!["loginctl".to_string(), "lock-session".to_string(), sid],
            ));
        }

        // 4. Desktop screensaver commands (need DISPLAY / session DBus).
        for (label, args) in [
            ("xdg-screensaver lock", vec!["xdg-screensaver", "lock"]),
            ("dm-tool lock", vec!["dm-tool", "lock"]),
            ("gnome-screensaver-command --lock", vec!["gnome-screensaver-command", "--lock"]),
        ] {
            candidates.push((label.to_string(), args.iter().map(|s| s.to_string()).collect()));
        }

        execute_first_available_command(candidates).await
    }

    async fn execute_power_state(
        &self,
        action: &str,
        delay_seconds: u64,
    ) -> anyhow::Result<String> {
        let logind_method = if action == "shutdown" { "PowerOff" } else { "Reboot" };

        // 1. DBus org.freedesktop.login1 — works from user session without sudo.
        if delay_seconds == 0 {
            if is_command_available("busctl") {
                match run_system_command(&[
                    "busctl".to_string(),
                    "call".to_string(),
                    "--system".to_string(),
                    "org.freedesktop.login1".to_string(),
                    "/org/freedesktop/login1".to_string(),
                    "org.freedesktop.login1.Manager".to_string(),
                    logind_method.to_string(),
                    "b".to_string(),
                    "true".to_string(),
                ])
                .await
                {
                    Ok(()) => return Ok(format!("busctl {logind_method}")),
                    Err(err) => warn!(error = %err, method = logind_method, "busctl logind failed"),
                }
            }

            if is_command_available("dbus-send") {
                match run_system_command(&[
                    "dbus-send".to_string(),
                    "--system".to_string(),
                    "--print-reply".to_string(),
                    "--dest=org.freedesktop.login1".to_string(),
                    "/org/freedesktop/login1".to_string(),
                    format!("org.freedesktop.login1.Manager.{logind_method}"),
                    "boolean:true".to_string(),
                ])
                .await
                {
                    Ok(()) => return Ok(format!("dbus-send {logind_method}")),
                    Err(err) => warn!(error = %err, method = logind_method, "dbus-send logind failed"),
                }
            }
        }

        // 2. systemctl reboot/poweroff (usually allowed for seat users via polkit).
        if delay_seconds == 0 && is_command_available("systemctl") {
            let verb = if action == "shutdown" { "poweroff" } else { "reboot" };
            match run_system_command(&[
                "systemctl".to_string(),
                verb.to_string(),
                "--no-wall".to_string(),
            ])
            .await
            {
                Ok(()) => return Ok(format!("systemctl {verb} --no-wall")),
                Err(err) => warn!(error = %err, "systemctl {verb} failed"),
            }
        }

        // 3. shutdown (needs root capability or setuid bit, fallback for older distros).
        if is_command_available("shutdown") {
            let delay_arg = if delay_seconds == 0 {
                "now".to_string()
            } else {
                format!("+{}", delay_seconds.div_ceil(60))
            };
            let flag = if action == "shutdown" { "-h" } else { "-r" };
            match run_system_command(&[
                "shutdown".to_string(),
                flag.to_string(),
                delay_arg.clone(),
            ])
            .await
            {
                Ok(()) => return Ok(format!("shutdown {flag} {delay_arg}")),
                Err(err) => warn!(error = %err, "shutdown {flag} {delay_arg} failed"),
            }
        }

        anyhow::bail!(
            "all supported power-state methods failed for action={action}; \
             ensure polkit or logind allows the user to {action}"
        )
    }

    async fn handle_start_session(&self, payload: RemoteSessionStartPayload) {
        let requested_transport = Self::resolve_transport_type(&payload);
        if let Some(transport) = requested_transport.as_deref() {
            if transport != "webrtc" {
                warn!(
                    session_id = %payload.session_id,
                    device_id = %payload.device_id,
                    transport_type = %transport,
                    "rejecting non-webrtc start request"
                );

                self.publish_session_status(
                    &payload.session_id,
                    &payload.device_id,
                    "rejected",
                    &format!(
                        "unsupported transport_type={transport}; agent-linux supports webrtc only"
                    ),
                )
                .await;
                return;
            }
        }

        // Recover from stale session state: if an older session is still marked active,
        // clean it up first so the new remote-desktop request can proceed.
        if let Some(active) = self.session_manager.active_session().await {
            if active.session_id != payload.session_id {
                warn!(
                    old_session_id = %active.session_id,
                    new_session_id = %payload.session_id,
                    "replacing stale active session with newer start request"
                );

                let existing_peer = {
                    let mut guard = self.peer.lock().await;
                    guard.take()
                };

                let existing_capture = {
                    let mut guard = self.capture.lock().await;
                    guard.take()
                };

                if let Some(peer) = existing_peer {
                    if let Err(err) = peer.close().await {
                        warn!(
                            session_id = %active.session_id,
                            device_id = %active.device_id,
                            error = %err,
                            "failed to close stale peer connection"
                        );
                    }
                }

                if let Some(capture) = existing_capture {
                    capture.stop().await;
                }

                if let Err(err) = self
                    .session_manager
                    .clear_active_session(&active.session_id, &active.device_id)
                    .await
                {
                    warn!(
                        session_id = %active.session_id,
                        device_id = %active.device_id,
                        error = %err,
                        "failed to clear stale active session"
                    );
                }

                self.publish_connection_state(
                    &active.session_id,
                    &active.device_id,
                    "closed",
                    None,
                )
                .await;

                self.publish_signaling_state(
                    &active.session_id,
                    &active.device_id,
                    "closed",
                )
                .await;

                self.publish_session_status(
                    &active.session_id,
                    &active.device_id,
                    "terminated",
                    "terminated by agent: replaced by newer session request",
                )
                .await;

                self.clear_session_flow().await;
            }
        }

        match self.session_manager.start_session(&payload).await {
            Ok(_) => {
                self.reset_session_flow(payload.session_id.clone(), payload.device_id.clone())
                    .await;

                info!(
                    session_id = %payload.session_id,
                    device_id = %payload.device_id,
                    operator_id = %payload.operator_id,
                    "session accepted locally"
                );

                if let Some(ice_servers) = payload.ice_servers.as_ref() {
                    for (index, server) in ice_servers.iter().enumerate() {
                        info!(
                            session_id = %payload.session_id,
                            device_id = %payload.device_id,
                            server_index = index,
                            urls = ?server.urls,
                            username = ?server.username,
                            credential = ?server.credential,
                            "received turn/stun credentials from backend"
                        );
                    }
                } else {
                    warn!(
                        session_id = %payload.session_id,
                        device_id = %payload.device_id,
                        "start session payload does not contain ice_servers"
                    );
                }

                let ice_session_id = payload.session_id.clone();
                let ice_device_id = payload.device_id.clone();
                let connection_session_id = payload.session_id.clone();
                let connection_device_id = payload.device_id.clone();
                let pair_session_id = payload.session_id.clone();
                let pair_device_id = payload.device_id.clone();
                let datachannel_session_id = payload.session_id.clone();
                let datachannel_device_id = payload.device_id.clone();
                let remote_signaling_topic = self.remote_signaling_topic();
                let connection_state_topic = self.remote_signaling_topic();
                let pair_connection_state_topic = self.remote_signaling_topic();
                let qos = self.qos();
                let ice_client = self.client.clone();
                let connection_client = self.client.clone();
                let pair_client = self.client.clone();
                let capture_state = Arc::clone(&self.capture);
                let input_controller = Arc::clone(&self.input_controller);
                let published_signaling = Arc::clone(&self.published_signaling);
                let ice_flow = Arc::clone(&self.session_flow);
                let connection_flow = Arc::clone(&self.session_flow);
                let pair_flow = Arc::clone(&self.session_flow);

                let peer = match PeerManager::new_with_callbacks(
                    payload.ice_servers.clone(),
                    PeerCallbacks {
                        on_ice_candidate: Some(Arc::new(move |candidate: RTCIceCandidateInit| {
                            let client = ice_client.clone();
                            let topic = remote_signaling_topic.clone();
                            let session_id = ice_session_id.clone();
                            let device_id = ice_device_id.clone();
                            let published_signaling = Arc::clone(&published_signaling);
                            let ice_flow = Arc::clone(&ice_flow);

                            Box::pin(async move {
                                let candidate_summary = candidate.candidate.clone();
                                let payload = serde_json::json!({
                                    "session_id": session_id.clone(),
                                    "device_id": device_id.clone(),
                                    "signal_type": "ice_candidate",
                                    "type": "ice_candidate",
                                    "origin": "agent",
                                    "candidate": {
                                        "candidate": candidate.candidate,
                                        "sdp_mid": candidate.sdp_mid,
                                        "sdp_mline_index": candidate.sdp_mline_index,
                                    },
                                    "timestamp": Utc::now().to_rfc3339(),
                                });
                                let wrapped_payload = serde_json::json!({
                                    "event": "remote_signaling.ice_candidate",
                                    "data": {
                                        "session_id": session_id.clone(),
                                        "device_id": device_id.clone(),
                                        "signal_type": "ice_candidate",
                                        "type": "ice_candidate",
                                        "origin": "agent",
                                        "candidate": payload.get("candidate").cloned(),
                                        "timestamp": payload.get("timestamp").cloned(),
                                    }
                                });
                                let fingerprint = signaling_fingerprint_from_value(&payload);
                                {
                                    let mut cache = published_signaling.lock().await;
                                    cache.remember(fingerprint);
                                }
                                {
                                    let mut guard = ice_flow.lock().await;
                                    if let Some(flow) = guard.as_mut() {
                                        if flow.session_id == session_id && flow.device_id == device_id {
                                            flow.local_ice_candidates_published += 1;
                                            flow.last_local_candidate =
                                                Some(MqttRuntime::candidate_summary(&candidate_summary));
                                        }
                                    }
                                }

                                MqttRuntime::publish_json_with_client(
                                    client.clone(),
                                    qos,
                                    topic.clone(),
                                    &payload,
                                    "ice_candidate_outbound",
                                )
                                .await;

                                MqttRuntime::publish_json_with_client(
                                    client,
                                    qos,
                                    topic,
                                    &wrapped_payload,
                                    "ice_candidate_outbound_wrapped",
                                )
                                .await;
                            })
                        })),
                        on_connection_state_change: Some(Arc::new(move |state: RTCPeerConnectionState| {
                            let client = connection_client.clone();
                            let topic = connection_state_topic.clone();
                            let session_id = connection_session_id.clone();
                            let device_id = connection_device_id.clone();
                            let connection_flow = Arc::clone(&connection_flow);

                            Box::pin(async move {
                                let connection_state =
                                    MqttRuntime::map_peer_connection_state(state);

                                if connection_state.is_empty() {
                                    return;
                                }

                                {
                                    let mut guard = connection_flow.lock().await;
                                    if let Some(flow) = guard.as_mut() {
                                        if flow.session_id == session_id && flow.device_id == device_id {
                                            flow.connection_state = connection_state.to_string();
                                        }
                                    }
                                }

                                let turn_relay_used = {
                                    let guard = connection_flow.lock().await;
                                    guard.as_ref().and_then(|flow| {
                                        if flow.session_id == session_id && flow.device_id == device_id {
                                            flow.turn_relay_used
                                        } else {
                                            None
                                        }
                                    })
                                };

                                let payload = ConnectionStatePublishPayload {
                                    session_id: session_id.clone(),
                                    device_id: device_id.clone(),
                                    connection_state: connection_state.to_string(),
                                    turn_relay_used,
                                    timestamp: Utc::now().to_rfc3339(),
                                };

                                if connection_state == "failed" {
                                    let snapshot = {
                                        let guard = connection_flow.lock().await;
                                        guard.clone()
                                    };

                                    if let Some(flow) = snapshot {
                                        if flow.session_id == session_id && flow.device_id == device_id {
                                            warn!(
                                                session_id = %flow.session_id,
                                                device_id = %flow.device_id,
                                                reason = "peer_connection_state_failed",
                                                offer_received = flow.offer_received,
                                                answer_sent = flow.answer_sent,
                                                remote_answer_received = flow.remote_answer_received,
                                                local_ice_candidates_published = flow.local_ice_candidates_published,
                                                remote_ice_candidates_received = flow.remote_ice_candidates_received,
                                                last_local_candidate = ?flow.last_local_candidate,
                                                last_remote_candidate = ?flow.last_remote_candidate,
                                                connection_state = %flow.connection_state,
                                                "session flow summary"
                                            );
                                        }
                                    }
                                }

                                MqttRuntime::publish_json_with_client(
                                    client,
                                    qos,
                                    topic,
                                    &payload,
                                    "connection_state_callback",
                                )
                                .await;
                            })
                        })),
                        on_selected_candidate_pair_change: Some(Arc::new(move |pair| {
                            let client = pair_client.clone();
                            let topic = pair_connection_state_topic.clone();
                            let session_id = pair_session_id.clone();
                            let device_id = pair_device_id.clone();
                            let pair_flow = Arc::clone(&pair_flow);

                            Box::pin(async move {
                                let pair_summary = pair.to_string();
                                let turn_relay_used = pair_summary.contains(" relay ");

                                {
                                    let mut guard = pair_flow.lock().await;
                                    if let Some(flow) = guard.as_mut() {
                                        if flow.session_id == session_id && flow.device_id == device_id {
                                            flow.selected_candidate_pair = Some(pair_summary.clone());
                                            flow.turn_relay_used = Some(turn_relay_used);
                                        }
                                    }
                                }

                                info!(
                                    session_id = %session_id,
                                    device_id = %device_id,
                                    selected_candidate_pair = %pair_summary,
                                    turn_relay_used,
                                    "selected ICE candidate pair changed"
                                );

                                let payload = ConnectionStatePublishPayload {
                                    session_id,
                                    device_id,
                                    connection_state: "connected".to_string(),
                                    turn_relay_used: Some(turn_relay_used),
                                    timestamp: Utc::now().to_rfc3339(),
                                };

                                MqttRuntime::publish_json_with_client(
                                    client,
                                    qos,
                                    topic,
                                    &payload,
                                    "selected_candidate_pair_connection_state",
                                )
                                .await;
                            })
                        })),
                        on_data_channel: Some(Arc::new(move |data_channel: Arc<RTCDataChannel>| {
                            let session_id = datachannel_session_id.clone();
                            let device_id = datachannel_device_id.clone();
                            let capture_state = Arc::clone(&capture_state);
                            let input_controller = Arc::clone(&input_controller);

                            Box::pin(async move {
                                MqttRuntime::register_control_data_channel(
                                    data_channel,
                                    session_id,
                                    device_id,
                                    capture_state,
                                    input_controller,
                                );
                            })
                        })),
                    },
                )
                .await
                {
                    Ok(peer) => peer,
                    Err(err) => {
                        error!(
                            session_id = %payload.session_id,
                            device_id = %payload.device_id,
                            error = %err,
                            "failed to initialize peer manager"
                        );

                        self.fail_session_and_cleanup(
                            &payload.session_id,
                            &payload.device_id,
                            "failed to init webrtc peer",
                        )
                            .await;
                        return;
                    }
                };

                let capture = match ScreenCaptureHandle::new(&payload.session_id).await {
                    Ok(capture) => capture,
                    Err(err) => {
                        error!(
                            session_id = %payload.session_id,
                            device_id = %payload.device_id,
                            error = %err,
                            "failed to initialize screen capture"
                        );

                        if let Err(close_err) = peer.close().await {
                            warn!(
                                session_id = %payload.session_id,
                                device_id = %payload.device_id,
                                error = %close_err,
                                "failed to close peer after capture initialization failure"
                            );
                        }

                        self.fail_session_and_cleanup(
                            &payload.session_id,
                            &payload.device_id,
                            "failed to init screen capture",
                        )
                        .await;
                        return;
                    }
                };

                let (capture_width, capture_height) = capture.resolution();
                let capture_backend = capture.backend_name();

                if let Err(err) = peer.attach_video_track(capture.track()).await {
                    error!(
                        session_id = %payload.session_id,
                        device_id = %payload.device_id,
                        error = %err,
                        "failed to attach screen capture track"
                    );

                    capture.stop().await;

                    if let Err(close_err) = peer.close().await {
                        warn!(
                            session_id = %payload.session_id,
                            device_id = %payload.device_id,
                            error = %close_err,
                            "failed to close peer after track attach failure"
                        );
                    }

                    self.fail_session_and_cleanup(
                        &payload.session_id,
                        &payload.device_id,
                        "failed to attach screen capture track",
                    )
                    .await;
                    return;
                }

                {
                    let mut guard = self.peer.lock().await;
                    *guard = Some(peer);
                }

                {
                    let mut guard = self.capture.lock().await;
                    *guard = Some(capture);
                }

                info!(
                    session_id = %payload.session_id,
                    device_id = %payload.device_id,
                    width = capture_width,
                    height = capture_height,
                    backend = capture_backend,
                    "screen capture track attached"
                );

                self.publish_session_status(
                    &payload.session_id,
                    &payload.device_id,
                    "accepted",
                    "session accepted",
                )
                    .await;

                self.publish_connection_state(
                    &payload.session_id,
                    &payload.device_id,
                    "checking",
                    None,
                )
                    .await;

                // TODO:
                // - replace placeholder capture backend dengan capture Linux real
            }
            Err(err) => {
                warn!(
                    session_id = %payload.session_id,
                    device_id = %payload.device_id,
                    error = %err,
                    "failed to start session"
                );

                self.publish_session_status(
                    &payload.session_id,
                    &payload.device_id,
                    "rejected",
                    &format!("session rejected: {err}"),
                )
                    .await;
            }
        }
    }

    async fn handle_terminate_session(&self, payload: RemoteSessionTerminatePayload) {
        match self.session_manager.terminate_session(&payload).await {
            Ok(_) => {
                self.log_session_flow_summary(
                    "terminate_session_command",
                    &payload.session_id,
                    &payload.device_id,
                )
                .await;

                info!(
                    session_id = %payload.session_id,
                    device_id = %payload.device_id,
                    reason = ?payload.reason,
                    "session terminated locally"
                );

                let existing_peer = {
                    let mut guard = self.peer.lock().await;
                    guard.take()
                };

                let existing_capture = {
                    let mut guard = self.capture.lock().await;
                    guard.take()
                };

                if let Some(peer) = existing_peer {
                    if let Err(err) = peer.close().await {
                        warn!(
                            session_id = %payload.session_id,
                            device_id = %payload.device_id,
                            error = %err,
                            "failed to close peer connection during terminate"
                        );
                    }
                }

                if let Some(capture) = existing_capture {
                    capture.stop().await;
                }

                self.publish_connection_state(
                    &payload.session_id,
                    &payload.device_id,
                    "closed",
                    None,
                )
                    .await;

                self.publish_signaling_state(
                    &payload.session_id,
                    &payload.device_id,
                    "closed",
                )
                    .await;

                self.publish_session_status(
                    &payload.session_id,
                    &payload.device_id,
                    "terminated",
                    payload.reason.as_deref().unwrap_or("terminated by backend"),
                )
                    .await;

                self.clear_session_flow().await;

                // TODO:
                // cleanup datachannel control secara eksplisit bila nanti state-nya disimpan
            }
            Err(err) => {
                warn!(
                    session_id = %payload.session_id,
                    device_id = %payload.device_id,
                    error = %err,
                    "failed to terminate session"
                );
            }
        }
    }

    async fn handle_remote_signaling(&self, raw: &str) {
        match Self::parse_signaling_payload(raw) {
            Ok(payload) => {
                if payload.device_id != self.config.device_id {
                    warn!(
                        expected_device_id = %self.config.device_id,
                        incoming_device_id = %payload.device_id,
                        session_id = %payload.session_id,
                        signal_type = %payload.signal_type,
                        "ignoring signaling payload for different device"
                    );
                    return;
                }

                if let Some(active) = self.session_manager.active_session().await {
                    if active.session_id != payload.session_id {
                        warn!(
                            active_session_id = %active.session_id,
                            incoming_session_id = %payload.session_id,
                            "ignoring signaling for non-active session"
                        );
                        return;
                    }

                    if active.device_id != payload.device_id {
                        warn!(
                            active_device_id = %active.device_id,
                            incoming_device_id = %payload.device_id,
                            "ignoring signaling for non-active device"
                        );
                        return;
                    }
                } else {
                    warn!(
                        session_id = %payload.session_id,
                        "ignoring signaling because no active session exists"
                    );
                    return;
                }

                if payload.origin.as_deref() == Some("agent") {
                    info!(
                        session_id = %payload.session_id,
                        device_id = %payload.device_id,
                        signal_type = %payload.signal_type,
                        "ignoring self-published signaling payload from agent"
                    );
                    return;
                }

                let fingerprint = signaling_fingerprint(&payload);
                {
                    let cache = self.published_signaling.lock().await;
                    if cache.contains(&fingerprint) {
                        info!(
                            session_id = %payload.session_id,
                            device_id = %payload.device_id,
                            signal_type = %payload.signal_type,
                            "ignoring echoed self-published signaling payload"
                        );
                        return;
                    }
                }

                match payload.signal_type.as_str() {
                    "offer" => {
                        self.mark_offer_received(&payload.session_id, &payload.device_id)
                            .await;

                        info!(
                            session_id = %payload.session_id,
                            device_id = %payload.device_id,
                            origin = ?payload.origin,
                            has_sdp = payload.sdp.is_some(),
                            "received signaling offer"
                        );

                        self.publish_signaling_state(
                            &payload.session_id,
                            &payload.device_id,
                            "offer_received",
                        )
                            .await;

                        let guard = self.peer.lock().await;

                        let Some(peer) = guard.as_ref() else {
                            self.fail_session_and_cleanup(
                                &payload.session_id,
                                &payload.device_id,
                                "peer not initialized",
                            )
                                .await;
                            return;
                        };

                        let Some(sdp) = payload.sdp.clone() else {
                            self.fail_session_and_cleanup(
                                &payload.session_id,
                                &payload.device_id,
                                "offer sdp is missing",
                            )
                                .await;
                            return;
                        };

                        if let Err(err) = peer.set_remote_offer(sdp).await {
                            error!(
                                session_id = %payload.session_id,
                                device_id = %payload.device_id,
                                error = %err,
                                "failed to set remote offer"
                            );

                            self.fail_session_and_cleanup(
                                &payload.session_id,
                                &payload.device_id,
                                "set remote offer failed",
                            )
                                .await;
                            return;
                        }

                        let answer = match peer.create_answer().await {
                            Ok(answer) => answer,
                            Err(err) => {
                                error!(
                                    session_id = %payload.session_id,
                                    device_id = %payload.device_id,
                                    error = %err,
                                    "failed to create answer"
                                );

                                self.fail_session_and_cleanup(
                                    &payload.session_id,
                                    &payload.device_id,
                                    "create answer failed",
                                )
                                    .await;
                                return;
                            }
                        };

                        let answer_payload = serde_json::json!({
                            "session_id": payload.session_id,
                            "device_id": payload.device_id,
                            "signal_type": "answer",
                            "type": "answer",
                            "origin": "agent",
                            "sdp": answer.sdp,
                            "timestamp": self.now_rfc3339()
                        });
                        let wrapped_answer_payload = serde_json::json!({
                            "event": "remote_signaling.answer",
                            "data": {
                                "session_id": answer_payload.get("session_id").cloned(),
                                "device_id": answer_payload.get("device_id").cloned(),
                                "signal_type": "answer",
                                "type": "answer",
                                "origin": "agent",
                                "sdp": answer_payload.get("sdp").cloned(),
                                "candidate": Value::Null,
                                "timestamp": answer_payload.get("timestamp").cloned(),
                            }
                        });
                        let answer_fingerprint = signaling_fingerprint_from_value(&answer_payload);
                        {
                            let mut cache = self.published_signaling.lock().await;
                            cache.remember(answer_fingerprint);
                        }

                        info!(
                            session_id = %payload.session_id,
                            device_id = %payload.device_id,
                            answer_sdp_len = answer.sdp.len(),
                            "publishing signaling answer; waiting for backend/fe to apply remote description"
                        );

                        self.publish_json(
                            self.remote_signaling_topic(),
                            &answer_payload,
                            "answer",
                        )
                            .await;

                        self.publish_json(
                            self.remote_signaling_topic(),
                            &wrapped_answer_payload,
                            "answer_wrapped",
                        )
                            .await;

                        self.publish_signaling_state(
                            &payload.session_id,
                            &payload.device_id,
                            "answer_sent",
                        )
                            .await;
                        self.mark_answer_sent(&payload.session_id, &payload.device_id)
                            .await;
                    }
                    "answer" => {
                        self.mark_remote_answer_received(&payload.session_id, &payload.device_id)
                            .await;

                        info!(
                            session_id = %payload.session_id,
                            device_id = %payload.device_id,
                            origin = ?payload.origin,
                            has_sdp = payload.sdp.is_some(),
                            "received signaling answer"
                        );

                        self.publish_signaling_state(
                            &payload.session_id,
                            &payload.device_id,
                            "answer_received",
                        )
                            .await;
                    }
                    "ice_candidate" => {
                        let candidate_summary = payload
                            .candidate
                            .as_ref()
                            .map(|candidate| Self::candidate_summary(&candidate.candidate));

                        info!(
                            session_id = %payload.session_id,
                            device_id = %payload.device_id,
                            origin = ?payload.origin,
                            candidate = ?payload.candidate,
                            candidate_summary = ?candidate_summary,
                            "received signaling ice_candidate"
                        );

                        self.publish_signaling_state(
                            &payload.session_id,
                            &payload.device_id,
                            "ice_exchanging",
                        )
                            .await;

                        let guard = self.peer.lock().await;

                        let Some(peer) = guard.as_ref() else {
                            self.fail_session_and_cleanup(
                                &payload.session_id,
                                &payload.device_id,
                                "peer not initialized",
                            )
                                .await;
                            return;
                        };

                        let Some(candidate) = payload.candidate.clone() else {
                            self.fail_session_and_cleanup(
                                &payload.session_id,
                                &payload.device_id,
                                "ice candidate payload is missing",
                            )
                                .await;
                            return;
                        };

                        self.note_remote_ice_candidate(
                            &payload.session_id,
                            &payload.device_id,
                            &candidate.candidate,
                        )
                        .await;

                        if let Err(err) = peer
                            .add_ice_candidate(
                                candidate.candidate,
                                candidate.sdp_mid,
                                candidate.sdp_mline_index,
                            )
                            .await
                        {
                            error!(
                                session_id = %payload.session_id,
                                device_id = %payload.device_id,
                                error = %err,
                                "failed to add ice candidate"
                            );

                            self.fail_session_and_cleanup(
                                &payload.session_id,
                                &payload.device_id,
                                "add ice candidate failed",
                            )
                                .await;
                        } else {
                            let snapshot = {
                                let guard = self.session_flow.lock().await;
                                guard.clone()
                            };

                            if let Some(flow) = snapshot {
                                if flow.session_id == payload.session_id
                                    && flow.device_id == payload.device_id
                                {
                                    info!(
                                        session_id = %flow.session_id,
                                        device_id = %flow.device_id,
                                        remote_ice_candidates_received = flow.remote_ice_candidates_received,
                                        local_ice_candidates_published = flow.local_ice_candidates_published,
                                        last_remote_candidate = ?flow.last_remote_candidate,
                                        last_local_candidate = ?flow.last_local_candidate,
                                        "ice candidate accepted by peer manager"
                                    );
                                }
                            }
                        }
                    }
                    other => {
                        warn!(
                            session_id = %payload.session_id,
                            signal_type = %other,
                            "unknown signal_type"
                        );
                    }
                }
            }
            Err(err) => {
                if serde_json::from_str::<SignalingStatePublishPayload>(raw).is_ok() {
                    info!("ignoring self-published signaling_state payload on remote-signaling topic");
                    return;
                }

                if serde_json::from_str::<ConnectionStatePublishPayload>(raw).is_ok() {
                    info!("ignoring self-published connection_state payload on remote-signaling topic");
                    return;
                }

                error!(error = %err, payload = %raw, "failed to parse remote-signaling payload");
            }
        }
    }

    fn parse_signaling_payload(raw: &str) -> Result<SignalingMessagePayload, SignalingPayloadParseError> {
        if let Ok(payload) = serde_json::from_str::<SignalingMessagePayload>(raw) {
            return Ok(payload);
        }

        let value = serde_json::from_str::<Value>(raw).map_err(SignalingPayloadParseError::InvalidJson)?;

        if let Some(payload) = Self::parse_flat_signaling_payload(&value)? {
            return Ok(payload);
        }

        let event = value
            .get("event")
            .and_then(|value| value.as_str())
            .ok_or(SignalingPayloadParseError::MissingField("event"))?;
        let data = value
            .get("data")
            .and_then(|value| value.as_object())
            .ok_or(SignalingPayloadParseError::MissingField("data"))?;

        let session_id = data
            .get("session_id")
            .and_then(|value| value.as_str())
            .map(str::to_string)
            .filter(|value| !value.trim().is_empty())
            .ok_or(SignalingPayloadParseError::MissingField("data.session_id"))?;
        let device_id = data
            .get("device_id")
            .and_then(|value| value.as_str())
            .map(str::to_string)
            .filter(|value| !value.trim().is_empty())
            .ok_or(SignalingPayloadParseError::MissingField("data.device_id"))?;

        let signal_type = data
            .get("signal_type")
            .and_then(|value| value.as_str())
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_string)
            .or_else(|| Self::signal_type_from_event(event))
            .ok_or_else(|| SignalingPayloadParseError::UnknownEvent(event.to_string()))?;

        let candidate = Self::parse_candidate_from_value(data.get("candidate"))?;
        let sdp = data
            .get("sdp")
            .and_then(|value| value.as_str())
            .map(str::to_string);
        let origin = data
            .get("origin")
            .and_then(|value| value.as_str())
            .map(str::to_string);
        let timestamp = data
            .get("timestamp")
            .and_then(|value| value.as_str())
            .map(str::to_string);

        Ok(SignalingMessagePayload {
            session_id,
            device_id,
            signal_type,
            origin,
            sdp,
            candidate,
            timestamp,
        })
    }

    fn parse_flat_signaling_payload(
        value: &Value,
    ) -> Result<Option<SignalingMessagePayload>, SignalingPayloadParseError> {
        let Some(data) = value.as_object() else {
            return Ok(None);
        };

        let Some(session_id) = data
            .get("session_id")
            .and_then(|value| value.as_str())
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_string)
        else {
            return Ok(None);
        };

        let device_id = data
            .get("device_id")
            .and_then(|value| value.as_str())
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_string)
            .ok_or(SignalingPayloadParseError::MissingField("device_id"))?;
        let signal_type = data
            .get("signal_type")
            .and_then(|value| value.as_str())
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_string)
            .ok_or(SignalingPayloadParseError::MissingField("signal_type"))?;
        let candidate = Self::parse_candidate_from_value(data.get("candidate"))?;
        let sdp = data
            .get("sdp")
            .and_then(|value| value.as_str())
            .map(str::to_string);
        let origin = data
            .get("origin")
            .and_then(|value| value.as_str())
            .map(str::to_string);
        let timestamp = data
            .get("timestamp")
            .and_then(|value| value.as_str())
            .map(str::to_string);

        Ok(Some(SignalingMessagePayload {
            session_id,
            device_id,
            signal_type,
            origin,
            sdp,
            candidate,
            timestamp,
        }))
    }

    fn signal_type_from_event(event: &str) -> Option<String> {
        match event {
            "remote_signaling.offer" => Some("offer".to_string()),
            "remote_signaling.answer" => Some("answer".to_string()),
            "remote_signaling.ice_candidate" => Some("ice_candidate".to_string()),
            _ => None,
        }
    }

    fn parse_candidate_from_value(
        candidate: Option<&Value>,
    ) -> Result<Option<crate::models::remote_desktop::IceCandidatePayload>, SignalingPayloadParseError>
    {
        let Some(candidate) = candidate else {
            return Ok(None);
        };

        match candidate {
            Value::Null => Ok(None),
            Value::String(raw) => {
                if raw.trim().is_empty() {
                    return Err(SignalingPayloadParseError::InvalidField("data.candidate"));
                }

                Ok(Some(crate::models::remote_desktop::IceCandidatePayload {
                    candidate: raw.to_string(),
                    sdp_mid: None,
                    sdp_mline_index: None,
                }))
            }
            Value::Object(map) => {
                let candidate = map
                    .get("candidate")
                    .and_then(|value| value.as_str())
                    .map(str::to_string)
                    .filter(|value| !value.trim().is_empty())
                    .ok_or(SignalingPayloadParseError::MissingField("data.candidate.candidate"))?;

                let sdp_mid = map
                    .get("sdp_mid")
                    .and_then(|value| value.as_str())
                    .map(str::to_string);
                let sdp_mline_index = map
                    .get("sdp_mline_index")
                    .and_then(|value| value.as_u64())
                    .and_then(|value| u16::try_from(value).ok());

                Ok(Some(crate::models::remote_desktop::IceCandidatePayload {
                    candidate,
                    sdp_mid,
                    sdp_mline_index,
                }))
            }
            _ => Err(SignalingPayloadParseError::InvalidField("data.candidate")),
        }
    }

    fn map_peer_connection_state(state: RTCPeerConnectionState) -> &'static str {
        match state {
            RTCPeerConnectionState::New => "new",
            RTCPeerConnectionState::Connecting => "checking",
            RTCPeerConnectionState::Connected => "connected",
            RTCPeerConnectionState::Disconnected => "disconnected",
            RTCPeerConnectionState::Failed => "failed",
            RTCPeerConnectionState::Closed => "closed",
            RTCPeerConnectionState::Unspecified => "",
        }
    }

    async fn network_rates_per_second(&self) -> (u64, u64) {
        let now = Instant::now();
        let Some((received_bytes, sent_bytes)) = read_network_totals() else {
            return (0, 0);
        };

        let mut previous = self.last_network_sample.lock().await;
        let rates = if let Some(last) = *previous {
            let elapsed = now.duration_since(last.timestamp).as_secs_f64();
            if elapsed > 0.0 {
                let recv_delta = received_bytes.saturating_sub(last.received_bytes);
                let sent_delta = sent_bytes.saturating_sub(last.sent_bytes);
                (
                    (recv_delta as f64 / elapsed).round() as u64,
                    (sent_delta as f64 / elapsed).round() as u64,
                )
            } else {
                (0, 0)
            }
        } else {
            (0, 0)
        };

        *previous = Some(NetworkCounterSample {
            timestamp: now,
            received_bytes,
            sent_bytes,
        });

        rates
    }

    async fn resolve_geolocation_from_wifi(&self) -> Option<(String, String)> {
        if !self.config.geolocation_enabled {
            return None;
        }

        if let Some(coords) = self.resolve_geolocation_from_geoclue().await {
            return Some(coords);
        }

        if let Some(coords) = self.resolve_geolocation_from_python().await {
            return Some(coords);
        }

        let endpoint = self
            .config
            .geolocation_provider_url
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())?;

        let access_points = collect_wifi_access_points();
        if access_points.is_empty() {
            return None;
        }

        let fingerprint = wifi_fingerprint(&access_points);

        {
            let cache = self.geolocation_cache.lock().await;
            if let Some(cached) = cache.as_ref() {
                let age = Instant::now().duration_since(cached.timestamp).as_secs();
                if cached.wifi_fingerprint == fingerprint && age <= GEOLOCATION_CACHE_TTL_SECONDS {
                    return Some((cached.lat.clone(), cached.long.clone()));
                }
            }
        }

        let api_url = build_geolocation_url(endpoint, self.config.geolocation_api_key.as_deref())?;
        let request_points = access_points
            .iter()
            .map(|ap| GeolocationWifiAccessPoint {
                mac_address: ap.mac_address.clone(),
                signal_strength: ap.signal_strength,
                channel: ap.channel,
            })
            .collect::<Vec<_>>();

        let request = GeolocationRequest {
            consider_ip: false,
            wifi_access_points: &request_points,
        };

        let response = match self
            .geolocation_client
            .post(api_url)
            .json(&request)
            .send()
            .await
        {
            Ok(response) => response,
            Err(err) => {
                debug!(error = %err, "wifi geolocation request failed");
                return None;
            }
        };

        if !response.status().is_success() {
            debug!(status = %response.status(), "wifi geolocation returned non-success status");
            return None;
        }

        let body = match response.json::<GeolocationResponse>().await {
            Ok(body) => body,
            Err(err) => {
                debug!(error = %err, "failed to parse wifi geolocation response");
                return None;
            }
        };

        let location = body.location?;
        let lat = format!("{:.6}", location.lat);
        let long = format!("{:.6}", location.lng);

        {
            let mut cache = self.geolocation_cache.lock().await;
            *cache = Some(GeolocationCache {
                wifi_fingerprint: fingerprint,
                lat: lat.clone(),
                long: long.clone(),
                timestamp: Instant::now(),
            });
        }

        Some((lat, long))
    }

    async fn resolve_geolocation_from_geoclue(&self) -> Option<(String, String)> {
        tokio::task::spawn_blocking(resolve_geolocation_from_geoclue_blocking)
            .await
            .ok()
            .flatten()
    }

    async fn resolve_geolocation_from_python(&self) -> Option<(String, String)> {
        tokio::task::spawn_blocking(resolve_geolocation_from_python_blocking)
            .await
            .ok()
            .flatten()
    }

    fn register_control_data_channel(
        data_channel: Arc<RTCDataChannel>,
        session_id: String,
        device_id: String,
        capture_state: Arc<Mutex<Option<ScreenCaptureHandle>>>,
        input_controller: Arc<LinuxInputController>,
    ) {
        if data_channel.label() != "control" {
            info!(
                session_id = %session_id,
                device_id = %device_id,
                label = %data_channel.label(),
                "ignoring non-control datachannel"
            );
            return;
        }

        info!(
            session_id = %session_id,
            device_id = %device_id,
            label = %data_channel.label(),
            "control datachannel received"
        );

        let open_session_id = session_id.clone();
        let open_device_id = device_id.clone();
        let open_data_channel = Arc::clone(&data_channel);
        data_channel.on_open(Box::new(move || {
            let session_id = open_session_id.clone();
            let device_id = open_device_id.clone();
            let data_channel = Arc::clone(&open_data_channel);
            Box::pin(async move {
                info!(
                    session_id = %session_id,
                    device_id = %device_id,
                    "control datachannel opened"
                );

                let ready_payload = serde_json::json!({
                    "type": "control.ready",
                    "timestamp": Utc::now().timestamp_millis(),
                })
                .to_string();

                if let Err(err) = data_channel.send_text(ready_payload).await {
                    warn!(
                        session_id = %session_id,
                        device_id = %device_id,
                        error = %err,
                        "failed to publish control.ready message"
                    );
                }
            })
        }));

        let close_session_id = session_id.clone();
        let close_device_id = device_id.clone();
        data_channel.on_close(Box::new(move || {
            let session_id = close_session_id.clone();
            let device_id = close_device_id.clone();
            Box::pin(async move {
                info!(
                    session_id = %session_id,
                    device_id = %device_id,
                    "control datachannel closed"
                );
            })
        }));

        let message_session_id = session_id.clone();
        let message_device_id = device_id.clone();
        data_channel.on_message(Box::new(move |message: DataChannelMessage| {
            let session_id = message_session_id.clone();
            let device_id = message_device_id.clone();
            let capture_state = Arc::clone(&capture_state);
            let input_controller = Arc::clone(&input_controller);
            Box::pin(async move {
                MqttRuntime::handle_control_message(
                    message,
                    &session_id,
                    &device_id,
                    capture_state,
                    input_controller,
                )
                .await;
            })
        }));
    }

    async fn handle_control_message(
        message: DataChannelMessage,
        session_id: &str,
        device_id: &str,
        capture_state: Arc<Mutex<Option<ScreenCaptureHandle>>>,
        input_controller: Arc<LinuxInputController>,
    ) {
        if !message.is_string {
            warn!(
                session_id = %session_id,
                device_id = %device_id,
                "ignoring non-string control datachannel message"
            );
            return;
        }

        let raw = match std::str::from_utf8(&message.data) {
            Ok(raw) => raw,
            Err(err) => {
                warn!(
                    session_id = %session_id,
                    device_id = %device_id,
                    error = %err,
                    "failed to decode control message as utf-8"
                );
                return;
            }
        };

        let envelope = match serde_json::from_str::<ControlMessageEnvelope>(raw) {
            Ok(envelope) => envelope,
            Err(err) => {
                warn!(
                    session_id = %session_id,
                    device_id = %device_id,
                    error = %err,
                    raw = %raw,
                    "failed to parse control message envelope"
                );
                return;
            }
        };

        match serde_json::from_str::<ControlMessagePayload>(raw) {
            Ok(payload) => {
                let capture_guard = capture_state.lock().await;
                let resolution = capture_guard
                    .as_ref()
                    .map(ScreenCaptureHandle::resolution);

                match &payload {
                    ControlMessagePayload::MouseMove(payload) => {
                        if let Some(capture) = capture_guard.as_ref() {
                            capture.update_pointer_position(payload.x, payload.y);
                        }
                    }
                    ControlMessagePayload::MouseDown(payload) => {
                        if let Some(capture) = capture_guard.as_ref() {
                            capture.update_pointer_position(payload.x, payload.y);
                        }
                    }
                    ControlMessagePayload::MouseUp(payload) => {
                        if let Some(capture) = capture_guard.as_ref() {
                            capture.update_pointer_position(payload.x, payload.y);
                        }
                    }
                    ControlMessagePayload::MouseClick(payload) => {
                        if let Some(capture) = capture_guard.as_ref() {
                            capture.update_pointer_position(payload.x, payload.y);
                        }
                    }
                    ControlMessagePayload::MouseWheel(payload) => {
                        if let Some(capture) = capture_guard.as_ref() {
                            capture.update_pointer_position(payload.x, payload.y);
                        }
                    }
                    _ => {}
                }
                drop(capture_guard);

                match payload {
                    ControlMessagePayload::KeyboardKeyDown(payload) => {
                        info!(
                            session_id = %session_id,
                            device_id = %device_id,
                            control_type = %envelope.message_type,
                            envelope_timestamp = ?envelope.timestamp,
                            key = %payload.key,
                            code = %payload.code,
                            ctrl = payload.ctrl.unwrap_or(false),
                            alt = payload.alt.unwrap_or(false),
                            shift = payload.shift.unwrap_or(false),
                            meta = payload.meta.unwrap_or(false),
                            repeat = payload.repeat.unwrap_or(false),
                            timestamp = ?payload.timestamp,
                            "control keyboard key_down parsed"
                        );

                        let message = ControlMessagePayload::KeyboardKeyDown(payload);
                        if let Err(err) = input_controller.handle_control(&message, resolution).await {
                            warn!(
                                session_id = %session_id,
                                device_id = %device_id,
                                error = %err,
                                "failed to execute keyboard key_down control"
                            );
                        }
                    }
                    ControlMessagePayload::KeyboardKeyUp(payload) => {
                        info!(
                            session_id = %session_id,
                            device_id = %device_id,
                            control_type = %envelope.message_type,
                            envelope_timestamp = ?envelope.timestamp,
                            key = %payload.key,
                            code = %payload.code,
                            ctrl = payload.ctrl.unwrap_or(false),
                            alt = payload.alt.unwrap_or(false),
                            shift = payload.shift.unwrap_or(false),
                            meta = payload.meta.unwrap_or(false),
                            timestamp = ?payload.timestamp,
                            "control keyboard key_up parsed"
                        );

                        let message = ControlMessagePayload::KeyboardKeyUp(payload);
                        if let Err(err) = input_controller.handle_control(&message, resolution).await {
                            warn!(
                                session_id = %session_id,
                                device_id = %device_id,
                                error = %err,
                                "failed to execute keyboard key_up control"
                            );
                        }
                    }
                    ControlMessagePayload::MouseMove(payload) => {
                        let event_ts = payload.timestamp.or(envelope.timestamp);
                        let event_age_ms = event_ts.map(|ts| Utc::now().timestamp_millis() - ts);

                        // If control events are queued, execute only fresh pointer updates
                        // so the cursor catches up to the operator instead of replaying stale moves.
                        let stale_drop_ms = mouse_move_stale_drop_ms();
                        if stale_drop_ms > 0 {
                            if let Some(age_ms) = event_age_ms {
                                if age_ms > stale_drop_ms {
                                debug!(
                                    session_id = %session_id,
                                    device_id = %device_id,
                                    age_ms,
                                    stale_drop_ms,
                                    "dropping stale mouse move control event"
                                );
                                return;
                                }
                            }
                        }

                        debug!(
                            session_id = %session_id,
                            device_id = %device_id,
                            control_type = %envelope.message_type,
                            envelope_timestamp = ?envelope.timestamp,
                            x = payload.x,
                            y = payload.y,
                            timestamp = ?payload.timestamp,
                            "control mouse move parsed"
                        );

                        let message = ControlMessagePayload::MouseMove(payload);
                        if let Err(err) = input_controller.handle_control(&message, resolution).await {
                            warn!(
                                session_id = %session_id,
                                device_id = %device_id,
                                error = %err,
                                "failed to execute mouse move control"
                            );
                        }
                    }
                    ControlMessagePayload::MouseDown(payload) => {
                        info!(
                            session_id = %session_id,
                            device_id = %device_id,
                            control_type = %envelope.message_type,
                            envelope_timestamp = ?envelope.timestamp,
                            button = payload.button,
                            x = payload.x,
                            y = payload.y,
                            timestamp = ?payload.timestamp,
                            "control mouse down parsed"
                        );

                        let message = ControlMessagePayload::MouseDown(payload);
                        if let Err(err) = input_controller.handle_control(&message, resolution).await {
                            warn!(
                                session_id = %session_id,
                                device_id = %device_id,
                                error = %err,
                                "failed to execute mouse down control"
                            );
                        }
                    }
                    ControlMessagePayload::MouseUp(payload) => {
                        info!(
                            session_id = %session_id,
                            device_id = %device_id,
                            control_type = %envelope.message_type,
                            envelope_timestamp = ?envelope.timestamp,
                            button = payload.button,
                            x = payload.x,
                            y = payload.y,
                            timestamp = ?payload.timestamp,
                            "control mouse up parsed"
                        );

                        let message = ControlMessagePayload::MouseUp(payload);
                        if let Err(err) = input_controller.handle_control(&message, resolution).await {
                            warn!(
                                session_id = %session_id,
                                device_id = %device_id,
                                error = %err,
                                "failed to execute mouse up control"
                            );
                        }
                    }
                    ControlMessagePayload::MouseWheel(payload) => {
                        info!(
                            session_id = %session_id,
                            device_id = %device_id,
                            control_type = %envelope.message_type,
                            envelope_timestamp = ?envelope.timestamp,
                            delta_x = payload.delta_x,
                            delta_y = payload.delta_y,
                            x = payload.x,
                            y = payload.y,
                            timestamp = ?payload.timestamp,
                            "control mouse wheel parsed"
                        );

                        let message = ControlMessagePayload::MouseWheel(payload);
                        if let Err(err) = input_controller.handle_control(&message, resolution).await {
                            warn!(
                                session_id = %session_id,
                                device_id = %device_id,
                                error = %err,
                                "failed to execute mouse wheel control"
                            );
                        }
                    }
                    ControlMessagePayload::MouseClick(payload) => {
                        info!(
                            session_id = %session_id,
                            device_id = %device_id,
                            control_type = %envelope.message_type,
                            envelope_timestamp = ?envelope.timestamp,
                            button = payload.button,
                            x = payload.x,
                            y = payload.y,
                            timestamp = ?payload.timestamp,
                            "control mouse click parsed"
                        );

                        let message = ControlMessagePayload::MouseClick(payload);
                        if let Err(err) = input_controller.handle_control(&message, resolution).await {
                            warn!(
                                session_id = %session_id,
                                device_id = %device_id,
                                error = %err,
                                "failed to execute mouse click control"
                            );
                        }
                    }
                    ControlMessagePayload::ControlReady(payload) => {
                        info!(
                            session_id = %session_id,
                            device_id = %device_id,
                            control_type = %envelope.message_type,
                            envelope_timestamp = ?envelope.timestamp,
                            timestamp = ?payload.timestamp,
                            "control ready parsed"
                        );

                        if input_controller.is_ready() {
                            info!(
                                session_id = %session_id,
                                device_id = %device_id,
                                backend = %input_controller.backend_name(),
                                "control channel is ready and input backend is active"
                            );
                        } else {
                            warn!(
                                session_id = %session_id,
                                device_id = %device_id,
                                backend = %input_controller.backend_name(),
                                reason = ?input_controller.backend_reason(),
                                "control channel is ready but input backend is not active"
                            );
                        }

                        let message = ControlMessagePayload::ControlReady(payload);
                        if let Err(err) = input_controller.handle_control(&message, resolution).await {
                            warn!(
                                session_id = %session_id,
                                device_id = %device_id,
                                error = %err,
                                "failed to handle control ready message"
                            );
                        }
                    }
                }
            }
            Err(err) => {
                warn!(
                    session_id = %session_id,
                    device_id = %device_id,
                    control_type = %envelope.message_type,
                    error = %err,
                    "unknown or invalid control message payload"
                );
            }
        }
    }
}

#[derive(Debug, Clone)]
struct OsInfo {
    name: Option<String>,
    version: Option<String>,
    build: Option<String>,
}

fn qos_from_u8(qos: u8) -> QoS {
    match qos {
        0 => QoS::AtMostOnce,
        2 => QoS::ExactlyOnce,
        _ => QoS::AtLeastOnce,
    }
}

fn extract_delay_seconds(payload: &serde_json::Value) -> u64 {
    payload
        .get("delaySeconds")
        .and_then(|value| value.as_u64())
        .unwrap_or(0)
}

async fn execute_first_available_command(
    candidates: Vec<(String, Vec<String>)>,
) -> anyhow::Result<String> {
    let mut attempted = Vec::new();

    for (label, args) in candidates {
        let Some(binary) = args.first().cloned() else {
            continue;
        };

        if !is_command_available(&binary) {
            continue;
        }

        attempted.push(label.clone());

        match run_system_command(&args).await {
            Ok(()) => return Ok(label),
            Err(err) => {
                warn!(command = %label, error = %err, "system command failed");
            }
        }
    }

    if attempted.is_empty() {
        anyhow::bail!("no supported system command is available on this device");
    }

    anyhow::bail!(
        "all supported system commands failed: {}",
        attempted.join(", ")
    )
}

async fn run_system_command(args: &[String]) -> anyhow::Result<()> {
    let Some((program, rest)) = args.split_first() else {
        anyhow::bail!("system command is empty");
    };

    let output = Command::new(program)
        .args(rest)
        .output()
        .await
        .with_context(|| format!("failed to run system command: {args:?}"))?;

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        let stdout = String::from_utf8_lossy(&output.stdout);
        anyhow::bail!(
            "system command failed: {:?}, stdout: {}, stderr: {}",
            args,
            stdout.trim(),
            stderr.trim()
        );
    }

    Ok(())
}

fn resolve_hostname() -> Option<String> {
    std::env::var("HOSTNAME")
        .ok()
        .filter(|value| !value.trim().is_empty())
        .or_else(|| {
            fs::read_to_string("/etc/hostname")
                .ok()
                .map(|value| value.trim().to_string())
                .filter(|value| !value.is_empty())
        })
}

fn read_os_info() -> OsInfo {
    let os_release = fs::read_to_string("/etc/os-release").ok();
    let mut name = None;
    let mut version = None;

    if let Some(content) = os_release {
        for line in content.lines() {
            if let Some(value) = line.strip_prefix("PRETTY_NAME=") {
                name = Some(value.trim_matches('"').to_string());
            } else if let Some(value) = line.strip_prefix("VERSION_ID=") {
                version = Some(value.trim_matches('"').to_string());
            }
        }
    }

    let build = run_command_capture(&["uname", "-r"]);

    OsInfo {
        name: name.or_else(|| Some(std::env::consts::OS.to_string())),
        version,
        build,
    }
}

fn read_cpu_model() -> Option<String> {
    let content = fs::read_to_string("/proc/cpuinfo").ok()?;
    for line in content.lines() {
        if let Some(value) = line.split(':').nth(1) {
            if line.to_ascii_lowercase().starts_with("model name") {
                let model = value.trim();
                if !model.is_empty() {
                    return Some(model.to_string());
                }
            }
        }
    }

    None
}

fn read_ram_total_mb() -> Option<u64> {
    let content = fs::read_to_string("/proc/meminfo").ok()?;
    for line in content.lines() {
        if let Some(value) = line.strip_prefix("MemTotal:") {
            let kb = value
                .split_whitespace()
                .next()
                .and_then(|v| v.parse::<u64>().ok())?;
            return Some(kb / 1024);
        }
    }

    None
}

fn read_root_storage_totals_gb() -> (Option<u64>, Option<u64>) {
    let Some(output) = run_command_capture(&["df", "-BG", "/"]) else {
        return (None, None);
    };
    let line = match output.lines().nth(1) {
        Some(line) => line,
        None => return (None, None),
    };

    let cols = line.split_whitespace().collect::<Vec<_>>();
    if cols.len() < 4 {
        return (None, None);
    }

    let total = cols[1].trim_end_matches('G').parse::<u64>().ok();
    let free = cols[3].trim_end_matches('G').parse::<u64>().ok();
    (total, free)
}

fn read_mac_address_for_interface(iface: &str) -> Option<String> {
    let value = fs::read_to_string(format!("/sys/class/net/{iface}/address")).ok()?;
    let mac = value.trim();
    if mac.is_empty() {
        None
    } else {
        Some(mac.to_string())
    }
}

fn read_first_physical_mac_address() -> Option<String> {
    let entries = fs::read_dir("/sys/class/net").ok()?;
    for entry in entries.flatten() {
        let iface = entry.file_name().to_string_lossy().to_string();
        if iface == "lo" || is_virtual_interface_name(&iface) {
            continue;
        }

        if let Some(mac) = read_mac_address_for_interface(&iface) {
            if mac != "00:00:00:00:00:00" {
                return Some(mac);
            }
        }
    }
    None
}

fn compute_last_boot_time_rfc3339() -> Option<String> {
    let uptime_raw = fs::read_to_string("/proc/uptime").ok()?;
    let uptime_seconds = uptime_raw
        .split_whitespace()
        .next()
        .and_then(|v| v.parse::<f64>().ok())?;
    let now = Utc::now();
    let boot = now - chrono::Duration::milliseconds((uptime_seconds * 1000.0).round() as i64);
    Some(boot.to_rfc3339())
}

fn read_manufacturer() -> Option<String> {
    fs::read_to_string("/sys/class/dmi/id/sys_vendor")
        .ok()
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
}

fn read_model() -> Option<String> {
    fs::read_to_string("/sys/class/dmi/id/product_name")
        .ok()
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
}

fn read_screens_inventory() -> Vec<serde_json::Value> {
    if let Some(output) = run_command_capture(&["xrandr", "--query"]) {
        let mut screens = Vec::new();
        for line in output.lines() {
            let trimmed = line.trim();
            if !trimmed.contains(" connected") {
                continue;
            }

            let tokens = trimmed.split_whitespace().collect::<Vec<_>>();
            if tokens.len() < 3 {
                continue;
            }

            let name = tokens[0].to_string();
            let is_primary = tokens.iter().any(|t| *t == "primary");
            let mut resolution_width = None;
            let mut resolution_height = None;

            if let Some(mode_token) = tokens.iter().find(|t| t.contains('x') && t.contains('+')) {
                let dims = mode_token.split('+').next().unwrap_or_default();
                if let Some((w, h)) = dims.split_once('x') {
                    resolution_width = w.parse::<u64>().ok();
                    resolution_height = h.parse::<u64>().ok();
                }
            }

            let mut width_mm = None;
            let mut height_mm = None;
            if let Some(mm_idx) = tokens.iter().position(|t| *t == "mm") {
                if mm_idx >= 3 {
                    width_mm = tokens.get(mm_idx - 2).and_then(|v| v.parse::<f64>().ok());
                    height_mm = tokens.get(mm_idx - 1).and_then(|v| v.parse::<f64>().ok());
                }
            }

            let size_inches = match (width_mm, height_mm) {
                (Some(w), Some(h)) if w > 0.0 && h > 0.0 => {
                    (((w.powi(2) + h.powi(2)).sqrt()) / 25.4).round() as u64
                }
                _ => 0,
            };

            let output_type = if name.starts_with("eDP") || name.starts_with("LVDS") {
                "Internal"
            } else if name.starts_with("HDMI") || name.starts_with("DP") {
                "External"
            } else {
                ""
            };

            screens.push(serde_json::json!({
                "name": name,
                "is_primary": is_primary,
                "resolution_width": resolution_width,
                "resolution_height": resolution_height,
                "refresh_rate_hz": 60,
                "size_inches": size_inches,
                "type": output_type,
            }));
        }

        if !screens.is_empty() {
            return screens;
        }
    }

    read_screens_inventory_from_drm()
}

fn read_screens_inventory_from_drm() -> Vec<serde_json::Value> {
    let entries = match fs::read_dir("/sys/class/drm") {
        Ok(entries) => entries,
        Err(_) => return Vec::new(),
    };

    let mut screens = Vec::new();
    for entry in entries.flatten() {
        let path = entry.path();
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };

        if !name.contains('-') || name.contains("card") && !name.contains('-') {
            continue;
        }

        let status = fs::read_to_string(path.join("status"))
            .ok()
            .map(|v| v.trim().to_ascii_lowercase())
            .unwrap_or_default();
        if status != "connected" {
            continue;
        }

        let (resolution_width, resolution_height) = fs::read_to_string(path.join("modes"))
            .ok()
            .and_then(|modes| modes.lines().next().map(str::to_string))
            .and_then(|mode| mode.split_once('x').map(|(w, h)| (w.to_string(), h.to_string())))
            .map(|(w, h)| (w.parse::<u64>().ok(), h.parse::<u64>().ok()))
            .unwrap_or((None, None));

        let output_type = if name.contains("eDP") || name.contains("LVDS") {
            "Internal"
        } else if name.contains("HDMI") || name.contains("DP") {
            "External"
        } else {
            ""
        };

        screens.push(serde_json::json!({
            "name": name,
            "is_primary": screens.is_empty(),
            "resolution_width": resolution_width,
            "resolution_height": resolution_height,
            "refresh_rate_hz": 60,
            "size_inches": 0,
            "type": output_type,
        }));
    }

    screens
}

fn read_network_interfaces_inventory() -> Vec<serde_json::Value> {
    let entries = match fs::read_dir("/sys/class/net") {
        Ok(entries) => entries,
        Err(_) => return Vec::new(),
    };

    let mut interfaces = Vec::new();
    for entry in entries.flatten() {
        let iface = entry.file_name().to_string_lossy().to_string();
        if is_virtual_interface_name(&iface) {
            continue;
        }

        let is_wifi = std::path::Path::new(&format!("/sys/class/net/{iface}/wireless")).exists();
        let iface_type = if is_wifi {
            "WiFi"
        } else {
            "Ethernet"
        };
        let is_connected = read_interface_operstate_up(&iface);
        let ip_address = read_ipv4_for_interface(&iface);
        let mac_address = read_mac_address_for_interface(&iface).map(|v| v.to_ascii_uppercase());
        let speed_mbps = fs::read_to_string(format!("/sys/class/net/{iface}/speed"))
            .ok()
            .and_then(|v| v.trim().parse::<u64>().ok());

        let wifi_info = if is_wifi {
            read_wifi_link_info(&iface).unwrap_or_else(WifiLinkInfo::empty)
        } else {
            WifiLinkInfo::empty()
        };

        interfaces.push(serde_json::json!({
            "name": iface,
            "type": iface_type,
            "is_connected": is_connected,
            "ip_address": ip_address,
            "mac_address": mac_address,
            "speed_mbps": speed_mbps,
            "bytes_sent_per_sec": serde_json::Value::Null,
            "bytes_received_per_sec": serde_json::Value::Null,
            "signal_strength_percent": wifi_info.signal_strength_percent,
            "ssid": wifi_info.wifi_ssid,
        }));
    }

    interfaces
}

fn read_ipv4_for_interface(iface: &str) -> Option<String> {
    let output = std::process::Command::new("ip")
        .args(["-4", "-o", "addr", "show", "dev", iface])
        .output()
        .ok()?;
    if !output.status.success() {
        return None;
    }

    let stdout = String::from_utf8_lossy(&output.stdout);
    for token in stdout.split_whitespace() {
        if let Some((ip, _prefix)) = token.split_once('/') {
            if is_ipv4(ip) {
                return Some(ip.to_string());
            }
        }
    }

    None
}

fn read_cameras_inventory() -> Vec<serde_json::Value> {
    let entries = match fs::read_dir("/sys/class/video4linux") {
        Ok(entries) => entries,
        Err(_) => return Vec::new(),
    };

    let mut cameras = Vec::new();
    for entry in entries.flatten() {
        let path = entry.path();
        let fallback_name = entry.file_name().to_string_lossy().to_string();
        let name = fs::read_to_string(path.join("name"))
            .ok()
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty())
            .unwrap_or(fallback_name);

        cameras.push(serde_json::json!({
            "name": name,
            "status": "OK",
            "type": "Internal",
        }));
    }

    cameras
}

fn detect_has_wifi() -> bool {
    let entries = match fs::read_dir("/sys/class/net") {
        Ok(entries) => entries,
        Err(_) => return false,
    };

    entries.flatten().any(|entry| {
        let iface = entry.file_name().to_string_lossy().to_string();
        iface.starts_with("wl")
            || std::path::Path::new(&format!("/sys/class/net/{iface}/wireless")).exists()
    })
}

fn detect_has_lan() -> bool {
    let entries = match fs::read_dir("/sys/class/net") {
        Ok(entries) => entries,
        Err(_) => return false,
    };

    entries.flatten().any(|entry| {
        let iface = entry.file_name().to_string_lossy().to_string();
        (iface.starts_with("en") || iface.starts_with("eth")) && !is_virtual_interface_name(&iface)
    })
}

fn detect_has_bluetooth() -> bool {
    fs::read_dir("/sys/class/bluetooth")
        .map(|mut iter| iter.next().is_some())
        .unwrap_or(false)
}

fn detect_has_touchscreen() -> bool {
    fs::read_to_string("/proc/bus/input/devices")
        .ok()
        .map(|content| content.to_ascii_lowercase().contains("touchscreen"))
        .unwrap_or(false)
}

fn is_virtual_interface_name(iface: &str) -> bool {
    iface == "lo"
        || iface.starts_with("docker")
        || iface.starts_with("br-")
        || iface.starts_with("veth")
        || iface.starts_with("virbr")
        || iface.starts_with("lxc")
        || iface.starts_with("tun")
        || iface.starts_with("tap")
}

fn collect_heartbeat_health(network_recv_per_sec: u64, network_sent_per_sec: u64) -> HeartbeatHealth {
    let active_iface = resolve_active_interface();
    let (network_type, is_connected) = active_iface
        .as_deref()
        .map(|iface| {
            (
                resolve_network_type(iface),
                read_interface_operstate_up(iface),
            )
        })
        .unwrap_or_else(|| ("Unknown".to_string(), false));

    let wifi_info = active_iface
        .as_deref()
        .and_then(read_wifi_link_info)
        .unwrap_or_else(WifiLinkInfo::empty);

    HeartbeatHealth {
        battery_status: read_battery_status(),
        battery_percent: read_battery_percent(),
        storage_free_gb: read_root_storage_free_gb(),
        cpu_temp_celsius: read_cpu_temp_celsius(),
        network_recv_per_sec,
        network_sent_per_sec,
        signal_dbm: wifi_info.signal_dbm,
        is_connected,
        network_type,
        signal_strength_percent: wifi_info.signal_strength_percent,
        wifi_ssid: wifi_info.wifi_ssid,
    }
}

#[derive(Debug, Clone)]
struct WifiLinkInfo {
    signal_dbm: Option<i32>,
    signal_strength_percent: Option<u8>,
    wifi_ssid: Option<String>,
}

impl WifiLinkInfo {
    fn empty() -> Self {
        Self {
            signal_dbm: None,
            signal_strength_percent: None,
            wifi_ssid: None,
        }
    }
}

fn resolve_primary_ip_address() -> Option<String> {
    if let Some(ip) = parse_ip_from_ip_route() {
        return Some(ip);
    }

    if let Ok(output) = std::process::Command::new("hostname").arg("-I").output() {
        if output.status.success() {
            let stdout = String::from_utf8_lossy(&output.stdout);
            if let Some(ip) = stdout.split_whitespace().find(|value| is_ipv4(value)) {
                return Some(ip.to_string());
            }
        }
    }

    None
}

fn parse_ip_from_ip_route() -> Option<String> {
    let output = std::process::Command::new("ip")
        .args(["route", "get", "1.1.1.1"])
        .output()
        .ok()?;
    if !output.status.success() {
        return None;
    }

    let stdout = String::from_utf8_lossy(&output.stdout);
    let tokens = stdout.split_whitespace().collect::<Vec<_>>();
    for window in tokens.windows(2) {
        if window[0] == "src" && is_ipv4(window[1]) {
            return Some(window[1].to_string());
        }
    }

    None
}

fn is_ipv4(value: &str) -> bool {
    let mut count = 0;
    for part in value.split('.') {
        count += 1;
        if part.is_empty() {
            return false;
        }
        if part.parse::<u8>().is_err() {
            return false;
        }
    }

    count == 4
}

fn resolve_active_interface() -> Option<String> {
    let content = fs::read_to_string("/proc/net/route").ok()?;
    for line in content.lines().skip(1) {
        let cols = line.split_whitespace().collect::<Vec<_>>();
        if cols.len() > 2 && cols[1] == "00000000" {
            return Some(cols[0].to_string());
        }
    }

    None
}

fn read_interface_operstate_up(iface: &str) -> bool {
    fs::read_to_string(format!("/sys/class/net/{iface}/operstate"))
        .map(|value| value.trim() == "up")
        .unwrap_or(false)
}

fn resolve_network_type(iface: &str) -> String {
    if std::path::Path::new(&format!("/sys/class/net/{iface}/wireless")).exists() {
        "WiFi".to_string()
    } else {
        "Ethernet".to_string()
    }
}

fn read_wifi_link_info(iface: &str) -> Option<WifiLinkInfo> {
    if !std::path::Path::new(&format!("/sys/class/net/{iface}/wireless")).exists() {
        return Some(WifiLinkInfo::empty());
    }

    let mut info = WifiLinkInfo::empty();

    if let Ok(output) = std::process::Command::new("iw")
        .args(["dev", iface, "link"])
        .output()
    {
        if output.status.success() {
            let stdout = String::from_utf8_lossy(&output.stdout);
            for line in stdout.lines() {
                let trimmed = line.trim();
                if let Some(ssid) = trimmed.strip_prefix("SSID: ") {
                    if !ssid.trim().is_empty() {
                        info.wifi_ssid = Some(ssid.trim().to_string());
                    }
                }
                if let Some(rest) = trimmed.strip_prefix("signal: ") {
                    let dbm_text = rest.split_whitespace().next().unwrap_or_default();
                    if let Ok(dbm) = dbm_text.parse::<f64>() {
                        let dbm_rounded = dbm.round() as i32;
                        info.signal_dbm = Some(dbm_rounded);
                        info.signal_strength_percent = Some(dbm_to_percent(dbm_rounded));
                    }
                }
            }
        }
    }

    if info.signal_dbm.is_none() || info.signal_strength_percent.is_none() {
        let (signal_dbm, signal_strength_percent) = read_wireless_signal_from_proc(iface);
        if info.signal_dbm.is_none() {
            info.signal_dbm = signal_dbm;
        }
        if info.signal_strength_percent.is_none() {
            info.signal_strength_percent = signal_strength_percent;
        }
    }

    if info.wifi_ssid.is_none() {
        info.wifi_ssid = read_wifi_ssid_from_nmcli(iface).or_else(read_wifi_ssid_from_iwgetid);
    }

    if info.signal_strength_percent.is_none() {
        info.signal_strength_percent = read_wifi_signal_percent_from_nmcli(iface);
    }

    if info.signal_dbm.is_none() {
        info.signal_dbm = read_wifi_signal_dbm_from_nmcli(iface);
    }

    if info.signal_strength_percent.is_none() {
        info.signal_strength_percent = info.signal_dbm.map(dbm_to_percent);
    }

    Some(info)
}

fn read_wifi_ssid_from_nmcli(iface: &str) -> Option<String> {
    let output = run_command_capture(&[
        "nmcli",
        "-t",
        "-f",
        "ACTIVE,DEVICE,SSID",
        "dev",
        "wifi",
    ])?;

    for line in output.lines() {
        let parts = line.splitn(3, ':').collect::<Vec<_>>();
        if parts.len() != 3 {
            continue;
        }

        if parts[0] == "yes" && parts[1] == iface {
            let ssid = parts[2].trim();
            if !ssid.is_empty() {
                return Some(ssid.to_string());
            }
        }
    }

    None
}

fn read_wifi_ssid_from_iwgetid() -> Option<String> {
    let output = run_command_capture(&["iwgetid", "-r"])?;
    let ssid = output.trim();
    if ssid.is_empty() {
        None
    } else {
        Some(ssid.to_string())
    }
}

fn read_wifi_signal_percent_from_nmcli(iface: &str) -> Option<u8> {
    let output = run_command_capture(&[
        "nmcli",
        "-t",
        "-f",
        "ACTIVE,DEVICE,SIGNAL",
        "dev",
        "wifi",
    ])?;

    for line in output.lines() {
        let parts = line.splitn(3, ':').collect::<Vec<_>>();
        if parts.len() != 3 {
            continue;
        }

        if parts[0] == "yes" && parts[1] == iface {
            if let Ok(signal) = parts[2].trim().parse::<u8>() {
                return Some(signal.min(100));
            }
        }
    }

    None
}

fn read_wifi_signal_dbm_from_nmcli(iface: &str) -> Option<i32> {
    let output = run_command_capture(&[
        "nmcli",
        "-t",
        "-f",
        "IN-USE,DEVICE,SIGNAL",
        "dev",
        "wifi",
    ])?;

    for line in output.lines() {
        let parts = line.splitn(3, ':').collect::<Vec<_>>();
        if parts.len() != 3 {
            continue;
        }

        if parts[0] == "*" && parts[1] == iface {
            if let Ok(signal_percent) = parts[2].trim().parse::<i32>() {
                return Some(percent_to_dbm(signal_percent));
            }
        }
    }

    None
}

fn percent_to_dbm(signal_percent: i32) -> i32 {
    let clamped = signal_percent.clamp(0, 100);
    -100 + (clamped * 50 / 100)
}

fn dbm_to_percent(dbm: i32) -> u8 {
    let clamped = dbm.clamp(-100, -50);
    (((clamped + 100) as f64 / 50.0) * 100.0).round() as u8
}

fn read_wireless_signal_from_proc(iface: &str) -> (Option<i32>, Option<u8>) {
    let content = match fs::read_to_string("/proc/net/wireless") {
        Ok(content) => content,
        Err(_) => return (None, None),
    };

    for line in content.lines().skip(2) {
        let trimmed = line.trim();
        if !trimmed.starts_with(iface) {
            continue;
        }

        let cols = trimmed
            .replace(':', " ")
            .split_whitespace()
            .map(str::to_string)
            .collect::<Vec<_>>();
        if cols.len() < 5 {
            break;
        }

        let quality = cols.get(2).and_then(|value| value.trim_end_matches('.').parse::<f64>().ok());
        let level = cols.get(3).and_then(|value| value.trim_end_matches('.').parse::<f64>().ok());
        let strength = quality.map(|q| ((q / 70.0) * 100.0).round().clamp(0.0, 100.0) as u8);
        let dbm = level.map(|l| l.round() as i32);
        return (dbm, strength);
    }

    (None, None)
}

fn read_battery_status() -> String {
    if let Some(ac_status) = read_ac_power_status() {
        if ac_status {
            return "AC Power".to_string();
        }
    }

    read_battery_status_from_sys()
        .unwrap_or_else(|| "Unknown".to_string())
}

fn read_ac_power_status() -> Option<bool> {
    let entries = fs::read_dir("/sys/class/power_supply").ok()?;
    for entry in entries.flatten() {
        let path = entry.path();
        let type_path = path.join("type");
        let online_path = path.join("online");
        let Ok(power_type) = fs::read_to_string(type_path) else {
            continue;
        };

        let power_type = power_type.trim();
        if power_type != "Mains" && power_type != "AC" && power_type != "USB" {
            continue;
        }

        let Ok(online) = fs::read_to_string(online_path) else {
            continue;
        };

        return Some(online.trim() == "1");
    }

    None
}

fn read_battery_status_from_sys() -> Option<String> {
    let entries = fs::read_dir("/sys/class/power_supply").ok()?;
    for entry in entries.flatten() {
        let path = entry.path();
        let Ok(power_type) = fs::read_to_string(path.join("type")) else {
            continue;
        };
        if power_type.trim() != "Battery" {
            continue;
        }

        if let Ok(status) = fs::read_to_string(path.join("status")) {
            let status = status.trim();
            if !status.is_empty() {
                return Some(status.to_string());
            }
        }
    }

    None
}

fn read_battery_percent() -> Option<u8> {
    let entries = fs::read_dir("/sys/class/power_supply").ok()?;
    for entry in entries.flatten() {
        let path = entry.path();
        let Ok(power_type) = fs::read_to_string(path.join("type")) else {
            continue;
        };
        if power_type.trim() != "Battery" {
            continue;
        }

        if let Ok(capacity) = fs::read_to_string(path.join("capacity")) {
            if let Ok(percent) = capacity.trim().parse::<u8>() {
                return Some(percent);
            }
        }
    }

    None
}

fn read_root_storage_free_gb() -> Option<u64> {
    let output = std::process::Command::new("df")
        .args(["-BG", "/"])
        .output()
        .ok()?;
    if !output.status.success() {
        return None;
    }

    let stdout = String::from_utf8_lossy(&output.stdout);
    let line = stdout.lines().nth(1)?;
    let cols = line.split_whitespace().collect::<Vec<_>>();
    if cols.len() < 4 {
        return None;
    }

    cols[3].trim_end_matches('G').parse::<u64>().ok()
}

fn read_cpu_temp_celsius() -> Option<f64> {
    if let Some(value) = read_cpu_temp_from_sysfs() {
        return Some(value);
    }

    if let Some(value) = read_cpu_temp_from_hwmon() {
        return Some(value);
    }

    read_cpu_temp_from_sensors_output()
}

fn read_cpu_temp_from_sysfs() -> Option<f64> {
    let entries = fs::read_dir("/sys/class/thermal").ok()?;
    for entry in entries.flatten() {
        let zone_path = entry.path();
        let path = zone_path.join("temp");
        let Ok(raw) = fs::read_to_string(path) else {
            continue;
        };

        let Ok(value) = raw.trim().parse::<f64>() else {
            continue;
        };

        // Skip clearly invalid values from non-CPU zones.
        if value <= 0.0 {
            continue;
        }

        let zone_type = fs::read_to_string(zone_path.join("type"))
            .ok()
            .map(|v| v.to_ascii_lowercase())
            .unwrap_or_default();

        let normalized = if value > 1000.0 {
            (value / 1000.0 * 10.0).round() / 10.0
        } else {
            (value * 10.0).round() / 10.0
        };

        // Prefer CPU-like zones when identifiable.
        if zone_type.contains("cpu")
            || zone_type.contains("x86_pkg")
            || zone_type.contains("package")
            || zone_type.contains("soc")
        {
            return Some(normalized);
        }

        // Keep the first plausible thermal value as fallback.
        if (5.0..=120.0).contains(&normalized) {
            return Some(normalized);
        }
    }

    None
}

fn read_cpu_temp_from_sensors_output() -> Option<f64> {
    let output = run_command_capture(&["sensors"])?;

    for line in output.lines() {
        if !line.contains('C') {
            continue;
        }

        if let Some(temp) = extract_temp_from_line(line) {
            if (5.0..=120.0).contains(&temp) {
                return Some(temp);
            }
        }
    }

    None
}

fn read_cpu_temp_from_hwmon() -> Option<f64> {
    let entries = fs::read_dir("/sys/class/hwmon").ok()?;
    let mut fallback: Option<f64> = None;

    for entry in entries.flatten() {
        let base = entry.path();
        let name = fs::read_to_string(base.join("name"))
            .ok()
            .map(|v| v.trim().to_ascii_lowercase())
            .unwrap_or_default();

        for index in 1..=10 {
            let input_path = base.join(format!("temp{index}_input"));
            let label_path = base.join(format!("temp{index}_label"));
            let Ok(raw) = fs::read_to_string(input_path) else {
                continue;
            };

            let Ok(value) = raw.trim().parse::<f64>() else {
                continue;
            };

            let celsius = if value > 1000.0 {
                (value / 1000.0 * 10.0).round() / 10.0
            } else {
                (value * 10.0).round() / 10.0
            };

            if !(5.0..=120.0).contains(&celsius) {
                continue;
            }

            let label = fs::read_to_string(label_path)
                .ok()
                .map(|v| v.trim().to_ascii_lowercase())
                .unwrap_or_default();

            if label.contains("package")
                || label.contains("cpu")
                || label.contains("core")
                || name.contains("coretemp")
                || name.contains("k10temp")
                || name.contains("zenpower")
                || name.contains("cpu")
            {
                return Some(celsius);
            }

            if fallback.is_none() {
                fallback = Some(celsius);
            }
        }
    }

    fallback
}

fn extract_temp_from_line(line: &str) -> Option<f64> {
    let bytes = line.as_bytes();
    for i in 0..bytes.len() {
        if bytes[i] != b'+' && bytes[i] != b'-' {
            continue;
        }

        let mut j = i + 1;
        while j < bytes.len() && (bytes[j].is_ascii_digit() || bytes[j] == b'.') {
            j += 1;
        }

        if j <= i + 1 {
            continue;
        }

        let value = &line[i..j];
        if let Ok(parsed) = value.parse::<f64>() {
            return Some((parsed.abs() * 10.0).round() / 10.0);
        }
    }

    None
}

fn run_command_capture(args: &[&str]) -> Option<String> {
    let (program, rest) = args.split_first()?;
    let output = std::process::Command::new(program).args(rest).output().ok()?;
    if !output.status.success() {
        return None;
    }

    let text = String::from_utf8_lossy(&output.stdout).trim().to_string();
    if text.is_empty() {
        None
    } else {
        Some(text)
    }
}

fn collect_wifi_access_points() -> Vec<WifiGeoAccessPoint> {
    let Some(output) = run_command_capture(&[
        "nmcli",
        "-m",
        "multiline",
        "-f",
        "IN-USE,BSSID,SIGNAL,CHAN",
        "dev",
        "wifi",
        "list",
    ]) else {
        return Vec::new();
    };

    let mut access_points = Vec::new();
    let mut current_in_use = false;
    let mut current_bssid: Option<String> = None;
    let mut current_signal: Option<i32> = None;
    let mut current_channel: Option<u16> = None;

    let flush_current = |access_points: &mut Vec<WifiGeoAccessPoint>,
                         in_use: bool,
                         bssid: &Option<String>,
                         signal: Option<i32>,
                         channel: Option<u16>| {
        let Some(mac_address) = bssid.as_ref() else {
            return;
        };
        if !is_valid_mac_address(mac_address) {
            return;
        }

        let signal_strength = signal.unwrap_or(-80).clamp(-120, -20);
        access_points.push(WifiGeoAccessPoint {
            mac_address: mac_address.clone(),
            signal_strength,
            channel,
            in_use,
        });
    };

    for line in output.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            flush_current(
                &mut access_points,
                current_in_use,
                &current_bssid,
                current_signal,
                current_channel,
            );
            current_in_use = false;
            current_bssid = None;
            current_signal = None;
            current_channel = None;
            continue;
        }

        if let Some(value) = trimmed.strip_prefix("IN-USE:") {
            current_in_use = value.trim() == "*";
            continue;
        }

        if let Some(value) = trimmed.strip_prefix("BSSID:") {
            let candidate = value.trim();
            if !candidate.is_empty() {
                current_bssid = Some(candidate.to_ascii_lowercase());
            }
            continue;
        }

        if let Some(value) = trimmed.strip_prefix("SIGNAL:") {
            if let Ok(percent) = value.trim().parse::<i32>() {
                current_signal = Some(percent_to_dbm(percent));
            }
            continue;
        }

        if let Some(value) = trimmed.strip_prefix("CHAN:") {
            current_channel = value.trim().parse::<u16>().ok();
        }
    }

    flush_current(
        &mut access_points,
        current_in_use,
        &current_bssid,
        current_signal,
        current_channel,
    );

    access_points.sort_by(|a, b| {
        b.in_use
            .cmp(&a.in_use)
            .then_with(|| b.signal_strength.cmp(&a.signal_strength))
    });
    access_points.truncate(GEOLOCATION_WIFI_AP_LIMIT);
    access_points
}

fn wifi_fingerprint(access_points: &[WifiGeoAccessPoint]) -> String {
    access_points
        .iter()
        .map(|ap| format!("{}:{}", ap.mac_address, ap.signal_strength))
        .collect::<Vec<_>>()
        .join("|")
}

fn build_geolocation_url(endpoint: &str, api_key: Option<&str>) -> Option<String> {
    if endpoint.contains("{api_key}") {
        let key = api_key?.trim();
        if key.is_empty() {
            return None;
        }
        return Some(endpoint.replace("{api_key}", key));
    }

    if endpoint.contains("googleapis.com/geolocation") {
        let key = api_key?.trim();
        if key.is_empty() {
            return None;
        }
        let separator = if endpoint.contains('?') { '&' } else { '?' };
        return Some(format!("{endpoint}{separator}key={key}"));
    }

    Some(endpoint.to_string())
}

fn is_valid_mac_address(value: &str) -> bool {
    let parts = value.split(':').collect::<Vec<_>>();
    if parts.len() != 6 {
        return false;
    }

    parts
        .iter()
        .all(|part| part.len() == 2 && part.chars().all(|ch| ch.is_ascii_hexdigit()))
}

fn resolve_geolocation_from_geoclue_blocking() -> Option<(String, String)> {
    let conn = DbusConnection::new_system().ok()?;
    let timeout = Duration::from_secs(8);

    let manager = conn.with_proxy(
        "org.freedesktop.GeoClue2",
        "/org/freedesktop/GeoClue2/Manager",
        timeout,
    );

    let (client_path,): (dbus::Path<'static>,) = manager
        .method_call("org.freedesktop.GeoClue2.Manager", "CreateClient", ())
        .ok()?;

    let client_path_owned = client_path.to_string();
    let client_proxy = conn.with_proxy(
        "org.freedesktop.GeoClue2",
        client_path_owned.clone(),
        timeout,
    );

    let _ = client_proxy.set(
        "org.freedesktop.GeoClue2.Client",
        "DesktopId",
        "agent-linux".to_string(),
    );
    let _ = client_proxy.set(
        "org.freedesktop.GeoClue2.Client",
        "RequestedAccuracyLevel",
        6u32,
    );

    let _start_result: Result<(), _> =
        client_proxy.method_call("org.freedesktop.GeoClue2.Client", "Start", ());

    let location_path: dbus::Path<'static> = client_proxy
        .get("org.freedesktop.GeoClue2.Client", "Location")
        .ok()?;

    let location_proxy = conn.with_proxy("org.freedesktop.GeoClue2", location_path, timeout);
    let lat: f64 = location_proxy
        .get("org.freedesktop.GeoClue2.Location", "Latitude")
        .ok()?;
    let long: f64 = location_proxy
        .get("org.freedesktop.GeoClue2.Location", "Longitude")
        .ok()?;

    let _stop_result: Result<(), _> =
        client_proxy.method_call("org.freedesktop.GeoClue2.Client", "Stop", ());
    let _delete_result: Result<(), _> = manager.method_call(
        "org.freedesktop.GeoClue2.Manager",
        "DeleteClient",
        (client_path,),
    );

    if !lat.is_finite() || !long.is_finite() {
        return None;
    }

    Some((format!("{lat:.6}"), format!("{long:.6}")))
}

fn resolve_geolocation_from_python_blocking() -> Option<(String, String)> {
    // Try geocoder.ip('me') first, then fall back to stdlib-only HTTP lookup
    // so systemd deployments don't require extra Python packages.
    let py_script = r#"import json
import urllib.request

def print_coords(lat, lon):
    try:
        print(f"{float(lat):.6f},{float(lon):.6f}")
    except Exception:
        pass

ok = False
try:
    import geocoder  # optional dependency
    g = geocoder.ip('me')
    if g and g.latlng and len(g.latlng) == 2:
        print_coords(g.latlng[0], g.latlng[1])
        ok = True
except Exception:
    pass

if not ok:
    try:
        with urllib.request.urlopen('https://ipapi.co/json/', timeout=5) as resp:
            payload = json.loads(resp.read().decode('utf-8', errors='ignore'))
            lat = payload.get('latitude')
            lon = payload.get('longitude')
            if lat is not None and lon is not None:
                print_coords(lat, lon)
    except Exception:
        pass
"#;

    let output = run_command_capture(&["python3", "-c", py_script])
        .or_else(|| run_command_capture(&["python", "-c", py_script]))?;

    let (lat_raw, long_raw) = output.trim().split_once(',')?;
    let lat = lat_raw.trim().parse::<f64>().ok()?;
    let long = long_raw.trim().parse::<f64>().ok()?;
    if !lat.is_finite() || !long.is_finite() {
        return None;
    }

    Some((format!("{lat:.6}"), format!("{long:.6}")))
}

fn read_network_totals() -> Option<(u64, u64)> {
    let content = fs::read_to_string("/proc/net/dev").ok()?;
    let mut total_received = 0u64;
    let mut total_sent = 0u64;

    for line in content.lines().skip(2) {
        let (iface, data) = line.split_once(':')?;
        let iface = iface.trim();
        if iface == "lo" {
            continue;
        }

        let cols = data.split_whitespace().collect::<Vec<_>>();
        if cols.len() < 16 {
            continue;
        }

        let received = cols[0].parse::<u64>().ok()?;
        let sent = cols[8].parse::<u64>().ok()?;
        total_received = total_received.saturating_add(received);
        total_sent = total_sent.saturating_add(sent);
    }

    Some((total_received, total_sent))
}

fn signaling_fingerprint(payload: &SignalingMessagePayload) -> String {
    let candidate = payload
        .candidate
        .as_ref()
        .map(|candidate| {
            format!(
                "{}|{:?}|{:?}",
                candidate.candidate, candidate.sdp_mid, candidate.sdp_mline_index
            )
        })
        .unwrap_or_default();

    format!(
        "{}|{}|{}|{}|{}",
        payload.session_id,
        payload.device_id,
        payload.signal_type,
        payload.sdp.as_deref().unwrap_or_default(),
        candidate
    )
}

fn mouse_move_stale_drop_ms() -> i64 {
    // Keep mouse move coalescing, but tolerate higher RTT by default.
    // Set to 0 to disable stale dropping entirely.
    std::env::var("AGENT_INPUT_MOUSE_MOVE_STALE_DROP_MS")
        .ok()
        .and_then(|value| value.parse::<i64>().ok())
        .unwrap_or(500)
        .max(0)
}

fn signaling_fingerprint_from_value(payload: &serde_json::Value) -> String {
    let session_id = payload
        .get("session_id")
        .and_then(|value| value.as_str())
        .unwrap_or_default();
    let device_id = payload
        .get("device_id")
        .and_then(|value| value.as_str())
        .unwrap_or_default();
    let signal_type = payload
        .get("signal_type")
        .and_then(|value| value.as_str())
        .unwrap_or_default();
    let sdp = payload.get("sdp").and_then(|value| value.as_str()).unwrap_or_default();
    let candidate = payload
        .get("candidate")
        .and_then(|value| value.as_object())
        .map(|candidate| {
            format!(
                "{}|{:?}|{:?}",
                candidate
                    .get("candidate")
                    .and_then(|value| value.as_str())
                    .unwrap_or_default(),
                candidate.get("sdp_mid").and_then(|value| value.as_str()),
                candidate.get("sdp_mline_index").and_then(|value| value.as_u64())
            )
        })
        .unwrap_or_default();

    format!("{session_id}|{device_id}|{signal_type}|{sdp}|{candidate}")
}

fn is_command_available(command: &str) -> bool {
    std::process::Command::new(command)
        .arg("--version")
        .output()
        .is_ok()
        || std::process::Command::new("which")
            .arg(command)
            .output()
            .map(|output| output.status.success())
            .unwrap_or(false)
}
