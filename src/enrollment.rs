/// Device enrollment flow.
///
/// When `agent_config.json` contains only `token` + `tenant_id`, the agent performs
/// a one-time enrollment call to the DMS backend to obtain full MQTT credentials,
/// then starts normally.

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::process::Command;
use tracing::{info, warn};

use crate::config::AppConfig;

const ENROLLMENT_URL: &str =
    "https://apidms.sentuhdigital.id/api/v1/device-enrollment-tokens/consume";
const ENROLLMENT_SECRET_HEADER: &str = "X-Enrollment-Secret";
const ENROLLMENT_SECRET_VALUE: &str = "AGENTPUBLISH";

// ── Stored enrollment config (minimal agent_config.json) ─────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StoredEnrollmentConfig {
    pub token: String,
    pub tenant_id: String,
    /// Optional override for the enrollment endpoint URL.
    pub enrollment_url: Option<String>,
    /// Geolocation settings forwarded to AppConfig after enrollment.
    pub geolocation: Option<StoredEnrollmentGeolocation>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StoredEnrollmentGeolocation {
    pub enabled: Option<bool>,
    pub provider_url: Option<String>,
    pub api_key: Option<String>,
}

// ── HTTP request body ─────────────────────────────────────────────────────────

#[derive(Debug, Serialize)]
struct EnrollmentRequest {
    token: String,
    tenant_id: String,
    ip_address: String,
    firmware: String,
    hostname: String,
    agent_version: String,
    os_name: String,
    os_version: String,
    manufacturer: String,
    model: String,
}

// ── HTTP response body ────────────────────────────────────────────────────────

#[derive(Debug, Deserialize)]
pub struct EnrollmentApiResponse {
    #[allow(dead_code)]
    pub status: Option<u16>,
    #[allow(dead_code)]
    pub message: Option<String>,
    pub data: EnrollmentResponse,
}

#[derive(Debug, Deserialize)]
pub struct EnrollmentResponse {
    /// Provisioned device UUID.
    pub device_id: String,
    pub serial_number: Option<String>,
    pub device_name: Option<String>,
    pub tenant_id: Option<String>,
    /// MQTT broker URL e.g. "tcp://host:1883".
    pub mqtt_broker_url: Option<String>,
    #[serde(alias = "broker_url")]
    pub broker_url: Option<String>,
    pub mqtt_client_id: Option<String>,
    #[serde(alias = "client_id")]
    pub client_id: Option<String>,
    pub mqtt_username: Option<String>,
    #[serde(alias = "username")]
    pub username: Option<String>,
    pub mqtt_password: Option<String>,
    #[serde(alias = "password")]
    pub password: Option<String>,
    pub mqtt_qos: Option<u8>,
    pub topics: Option<EnrollmentTopics>,
    /// Some APIs return nested mqtt block instead of flat fields.
    pub mqtt: Option<EnrollmentMqttBlock>,
}

#[derive(Debug, Deserialize)]
pub struct EnrollmentMqttBlock {
    #[allow(dead_code)]
    pub enabled: Option<bool>,
    pub broker_url: Option<String>,
    pub client_id: Option<String>,
    pub username: Option<String>,
    pub password: Option<String>,
    pub qos: Option<u8>,
    pub heartbeat_interval_seconds: Option<u64>,
    pub topics: Option<EnrollmentTopics>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct EnrollmentTopics {
    pub presence: Option<String>,
    pub telemetry: Option<String>,
    pub inventory: Option<String>,
    pub commands: Option<String>,
    pub command_acks: Option<String>,
    pub command_results: Option<String>,
    pub remote_session: Option<String>,
    pub remote_signaling: Option<String>,
}

// ── System info helpers ───────────────────────────────────────────────────────

fn collect_ip_address() -> String {
    // Try primary route interface IP via `ip route get 1.1.1.1`
    if let Ok(out) = Command::new("ip").args(["route", "get", "1.1.1.1"]).output() {
        let text = String::from_utf8_lossy(&out.stdout);
        for part in text.split_whitespace() {
            if let Ok(addr) = part.parse::<std::net::Ipv4Addr>() {
                let s = addr.to_string();
                if !s.starts_with("127.") {
                    return s;
                }
            }
        }
    }
    // Fall back to reading /proc/net/route
    if let Ok(content) = std::fs::read_to_string("/proc/net/route") {
        for line in content.lines().skip(1) {
            let cols: Vec<&str> = line.split_whitespace().collect();
            if cols.len() < 8 || cols[1] == "00000000" {
                continue;
            }
            if let Ok(iface_path) = std::fs::read_to_string(
                format!("/sys/class/net/{}/address", cols[0]),
            ) {
                let _ = iface_path;
            }
            // Best-effort: return the interface name parsed from /proc/net/if_inet6 or skip
        }
    }
    "unknown".to_string()
}

fn collect_hostname() -> String {
    // Try `hostname` command first
    if let Ok(out) = Command::new("hostname").output() {
        let s = String::from_utf8_lossy(&out.stdout).trim().to_string();
        if !s.is_empty() {
            return s;
        }
    }
    // Fall back to /etc/hostname
    std::fs::read_to_string("/etc/hostname")
        .unwrap_or_default()
        .trim()
        .to_string()
}

fn collect_os_info() -> (String, String) {
    let mut os_name = String::from("Linux");
    let mut os_version = String::new();
    if let Ok(content) = std::fs::read_to_string("/etc/os-release") {
        for line in content.lines() {
            if let Some(val) = line.strip_prefix("PRETTY_NAME=") {
                os_name = val.trim_matches('"').to_string();
            } else if let Some(val) = line.strip_prefix("VERSION_ID=") {
                os_version = val.trim_matches('"').to_string();
            }
        }
    }
    (os_name, os_version)
}

fn collect_manufacturer() -> String {
    std::fs::read_to_string("/sys/class/dmi/id/sys_vendor")
        .or_else(|_| std::fs::read_to_string("/sys/class/dmi/id/board_vendor"))
        .unwrap_or_default()
        .trim()
        .to_string()
}

fn collect_model() -> String {
    std::fs::read_to_string("/sys/class/dmi/id/product_name")
        .unwrap_or_default()
        .trim()
        .to_string()
}

fn firmware_string() -> String {
    format!("linux-agent-{}", env!("CARGO_PKG_VERSION"))
}

// ── Core enrollment function ──────────────────────────────────────────────────

pub async fn perform_enrollment(cfg: &StoredEnrollmentConfig) -> Result<AppConfig> {
    let ip_address = collect_ip_address();
    let hostname = collect_hostname();
    let (os_name, os_version) = collect_os_info();
    let manufacturer = collect_manufacturer();
    let model = collect_model();
    let agent_version = env!("CARGO_PKG_VERSION").to_string();
    let firmware = firmware_string();

    let url = cfg
        .enrollment_url
        .as_deref()
        .unwrap_or(ENROLLMENT_URL)
        .to_string();

    let request_body = EnrollmentRequest {
        token: cfg.token.clone(),
        tenant_id: cfg.tenant_id.clone(),
        ip_address: ip_address.clone(),
        firmware,
        hostname: hostname.clone(),
        agent_version: agent_version.clone(),
        os_name: os_name.clone(),
        os_version: os_version.clone(),
        manufacturer: manufacturer.clone(),
        model: model.clone(),
    };

    info!(
        url = %url,
        hostname = %hostname,
        ip_address = %ip_address,
        os_name = %os_name,
        os_version = %os_version,
        manufacturer = %manufacturer,
        model = %model,
        agent_version = %agent_version,
        "performing device enrollment"
    );

    let http = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(30))
        .build()
        .context("failed to build HTTP client for enrollment")?;

    let response = http
        .post(&url)
        .header("Content-Type", "application/json")
        .header(ENROLLMENT_SECRET_HEADER, ENROLLMENT_SECRET_VALUE)
        .json(&request_body)
        .send()
        .await
        .context("enrollment HTTP request failed")?;

    let status = response.status();
    let body = response
        .text()
        .await
        .context("failed to read enrollment response body")?;

    if !status.is_success() {
        anyhow::bail!(
            "enrollment request failed with status {}: {}",
            status,
            body.chars().take(500).collect::<String>()
        );
    }

    let envelope: EnrollmentApiResponse = serde_json::from_str(&body)
        .with_context(|| format!("failed to parse enrollment response: {body}"))?;

    let enrollment = envelope.data;

    info!(
        device_id = %enrollment.device_id,
        "enrollment successful"
    );

    build_app_config_from_enrollment(enrollment, cfg)
}

fn build_app_config_from_enrollment(
    resp: EnrollmentResponse,
    cfg: &StoredEnrollmentConfig,
) -> Result<AppConfig> {
    // Flatten: prefer top-level fields, fall back to nested mqtt block.
    let mqtt = resp.mqtt.as_ref();

    let broker_url = resp
        .mqtt_broker_url
        .or(resp.broker_url)
        .or_else(|| mqtt.and_then(|m| m.broker_url.clone()))
        .context("enrollment response missing mqtt broker URL")?;

    let (mqtt_host, mqtt_port) = crate::config::parse_broker_url_pub(&broker_url)?;

    let device_id = resp.device_id.clone();

    let mqtt_client_id = resp
        .mqtt_client_id
        .or(resp.client_id)
        .or_else(|| mqtt.and_then(|m| m.client_id.clone()))
        .unwrap_or_else(|| format!("device-{device_id}"));

    let mqtt_username = resp
        .mqtt_username
        .or(resp.username)
        .or_else(|| mqtt.and_then(|m| m.username.clone()))
        .filter(|v| !v.trim().is_empty());

    let mqtt_password = resp
        .mqtt_password
        .or(resp.password)
        .or_else(|| mqtt.and_then(|m| m.password.clone()))
        .filter(|v| !v.trim().is_empty());

    let mqtt_qos = resp
        .mqtt_qos
        .or_else(|| mqtt.and_then(|m| m.qos))
        .unwrap_or(1);

    let heartbeat_interval_seconds = mqtt
        .and_then(|m| m.heartbeat_interval_seconds)
        .unwrap_or(60);

    // Topics — from response or derive defaults
    let topics = resp
        .topics
        .or_else(|| mqtt.and_then(|m| m.topics.as_ref().cloned()))
        .unwrap_or_else(|| EnrollmentTopics {
            presence: None,
            telemetry: None,
            inventory: None,
            commands: None,
            command_acks: None,
            command_results: None,
            remote_session: None,
            remote_signaling: None,
        });

    let render = |tmpl: Option<String>, default_fn: fn(&str) -> String| -> Result<String> {
        match tmpl {
            Some(t) => crate::config::render_topic_template_pub(&t, &device_id),
            None => Ok(default_fn(&device_id)),
        }
    };

    let mqtt_presence_topic =
        render(topics.presence, crate::config::default_presence_topic_pub)?;
    let mqtt_telemetry_topic =
        render(topics.telemetry, crate::config::default_telemetry_topic_pub)?;
    let mqtt_inventory_topic =
        render(topics.inventory, crate::config::default_inventory_topic_pub)?;
    let mqtt_commands_topic =
        render(topics.commands, crate::config::default_commands_topic_pub)?;
    let mqtt_command_acks_topic =
        render(topics.command_acks, crate::config::default_command_acks_topic_pub)?;
    let mqtt_command_results_topic =
        render(topics.command_results, crate::config::default_command_results_topic_pub)?;
    let mqtt_remote_session_topic =
        render(topics.remote_session, crate::config::default_remote_session_topic_pub)?;
    let mqtt_remote_signaling_topic =
        render(topics.remote_signaling, crate::config::default_remote_signaling_topic_pub)?;

    // Geolocation
    let geo = cfg.geolocation.as_ref();
    let geolocation_api_key = geo
        .and_then(|g| g.api_key.as_deref())
        .map(str::trim)
        .filter(|v| !v.is_empty())
        .map(str::to_string);
    let geolocation_provider_url = geo
        .and_then(|g| g.provider_url.as_deref())
        .map(str::trim)
        .filter(|v| !v.is_empty())
        .map(str::to_string)
        .or_else(|| Some(crate::config::default_geolocation_provider_url_pub()));
    let geolocation_enabled = geo
        .and_then(|g| g.enabled)
        .unwrap_or(true);

    if mqtt_username.is_none() {
        warn!("enrollment response did not include mqtt username — connecting without credentials");
    }

    Ok(AppConfig {
        device_id,
        serial_number: resp.serial_number,
        device_name: resp.device_name,
        tenant_id: resp.tenant_id.or_else(|| Some(cfg.tenant_id.clone())),
        mqtt_host,
        mqtt_port,
        mqtt_client_id,
        mqtt_username,
        mqtt_password,
        mqtt_qos,
        heartbeat_interval_seconds,
        mqtt_presence_topic,
        mqtt_telemetry_topic,
        mqtt_inventory_topic,
        mqtt_commands_topic,
        mqtt_command_acks_topic,
        mqtt_command_results_topic,
        mqtt_remote_session_topic,
        mqtt_remote_signaling_topic,
        geolocation_enabled,
        geolocation_provider_url,
        geolocation_api_key,
    })
}
