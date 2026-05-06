use std::{env, fs, path::Path};

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone)]
pub struct AppConfig {
    pub device_id: String,
    #[allow(dead_code)]
    pub serial_number: Option<String>,
    pub device_name: Option<String>,
    pub tenant_id: Option<String>,
    pub mqtt_host: String,
    pub mqtt_port: u16,
    pub mqtt_client_id: String,
    pub mqtt_username: Option<String>,
    pub mqtt_password: Option<String>,
    pub mqtt_qos: u8,
    pub heartbeat_interval_seconds: u64,
    pub mqtt_presence_topic: String,
    pub mqtt_telemetry_topic: String,
    pub mqtt_inventory_topic: String,
    pub mqtt_commands_topic: String,
    pub mqtt_command_acks_topic: String,
    pub mqtt_command_results_topic: String,
    pub mqtt_remote_session_topic: String,
    pub mqtt_remote_signaling_topic: String,
    pub geolocation_enabled: bool,
    pub geolocation_provider_url: Option<String>,
    pub geolocation_api_key: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StoredAgentConfig {
    pub device_id: String,
    pub serial_number: Option<String>,
    pub device_name: Option<String>,
    pub tenant_id: Option<String>,
    pub mqtt: StoredMqttConfig,
    pub geolocation: Option<StoredGeolocationConfig>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StoredGeolocationConfig {
    pub enabled: Option<bool>,
    pub provider_url: Option<String>,
    pub api_key: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StoredMqttConfig {
    pub enabled: bool,
    pub broker_url: String,
    pub client_id: String,
    pub username: Option<String>,
    pub password: Option<String>,
    pub qos: Option<u8>,
    pub heartbeat_interval_seconds: Option<u64>,
    pub topics: Option<StoredMqttTopics>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StoredMqttTopics {
    pub presence: Option<String>,
    pub telemetry: Option<String>,
    pub inventory: Option<String>,
    pub commands: Option<String>,
    pub command_acks: Option<String>,
    pub command_results: Option<String>,
    pub remote_session: Option<String>,
    pub remote_signaling: Option<String>,
}

impl AppConfig {
    pub fn from_env_or_file() -> Result<Self> {
        if let Ok(config_path) = env::var("AGENT_CONFIG_PATH") {
            return Self::from_file(config_path);
        }

        if Path::new("agent_config.json").exists() {
            return Self::from_file("agent_config.json");
        }

        Self::from_env()
    }

    pub fn from_file<P: AsRef<Path>>(path: P) -> Result<Self> {
        let path_ref = path.as_ref();

        let raw = fs::read_to_string(path_ref)
            .with_context(|| format!("failed to read config file: {}", path_ref.display()))?;

        let stored: StoredAgentConfig = serde_json::from_str(&raw)
            .with_context(|| format!("failed to parse config file: {}", path_ref.display()))?;

        if !stored.mqtt.enabled {
            anyhow::bail!("mqtt is disabled in config file");
        }

        let (mqtt_host, mqtt_port) = parse_broker_url(&stored.mqtt.broker_url)?;

        let device_id = stored.device_id;
        let mqtt_presence_topic = stored
            .mqtt
            .topics
            .as_ref()
            .and_then(|topics| topics.presence.as_deref())
            .map(|template| render_topic_template(template, &device_id))
            .transpose()?
            .unwrap_or_else(|| default_presence_topic(&device_id));
        let mqtt_telemetry_topic = stored
            .mqtt
            .topics
            .as_ref()
            .and_then(|topics| topics.telemetry.as_deref())
            .map(|template| render_topic_template(template, &device_id))
            .transpose()?
            .unwrap_or_else(|| default_telemetry_topic(&device_id));
        let mqtt_inventory_topic = stored
            .mqtt
            .topics
            .as_ref()
            .and_then(|topics| topics.inventory.as_deref())
            .map(|template| render_topic_template(template, &device_id))
            .transpose()?
            .unwrap_or_else(|| default_inventory_topic(&device_id));
        let mqtt_commands_topic = stored
            .mqtt
            .topics
            .as_ref()
            .and_then(|topics| topics.commands.as_deref())
            .map(|template| render_topic_template(template, &device_id))
            .transpose()?
            .unwrap_or_else(|| default_commands_topic(&device_id));
        let mqtt_command_acks_topic = stored
            .mqtt
            .topics
            .as_ref()
            .and_then(|topics| topics.command_acks.as_deref())
            .map(|template| render_topic_template(template, &device_id))
            .transpose()?
            .unwrap_or_else(|| default_command_acks_topic(&device_id));
        let mqtt_command_results_topic = stored
            .mqtt
            .topics
            .as_ref()
            .and_then(|topics| topics.command_results.as_deref())
            .map(|template| render_topic_template(template, &device_id))
            .transpose()?
            .unwrap_or_else(|| default_command_results_topic(&device_id));
        let mqtt_remote_session_topic = stored
            .mqtt
            .topics
            .as_ref()
            .and_then(|topics| topics.remote_session.as_deref())
            .map(|template| render_topic_template(template, &device_id))
            .transpose()?
            .unwrap_or_else(|| default_remote_session_topic(&device_id));
        let mqtt_remote_signaling_topic = stored
            .mqtt
            .topics
            .as_ref()
            .and_then(|topics| topics.remote_signaling.as_deref())
            .map(|template| render_topic_template(template, &device_id))
            .transpose()?
            .unwrap_or_else(|| default_remote_signaling_topic(&device_id));
        let geolocation_api_key = stored
            .geolocation
            .as_ref()
            .and_then(|geo| geo.api_key.as_deref())
            .map(str::trim)
            .filter(|v| !v.is_empty())
            .map(str::to_string);
        let geolocation_provider_url = stored
            .geolocation
            .as_ref()
            .and_then(|geo| geo.provider_url.as_deref())
            .map(str::trim)
            .filter(|v| !v.is_empty())
            .map(str::to_string)
            .or_else(|| Some(default_geolocation_provider_url()));
        let geolocation_enabled = stored
            .geolocation
            .as_ref()
            .and_then(|geo| geo.enabled)
            .unwrap_or(true);

        Ok(Self {
            device_id,
            serial_number: stored.serial_number,
            device_name: stored.device_name,
            tenant_id: stored.tenant_id,
            mqtt_host,
            mqtt_port,
            mqtt_client_id: stored.mqtt.client_id,
            mqtt_username: stored.mqtt.username.filter(|v| !v.trim().is_empty()),
            mqtt_password: stored.mqtt.password.filter(|v| !v.trim().is_empty()),
            mqtt_qos: stored.mqtt.qos.unwrap_or(1),
            heartbeat_interval_seconds: stored.mqtt.heartbeat_interval_seconds.unwrap_or(60),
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

    pub fn from_env() -> Result<Self> {
        let device_id = get_env("DEVICE_ID")?;
        let serial_number = env::var("SERIAL_NUMBER").ok().filter(|v| !v.trim().is_empty());
        let device_name = env::var("DEVICE_NAME").ok().filter(|v| !v.trim().is_empty());
        let tenant_id = env::var("TENANT_ID").ok().filter(|v| !v.trim().is_empty());
        let mqtt_host = get_env("MQTT_HOST")?;
        let mqtt_port = get_env_or("MQTT_PORT", "1883".to_string())
            .parse::<u16>()
            .context("MQTT_PORT must be a valid u16")?;
        let mqtt_client_id = get_env_or("MQTT_CLIENT_ID", format!("agent-{device_id}"));
        let mqtt_username = env::var("MQTT_USERNAME").ok().filter(|v| !v.trim().is_empty());
        let mqtt_password = env::var("MQTT_PASSWORD").ok().filter(|v| !v.trim().is_empty());
        let mqtt_qos = get_env_or("MQTT_QOS", "1".to_string())
            .parse::<u8>()
            .context("MQTT_QOS must be a valid u8")?;
        let heartbeat_interval_seconds = get_env_or("MQTT_HEARTBEAT_INTERVAL_SECONDS", "60".to_string())
            .parse::<u64>()
            .context("MQTT_HEARTBEAT_INTERVAL_SECONDS must be a valid u64")?;
        let mqtt_presence_topic = get_env_or(
            "MQTT_PRESENCE_TOPIC_TEMPLATE",
            default_presence_topic(&device_id),
        );
        let mqtt_telemetry_topic = get_env_or(
            "MQTT_TELEMETRY_TOPIC_TEMPLATE",
            default_telemetry_topic(&device_id),
        );
        let mqtt_inventory_topic = get_env_or(
            "MQTT_INVENTORY_TOPIC_TEMPLATE",
            default_inventory_topic(&device_id),
        );
        let mqtt_commands_topic = get_env_or(
            "MQTT_COMMANDS_TOPIC_TEMPLATE",
            default_commands_topic(&device_id),
        );
        let mqtt_command_acks_topic = get_env_or(
            "MQTT_COMMAND_ACKS_TOPIC_TEMPLATE",
            default_command_acks_topic(&device_id),
        );
        let mqtt_command_results_topic = get_env_or(
            "MQTT_COMMAND_RESULTS_TOPIC_TEMPLATE",
            default_command_results_topic(&device_id),
        );
        let mqtt_remote_session_topic = get_env_or(
            "MQTT_REMOTE_SESSION_TOPIC_TEMPLATE",
            default_remote_session_topic(&device_id),
        );
        let mqtt_remote_signaling_topic = get_env_or(
            "MQTT_REMOTE_SIGNALING_TOPIC_TEMPLATE",
            default_remote_signaling_topic(&device_id),
        );
        let geolocation_api_key = env::var("AGENT_GEOLOCATION_API_KEY")
            .ok()
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty());
        let geolocation_provider_url = Some(get_env_or(
            "AGENT_GEOLOCATION_PROVIDER_URL",
            default_geolocation_provider_url(),
        ));
        let geolocation_enabled = env_bool_or("AGENT_GEOLOCATION_ENABLED", true);
        let mqtt_presence_topic = render_topic_template(&mqtt_presence_topic, &device_id)?;
        let mqtt_telemetry_topic = render_topic_template(&mqtt_telemetry_topic, &device_id)?;
        let mqtt_inventory_topic = render_topic_template(&mqtt_inventory_topic, &device_id)?;
        let mqtt_commands_topic = render_topic_template(&mqtt_commands_topic, &device_id)?;
        let mqtt_command_acks_topic =
            render_topic_template(&mqtt_command_acks_topic, &device_id)?;
        let mqtt_command_results_topic =
            render_topic_template(&mqtt_command_results_topic, &device_id)?;
        let mqtt_remote_session_topic =
            render_topic_template(&mqtt_remote_session_topic, &device_id)?;
        let mqtt_remote_signaling_topic =
            render_topic_template(&mqtt_remote_signaling_topic, &device_id)?;

        Ok(Self {
            device_id,
            serial_number,
            device_name,
            tenant_id,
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

    pub fn to_stored_config(&self) -> StoredAgentConfig {
        let broker_url = format!("tcp://{}:{}", self.mqtt_host, self.mqtt_port);

        StoredAgentConfig {
            device_id: self.device_id.clone(),
            serial_number: self.serial_number.clone(),
            device_name: self.device_name.clone(),
            tenant_id: self.tenant_id.clone(),
            mqtt: StoredMqttConfig {
                enabled: true,
                broker_url,
                client_id: self.mqtt_client_id.clone(),
                username: self.mqtt_username.clone(),
                password: self.mqtt_password.clone(),
                qos: Some(self.mqtt_qos),
                heartbeat_interval_seconds: Some(self.heartbeat_interval_seconds),
                topics: Some(StoredMqttTopics {
                    presence: Some(self.mqtt_presence_topic.clone()),
                    telemetry: Some(self.mqtt_telemetry_topic.clone()),
                    inventory: Some(self.mqtt_inventory_topic.clone()),
                    commands: Some(self.mqtt_commands_topic.clone()),
                    command_acks: Some(self.mqtt_command_acks_topic.clone()),
                    command_results: Some(self.mqtt_command_results_topic.clone()),
                    remote_session: Some(self.mqtt_remote_session_topic.clone()),
                    remote_signaling: Some(self.mqtt_remote_signaling_topic.clone()),
                }),
            },
            geolocation: Some(StoredGeolocationConfig {
                enabled: Some(self.geolocation_enabled),
                provider_url: self.geolocation_provider_url.clone(),
                api_key: self.geolocation_api_key.clone(),
            }),
        }
    }

    pub fn write_full_config_file<P: AsRef<Path>>(&self, path: P) -> Result<()> {
        let stored = self.to_stored_config();
        let serialized = serde_json::to_string_pretty(&stored)
            .context("failed to serialize full config")?;
        fs::write(path.as_ref(), format!("{serialized}\n"))
            .with_context(|| format!("failed to write full config file: {}", path.as_ref().display()))
    }

    pub fn presence_topic(&self) -> String {
        self.mqtt_presence_topic.clone()
    }

    pub fn telemetry_topic(&self) -> String {
        self.mqtt_telemetry_topic.clone()
    }

    pub fn inventory_topic(&self) -> String {
        self.mqtt_inventory_topic.clone()
    }

    pub fn commands_topic(&self) -> String {
        self.mqtt_commands_topic.clone()
    }

    pub fn command_acks_topic(&self) -> String {
        self.mqtt_command_acks_topic.clone()
    }

    pub fn command_results_topic(&self) -> String {
        self.mqtt_command_results_topic.clone()
    }

    pub fn remote_session_topic(&self) -> String {
        self.mqtt_remote_session_topic.clone()
    }

    pub fn remote_signaling_topic(&self) -> String {
        self.mqtt_remote_signaling_topic.clone()
    }
}

fn default_presence_topic(device_id: &str) -> String {
    format!("dms/v1/devices/{device_id}/presence")
}

fn default_telemetry_topic(device_id: &str) -> String {
    format!("dms/v1/devices/{device_id}/telemetry")
}

fn default_inventory_topic(device_id: &str) -> String {
    format!("dms/v1/devices/{device_id}/inventory")
}

fn default_commands_topic(device_id: &str) -> String {
    format!("dms/v1/devices/{device_id}/commands")
}

fn default_command_acks_topic(device_id: &str) -> String {
    format!("dms/v1/devices/{device_id}/command-acks")
}

fn default_command_results_topic(device_id: &str) -> String {
    format!("dms/v1/devices/{device_id}/command-results")
}

fn default_remote_session_topic(device_id: &str) -> String {
    format!("dms/v1/devices/{device_id}/remote-session")
}

fn default_remote_signaling_topic(device_id: &str) -> String {
    format!("dms/v1/devices/{device_id}/remote-signaling")
}

fn render_topic_template(template: &str, device_id: &str) -> Result<String> {
    let template = template.trim();

    if template.is_empty() {
        anyhow::bail!("mqtt topic template must not be empty");
    }

    Ok(template.replace("{device_id}", device_id))
}

fn parse_broker_url(url: &str) -> Result<(String, u16)> {
    let url = url.trim();

    let without_scheme = url
        .strip_prefix("tcp://")
        .ok_or_else(|| anyhow::anyhow!("invalid broker_url, must start with tcp://"))?;

    let (host, port_str) = without_scheme
        .rsplit_once(':')
        .ok_or_else(|| anyhow::anyhow!("invalid broker_url format, expected tcp://host:port"))?;

    if host.trim().is_empty() {
        anyhow::bail!("broker_url host is empty");
    }

    let port = port_str
        .parse::<u16>()
        .context("broker_url port must be a valid u16")?;

    Ok((host.to_string(), port))
}

fn get_env(key: &str) -> Result<String> {
    env::var(key)
        .with_context(|| format!("missing required environment variable: {key}"))
        .map(|v| v.trim().to_string())
        .and_then(|v| {
            if v.is_empty() {
                anyhow::bail!("environment variable {key} must not be empty");
            }
            Ok(v)
        })
}

fn get_env_or(key: &str, default: String) -> String {
    env::var(key)
        .ok()
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
        .unwrap_or(default)
}

fn env_bool_or(key: &str, default: bool) -> bool {
    match env::var(key) {
        Ok(value) => match value.trim().to_ascii_lowercase().as_str() {
            "1" | "true" | "yes" | "on" => true,
            "0" | "false" | "no" | "off" => false,
            _ => default,
        },
        Err(_) => default,
    }
}

fn default_geolocation_provider_url() -> String {
    "https://www.googleapis.com/geolocation/v1/geolocate".to_string()
}

// ── Public helpers used by enrollment module ──────────────────────────────────

pub fn parse_broker_url_pub(url: &str) -> Result<(String, u16)> {
    parse_broker_url(url)
}

pub fn render_topic_template_pub(template: &str, device_id: &str) -> Result<String> {
    render_topic_template(template, device_id)
}

pub fn default_presence_topic_pub(device_id: &str) -> String {
    default_presence_topic(device_id)
}

pub fn default_telemetry_topic_pub(device_id: &str) -> String {
    default_telemetry_topic(device_id)
}

pub fn default_inventory_topic_pub(device_id: &str) -> String {
    default_inventory_topic(device_id)
}

pub fn default_commands_topic_pub(device_id: &str) -> String {
    default_commands_topic(device_id)
}

pub fn default_command_acks_topic_pub(device_id: &str) -> String {
    default_command_acks_topic(device_id)
}

pub fn default_command_results_topic_pub(device_id: &str) -> String {
    default_command_results_topic(device_id)
}

pub fn default_remote_session_topic_pub(device_id: &str) -> String {
    default_remote_session_topic(device_id)
}

pub fn default_remote_signaling_topic_pub(device_id: &str) -> String {
    default_remote_signaling_topic(device_id)
}

pub fn default_geolocation_provider_url_pub() -> String {
    default_geolocation_provider_url()
}

/// Returns `true` when the config file contains only `token` + `tenant_id`
/// (enrollment mode), rather than a full MQTT config.
pub fn is_enrollment_config(raw: &str) -> bool {
    if let Ok(val) = serde_json::from_str::<serde_json::Value>(raw) {
        return val.get("token").is_some() && val.get("mqtt").is_none();
    }
    false
}
