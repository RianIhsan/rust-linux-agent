use std::sync::Arc;

use anyhow::Context;
use std::{env, fs, path::Path};
use tracing::{info, warn};

use crate::{
    capture::screen::ScreenCaptureHandle,
    config::AppConfig,
    enrollment,
    input::linux::LinuxInputController,
    mqtt::client::MqttRuntime,
    session::manager::SessionManager,
};

pub async fn run() -> anyhow::Result<()> {
    let config = load_config().await.context("failed to load config")?;

    info!(
        device_id = %config.device_id,
        mqtt_host = %config.mqtt_host,
        mqtt_port = config.mqtt_port,
        mqtt_client_id = %config.mqtt_client_id,
        mqtt_qos = config.mqtt_qos,
        heartbeat_interval_seconds = config.heartbeat_interval_seconds,
        "config loaded"
    );

    let capture_diagnostics = ScreenCaptureHandle::diagnostics().await;
    let input_diagnostics = LinuxInputController::diagnostics();
    let runtime_ready = capture_diagnostics.ready && input_diagnostics.ready;

    info!(
        backend = %capture_diagnostics.selected_backend,
        ready = capture_diagnostics.ready,
        real_backend_ready = capture_diagnostics.real_backend_ready,
        x_display = ?capture_diagnostics.x_display,
        session_type = ?capture_diagnostics.session_type,
        ffmpeg_available = capture_diagnostics.ffmpeg_available,
        xrandr_available = capture_diagnostics.xrandr_available,
        resolution = ?capture_diagnostics.active_resolution,
        reason = ?capture_diagnostics.reason,
        "screen capture diagnostics"
    );

    info!(
        backend = input_diagnostics.backend_name,
        ready = input_diagnostics.ready,
        session_type = ?input_diagnostics.session_type,
        xdotool_available = input_diagnostics.xdotool_available,
        reason = ?input_diagnostics.reason,
        "linux input diagnostics"
    );

    if runtime_ready {
        info!("agent runtime diagnostics: ready for end-to-end remote desktop testing");
    } else {
        warn!(
            capture_ready = capture_diagnostics.ready,
            input_ready = input_diagnostics.ready,
            "agent runtime diagnostics: not fully ready for end-to-end remote desktop testing"
        );
    }

    let session_manager = Arc::new(SessionManager::new(config.device_id.clone()));

    let runtime = MqttRuntime::new(config, session_manager).context("failed to create mqtt runtime")?;

    runtime.run().await
}

async fn load_config() -> anyhow::Result<AppConfig> {
    // Determine config file path
    let config_path = if let Ok(p) = env::var("AGENT_CONFIG_PATH") {
        Some(p)
    } else if Path::new("agent_config.json").exists() {
        Some("agent_config.json".to_string())
    } else {
        None
    };

    if let Some(ref path) = config_path {
        let raw = fs::read_to_string(path)
            .with_context(|| format!("failed to read config file: {path}"))?;

        if crate::config::is_enrollment_config(&raw) {
            // Enrollment mode: only token + tenant_id provided
            let enrollment_cfg: enrollment::StoredEnrollmentConfig =
                serde_json::from_str(&raw)
                    .with_context(|| format!("failed to parse enrollment config: {path}"))?;
            info!(
                tenant_id = %enrollment_cfg.tenant_id,
                "enrollment config detected — performing device enrollment"
            );
            let config = enrollment::perform_enrollment(&enrollment_cfg).await?;
            config
                .write_full_config_file(path)
                .with_context(|| format!("failed to persist enrolled config to {path}"))?;
            info!(
                config_path = %path,
                device_id = %config.device_id,
                "enrollment completed and persisted; next startup uses full config"
            );
            return Ok(config);
        }
    }

    // Full config mode (existing behaviour)
    AppConfig::from_env_or_file()
}
