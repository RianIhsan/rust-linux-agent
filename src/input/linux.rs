use std::sync::Mutex;
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use evdev::{
    uinput::VirtualDeviceBuilder, AttributeSet, EventType, InputEvent, Key, RelativeAxisType,
};
use tokio::process::Command;
use tracing::{info, warn};

use crate::models::remote_desktop::{
    ControlMessagePayload, KeyboardControlPayload, MouseButtonPayload, MouseMovePayload,
    MouseWheelPayload,
};

#[derive(Debug, Clone)]
pub struct LinuxInputDiagnostics {
    pub backend_name: &'static str,
    pub session_type: Option<String>,
    pub xdotool_available: bool,
    pub ready: bool,
    pub reason: Option<String>,
}

pub struct LinuxInputController {
    backend: InputBackend,
    // kept for ydotool fallback only
    ydotool_via_sg: bool,
    last_mouse_position: Mutex<Option<(u32, u32)>>,
    last_mouse_dispatch: Mutex<Option<Instant>>,
}

struct UinputBackend {
    keyboard: Mutex<evdev::uinput::VirtualDevice>,
    mouse: Mutex<evdev::uinput::VirtualDevice>,
    last_pos: Mutex<(i32, i32)>,
}

impl UinputBackend {
    fn new() -> anyhow::Result<Self> {
        let keyboard = build_uinput_keyboard()?;
        let mouse = build_uinput_mouse()?;
        Ok(Self {
            keyboard: Mutex::new(keyboard),
            mouse: Mutex::new(mouse),
            last_pos: Mutex::new((0, 0)),
        })
    }

    fn key_event(&self, key: Key, pressed: bool) -> Result<()> {
        let value = if pressed { 1 } else { 0 };
        self.keyboard
            .lock()
            .unwrap()
            .emit(&[
                InputEvent::new(EventType::KEY, key.code(), value),
                InputEvent::new(EventType::SYNCHRONIZATION, 0, 0),
            ])
            .context("uinput key event failed")
    }

    fn mouse_move_to(&self, x: i32, y: i32) -> Result<()> {
        let (dx, dy) = {
            let mut last = self.last_pos.lock().unwrap();
            let delta = (x - last.0, y - last.1);
            *last = (x, y);
            delta
        };
        if dx == 0 && dy == 0 {
            return Ok(());
        }
        self.mouse
            .lock()
            .unwrap()
            .emit(&[
                InputEvent::new(EventType::RELATIVE, RelativeAxisType::REL_X.0, dx),
                InputEvent::new(EventType::RELATIVE, RelativeAxisType::REL_Y.0, dy),
                InputEvent::new(EventType::SYNCHRONIZATION, 0, 0),
            ])
            .context("uinput mouse move failed")
    }

    fn mouse_button_event(&self, button: Key, pressed: bool) -> Result<()> {
        let value = if pressed { 1 } else { 0 };
        self.mouse
            .lock()
            .unwrap()
            .emit(&[
                InputEvent::new(EventType::KEY, button.code(), value),
                InputEvent::new(EventType::SYNCHRONIZATION, 0, 0),
            ])
            .context("uinput mouse button event failed")
    }

    fn mouse_scroll(&self, steps: i32) -> Result<()> {
        self.mouse
            .lock()
            .unwrap()
            .emit(&[
                InputEvent::new(EventType::RELATIVE, RelativeAxisType::REL_WHEEL.0, steps),
                InputEvent::new(EventType::SYNCHRONIZATION, 0, 0),
            ])
            .context("uinput mouse scroll failed")
    }
}

enum InputBackend {
    Uinput(UinputBackend),
    Xdotool,
    Ydotool,
    Noop(&'static str),
}

impl LinuxInputController {
    pub fn diagnostics() -> LinuxInputDiagnostics {
        let session_type = std::env::var("XDG_SESSION_TYPE")
            .ok()
            .filter(|value| !value.trim().is_empty());
        let xdotool_available = is_command_available("xdotool");
        let ydotool_available = is_command_available("ydotool");
        let ydotoold_active = ydotoold_running();
        let is_wayland = matches!(
            session_type.as_deref(),
            Some(value) if value.eq_ignore_ascii_case("wayland")
        );
        let xdotool_allowed = !is_wayland || allow_xdotool_on_wayland();

        let uinput_ok = uinput_accessible();
        let ydotool_ready = ydotool_available && (uinput_ok || ydotoold_active);
        if uinput_ok {
            LinuxInputDiagnostics {
                backend_name: "uinput",
                session_type,
                xdotool_available,
                ready: true,
                reason: None,
            }
        } else if is_wayland && ydotool_ready {
            LinuxInputDiagnostics {
                backend_name: "ydotool",
                session_type,
                xdotool_available,
                ready: true,
                reason: None,
            }
        } else if is_wayland && ydotool_available {
            LinuxInputDiagnostics {
                backend_name: "noop",
                session_type,
                xdotool_available,
                ready: false,
                reason: Some(
                    "ydotool is installed but backend is not ready; either start ydotoold (sudo systemctl enable --now ydotoold) or grant /dev/uinput access"
                        .to_string(),
                ),
            }
        } else if xdotool_available && xdotool_allowed {
            LinuxInputDiagnostics {
                backend_name: "xdotool",
                session_type,
                xdotool_available,
                ready: true,
                reason: None,
            }
        } else if xdotool_available {
            LinuxInputDiagnostics {
                backend_name: "noop",
                session_type,
                xdotool_available,
                ready: false,
                reason: Some(
                    "xdotool is running under a Wayland session and may not control the real desktop; install ydotool for Wayland input injection"
                        .to_string(),
                ),
            }
        } else {
            LinuxInputDiagnostics {
                backend_name: "noop",
                session_type,
                xdotool_available,
                ready: false,
                reason: Some("xdotool is not available".to_string()),
            }
        }
    }

    pub fn detect() -> Self {
        let session_type = std::env::var("XDG_SESSION_TYPE").unwrap_or_default();
        let is_wayland = session_type.eq_ignore_ascii_case("wayland");
        let force_xdotool_on_wayland = allow_xdotool_on_wayland();

        // Try uinput first — lowest latency, works on any session type
        if uinput_accessible() {
            match UinputBackend::new() {
                Ok(uinput) => {
                    info!(session_type = %session_type, "linux input backend selected: uinput (direct kernel injection)");
                    return Self {
                        backend: InputBackend::Uinput(uinput),
                        ydotool_via_sg: false,
                        last_mouse_position: Mutex::new(None),
                        last_mouse_dispatch: Mutex::new(None),
                    };
                }
                Err(err) => {
                    warn!(err = %err, "uinput device creation failed, falling back");
                }
            }
        }

        // Fallback: ydotool / xdotool
        let ydotool_installed = is_command_available("ydotool");
        let ydotoold_active = ydotoold_running();
        let ydotool_ready = ydotool_installed && (uinput_accessible() || ydotoold_active);

        let backend = if is_wayland && ydotool_ready {
            info!(session_type = %session_type, "linux input backend selected: ydotool (wayland-native)");
            InputBackend::Ydotool
        } else if is_wayland && ydotool_installed {
            warn!(
                session_type = %session_type,
                "linux input backend unavailable on Wayland: ydotool installed but backend not ready; start ydotoold (sudo systemctl enable --now ydotoold) or grant /dev/uinput access"
            );
            InputBackend::Noop("uinput_not_accessible")
        } else if is_command_available("xdotool")
            && (!is_wayland || force_xdotool_on_wayland)
        {
            info!(session_type = %session_type, "linux input backend selected: xdotool");
            InputBackend::Xdotool
        } else if is_wayland {
            warn!(
                session_type = %session_type,
                "linux input backend unavailable on Wayland: neither ydotool nor xdotool (forced) is available; install ydotool: sudo apt install ydotool && sudo systemctl enable --now ydotool"
            );
            InputBackend::Noop("wayland_no_input_backend")
        } else {
            warn!(
                session_type = %session_type,
                "linux input backend unavailable; falling back to noop"
            );
            InputBackend::Noop("xdotool_not_found")
        };

        let ydotool_via_sg = matches!(backend, InputBackend::Ydotool)
            && !ydotoold_active
            && !process_has_group("input");

        if matches!(backend, InputBackend::Ydotool) {
            info!(ydotool_via_sg, "linux input ydotool invocation mode selected");
        }

        Self {
            backend,
            ydotool_via_sg,
            last_mouse_position: Mutex::new(None),
            last_mouse_dispatch: Mutex::new(None),
        }
    }

    pub fn is_ready(&self) -> bool {
        !matches!(self.backend, InputBackend::Noop(_))
    }

    pub fn backend_name(&self) -> &'static str {
        match self.backend {
            InputBackend::Uinput(_) => "uinput",
            InputBackend::Xdotool => "xdotool",
            InputBackend::Ydotool => "ydotool",
            InputBackend::Noop(_) => "noop",
        }
    }

    pub fn backend_reason(&self) -> Option<&'static str> {
        match self.backend {
            InputBackend::Uinput(_) | InputBackend::Xdotool | InputBackend::Ydotool => None,
            InputBackend::Noop(reason) => Some(reason),
        }
    }

    pub async fn handle_control(
        &self,
        payload: &ControlMessagePayload,
        resolution: Option<(u32, u32)>,
    ) -> Result<()> {
        match payload {
            ControlMessagePayload::KeyboardKeyDown(payload) => {
                self.key_down(payload).await?;
            }
            ControlMessagePayload::KeyboardKeyUp(payload) => {
                self.key_up(payload).await?;
            }
            ControlMessagePayload::MouseMove(payload) => {
                self.mouse_move(payload, resolution).await?;
            }
            ControlMessagePayload::MouseDown(payload) => {
                self.mouse_down(payload, resolution).await?;
            }
            ControlMessagePayload::MouseUp(payload) => {
                self.mouse_up(payload, resolution).await?;
            }
            ControlMessagePayload::MouseClick(payload) => {
                self.mouse_down(payload, resolution).await?;
                self.mouse_up(payload, resolution).await?;
            }
            ControlMessagePayload::MouseWheel(payload) => {
                self.mouse_wheel(payload, resolution).await?;
            }
            ControlMessagePayload::ControlReady(_) => {}
        }

        Ok(())
    }

    async fn key_down(&self, payload: &KeyboardControlPayload) -> Result<()> {
        match &self.backend {
            InputBackend::Uinput(uinput) => {
                let Some(key) = map_code_to_evdev_key(&payload.code) else {
                    warn!(code = %payload.code, key = %payload.key, "unsupported keyboard key_down mapping for uinput");
                    return Ok(());
                };
                uinput.key_event(key, true)
            }
            InputBackend::Ydotool => {
                let Some(sequence) = build_ydotool_key_sequence(payload) else {
                    warn!(code = %payload.code, key = %payload.key, "unsupported keyboard key_down mapping for ydotool");
                    return Ok(());
                };
                // ydotool legacy+daemon both accept key sequences like "ctrl+alt+r".
                self.run_ydotool(["key", "--key-delay", "0", &sequence]).await
            }
            InputBackend::Xdotool => {
                let Some(key) = map_keyboard_key(payload) else {
                    warn!(code = %payload.code, key = %payload.key, "unsupported keyboard key_down mapping");
                    return Ok(());
                };
                self.run_command("xdotool", ["keydown", key.as_str()]).await
            }
            InputBackend::Noop(reason) => {
                info!(reason = %reason, "noop: key_down ignored");
                Ok(())
            }
        }
    }

    async fn key_up(&self, payload: &KeyboardControlPayload) -> Result<()> {
        match &self.backend {
            InputBackend::Uinput(uinput) => {
                let Some(key) = map_code_to_evdev_key(&payload.code) else {
                    return Ok(());
                };
                uinput.key_event(key, false)
            }
            InputBackend::Ydotool => {
                // ydotool 0.1.8 does not have a separate key-up; key command sends press+release.
                // For key_up we send a no-op (the press already happened in key_down).
                let _ = payload;
                Ok(())
            }
            InputBackend::Xdotool => {
                let Some(key) = map_keyboard_key(payload) else {
                    warn!(code = %payload.code, key = %payload.key, "unsupported keyboard key_up mapping");
                    return Ok(());
                };
                self.run_command("xdotool", ["keyup", key.as_str()]).await
            }
            InputBackend::Noop(reason) => {
                info!(reason = %reason, "noop: key_up ignored");
                Ok(())
            }
        }
    }

    async fn mouse_move(
        &self,
        payload: &MouseMovePayload,
        resolution: Option<(u32, u32)>,
    ) -> Result<()> {
        let Some((x, y)) = normalize_to_pixels(payload.x, payload.y, resolution) else {
            warn!("mouse move ignored because screen resolution is unavailable");
            return Ok(());
        };

        {
            let mut guard = self
                .last_mouse_position
                .lock()
                .expect("last_mouse_position mutex poisoned");
            if matches!(*guard, Some((last_x, last_y)) if last_x == x && last_y == y) {
                return Ok(());
            }
            *guard = Some((x, y));
        }

        if matches!(self.backend, InputBackend::Ydotool) {
            let mut dispatch_guard = self
                .last_mouse_dispatch
                .lock()
                .expect("last_mouse_dispatch mutex poisoned");
            let now = Instant::now();
            let min_interval = mouse_move_min_interval(self.ydotool_via_sg);

            if let Some(last) = *dispatch_guard {
                if now.duration_since(last) < min_interval {
                    return Ok(());
                }
            }

            *dispatch_guard = Some(now);
        }

        match &self.backend {
            InputBackend::Uinput(uinput) => uinput.mouse_move_to(x as i32, y as i32),
            InputBackend::Ydotool => {
                {
                    let mut guard = self
                        .last_mouse_position
                        .lock()
                        .expect("last_mouse_position mutex poisoned");
                    if matches!(*guard, Some((last_x, last_y)) if last_x == x && last_y == y) {
                        return Ok(());
                    }
                    *guard = Some((x, y));
                }
                {
                    let mut dispatch_guard = self
                        .last_mouse_dispatch
                        .lock()
                        .expect("last_mouse_dispatch mutex poisoned");
                    let now = Instant::now();
                    let min_interval = mouse_move_min_interval(self.ydotool_via_sg);
                    if let Some(last) = *dispatch_guard {
                        if now.duration_since(last) < min_interval {
                            return Ok(());
                        }
                    }
                    *dispatch_guard = Some(now);
                }
                self.run_ydotool(["mousemove", &x.to_string(), &y.to_string()]).await
            }
            InputBackend::Xdotool => {
                self.run_command("xdotool", ["mousemove", "--sync", &x.to_string(), &y.to_string()]).await
            }
            InputBackend::Noop(reason) => {
                info!(reason = %reason, "noop: mouse_move ignored");
                Ok(())
            }
        }
    }

    async fn mouse_down(
        &self,
        payload: &MouseButtonPayload,
        resolution: Option<(u32, u32)>,
    ) -> Result<()> {
        if let Some((x, y)) = normalize_to_pixels(payload.x, payload.y, resolution) {
            match &self.backend {
                InputBackend::Uinput(uinput) => { uinput.mouse_move_to(x as i32, y as i32)?; }
                InputBackend::Ydotool => { self.run_ydotool(["mousemove", &x.to_string(), &y.to_string()]).await?; }
                InputBackend::Xdotool => { self.run_command("xdotool", ["mousemove", "--sync", &x.to_string(), &y.to_string()]).await?; }
                InputBackend::Noop(_) => {}
            }
        }

        match &self.backend {
            InputBackend::Uinput(uinput) => {
                let btn = map_mouse_button_evdev(payload.button).unwrap_or(Key::BTN_LEFT);
                uinput.mouse_button_event(btn, true)
            }
            InputBackend::Ydotool => {
                let button = map_mouse_button_ydotool(payload.button).unwrap_or(1);
                self.run_ydotool(["click", &button.to_string()]).await
            }
            InputBackend::Xdotool => {
                let Some(button) = map_mouse_button(payload.button) else {
                    warn!(button = payload.button, "unsupported mouse down button");
                    return Ok(());
                };
                self.run_command("xdotool", ["mousedown", &button.to_string()]).await
            }
            InputBackend::Noop(reason) => {
                info!(reason = %reason, "noop: mouse_down ignored");
                Ok(())
            }
        }
    }

    async fn mouse_up(
        &self,
        payload: &MouseButtonPayload,
        resolution: Option<(u32, u32)>,
    ) -> Result<()> {
        if let Some((x, y)) = normalize_to_pixels(payload.x, payload.y, resolution) {
            match &self.backend {
                InputBackend::Uinput(uinput) => { uinput.mouse_move_to(x as i32, y as i32)?; }
                InputBackend::Ydotool => { self.run_ydotool(["mousemove", &x.to_string(), &y.to_string()]).await?; }
                InputBackend::Xdotool => { self.run_command("xdotool", ["mousemove", "--sync", &x.to_string(), &y.to_string()]).await?; }
                InputBackend::Noop(_) => {}
            }
        }

        match &self.backend {
            InputBackend::Uinput(uinput) => {
                let btn = map_mouse_button_evdev(payload.button).unwrap_or(Key::BTN_LEFT);
                uinput.mouse_button_event(btn, false)
            }
            InputBackend::Ydotool => Ok(()), // ydotool 0.1.8 has no separate mouseup
            InputBackend::Xdotool => {
                let Some(button) = map_mouse_button(payload.button) else {
                    warn!(button = payload.button, "unsupported mouse up button");
                    return Ok(());
                };
                self.run_command("xdotool", ["mouseup", &button.to_string()]).await
            }
            InputBackend::Noop(reason) => {
                info!(reason = %reason, "noop: mouse_up ignored");
                Ok(())
            }
        }
    }

    async fn mouse_wheel(
        &self,
        payload: &MouseWheelPayload,
        resolution: Option<(u32, u32)>,
    ) -> Result<()> {
        if let Some((x, y)) = normalize_to_pixels(payload.x, payload.y, resolution) {
            match &self.backend {
                InputBackend::Uinput(uinput) => { uinput.mouse_move_to(x as i32, y as i32)?; }
                InputBackend::Ydotool => { self.run_ydotool(["mousemove", &x.to_string(), &y.to_string()]).await?; }
                InputBackend::Xdotool => { self.run_command("xdotool", ["mousemove", "--sync", &x.to_string(), &y.to_string()]).await?; }
                InputBackend::Noop(_) => {}
            }
        }

        if payload.delta_x != 0 {
            warn!(delta_x = payload.delta_x, "horizontal wheel is not implemented yet");
        }

        if payload.delta_y == 0 {
            return Ok(());
        }

        let steps = ((payload.delta_y.abs() as i32) / 120).max(1);
        // REL_WHEEL: positive = scroll up, negative = scroll down
        let wheel_delta = if payload.delta_y < 0 { steps } else { -steps };

        match &self.backend {
            InputBackend::Uinput(uinput) => uinput.mouse_scroll(wheel_delta),
            InputBackend::Ydotool => {
                let button = if payload.delta_y < 0 { 4u8 } else { 5u8 };
                for _ in 0..steps {
                    self.run_ydotool(["click", &button.to_string()]).await?;
                }
                Ok(())
            }
            InputBackend::Xdotool => {
                let button = if payload.delta_y < 0 { 4u8 } else { 5u8 };
                for _ in 0..steps {
                    self.run_command("xdotool", ["click", &button.to_string()]).await?;
                }
                Ok(())
            }
            InputBackend::Noop(reason) => {
                info!(reason = %reason, "noop: mouse_wheel ignored");
                Ok(())
            }
        }
    }

    async fn run_command<I, S>(&self, binary: &str, args: I) -> Result<()>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let args: Vec<String> = args.into_iter().map(|arg| arg.as_ref().to_string()).collect();
        let output = Command::new(binary)
            .args(&args)
            .output()
            .await
            .with_context(|| format!("failed to run {binary} with args {args:?}"))?;

        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr);
            let stdout = String::from_utf8_lossy(&output.stdout);
            anyhow::bail!("{binary} command failed with args {args:?}: stderr={stderr} stdout={stdout}");
        }

        Ok(())
    }

    async fn run_ydotool<I, S>(&self, args: I) -> Result<()>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let args: Vec<String> = args.into_iter().map(|arg| arg.as_ref().to_string()).collect();
        let output = if self.ydotool_via_sg {
            let cmd_str = format!("ydotool {}", args.join(" "));
            Command::new("sg")
                .args(["input", "-c", &cmd_str])
                .output()
                .await
                .with_context(|| format!("failed to run ydotool via sg with cmd: {cmd_str}"))?
        } else {
            Command::new("ydotool")
                .args(&args)
                .output()
                .await
                .with_context(|| format!("failed to run ydotool with args {args:?}"))?
        };

        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr);
            let stdout = String::from_utf8_lossy(&output.stdout);
            anyhow::bail!("ydotool command failed with args {args:?}: stderr={stderr} stdout={stdout}");
        }

        Ok(())
    }
}

fn uinput_accessible() -> bool {
    std::fs::metadata("/dev/uinput")
        .map(|m| {
            use std::os::unix::fs::PermissionsExt;
            // Readable/writable by owner, group, or world
            let mode = m.permissions().mode();
            mode & 0o006 != 0 || mode & 0o060 != 0
        })
        .unwrap_or(false)
}

fn process_has_group(group_name: &str) -> bool {
    match std::process::Command::new("id").arg("-nG").output() {
        Ok(output) if output.status.success() => String::from_utf8_lossy(&output.stdout)
            .split_whitespace()
            .any(|group| group == group_name),
        _ => false,
    }
}

fn ydotoold_running() -> bool {
    std::process::Command::new("pgrep")
        .args(["-x", "ydotoold"])
        .output()
        .map(|output| output.status.success())
        .unwrap_or(false)
}

fn mouse_move_min_interval(ydotool_via_sg: bool) -> Duration {
    let ms = std::env::var("AGENT_INPUT_MOUSE_MOVE_MIN_INTERVAL_MS")
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or_else(|| if ydotool_via_sg { 25 } else { 8 });

    Duration::from_millis(ms.max(1))
}

fn allow_xdotool_on_wayland() -> bool {
    std::env::var("AGENT_ALLOW_XDOTOOL_ON_WAYLAND")
        .ok()
        .map(|value| {
            let value = value.trim();
            value.eq_ignore_ascii_case("1")
                || value.eq_ignore_ascii_case("true")
                || value.eq_ignore_ascii_case("yes")
        })
        .unwrap_or(false)
}

fn is_command_available(command: &str) -> bool {
    std::process::Command::new(command)
        .arg("--version")
        .output()
        .is_ok()
}

fn normalize_to_pixels(x: f64, y: f64, resolution: Option<(u32, u32)>) -> Option<(u32, u32)> {
    let (width, height) = resolution?;
    if width == 0 || height == 0 {
        return None;
    }

    let x = x.clamp(0.0, 1.0);
    let y = y.clamp(0.0, 1.0);

    let pixel_x = (x * f64::from(width.saturating_sub(1))).round() as u32;
    let pixel_y = (y * f64::from(height.saturating_sub(1))).round() as u32;

    Some((pixel_x, pixel_y))
}

fn build_uinput_keyboard() -> anyhow::Result<evdev::uinput::VirtualDevice> {
    let mut keys = AttributeSet::<Key>::new();
    for key in [
        Key::KEY_A, Key::KEY_B, Key::KEY_C, Key::KEY_D, Key::KEY_E,
        Key::KEY_F, Key::KEY_G, Key::KEY_H, Key::KEY_I, Key::KEY_J,
        Key::KEY_K, Key::KEY_L, Key::KEY_M, Key::KEY_N, Key::KEY_O,
        Key::KEY_P, Key::KEY_Q, Key::KEY_R, Key::KEY_S, Key::KEY_T,
        Key::KEY_U, Key::KEY_V, Key::KEY_W, Key::KEY_X, Key::KEY_Y, Key::KEY_Z,
        Key::KEY_0, Key::KEY_1, Key::KEY_2, Key::KEY_3, Key::KEY_4,
        Key::KEY_5, Key::KEY_6, Key::KEY_7, Key::KEY_8, Key::KEY_9,
        Key::KEY_F1, Key::KEY_F2, Key::KEY_F3, Key::KEY_F4,
        Key::KEY_F5, Key::KEY_F6, Key::KEY_F7, Key::KEY_F8,
        Key::KEY_F9, Key::KEY_F10, Key::KEY_F11, Key::KEY_F12,
        Key::KEY_LEFTSHIFT, Key::KEY_RIGHTSHIFT,
        Key::KEY_LEFTCTRL, Key::KEY_RIGHTCTRL,
        Key::KEY_LEFTALT, Key::KEY_RIGHTALT,
        Key::KEY_LEFTMETA, Key::KEY_RIGHTMETA,
        Key::KEY_CAPSLOCK,
        Key::KEY_UP, Key::KEY_DOWN, Key::KEY_LEFT, Key::KEY_RIGHT,
        Key::KEY_HOME, Key::KEY_END, Key::KEY_PAGEUP, Key::KEY_PAGEDOWN,
        Key::KEY_INSERT, Key::KEY_DELETE,
        Key::KEY_ENTER, Key::KEY_KPENTER, Key::KEY_SPACE, Key::KEY_TAB,
        Key::KEY_BACKSPACE, Key::KEY_ESC,
        Key::KEY_MINUS, Key::KEY_EQUAL, Key::KEY_LEFTBRACE, Key::KEY_RIGHTBRACE,
        Key::KEY_BACKSLASH, Key::KEY_SEMICOLON, Key::KEY_APOSTROPHE,
        Key::KEY_GRAVE, Key::KEY_COMMA, Key::KEY_DOT, Key::KEY_SLASH,
        Key::KEY_KP0, Key::KEY_KP1, Key::KEY_KP2, Key::KEY_KP3, Key::KEY_KP4,
        Key::KEY_KP5, Key::KEY_KP6, Key::KEY_KP7, Key::KEY_KP8, Key::KEY_KP9,
    ] {
        keys.insert(key);
    }
    VirtualDeviceBuilder::new()
        .context("failed to open /dev/uinput for keyboard")?
        .name("agent-linux virtual keyboard")
        .with_keys(&keys)
        .context("failed to set keyboard keys")?
        .build()
        .context("failed to build uinput keyboard device")
}

fn build_uinput_mouse() -> anyhow::Result<evdev::uinput::VirtualDevice> {
    let mut keys = AttributeSet::<Key>::new();
    keys.insert(Key::BTN_LEFT);
    keys.insert(Key::BTN_RIGHT);
    keys.insert(Key::BTN_MIDDLE);

    let mut axes = AttributeSet::<RelativeAxisType>::new();
    axes.insert(RelativeAxisType::REL_X);
    axes.insert(RelativeAxisType::REL_Y);
    axes.insert(RelativeAxisType::REL_WHEEL);

    VirtualDeviceBuilder::new()
        .context("failed to open /dev/uinput for mouse")?
        .name("agent-linux virtual mouse")
        .with_keys(&keys)
        .context("failed to set mouse buttons")?
        .with_relative_axes(&axes)
        .context("failed to set mouse axes")?
        .build()
        .context("failed to build uinput mouse device")
}

fn map_code_to_evdev_key(code: &str) -> Option<Key> {
    Some(match code {
        "KeyA" => Key::KEY_A, "KeyB" => Key::KEY_B, "KeyC" => Key::KEY_C,
        "KeyD" => Key::KEY_D, "KeyE" => Key::KEY_E, "KeyF" => Key::KEY_F,
        "KeyG" => Key::KEY_G, "KeyH" => Key::KEY_H, "KeyI" => Key::KEY_I,
        "KeyJ" => Key::KEY_J, "KeyK" => Key::KEY_K, "KeyL" => Key::KEY_L,
        "KeyM" => Key::KEY_M, "KeyN" => Key::KEY_N, "KeyO" => Key::KEY_O,
        "KeyP" => Key::KEY_P, "KeyQ" => Key::KEY_Q, "KeyR" => Key::KEY_R,
        "KeyS" => Key::KEY_S, "KeyT" => Key::KEY_T, "KeyU" => Key::KEY_U,
        "KeyV" => Key::KEY_V, "KeyW" => Key::KEY_W, "KeyX" => Key::KEY_X,
        "KeyY" => Key::KEY_Y, "KeyZ" => Key::KEY_Z,
        "Digit0" => Key::KEY_0, "Digit1" => Key::KEY_1, "Digit2" => Key::KEY_2,
        "Digit3" => Key::KEY_3, "Digit4" => Key::KEY_4, "Digit5" => Key::KEY_5,
        "Digit6" => Key::KEY_6, "Digit7" => Key::KEY_7, "Digit8" => Key::KEY_8,
        "Digit9" => Key::KEY_9,
        "Enter" => Key::KEY_ENTER,
        "NumpadEnter" => Key::KEY_KPENTER,
        "Space" => Key::KEY_SPACE,
        "Tab" => Key::KEY_TAB,
        "Escape" => Key::KEY_ESC,
        "Backspace" => Key::KEY_BACKSPACE,
        "Delete" => Key::KEY_DELETE,
        "Insert" => Key::KEY_INSERT,
        "Home" => Key::KEY_HOME,
        "End" => Key::KEY_END,
        "PageUp" => Key::KEY_PAGEUP,
        "PageDown" => Key::KEY_PAGEDOWN,
        "ArrowUp" => Key::KEY_UP,
        "ArrowDown" => Key::KEY_DOWN,
        "ArrowLeft" => Key::KEY_LEFT,
        "ArrowRight" => Key::KEY_RIGHT,
        "ShiftLeft" => Key::KEY_LEFTSHIFT,
        "ShiftRight" => Key::KEY_RIGHTSHIFT,
        "ControlLeft" => Key::KEY_LEFTCTRL,
        "ControlRight" => Key::KEY_RIGHTCTRL,
        "AltLeft" => Key::KEY_LEFTALT,
        "AltRight" => Key::KEY_RIGHTALT,
        "MetaLeft" => Key::KEY_LEFTMETA,
        "MetaRight" => Key::KEY_RIGHTMETA,
        "CapsLock" => Key::KEY_CAPSLOCK,
        "F1" => Key::KEY_F1,  "F2" => Key::KEY_F2,  "F3" => Key::KEY_F3,
        "F4" => Key::KEY_F4,  "F5" => Key::KEY_F5,  "F6" => Key::KEY_F6,
        "F7" => Key::KEY_F7,  "F8" => Key::KEY_F8,  "F9" => Key::KEY_F9,
        "F10" => Key::KEY_F10, "F11" => Key::KEY_F11, "F12" => Key::KEY_F12,
        "Minus" => Key::KEY_MINUS,
        "Equal" => Key::KEY_EQUAL,
        "BracketLeft" => Key::KEY_LEFTBRACE,
        "BracketRight" => Key::KEY_RIGHTBRACE,
        "Backslash" => Key::KEY_BACKSLASH,
        "Semicolon" => Key::KEY_SEMICOLON,
        "Quote" => Key::KEY_APOSTROPHE,
        "Backquote" => Key::KEY_GRAVE,
        "Comma" => Key::KEY_COMMA,
        "Period" => Key::KEY_DOT,
        "Slash" => Key::KEY_SLASH,
        "Numpad0" => Key::KEY_KP0, "Numpad1" => Key::KEY_KP1,
        "Numpad2" => Key::KEY_KP2, "Numpad3" => Key::KEY_KP3,
        "Numpad4" => Key::KEY_KP4, "Numpad5" => Key::KEY_KP5,
        "Numpad6" => Key::KEY_KP6, "Numpad7" => Key::KEY_KP7,
        "Numpad8" => Key::KEY_KP8, "Numpad9" => Key::KEY_KP9,
        _ => return None,
    })
}

fn map_mouse_button_evdev(button: u8) -> Option<Key> {
    match button {
        0 => Some(Key::BTN_LEFT),
        1 => Some(Key::BTN_MIDDLE),
        2 => Some(Key::BTN_RIGHT),
        _ => None,
    }
}
fn map_mouse_button(button: u8) -> Option<u8> {
    match button {
        0 => Some(1),
        1 => Some(2),
        2 => Some(3),
        _ => None,
    }
}




fn map_keyboard_key(payload: &KeyboardControlPayload) -> Option<String> {
    if let Some(mapped) = map_code_to_xdotool(&payload.code) {
        return Some(mapped);
    }
    map_key_to_xdotool(&payload.key)
}

fn map_code_to_xdotool(code: &str) -> Option<String> {
    match code {
        "Enter" => Some("Return".to_string()),
        "NumpadEnter" => Some("KP_Enter".to_string()),
        "Space" => Some("space".to_string()),
        "Tab" => Some("Tab".to_string()),
        "Escape" => Some("Escape".to_string()),
        "Backspace" => Some("BackSpace".to_string()),
        "Delete" => Some("Delete".to_string()),
        "Insert" => Some("Insert".to_string()),
        "Home" => Some("Home".to_string()),
        "End" => Some("End".to_string()),
        "PageUp" => Some("Page_Up".to_string()),
        "PageDown" => Some("Page_Down".to_string()),
        "ArrowUp" => Some("Up".to_string()),
        "ArrowDown" => Some("Down".to_string()),
        "ArrowLeft" => Some("Left".to_string()),
        "ArrowRight" => Some("Right".to_string()),
        "ShiftLeft" => Some("Shift_L".to_string()),
        "ShiftRight" => Some("Shift_R".to_string()),
        "ControlLeft" => Some("Control_L".to_string()),
        "ControlRight" => Some("Control_R".to_string()),
        "AltLeft" => Some("Alt_L".to_string()),
        "AltRight" => Some("Alt_R".to_string()),
        "MetaLeft" => Some("Super_L".to_string()),
        "MetaRight" => Some("Super_R".to_string()),
        "CapsLock" => Some("Caps_Lock".to_string()),
        "F1" => Some("F1".to_string()),
        "F2" => Some("F2".to_string()),
        "F3" => Some("F3".to_string()),
        "F4" => Some("F4".to_string()),
        "F5" => Some("F5".to_string()),
        "F6" => Some("F6".to_string()),
        "F7" => Some("F7".to_string()),
        "F8" => Some("F8".to_string()),
        "F9" => Some("F9".to_string()),
        "F10" => Some("F10".to_string()),
        "F11" => Some("F11".to_string()),
        "F12" => Some("F12".to_string()),
        _ if code.starts_with("Key") && code.len() == 4 => Some(code[3..4].to_string()),
        _ if code.starts_with("Digit") && code.len() == 6 => Some(code[5..6].to_string()),
        _ if code.starts_with("Numpad") && code.len() == 7 => match &code[6..7] {
            "0" => Some("KP_0".to_string()),
            "1" => Some("KP_1".to_string()),
            "2" => Some("KP_2".to_string()),
            "3" => Some("KP_3".to_string()),
            "4" => Some("KP_4".to_string()),
            "5" => Some("KP_5".to_string()),
            "6" => Some("KP_6".to_string()),
            "7" => Some("KP_7".to_string()),
            "8" => Some("KP_8".to_string()),
            "9" => Some("KP_9".to_string()),
            _ => None,
        },
        _ => None,
    }
}

fn map_key_to_xdotool(key: &str) -> Option<String> {
    match key {
        " " => Some("space".to_string()),
        "Enter" => Some("Return".to_string()),
        "Tab" => Some("Tab".to_string()),
        "Escape" => Some("Escape".to_string()),
        "Backspace" => Some("BackSpace".to_string()),
        "ArrowUp" => Some("Up".to_string()),
        "ArrowDown" => Some("Down".to_string()),
        "ArrowLeft" => Some("Left".to_string()),
        "ArrowRight" => Some("Right".to_string()),
        _ if key.len() == 1 => Some(key.to_string()),
        _ => None,
    }
}

fn build_ydotool_key_sequence(payload: &KeyboardControlPayload) -> Option<String> {
    let mut tokens: Vec<String> = Vec::new();

    if payload.ctrl.unwrap_or(false) {
        tokens.push("ctrl".to_string());
    }
    if payload.alt.unwrap_or(false) {
        tokens.push("alt".to_string());
    }
    if payload.shift.unwrap_or(false) {
        tokens.push("shift".to_string());
    }
    if payload.meta.unwrap_or(false) {
        tokens.push("super".to_string());
    }

    let key = map_keyboard_key_ydotool(payload)?;
    tokens.push(key);

    Some(tokens.join("+"))
}

// ydotool key command uses sequence tokens (a, enter, space, ctrl, left, ...),
// not KEY_* evdev constant names.
fn map_keyboard_key_ydotool(payload: &KeyboardControlPayload) -> Option<String> {
    if let Some(mapped) = map_key_literal_to_ydotool(&payload.key) {
        return Some(mapped);
    }

    if let Some(mapped) = map_code_to_ydotool(&payload.code) {
        return Some(mapped);
    }

    None
}

fn map_key_literal_to_ydotool(key: &str) -> Option<String> {
    match key {
        " " => Some("space".to_string()),
        "Enter" => Some("enter".to_string()),
        "Tab" => Some("tab".to_string()),
        "Escape" => Some("esc".to_string()),
        "Backspace" => Some("backspace".to_string()),
        "ArrowUp" => Some("up".to_string()),
        "ArrowDown" => Some("down".to_string()),
        "ArrowLeft" => Some("left".to_string()),
        "ArrowRight" => Some("right".to_string()),
        _ if key.len() == 1 => Some(key.to_ascii_lowercase()),
        _ => None,
    }
}

fn map_code_to_ydotool(code: &str) -> Option<String> {
    // ydotool key sequence token names.
    let key = match code {
        "Enter" | "NumpadEnter" => "enter",
        "Space" => "space",
        "Tab" => "tab",
        "Escape" => "esc",
        "Backspace" => "backspace",
        "Delete" => "delete",
        "Insert" => "insert",
        "Home" => "home",
        "End" => "end",
        "PageUp" => "pageup",
        "PageDown" => "pagedown",
        "ArrowUp" => "up",
        "ArrowDown" => "down",
        "ArrowLeft" => "left",
        "ArrowRight" => "right",
        "ShiftLeft" => "leftshift",
        "ShiftRight" => "rightshift",
        "ControlLeft" => "leftctrl",
        "ControlRight" => "rightctrl",
        "AltLeft" => "leftalt",
        "AltRight" => "rightalt",
        "MetaLeft" => "leftmeta",
        "MetaRight" => "rightmeta",
        "CapsLock" => "capslock",
        "F1" => "f1",
        "F2" => "f2",
        "F3" => "f3",
        "F4" => "f4",
        "F5" => "f5",
        "F6" => "f6",
        "F7" => "f7",
        "F8" => "f8",
        "F9" => "f9",
        "F10" => "f10",
        "F11" => "f11",
        "F12" => "f12",
        "Minus" => "-",
        "Equal" => "=",
        "BracketLeft" => "[",
        "BracketRight" => "]",
        "Backslash" => "\\",
        "Semicolon" => ";",
        "Quote" => "'",
        "Backquote" => "`",
        "Comma" => ",",
        "Period" => ".",
        "Slash" => "/",
        _ => {
            // KeyA..KeyZ
            if code.starts_with("Key") && code.len() == 4 {
                let ch = code.chars().nth(3)?.to_ascii_lowercase();
                return Some(ch.to_string());
            }
            // Digit0..Digit9
            if code.starts_with("Digit") && code.len() == 6 {
                let ch = code.chars().nth(5)?;
                return Some(ch.to_string());
            }
            // Numpad0..Numpad9
            if code.starts_with("Numpad") && code.len() == 7 {
                let ch = code.chars().nth(6)?;
                return match ch {
                    '0' => Some("kp0".to_string()),
                    '1' => Some("kp1".to_string()),
                    '2' => Some("kp2".to_string()),
                    '3' => Some("kp3".to_string()),
                    '4' => Some("kp4".to_string()),
                    '5' => Some("kp5".to_string()),
                    '6' => Some("kp6".to_string()),
                    '7' => Some("kp7".to_string()),
                    '8' => Some("kp8".to_string()),
                    '9' => Some("kp9".to_string()),
                    _ => None,
                };
            }
            return None;
        }
    };
    Some(key.to_string())
}

// ydotool 0.1.8 click button numbers: 1=left, 2=middle, 3=right
fn map_mouse_button_ydotool(button: u8) -> Option<u8> {
    match button {
        0 => Some(1), // left
        1 => Some(2), // middle
        2 => Some(3), // right
        _ => None,
    }
}
