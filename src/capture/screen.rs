use std::{
    path::PathBuf,
    process::Stdio,
    sync::{Arc, Mutex},
    time::Duration,
};

use anyhow::{Context, Result};
use tokio::{
    fs,
    io::{AsyncBufReadExt, AsyncRead, AsyncReadExt},
    process::{Child, ChildStdout, Command},
    task::JoinHandle,
    time::sleep,
};
use tracing::{info, warn};
use webrtc::{
    api::media_engine::MIME_TYPE_VP8,
    media::Sample,
    rtp_transceiver::rtp_codec::RTCRtpCodecCapability,
    track::track_local::track_local_static_sample::TrackLocalStaticSample,
};

const X11_CAPTURE_FRAME_RATE: u32 = 30;
const PORTAL_CAPTURE_FRAME_RATE: u32 = 30;
const SYNTHETIC_CAPTURE_FRAME_RATE: u32 = 30;
const SYNTHETIC_CAPTURE_WIDTH: u32 = 1280;
const SYNTHETIC_CAPTURE_HEIGHT: u32 = 720;
const GNOME_SCREENSHOT_FRAME_RATE: u32 = 8;
const IVF_FILE_HEADER_LEN: usize = 32;
const IVF_FRAME_HEADER_LEN: usize = 12;
const PORTAL_PYTHON_HELPER: &str = r#"
import json, subprocess, sys, dbus, dbus.mainloop.glib, gi
gi.require_version('GLib', '2.0')
from gi.repository import GLib

FPS = 30

dbus.mainloop.glib.DBusGMainLoop(set_as_default=True)
bus = dbus.SessionBus()
portal_obj = bus.get_object('org.freedesktop.portal.Desktop', '/org/freedesktop/portal/desktop')
portal = dbus.Interface(portal_obj, 'org.freedesktop.portal.ScreenCast')
unique_name = bus.get_unique_name().lstrip(':').replace('.', '_')
loop = GLib.MainLoop()

def request_path(token):
    return f'/org/freedesktop/portal/desktop/request/{unique_name}/{token}'

def session_path(token):
    return f'/org/freedesktop/portal/desktop/session/{unique_name}/{token}'

def wait_for_response(path, timeout_seconds=90):
    result = {}
    def on_response(response, results):
        result['response'] = int(response)
        result['results'] = dict(results)
        loop.quit()
    signal = bus.add_signal_receiver(
        on_response,
        signal_name='Response',
        dbus_interface='org.freedesktop.portal.Request',
        path=path,
    )
    def on_timeout():
        result['timeout'] = True
        loop.quit()
        return False
    timeout_id = GLib.timeout_add_seconds(timeout_seconds, on_timeout)
    loop.run()
    bus.remove_signal_receiver(signal, signal_name='Response', dbus_interface='org.freedesktop.portal.Request', path=path)
    GLib.source_remove(timeout_id)
    if result.get('timeout'):
        raise RuntimeError(f'timed out waiting for portal response at {path}')
    if result.get('response') != 0:
        raise RuntimeError(f'portal request at {path} failed with response {result.get("response")}')
    return result.get('results', {})

def as_options(mapping):
    return dbus.Dictionary(mapping, signature='sv')

session_id = sys.argv[1]
session_token = ('session' + session_id).replace('-', '')
create_token = ('create' + session_id).replace('-', '')
select_token = ('select' + session_id).replace('-', '')
start_token = ('start' + session_id).replace('-', '')

portal.CreateSession(as_options({
    'session_handle_token': session_token,
    'handle_token': create_token,
}))
create_results = wait_for_response(request_path(create_token))
session_handle = str(create_results.get('session_handle', session_path(session_token)))

portal.SelectSources(
    session_handle,
    as_options({
        'types': dbus.UInt32(1),
        'multiple': False,
        'cursor_mode': dbus.UInt32(2),
        'handle_token': select_token,
    }),
)
wait_for_response(request_path(select_token))

portal.Start(
    session_handle,
    '',
    as_options({
        'handle_token': start_token,
    }),
)
start_results = wait_for_response(request_path(start_token))
streams = start_results.get('streams') or []
if not streams:
    raise RuntimeError('portal Start returned no streams')

node_id, props = streams[0]
node_id = int(node_id)
width, height = 1280, 720
size = props.get('size')
if size and len(size) == 2:
    width, height = int(size[0]), int(size[1])

pw_fd = portal.OpenPipeWireRemote(session_handle, as_options({}))
if hasattr(pw_fd, 'take'):
    pw_fd = pw_fd.take()
else:
    pw_fd = int(pw_fd)

ready = {'width': width, 'height': height, 'node_id': node_id, 'session_handle': session_handle}
sys.stderr.write('PORTAL_READY ' + json.dumps(ready) + '\n')
sys.stderr.flush()

proc = subprocess.Popen(
    [
        'gst-launch-1.0',
        '-q',
        'pipewiresrc',
        f'fd={pw_fd}',
        f'path={node_id}',
        'always-copy=true',
        'do-timestamp=true',
        'keepalive-time=1000',
        '!',
        'queue',
        'leaky=downstream',
        'max-size-buffers=1',
        'max-size-bytes=0',
        'max-size-time=0',
        '!',
        'videoconvert',
        '!',
        f'video/x-raw,format=I420,width={width},height={height}',
        '!',
        'queue',
        'leaky=downstream',
        'max-size-buffers=1',
        'max-size-bytes=0',
        'max-size-time=0',
        '!',
        'fdsink',
        'fd=1',
    ],
    pass_fds=(pw_fd,),
)
sys.exit(proc.wait())
"#;

#[derive(Debug, Clone)]
pub struct ScreenCaptureDiagnostics {
    pub selected_backend: String,
    pub real_backend_ready: bool,
    pub x_display: Option<String>,
    pub session_type: Option<String>,
    pub ffmpeg_available: bool,
    pub xrandr_available: bool,
    pub active_resolution: Option<(u32, u32)>,
    pub ready: bool,
    pub reason: Option<String>,
}

pub struct ScreenCaptureHandle {
    track: Arc<TrackLocalStaticSample>,
    child: Option<Child>,
    reader: Option<JoinHandle<()>>,
    producer: Option<JoinHandle<()>>,
    cursor_state: Arc<Mutex<CursorOverlayState>>,
    width: u32,
    height: u32,
    backend_name: &'static str,
}

#[derive(Debug, Clone, Copy)]
struct CursorOverlayState {
    x: f64,
    y: f64,
    visible: bool,
}

impl Default for CursorOverlayState {
    fn default() -> Self {
        Self {
            x: 0.5,
            y: 0.5,
            visible: true,
        }
    }
}

impl ScreenCaptureHandle {
    pub async fn diagnostics() -> ScreenCaptureDiagnostics {
        let requested_backend = requested_capture_backend();
        let x_display = std::env::var("DISPLAY").ok().filter(|value| !value.trim().is_empty());
        let session_type = std::env::var("XDG_SESSION_TYPE")
            .ok()
            .filter(|value| !value.trim().is_empty());
        let ffmpeg_available = command_available("ffmpeg");
        let xrandr_available = command_available("xrandr");
        let synthetic_ready = ffmpeg_available;
        let x11_allowed = x11_capture_allowed_on_current_session(session_type.as_deref());
        let portal_ready = portal_wayland_screencast_ready(session_type.as_deref());
        let gnome_wayland_ready = gnome_wayland_screenshot_ready(session_type.as_deref());

        let real_backend = x11_allowed
            && x_display.is_some()
            && ffmpeg_available
            && xrandr_available
            && query_x11_resolution().await.is_ok();
        let active_resolution = if real_backend {
            query_x11_resolution().await.ok()
        } else {
            None
        };

        let (selected_backend, ready, reason) = match requested_backend.as_str() {
            "x11" => {
                if real_backend {
                    ("x11_ffmpeg".to_string(), true, None)
                } else {
                    (
                        "x11_ffmpeg".to_string(),
                        false,
                        Some("requested x11 backend is not ready".to_string()),
                    )
                }
            }
            "portal-wayland" => {
                if portal_ready {
                    (
                        "portal_wayland_gstreamer_ffmpeg".to_string(),
                        true,
                        Some("forced xdg-desktop-portal PipeWire capture backend".to_string()),
                    )
                } else {
                    (
                        "portal_wayland_gstreamer_ffmpeg".to_string(),
                        false,
                        Some("requested portal-wayland backend is not ready".to_string()),
                    )
                }
            }
            "gnome-wayland" => {
                if gnome_wayland_ready {
                    (
                        "gnome_wayland_screenshot_ffmpeg".to_string(),
                        true,
                        Some("forced GNOME Wayland screenshot backend".to_string()),
                    )
                } else {
                    (
                        "gnome_wayland_screenshot_ffmpeg".to_string(),
                        false,
                        Some("requested gnome-wayland backend is not ready".to_string()),
                    )
                }
            }
            "synthetic" => {
                if synthetic_ready {
                    ("synthetic_ffmpeg".to_string(), true, None)
                } else {
                    (
                        "synthetic_ffmpeg".to_string(),
                        false,
                        Some("ffmpeg is not available for synthetic backend".to_string()),
                    )
                }
            }
            _ => {
                if real_backend {
                    ("x11_ffmpeg".to_string(), true, None)
                } else if gnome_wayland_ready {
                    (
                        "gnome_wayland_screenshot_ffmpeg".to_string(),
                        true,
                        Some("using GNOME Wayland screenshot fallback because X11 capture is unavailable".to_string()),
                    )
                } else if portal_ready {
                    (
                        "portal_wayland_gstreamer_ffmpeg".to_string(),
                        true,
                        Some("using xdg-desktop-portal PipeWire capture because X11 capture is unavailable".to_string()),
                    )
                } else if synthetic_ready {
                    (
                        "synthetic_ffmpeg".to_string(),
                        true,
                        Some("falling back to synthetic capture because real X11 capture is unavailable".to_string()),
                    )
                } else {
                    (
                        "unavailable".to_string(),
                        false,
                        Some("neither X11 capture nor synthetic ffmpeg backend is available".to_string()),
                    )
                }
            }
        };

        ScreenCaptureDiagnostics {
            selected_backend,
            real_backend_ready: real_backend,
            x_display,
            session_type,
            ffmpeg_available,
            xrandr_available,
            active_resolution,
            ready,
            reason,
        }
    }

    pub async fn new(session_id: &str) -> Result<Self> {
        match requested_capture_backend().as_str() {
            "x11" => {
                match Self::new_linux_x11_ffmpeg(session_id).await {
                    Ok(handle) => Ok(handle),
                    Err(err) => {
                        warn!(
                            session_id = %session_id,
                            error = %err,
                            error_chain = %format_error_chain(&err),
                            "forced x11 backend failed, trying auto fallback chain"
                        );
                        Self::new_auto_fallback(session_id).await
                    }
                }
            }
            "portal-wayland" => {
                match Self::new_portal_wayland_gstreamer_ffmpeg(session_id).await {
                    Ok(handle) => Ok(handle),
                    Err(err) => {
                        warn!(
                            session_id = %session_id,
                            error = %err,
                            error_chain = %format_error_chain(&err),
                            "forced portal-wayland backend failed, trying auto fallback chain"
                        );
                        Self::new_auto_fallback(session_id).await
                    }
                }
            }
            "gnome-wayland" => {
                match Self::new_gnome_wayland_screenshot_ffmpeg(session_id).await {
                    Ok(handle) => Ok(handle),
                    Err(err) => {
                        warn!(
                            session_id = %session_id,
                            error = %err,
                            error_chain = %format_error_chain(&err),
                            "forced gnome-wayland backend failed, trying auto fallback chain"
                        );
                        Self::new_auto_fallback(session_id).await
                    }
                }
            }
            "synthetic" => Self::new_synthetic_ffmpeg(session_id).await,
            _ => {
                Self::new_auto_fallback(session_id).await
            }
        }
    }

    async fn new_auto_fallback(session_id: &str) -> Result<Self> {
        match Self::new_linux_x11_ffmpeg(session_id).await {
            Ok(handle) => return Ok(handle),
            Err(err) => {
                warn!(
                    session_id = %session_id,
                    error = %err,
                    error_chain = %format_error_chain(&err),
                    "x11 screen capture backend unavailable, trying next fallback"
                );
            }
        }

        match Self::new_gnome_wayland_screenshot_ffmpeg(session_id).await {
            Ok(handle) => return Ok(handle),
            Err(err) => {
                warn!(
                    session_id = %session_id,
                    error = %err,
                    error_chain = %format_error_chain(&err),
                    "gnome wayland screen capture backend unavailable, trying next fallback"
                );
            }
        }

        match Self::new_portal_wayland_gstreamer_ffmpeg(session_id).await {
            Ok(handle) => return Ok(handle),
            Err(err) => {
                warn!(
                    session_id = %session_id,
                    error = %err,
                    error_chain = %format_error_chain(&err),
                    "portal wayland screen capture backend unavailable, trying synthetic fallback"
                );
            }
        }

        Self::new_synthetic_ffmpeg(session_id).await
    }

    async fn new_linux_x11_ffmpeg(session_id: &str) -> Result<Self> {
        let session_type = std::env::var("XDG_SESSION_TYPE")
            .ok()
            .filter(|value| !value.trim().is_empty());
        ensure_x11_capture_allowed(session_type.as_deref())?;

        let x_display = std::env::var("DISPLAY")
            .context("DISPLAY is not set; X11 screen capture is unavailable")?;

        if !command_available("ffmpeg") {
            anyhow::bail!("ffmpeg is not available; X11 screen capture cannot start");
        }

        if !command_available("xrandr") {
            anyhow::bail!("xrandr is not available; cannot determine active X11 screen resolution");
        }

        let (width, height) = query_x11_resolution().await?;
        let track = Arc::new(TrackLocalStaticSample::new(
            RTCRtpCodecCapability {
                mime_type: MIME_TYPE_VP8.to_owned(),
                ..Default::default()
            },
            format!("screen-{session_id}"),
            "screen-capture".to_string(),
        ));
        let cursor_state = Arc::new(Mutex::new(CursorOverlayState::default()));

        // Scale down to at most 1280 wide to reduce encode load and bitrate
        let scale_filter = if width > 1280 {
            format!("scale=1280:-2,format=yuv420p")
        } else {
            "format=yuv420p".to_string()
        };

        let mut child = Command::new("ffmpeg")
            .args([
                "-hide_banner",
                "-loglevel",
                "error",
                "-f",
                "x11grab",
                "-draw_mouse",
                "1",
                "-framerate",
                &X11_CAPTURE_FRAME_RATE.to_string(),
                "-video_size",
                &format!("{width}x{height}"),
                "-i",
                &x_display,
                "-fflags",
                "nobuffer",
                "-vf",
                &scale_filter,
                "-an",
                "-c:v",
                "libvpx",
                "-deadline",
                "realtime",
                "-quality",
                "realtime",
                "-cpu-used",
                "8",
                "-lag-in-frames",
                "0",
                "-auto-alt-ref",
                "0",
                "-b:v",
                "1500k",
                "-maxrate",
                "2000k",
                "-bufsize",
                "500k",
                "-g",
                "15",
                "-error-resilient",
                "1",
                "-f",
                "ivf",
                "-",
            ])
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .context("failed to spawn ffmpeg for X11 screen capture")?;

        let stdout = child
            .stdout
            .take()
            .context("ffmpeg stdout was not piped for screen capture")?;

        let capture_track = Arc::clone(&track);
        let capture_session_id = session_id.to_string();
        let reader = tokio::spawn(async move {
            if let Err(err) = read_ivf_stream(stdout, capture_track, X11_CAPTURE_FRAME_RATE).await {
                warn!(
                    session_id = %capture_session_id,
                    error = %err,
                    "x11 ffmpeg capture reader stopped with error"
                );
            }
        });

        info!(
            session_id = %session_id,
            x_display = %x_display,
            width,
            height,
            fps = X11_CAPTURE_FRAME_RATE,
            "x11 ffmpeg screen capture started"
        );

        Ok(Self {
            track,
            child: Some(child),
            reader: Some(reader),
            producer: None,
            cursor_state,
            width,
            height,
            backend_name: "x11_ffmpeg",
        })
    }

    async fn new_gnome_wayland_screenshot_ffmpeg(session_id: &str) -> Result<Self> {
        let session_type = std::env::var("XDG_SESSION_TYPE")
            .ok()
            .filter(|value| !value.trim().is_empty());
        if !gnome_wayland_screenshot_ready(session_type.as_deref()) {
            anyhow::bail!("GNOME Wayland screenshot fallback is not available");
        }

        let track = Arc::new(TrackLocalStaticSample::new(
            RTCRtpCodecCapability {
                mime_type: MIME_TYPE_VP8.to_owned(),
                ..Default::default()
            },
            format!("screen-{session_id}"),
            "screen-capture".to_string(),
        ));
        let cursor_state = Arc::new(Mutex::new(CursorOverlayState::default()));

        let mut child = Command::new("ffmpeg")
            .args([
                "-hide_banner",
                "-loglevel",
                "error",
                "-f",
                "image2pipe",
                "-framerate",
                &GNOME_SCREENSHOT_FRAME_RATE.to_string(),
                "-i",
                "-",
                "-fflags",
                "nobuffer",
                "-vf",
                "scale='min(1280,iw)':-2,format=yuv420p",
                "-an",
                "-c:v",
                "libvpx",
                "-deadline",
                "realtime",
                "-quality",
                "realtime",
                "-cpu-used",
                "8",
                "-lag-in-frames",
                "0",
                "-auto-alt-ref",
                "0",
                "-b:v",
                "1500k",
                "-maxrate",
                "2000k",
                "-bufsize",
                "500k",
                "-g",
                "15",
                "-error-resilient",
                "1",
                "-f",
                "ivf",
                "-",
            ])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .context("failed to spawn ffmpeg for GNOME Wayland screenshot capture")?;

        let ffmpeg_stdin = child
            .stdin
            .take()
            .context("ffmpeg stdin was not piped for GNOME Wayland screenshot capture")?;
        let stdout = child
            .stdout
            .take()
            .context("ffmpeg stdout was not piped for GNOME Wayland screenshot capture")?;

        let first_frame_path = screenshot_path(session_id, 0);
        capture_gnome_wayland_screenshot_with_retry(&first_frame_path)
            .await
            .context("failed to capture initial GNOME Wayland screenshot")?;
        let (width, height) = image_dimensions_from_png(&first_frame_path)
            .await
            .context("failed to determine screenshot dimensions from initial GNOME Wayland screenshot")?;
        let producer_cursor_state = Arc::clone(&cursor_state);

        let producer_session_id = session_id.to_string();
        let producer = tokio::spawn(async move {
            if let Err(err) =
                stream_gnome_wayland_screenshots(
                    ffmpeg_stdin,
                    producer_session_id.as_str(),
                    width,
                    height,
                    producer_cursor_state,
                )
                .await
            {
                warn!(
                    session_id = %producer_session_id,
                    error = %err,
                    "gnome wayland screenshot producer stopped with error"
                );
            }
        });

        let capture_track = Arc::clone(&track);
        let capture_session_id = session_id.to_string();
        let reader = tokio::spawn(async move {
            if let Err(err) =
                read_ivf_stream(stdout, capture_track, GNOME_SCREENSHOT_FRAME_RATE).await
            {
                warn!(
                    session_id = %capture_session_id,
                    error = %err,
                    "gnome wayland ffmpeg capture reader stopped with error"
                );
            }
        });

        info!(
            session_id = %session_id,
            width,
            height,
            fps = GNOME_SCREENSHOT_FRAME_RATE,
            "gnome wayland screenshot ffmpeg capture started"
        );

        Ok(Self {
            track,
            child: Some(child),
            reader: Some(reader),
            producer: Some(producer),
            cursor_state,
            width,
            height,
            backend_name: "gnome_wayland_screenshot_ffmpeg",
        })
    }

    async fn new_portal_wayland_gstreamer_ffmpeg(session_id: &str) -> Result<Self> {
        let session_type = std::env::var("XDG_SESSION_TYPE")
            .ok()
            .filter(|value| !value.trim().is_empty());
        if !portal_wayland_screencast_ready(session_type.as_deref()) {
            anyhow::bail!("Wayland portal screencast backend is not available");
        }

        let track = Arc::new(TrackLocalStaticSample::new(
            RTCRtpCodecCapability {
                mime_type: MIME_TYPE_VP8.to_owned(),
                ..Default::default()
            },
            format!("screen-{session_id}"),
            "screen-capture".to_string(),
        ));
        let cursor_state = Arc::new(Mutex::new(CursorOverlayState::default()));

        let mut producer_child = Command::new("python3")
            .args(["-c", PORTAL_PYTHON_HELPER, session_id])
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .context("failed to spawn portal PipeWire helper")?;

        let producer_stdout = producer_child
            .stdout
            .take()
            .context("portal PipeWire helper stdout was not piped")?;
        let producer_stderr = producer_child
            .stderr
            .take()
            .context("portal PipeWire helper stderr was not piped")?;
        let mut producer_stderr_lines = tokio::io::BufReader::new(producer_stderr).lines();

        let ready_line = tokio::time::timeout(Duration::from_secs(95), async {
            loop {
                match producer_stderr_lines.next_line().await {
                    Ok(Some(line)) if line.starts_with("PORTAL_READY ") => return Ok(line),
                    Ok(Some(line)) => {
                        info!(session_id = %session_id, helper_line = %line, "portal helper stderr");
                    }
                    Ok(None) => anyhow::bail!("portal helper exited before reporting readiness"),
                    Err(err) => return Err(err).context("failed reading portal helper stderr"),
                }
            }
        })
        .await
        .context("timed out waiting for portal helper readiness")??;

        let ready_json = ready_line.trim_start_matches("PORTAL_READY ").trim();
        let ready: serde_json::Value = serde_json::from_str(ready_json)
            .with_context(|| format!("failed to parse portal helper readiness payload: {ready_json}"))?;
        let width = ready
            .get("width")
            .and_then(|value| value.as_u64())
            .map(|value| value as u32)
            .unwrap_or(1280);
        let height = ready
            .get("height")
            .and_then(|value| value.as_u64())
            .map(|value| value as u32)
            .unwrap_or(720);
        let node_id = ready
            .get("node_id")
            .and_then(|value| value.as_u64())
            .map(|value| value as u32)
            .unwrap_or_default();

        let mut child = Command::new("ffmpeg")
            .args([
                "-hide_banner",
                "-loglevel",
                "error",
                "-f",
                "rawvideo",
                "-pixel_format",
                "yuv420p",
                "-video_size",
                &format!("{width}x{height}"),
                "-framerate",
                &PORTAL_CAPTURE_FRAME_RATE.to_string(),
                "-i",
                "-",
                "-fflags",
                "nobuffer",
                "-vf",
                "scale='min(1280,iw)':-2,format=yuv420p",
                "-an",
                "-c:v",
                "libvpx",
                "-deadline",
                "realtime",
                "-quality",
                "realtime",
                "-cpu-used",
                "8",
                "-lag-in-frames",
                "0",
                "-auto-alt-ref",
                "0",
                "-b:v",
                "1500k",
                "-maxrate",
                "2000k",
                "-bufsize",
                "500k",
                "-g",
                "15",
                "-error-resilient",
                "1",
                "-f",
                "ivf",
                "-",
            ])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .context("failed to spawn ffmpeg for portal PipeWire screen capture")?;

        let ffmpeg_stdin = child
            .stdin
            .take()
            .context("ffmpeg stdin was not piped for portal PipeWire screen capture")?;
        let stdout = child
            .stdout
            .take()
            .context("ffmpeg stdout was not piped for portal PipeWire screen capture")?;

        let producer_session_id = session_id.to_string();
        let producer = tokio::spawn(async move {
            if let Err(err) = stream_portal_pipewire_to_ffmpeg(
                ffmpeg_stdin,
                producer_stdout,
                producer_stderr_lines,
                producer_child,
            )
            .await
            {
                warn!(
                    session_id = %producer_session_id,
                    error = %err,
                    "portal PipeWire producer stopped with error"
                );
            }
        });

        let capture_track = Arc::clone(&track);
        let capture_session_id = session_id.to_string();
        let reader = tokio::spawn(async move {
            if let Err(err) =
                read_ivf_stream(stdout, capture_track, PORTAL_CAPTURE_FRAME_RATE).await
            {
                warn!(
                    session_id = %capture_session_id,
                    error = %err,
                    "portal PipeWire ffmpeg capture reader stopped with error"
                );
            }
        });

        info!(
            session_id = %session_id,
            width,
            height,
            node_id,
            fps = PORTAL_CAPTURE_FRAME_RATE,
            "portal wayland gstreamer ffmpeg screen capture started"
        );

        Ok(Self {
            track,
            child: Some(child),
            reader: Some(reader),
            producer: Some(producer),
            cursor_state,
            width,
            height,
            backend_name: "portal_wayland_gstreamer_ffmpeg",
        })
    }

    async fn new_synthetic_ffmpeg(session_id: &str) -> Result<Self> {
        if !command_available("ffmpeg") {
            anyhow::bail!("ffmpeg is not available; synthetic capture cannot start");
        }

        let track = Arc::new(TrackLocalStaticSample::new(
            RTCRtpCodecCapability {
                mime_type: MIME_TYPE_VP8.to_owned(),
                ..Default::default()
            },
            format!("screen-{session_id}"),
            "screen-capture".to_string(),
        ));
        let cursor_state = Arc::new(Mutex::new(CursorOverlayState::default()));

        let mut child = Command::new("ffmpeg")
            .args([
                "-hide_banner",
                "-loglevel",
                "error",
                "-f",
                "lavfi",
                "-i",
                &format!(
                    "testsrc=size={}x{}:rate={}",
                    SYNTHETIC_CAPTURE_WIDTH, SYNTHETIC_CAPTURE_HEIGHT, SYNTHETIC_CAPTURE_FRAME_RATE
                ),
                "-fflags",
                "nobuffer",
                "-vf",
                "format=yuv420p",
                "-an",
                "-c:v",
                "libvpx",
                "-deadline",
                "realtime",
                "-quality",
                "realtime",
                "-cpu-used",
                "8",
                "-lag-in-frames",
                "0",
                "-auto-alt-ref",
                "0",
                "-b:v",
                "1500k",
                "-maxrate",
                "2000k",
                "-bufsize",
                "500k",
                "-g",
                "15",
                "-error-resilient",
                "1",
                "-f",
                "ivf",
                "-",
            ])
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .context("failed to spawn ffmpeg for synthetic screen capture")?;

        let stdout = child
            .stdout
            .take()
            .context("ffmpeg stdout was not piped for synthetic screen capture")?;

        let capture_track = Arc::clone(&track);
        let capture_session_id = session_id.to_string();
        let reader = tokio::spawn(async move {
            if let Err(err) = read_ivf_stream(stdout, capture_track, SYNTHETIC_CAPTURE_FRAME_RATE).await {
                warn!(
                    session_id = %capture_session_id,
                    error = %err,
                    "synthetic ffmpeg capture reader stopped with error"
                );
            }
        });

        info!(
            session_id = %session_id,
            width = SYNTHETIC_CAPTURE_WIDTH,
            height = SYNTHETIC_CAPTURE_HEIGHT,
            fps = SYNTHETIC_CAPTURE_FRAME_RATE,
            "synthetic ffmpeg screen capture started"
        );

        Ok(Self {
            track,
            child: Some(child),
            reader: Some(reader),
            producer: None,
            cursor_state,
            width: SYNTHETIC_CAPTURE_WIDTH,
            height: SYNTHETIC_CAPTURE_HEIGHT,
            backend_name: "synthetic_ffmpeg",
        })
    }

    pub fn track(&self) -> Arc<TrackLocalStaticSample> {
        Arc::clone(&self.track)
    }

    pub fn resolution(&self) -> (u32, u32) {
        (self.width, self.height)
    }

    pub fn backend_name(&self) -> &'static str {
        self.backend_name
    }

    pub fn update_pointer_position(&self, x: f64, y: f64) {
        if let Ok(mut cursor_state) = self.cursor_state.lock() {
            cursor_state.x = x.clamp(0.0, 1.0);
            cursor_state.y = y.clamp(0.0, 1.0);
            cursor_state.visible = true;
        }
    }

    pub async fn stop(mut self) {
        if let Some(mut child) = self.child.take() {
            if let Err(err) = child.kill().await {
                warn!(error = %err, "failed to kill ffmpeg screen capture process");
            }

            if let Err(err) = child.wait().await {
                warn!(error = %err, "failed to wait for ffmpeg screen capture process");
            }
        }

        if let Some(reader) = self.reader.take() {
            let _ = reader.await;
        }

        if let Some(producer) = self.producer.take() {
            producer.abort();
            let _ = producer.await;
        }
    }
}

async fn query_x11_resolution() -> Result<(u32, u32)> {
    let output = Command::new("xrandr")
        .arg("--current")
        .output()
        .await
        .context("failed to run xrandr --current")?;

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        anyhow::bail!("xrandr --current failed: {stderr}");
    }

    let stdout = String::from_utf8(output.stdout).context("xrandr output is not valid utf-8")?;
    parse_xrandr_resolution(&stdout)
        .context("failed to parse active screen resolution from xrandr output")
}

fn parse_xrandr_resolution(output: &str) -> Result<(u32, u32)> {
    for line in output.lines() {
        if !line.contains('*') {
            continue;
        }

        for token in line.split_whitespace() {
            if let Some((width, height)) = parse_resolution_token(token) {
                return Ok((width, height));
            }
        }
    }

    anyhow::bail!("no active xrandr mode marked with '*' was found")
}

fn parse_resolution_token(token: &str) -> Option<(u32, u32)> {
    let (width, height) = token.split_once('x')?;
    let width = width.parse().ok()?;
    let height = height.parse().ok()?;
    Some((width, height))
}

async fn read_ivf_stream(
    stdout: ChildStdout,
    track: Arc<TrackLocalStaticSample>,
    frame_rate: u32,
) -> Result<()> {
    let mut reader = tokio::io::BufReader::new(stdout);

    let file_header = read_exact_bytes(&mut reader, IVF_FILE_HEADER_LEN)
        .await
        .context("failed to read IVF file header")?;
    validate_ivf_header(&file_header)?;

    let frame_duration = Duration::from_secs_f64(1.0 / f64::from(frame_rate));

    loop {
        let frame_header = match read_exact_bytes(&mut reader, IVF_FRAME_HEADER_LEN).await {
            Ok(header) => header,
            Err(err) if err.kind() == std::io::ErrorKind::UnexpectedEof => break,
            Err(err) => return Err(err).context("failed to read IVF frame header"),
        };

        let frame_size = u32::from_le_bytes([
            frame_header[0],
            frame_header[1],
            frame_header[2],
            frame_header[3],
        ]) as usize;

        let frame_data = read_exact_bytes(&mut reader, frame_size)
            .await
            .with_context(|| format!("failed to read IVF frame payload with size {frame_size}"))?;

        let sample = Sample {
            data: frame_data.into(),
            duration: frame_duration,
            ..Default::default()
        };

        track
            .write_sample(&sample)
            .await
            .context("failed to write VP8 sample to WebRTC track")?;
    }

    Ok(())
}

async fn read_exact_bytes<R>(reader: &mut R, len: usize) -> std::io::Result<Vec<u8>>
where
    R: AsyncRead + Unpin,
{
    let mut buf = vec![0_u8; len];
    reader.read_exact(&mut buf).await?;
    Ok(buf)
}

fn validate_ivf_header(header: &[u8]) -> Result<()> {
    if header.len() != IVF_FILE_HEADER_LEN {
        anyhow::bail!("invalid IVF header length: expected {IVF_FILE_HEADER_LEN}, got {}", header.len());
    }

    if &header[0..4] != b"DKIF" {
        anyhow::bail!("invalid IVF magic header");
    }

    if &header[8..12] != b"VP80" {
        anyhow::bail!("IVF stream codec is not VP8");
    }

    Ok(())
}

fn command_available(command: &str) -> bool {
    std::process::Command::new(command)
        .arg("-version")
        .output()
        .is_ok()
}

fn command_exists(command: &str) -> bool {
    std::env::var_os("PATH")
        .into_iter()
        .flat_map(|paths| std::env::split_paths(&paths).collect::<Vec<_>>())
        .map(|path| path.join(command))
        .any(|candidate| candidate.is_file())
}

fn requested_capture_backend() -> String {
    std::env::var("AGENT_CAPTURE_BACKEND")
        .unwrap_or_else(|_| "auto".to_string())
        .trim()
        .to_lowercase()
}

fn x11_capture_allowed_on_current_session(session_type: Option<&str>) -> bool {
    if allow_x11_capture_on_wayland_override() {
        return true;
    }

    !matches!(session_type, Some(value) if value.eq_ignore_ascii_case("wayland"))
}

fn ensure_x11_capture_allowed(session_type: Option<&str>) -> Result<()> {
    if x11_capture_allowed_on_current_session(session_type) {
        return Ok(());
    }

    anyhow::bail!(
        "X11 screen capture is disabled on Wayland sessions because it often produces a black frame; use an X11 session or set AGENT_ALLOW_X11_ON_WAYLAND=1 to force it"
    );
}

fn allow_x11_capture_on_wayland_override() -> bool {
    matches!(
        std::env::var("AGENT_ALLOW_X11_ON_WAYLAND"),
        Ok(value)
            if matches!(
                value.trim().to_ascii_lowercase().as_str(),
                "1" | "true" | "yes" | "on"
            )
    )
}

fn format_error_chain(err: &anyhow::Error) -> String {
    err.chain()
        .map(|cause| cause.to_string())
        .collect::<Vec<_>>()
        .join(" | caused by: ")
}

fn gnome_wayland_screenshot_ready(session_type: Option<&str>) -> bool {
    matches!(session_type, Some(value) if value.eq_ignore_ascii_case("wayland"))
        && command_available("ffmpeg")
        && command_exists("gdbus")
        && is_gnome_desktop()
}

fn portal_wayland_screencast_ready(session_type: Option<&str>) -> bool {
    matches!(session_type, Some(value) if value.eq_ignore_ascii_case("wayland"))
        && command_available("ffmpeg")
        && command_exists("gdbus")
        && command_exists("dbus-monitor")
        && command_exists("gst-launch-1.0")
}

fn is_gnome_desktop() -> bool {
    let current_desktop = std::env::var("XDG_CURRENT_DESKTOP").unwrap_or_default();
    let session = std::env::var("DESKTOP_SESSION").unwrap_or_default();
    let combined = format!("{current_desktop}:{session}").to_ascii_lowercase();
    combined.contains("gnome") || combined.contains("ubuntu")
}

fn screenshot_path(session_id: &str, frame_index: u64) -> PathBuf {
    std::env::temp_dir().join(format!("agent-linux-{session_id}-{frame_index}.png"))
}

#[allow(dead_code)]
#[derive(Clone)]
struct PortalScreenCastSession {
    session_handle: String,
    node_id: u32,
    width: u32,
    height: u32,
}

#[allow(dead_code)]
async fn create_portal_screencast_session(session_id: &str) -> Result<PortalScreenCastSession> {
    let mut monitor = start_portal_request_monitor().await?;
    let monitor_stdout = monitor
        .stdout
        .take()
        .context("portal request monitor stdout was not piped")?;
    let mut monitor_reader = tokio::io::BufReader::new(monitor_stdout).lines();

    let create_token = format!("create{session_id}").replace('-', "");
    let session_token = format!("session{session_id}").replace('-', "");
    let create_output = portal_call(&[
        "call",
        "--session",
        "--dest",
        "org.freedesktop.portal.Desktop",
        "--object-path",
        "/org/freedesktop/portal/desktop",
        "--method",
        "org.freedesktop.portal.ScreenCast.CreateSession",
        &format!(
            "{{'handle_token': <'{create_token}'>, 'session_handle_token': <'{session_token}'>}}"
        ),
    ])
    .await
    .context("portal CreateSession call failed")?;
    info!(
        session_id = %session_id,
        create_output = %create_output.trim(),
        "portal CreateSession returned request handle"
    );
    let create_request_handle =
        parse_request_handle(&create_output).context("failed to parse CreateSession request handle")?;
    info!(
        session_id = %session_id,
        request_handle = %create_request_handle,
        "waiting for portal CreateSession response"
    );
    let create_response = wait_for_portal_response(&mut monitor_reader, &create_request_handle)
        .await
        .context("failed waiting for CreateSession portal response")?;
    info!(
        session_id = %session_id,
        create_response = %create_response.trim(),
        "portal CreateSession response received"
    );
    ensure_portal_success(&create_response).context("portal CreateSession was rejected")?;
    let session_handle = parse_session_handle(&create_response)
        .context("failed to parse session_handle from CreateSession response")?;

    let select_token = format!("select{session_id}").replace('-', "");
    let select_output = portal_call(&[
        "call",
        "--session",
        "--dest",
        "org.freedesktop.portal.Desktop",
        "--object-path",
        "/org/freedesktop/portal/desktop",
        "--method",
        "org.freedesktop.portal.ScreenCast.SelectSources",
        &session_handle,
        &format!(
            "{{'handle_token': <'{select_token}'>, 'types': <uint32 1>, 'multiple': <false>, 'cursor_mode': <uint32 2>}}"
        ),
    ])
    .await
    .context("portal SelectSources call failed")?;
    let select_request_handle =
        parse_request_handle(&select_output).context("failed to parse SelectSources request handle")?;
    let select_response = wait_for_portal_response(&mut monitor_reader, &select_request_handle)
        .await
        .context("failed waiting for SelectSources portal response")?;
    ensure_portal_success(&select_response).context("portal SelectSources was rejected")?;

    let start_token = format!("start{session_id}").replace('-', "");
    let start_output = portal_call(&[
        "call",
        "--session",
        "--dest",
        "org.freedesktop.portal.Desktop",
        "--object-path",
        "/org/freedesktop/portal/desktop",
        "--method",
        "org.freedesktop.portal.ScreenCast.Start",
        &session_handle,
        "",
        &format!("{{'handle_token': <'{start_token}'>}}"),
    ])
    .await
    .context("portal Start call failed")?;
    let start_request_handle =
        parse_request_handle(&start_output).context("failed to parse Start request handle")?;
    let start_response = wait_for_portal_response(&mut monitor_reader, &start_request_handle)
        .await
        .context("failed waiting for Start portal response")?;
    ensure_portal_success(&start_response).context("portal Start was rejected")?;

    let node_id =
        parse_stream_node_id(&start_response).context("failed to parse PipeWire node id from Start response")?;
    let (width, height) = parse_stream_size(&start_response).unwrap_or((1280, 720));

    let _ = monitor.kill().await;
    let _ = monitor.wait().await;

    Ok(PortalScreenCastSession {
        session_handle,
        node_id,
        width,
        height,
    })
}

#[allow(dead_code)]
async fn start_portal_request_monitor() -> Result<Child> {
    Command::new("dbus-monitor")
        .args([
            "--session",
            "type='signal',interface='org.freedesktop.portal.Request',member='Response'",
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .context("failed to start dbus-monitor for portal request responses")
}

#[allow(dead_code)]
async fn portal_call(args: &[&str]) -> Result<String> {
    let output = Command::new("gdbus")
        .args(args)
        .output()
        .await
        .with_context(|| format!("failed to run gdbus with args {args:?}"))?;

    if !output.status.success() {
        anyhow::bail!(
            "gdbus call failed: status={}, stdout={}, stderr={}",
            output.status,
            String::from_utf8_lossy(&output.stdout).trim(),
            String::from_utf8_lossy(&output.stderr).trim()
        );
    }

    Ok(String::from_utf8_lossy(&output.stdout).to_string())
}

#[allow(dead_code)]
async fn wait_for_portal_response(
    reader: &mut tokio::io::Lines<tokio::io::BufReader<tokio::process::ChildStdout>>,
    request_handle: &str,
) -> Result<String> {
    let timeout_duration = Duration::from_secs(90);
    let request_handle = request_handle.to_string();

    tokio::time::timeout(timeout_duration, async move {
        let mut collecting = false;
        let mut collected = String::new();

        while let Some(line) = reader.next_line().await.context("failed to read portal monitor line")? {
            if line.contains("org.freedesktop.portal.Request")
                || line.contains("/org/freedesktop/portal/desktop/request/")
            {
                info!(request_handle = %request_handle, monitor_line = %line, "portal monitor line observed");
            }

            if line.starts_with("signal ")
                && line.contains("org.freedesktop.portal.Request")
                && line.contains("member=Response")
            {
                if collecting && !collected.is_empty() {
                    break;
                }

                collecting = line.contains(&format!("path={request_handle}"))
                    || line.contains(&format!("path={request_handle};"));

                if collecting {
                    collected.push_str(&line);
                    collected.push('\n');
                }

                continue;
            }

            if collecting {
                if line.trim().is_empty() && !collected.is_empty() {
                    break;
                }

                collected.push_str(&line);
                collected.push('\n');
            }
        }

        if collected.is_empty() {
            anyhow::bail!("portal response for request handle {request_handle} was not observed")
        }

        Ok(collected)
    })
    .await
    .context("timed out waiting for portal response")?
}

#[allow(dead_code)]
fn parse_request_handle(output: &str) -> Result<String> {
    extract_object_path_after(output, "/org/freedesktop/portal/desktop/request/")
        .context("request handle object path was not found in gdbus output")
}

#[allow(dead_code)]
fn parse_session_handle(output: &str) -> Result<String> {
    extract_object_path_after(output, "/org/freedesktop/portal/desktop/session/")
        .context("session handle object path was not found in portal response")
}

#[allow(dead_code)]
fn extract_object_path_after(output: &str, prefix: &str) -> Option<String> {
    let start = output.find(prefix)?;
    let suffix = &output[start..];
    let end = suffix
        .find(|ch: char| ch == '\'' || ch == '"' || ch == ')' || ch == ',' || ch.is_whitespace())
        .unwrap_or(suffix.len());
    Some(suffix[..end].to_string())
}

#[allow(dead_code)]
fn ensure_portal_success(response_blob: &str) -> Result<()> {
    for line in response_blob.lines() {
        let trimmed = line.trim();
        if let Some(value) = trimmed.strip_prefix("uint32 ") {
            let code = value
                .split_whitespace()
                .next()
                .unwrap_or_default()
                .parse::<u32>()
                .context("portal response code is not a valid uint32")?;
            if code == 0 {
                return Ok(());
            }

            anyhow::bail!("portal request failed with response code {code}");
        }
    }

    anyhow::bail!("portal response code was not found")
}

#[allow(dead_code)]
fn parse_stream_node_id(response_blob: &str) -> Result<u32> {
    let mut saw_streams = false;
    for line in response_blob.lines() {
        let trimmed = line.trim();
        if trimmed.contains("string \"streams\"") {
            saw_streams = true;
            continue;
        }

        if saw_streams {
            if let Some(value) = trimmed.strip_prefix("uint32 ") {
                return value
                    .split_whitespace()
                    .next()
                    .unwrap_or_default()
                    .parse::<u32>()
                    .context("stream node id is not a valid uint32");
            }
        }
    }

    anyhow::bail!("stream node id was not found in portal Start response")
}

#[allow(dead_code)]
fn parse_stream_size(response_blob: &str) -> Option<(u32, u32)> {
    let mut saw_size = false;
    let mut values = Vec::new();

    for line in response_blob.lines() {
        let trimmed = line.trim();
        if trimmed.contains("string \"size\"") {
            saw_size = true;
            values.clear();
            continue;
        }

        if saw_size {
            if let Some(value) = trimmed.strip_prefix("int32 ") {
                let parsed = value.split_whitespace().next()?.parse::<u32>().ok()?;
                values.push(parsed);
                if values.len() == 2 {
                    return Some((values[0], values[1]));
                }
            } else if !trimmed.starts_with("variant") && !trimmed.starts_with("struct") {
                saw_size = false;
            }
        }
    }

    None
}

async fn stream_portal_pipewire_to_ffmpeg(
    mut ffmpeg_stdin: tokio::process::ChildStdin,
    mut producer_stdout: tokio::process::ChildStdout,
    mut producer_stderr_lines: tokio::io::Lines<tokio::io::BufReader<tokio::process::ChildStderr>>,
    mut producer_child: Child,
) -> Result<()> {
    let stderr_task = tokio::spawn(async move {
        while let Ok(Some(line)) = producer_stderr_lines.next_line().await {
            info!(helper_line = %line, "portal helper stderr");
        }
    });

    tokio::io::copy(&mut producer_stdout, &mut ffmpeg_stdin)
        .await
        .context("failed to pipe raw video from portal helper to ffmpeg")?;

    let status = producer_child
        .wait()
        .await
        .context("failed waiting for portal helper process")?;
    let _ = stderr_task.await;

    if !status.success() {
        anyhow::bail!("portal helper process exited with status {status}");
    }

    Ok(())
}

async fn stream_gnome_wayland_screenshots(
    mut ffmpeg_stdin: tokio::process::ChildStdin,
    session_id: &str,
    width: u32,
    height: u32,
    cursor_state: Arc<Mutex<CursorOverlayState>>,
) -> Result<()> {
    let frame_duration = Duration::from_secs_f64(1.0 / f64::from(GNOME_SCREENSHOT_FRAME_RATE));
    let mut frame_index = 0_u64;

    loop {
        let path = screenshot_path(session_id, frame_index);
        capture_gnome_wayland_screenshot(&path).await?;
        let png = render_cursor_overlay_png(&path, width, height, &cursor_state)
            .await
            .with_context(|| format!("failed to render cursor overlay for {}", path.display()))?;
        let _ = fs::remove_file(&path).await;

        tokio::io::AsyncWriteExt::write_all(&mut ffmpeg_stdin, &png)
            .await
            .context("failed to feed screenshot frame to ffmpeg stdin")?;

        frame_index = frame_index.wrapping_add(1);
        sleep(frame_duration).await;
    }
}

async fn capture_gnome_wayland_screenshot(path: &PathBuf) -> Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).await?;
    }

    let path_str = path.to_string_lossy().to_string();
    let mut command = Command::new("gdbus");
    command.args([
        "call",
        "--session",
        "--dest",
        "org.gnome.Shell.Screenshot",
        "--object-path",
        "/org/gnome/Shell/Screenshot",
        "--method",
        "org.gnome.Shell.Screenshot.Screenshot",
        "true",
        "false",
        &path_str,
    ]);

    let runtime_dir = default_xdg_runtime_dir();
    if std::env::var_os("XDG_RUNTIME_DIR").is_none() {
        command.env("XDG_RUNTIME_DIR", &runtime_dir);
    }

    if std::env::var_os("DBUS_SESSION_BUS_ADDRESS").is_none() {
        command.env(
            "DBUS_SESSION_BUS_ADDRESS",
            format!("unix:path={}/bus", runtime_dir.display()),
        );
    }

    let output = command
        .output()
        .await
        .context("failed to invoke gdbus for GNOME screenshot")?;

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        let stdout = String::from_utf8_lossy(&output.stdout);
        anyhow::bail!(
            "GNOME screenshot command failed: status={}, stdout={}, stderr={}",
            output.status,
            stdout.trim(),
            stderr.trim()
        );
    }

    let stdout = String::from_utf8_lossy(&output.stdout).to_string();
    let stderr = String::from_utf8_lossy(&output.stderr).to_string();

    if stdout.contains("(false,") || stdout.trim() == "(false, '')" {
        anyhow::bail!(
            "GNOME screenshot API returned failure: stdout={}, stderr={}",
            stdout.trim(),
            stderr.trim()
        );
    }

    if !path.exists() {
        anyhow::bail!(
            "GNOME screenshot command reported success but file was not created: path={}, stdout={}, stderr={}",
            path.display(),
            stdout.trim(),
            stderr.trim()
        );
    }

    Ok(())
}

async fn capture_gnome_wayland_screenshot_with_retry(path: &PathBuf) -> Result<()> {
    let mut last_err: Option<anyhow::Error> = None;
    for attempt in 1..=6 {
        match capture_gnome_wayland_screenshot(path).await {
            Ok(_) => return Ok(()),
            Err(err) => {
                last_err = Some(err);
                if attempt < 6 {
                    sleep(Duration::from_millis(300)).await;
                }
            }
        }
    }

    Err(last_err.unwrap_or_else(|| anyhow::anyhow!("unknown screenshot capture error")))
}

fn default_xdg_runtime_dir() -> PathBuf {
    if let Some(runtime_dir) = std::env::var_os("XDG_RUNTIME_DIR") {
        return PathBuf::from(runtime_dir);
    }

    let uid = nix_like_uid();
    PathBuf::from(format!("/run/user/{uid}"))
}

fn nix_like_uid() -> u32 {
    if let Ok(uid) = std::env::var("UID") {
        if let Ok(parsed) = uid.parse::<u32>() {
            return parsed;
        }
    }

    // Fall back to the current file owner user id on typical Linux systems.
    match std::fs::metadata("/proc/self") {
        Ok(metadata) => {
            #[cfg(unix)]
            {
                use std::os::unix::fs::MetadataExt;
                metadata.uid()
            }
            #[cfg(not(unix))]
            {
                1000
            }
        }
        Err(_) => 1000,
    }
}

async fn image_dimensions_from_png(path: &PathBuf) -> Result<(u32, u32)> {
    let bytes = fs::read(path)
        .await
        .with_context(|| format!("failed to read png header from {}", path.display()))?;

    if bytes.len() < 24 || &bytes[0..8] != b"\x89PNG\r\n\x1a\n" {
        anyhow::bail!("file is not a valid PNG");
    }

    let width = u32::from_be_bytes([bytes[16], bytes[17], bytes[18], bytes[19]]);
    let height = u32::from_be_bytes([bytes[20], bytes[21], bytes[22], bytes[23]]);
    Ok((width, height))
}

async fn render_cursor_overlay_png(
    path: &PathBuf,
    width: u32,
    height: u32,
    cursor_state: &Arc<Mutex<CursorOverlayState>>,
) -> Result<Vec<u8>> {
    let (x, y, visible) = {
        let state = cursor_state
            .lock()
            .map_err(|_| anyhow::anyhow!("cursor state lock poisoned"))?;
        (state.x, state.y, state.visible)
    };

    if !visible {
        return fs::read(path)
            .await
            .with_context(|| format!("failed to read screenshot frame {}", path.display()));
    }

    let x = ((x.clamp(0.0, 1.0)) * f64::from(width.saturating_sub(1))).round() as i32;
    let y = ((y.clamp(0.0, 1.0)) * f64::from(height.saturating_sub(1))).round() as i32;
    let filter = synthetic_cursor_filter(x, y, width, height);

    let output = Command::new("ffmpeg")
        .args([
            "-hide_banner",
            "-loglevel",
            "error",
            "-i",
            path.to_string_lossy().as_ref(),
            "-vf",
            &filter,
            "-frames:v",
            "1",
            "-f",
            "image2pipe",
            "-vcodec",
            "png",
            "-",
        ])
        .output()
        .await
        .context("failed to run ffmpeg cursor overlay renderer")?;

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        anyhow::bail!("ffmpeg cursor overlay renderer failed: {stderr}");
    }

    Ok(output.stdout)
}

fn synthetic_cursor_filter(x: i32, y: i32, width: u32, height: u32) -> String {
    let width = width as i32;
    let height = height as i32;
    let clamp_x = x.clamp(0, width.saturating_sub(1));
    let clamp_y = y.clamp(0, height.saturating_sub(1));
    let left = clamp_x.saturating_sub(1);
    let top = clamp_y.saturating_sub(1);
    let cross_left = clamp_x.saturating_sub(8);
    let cross_top = clamp_y.saturating_sub(8);

    [
        format!("drawbox=x={left}:y={top}:w=3:h=3:color=black@1:t=fill"),
        format!("drawbox=x={clamp_x}:y={clamp_y}:w=1:h=18:color=white@1:t=fill"),
        format!("drawbox=x={clamp_x}:y={clamp_y}:w=18:h=1:color=white@1:t=fill"),
        format!("drawbox=x={cross_left}:y={clamp_y}:w=17:h=1:color=black@0.7:t=fill"),
        format!("drawbox=x={clamp_x}:y={cross_top}:w=1:h=17:color=black@0.7:t=fill"),
    ]
    .join(",")
}
