mod app;
mod capture;
mod config;
mod enrollment;
mod error;
mod input;
mod models;
mod mqtt;
mod session;

mod webrtc;

use tracing::{error, info};

#[tokio::main]
async fn main() {
    init_tracing();

    info!("agent-linux starting");

    if let Err(err) = app::run().await {
        error!(
            error = %err,
            error_debug = ?err,
            error_chain = %format_error_chain(err.as_ref()),
            "agent failed"
        );
        std::process::exit(1);
    }
}

fn format_error_chain(err: &dyn std::error::Error) -> String {
    let mut parts = vec![err.to_string()];
    let mut source = err.source();
    while let Some(err) = source {
        parts.push(err.to_string());
        source = err.source();
    }
    parts.join(" | caused by: ")
}

fn init_tracing() {
    tracing_subscriber::fmt()
        .with_env_filter(
            std::env::var("RUST_LOG").unwrap_or_else(|_| {
                "agent_linux=info,webrtc_ice=error,webrtc_mdns=warn,webrtc=warn,rumqttc=warn"
                    .to_string()
            }),
        )
        .init();
}
