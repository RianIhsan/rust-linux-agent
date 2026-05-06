#!/usr/bin/env bash
set -euo pipefail

SERVICE_NAME="agent-linux.service"
REPO_DIR="$(cd "$(dirname "$0")/.." && pwd)"
INSTALL_DIR="/opt/agent-linux"
SERVICE_SRC="$REPO_DIR/deploy/$SERVICE_NAME"
SERVICE_DST="/etc/systemd/system/$SERVICE_NAME"

if [[ $EUID -ne 0 ]]; then
  echo "Run as root: sudo $0"
  exit 1
fi

if [[ ! -f "$REPO_DIR/target/release/agent-linux" ]]; then
  echo "Binary not found at $REPO_DIR/target/release/agent-linux"
  echo "Build first: cargo build --release"
  exit 1
fi

id -u agent >/dev/null 2>&1 || useradd --system --home-dir "$INSTALL_DIR" --shell /usr/sbin/nologin agent

mkdir -p "$INSTALL_DIR"
install -m 0755 "$REPO_DIR/target/release/agent-linux" "$INSTALL_DIR/agent-linux"
install -m 0644 "$REPO_DIR/agent_config.json" "$INSTALL_DIR/agent_config.json"
install -m 0644 "$SERVICE_SRC" "$SERVICE_DST"

chown -R agent:agent "$INSTALL_DIR"

systemctl daemon-reload
systemctl enable --now "$SERVICE_NAME"

systemctl status "$SERVICE_NAME" --no-pager || true

echo "Installed and started $SERVICE_NAME"
echo "Logs: journalctl -u $SERVICE_NAME -f"
echo "Note: this system service is suitable for telemetry/background operation,"
echo "but desktop screen-share portals usually require a user-session service."
echo "For remote desktop screen picker support, use: ./scripts/install_user_service.sh"
