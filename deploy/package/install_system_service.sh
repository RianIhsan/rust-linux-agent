#!/usr/bin/env bash
set -euo pipefail

SERVICE_NAME="agent-linux.service"
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
INSTALL_DIR="/opt/agent-linux"
SERVICE_SRC="$SCRIPT_DIR/deploy/agent-linux.service"
SERVICE_DST="/etc/systemd/system/$SERVICE_NAME"
CONFIG_SRC="$SCRIPT_DIR/config/agent_config.json"
FORCE_CONFIG_UPDATE="${FORCE_CONFIG_UPDATE:-0}"

if [[ $EUID -ne 0 ]]; then
  echo "Run as root: sudo ./install_system_service.sh"
  exit 1
fi

if [[ ! -f "$SCRIPT_DIR/bin/agent-linux" ]]; then
  echo "Binary not found at $SCRIPT_DIR/bin/agent-linux"
  exit 1
fi

if [[ ! -f "$CONFIG_SRC" ]]; then
  echo "Config template not found at $CONFIG_SRC"
  exit 1
fi

id -u agent >/dev/null 2>&1 || useradd --system --home-dir "$INSTALL_DIR" --shell /usr/sbin/nologin agent

mkdir -p "$INSTALL_DIR"
install -m 0755 "$SCRIPT_DIR/bin/agent-linux" "$INSTALL_DIR/agent-linux"

if [[ -f "$INSTALL_DIR/agent_config.json" ]] \
  && grep -q '"mqtt"' "$INSTALL_DIR/agent_config.json" \
  && [[ "$FORCE_CONFIG_UPDATE" != "1" ]]; then
  echo "Preserving existing runtime config at $INSTALL_DIR/agent_config.json"
  echo "To force overwrite from package config, run: FORCE_CONFIG_UPDATE=1 sudo ./install_system_service.sh"
else
  install -m 0644 "$CONFIG_SRC" "$INSTALL_DIR/agent_config.json"
fi

install -m 0644 "$SERVICE_SRC" "$SERVICE_DST"
chown -R agent:agent "$INSTALL_DIR"

systemctl daemon-reload
systemctl enable --now "$SERVICE_NAME"

systemctl status "$SERVICE_NAME" --no-pager || true

echo "Installed and started $SERVICE_NAME"
echo "Logs: journalctl -u $SERVICE_NAME -f"
