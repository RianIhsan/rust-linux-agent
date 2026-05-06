#!/usr/bin/env bash
set -euo pipefail

SERVICE_NAME="agent-linux.service"
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
INSTALL_DIR="$HOME/.local/share/agent-linux"
UNIT_SRC="$SCRIPT_DIR/deploy/agent-linux.user.service"
UNIT_DIR="$HOME/.config/systemd/user"
UNIT_DST="$UNIT_DIR/$SERVICE_NAME"
CONFIG_SRC="$SCRIPT_DIR/config/agent_config.json"
FORCE_CONFIG_UPDATE="${FORCE_CONFIG_UPDATE:-0}"

if [[ ! -f "$SCRIPT_DIR/bin/agent-linux" ]]; then
  echo "Binary not found at $SCRIPT_DIR/bin/agent-linux"
  exit 1
fi

if [[ ! -f "$CONFIG_SRC" ]]; then
  echo "Config template not found at $CONFIG_SRC"
  exit 1
fi

mkdir -p "$INSTALL_DIR" "$UNIT_DIR"
install -m 0755 "$SCRIPT_DIR/bin/agent-linux" "$INSTALL_DIR/agent-linux"

if [[ -f "$INSTALL_DIR/agent_config.json" ]] \
  && grep -q '"mqtt"' "$INSTALL_DIR/agent_config.json" \
  && [[ "$FORCE_CONFIG_UPDATE" != "1" ]]; then
  echo "Preserving existing runtime config at $INSTALL_DIR/agent_config.json"
  echo "To force overwrite from package config, run: FORCE_CONFIG_UPDATE=1 ./install_user_service.sh"
else
  install -m 0644 "$CONFIG_SRC" "$INSTALL_DIR/agent_config.json"
fi

install -m 0644 "$UNIT_SRC" "$UNIT_DST"

systemctl --user daemon-reload
systemctl --user enable "$SERVICE_NAME" >/dev/null 2>&1 || true
systemctl --user restart "$SERVICE_NAME"

systemctl --user status "$SERVICE_NAME" --no-pager || true

echo "Installed and started user service $SERVICE_NAME"
echo "Logs: journalctl --user -u $SERVICE_NAME -f"
