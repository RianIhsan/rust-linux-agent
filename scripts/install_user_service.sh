#!/usr/bin/env bash
set -euo pipefail

SERVICE_NAME="agent-linux.service"
REPO_DIR="$(cd "$(dirname "$0")/.." && pwd)"
INSTALL_DIR="$HOME/.local/share/agent-linux"
UNIT_SRC="$REPO_DIR/deploy/agent-linux.user.service"
UNIT_DIR="$HOME/.config/systemd/user"
UNIT_DST="$UNIT_DIR/$SERVICE_NAME"
FORCE_CONFIG_UPDATE="${FORCE_CONFIG_UPDATE:-0}"

if [[ ! -f "$REPO_DIR/target/release/agent-linux" ]]; then
  echo "Binary not found at $REPO_DIR/target/release/agent-linux"
  echo "Build first: cargo build --release"
  exit 1
fi

mkdir -p "$INSTALL_DIR" "$UNIT_DIR"
install -m 0755 "$REPO_DIR/target/release/agent-linux" "$INSTALL_DIR/agent-linux"

# Preserve existing runtime config once enrollment has produced full MQTT config.
# Set FORCE_CONFIG_UPDATE=1 to overwrite runtime config from workspace file.
if [[ -f "$INSTALL_DIR/agent_config.json" ]] \
  && grep -q '"mqtt"' "$INSTALL_DIR/agent_config.json" \
  && [[ "$FORCE_CONFIG_UPDATE" != "1" ]]; then
  echo "Preserving existing runtime config at $INSTALL_DIR/agent_config.json"
  echo "To force overwrite from workspace config, run: FORCE_CONFIG_UPDATE=1 $0"
else
  install -m 0644 "$REPO_DIR/agent_config.json" "$INSTALL_DIR/agent_config.json"
fi

install -m 0644 "$UNIT_SRC" "$UNIT_DST"

systemctl --user daemon-reload
systemctl --user enable "$SERVICE_NAME" >/dev/null 2>&1 || true
systemctl --user restart "$SERVICE_NAME"

systemctl --user status "$SERVICE_NAME" --no-pager || true

echo "Installed and started user service $SERVICE_NAME"
echo "Logs: journalctl --user -u $SERVICE_NAME -f"
echo "If you need auto-start even before opening a terminal, keep the user logged into the desktop session."
