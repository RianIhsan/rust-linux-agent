#!/usr/bin/env bash
set -euo pipefail

REPO_DIR="$(cd "$(dirname "$0")/.." && pwd)"
DIST_DIR="$REPO_DIR/dist"
VERSION="$(sed -n 's/^version\s*=\s*"\([^"]*\)"/\1/p' "$REPO_DIR/Cargo.toml" | head -n1)"
ARCH="$(uname -m)"
PKG_NAME="agent-linux-${VERSION}-linux-${ARCH}"
PKG_DIR="$DIST_DIR/$PKG_NAME"
TAR_PATH="$DIST_DIR/${PKG_NAME}.tar.gz"
SHA_PATH="$DIST_DIR/${PKG_NAME}.sha256"

if [[ -z "$VERSION" ]]; then
  echo "Failed to read version from Cargo.toml"
  exit 1
fi

echo "[1/4] Building release binary"
(cd "$REPO_DIR" && cargo build --release)

if [[ ! -f "$REPO_DIR/target/release/agent-linux" ]]; then
  echo "Release binary not found at target/release/agent-linux"
  exit 1
fi

echo "[2/4] Staging package files"
rm -rf "$PKG_DIR"
mkdir -p "$PKG_DIR/bin" "$PKG_DIR/config" "$PKG_DIR/deploy"

install -m 0755 "$REPO_DIR/target/release/agent-linux" "$PKG_DIR/bin/agent-linux"
install -m 0644 "$REPO_DIR/deploy/agent-linux.user.service" "$PKG_DIR/deploy/agent-linux.user.service"
install -m 0644 "$REPO_DIR/deploy/agent-linux.service" "$PKG_DIR/deploy/agent-linux.service"
install -m 0644 "$REPO_DIR/deploy/package/agent_config.template.json" "$PKG_DIR/config/agent_config.json"
install -m 0644 "$REPO_DIR/deploy/package/README.md" "$PKG_DIR/README.md"
install -m 0755 "$REPO_DIR/deploy/package/install_user_service.sh" "$PKG_DIR/install_user_service.sh"
install -m 0755 "$REPO_DIR/deploy/package/install_system_service.sh" "$PKG_DIR/install_system_service.sh"

echo "[3/4] Creating archive"
mkdir -p "$DIST_DIR"
tar -C "$DIST_DIR" -czf "$TAR_PATH" "$PKG_NAME"

echo "[4/4] Writing checksum"
( cd "$DIST_DIR" && sha256sum "${PKG_NAME}.tar.gz" > "${PKG_NAME}.sha256" )

echo "Package ready: $TAR_PATH"
echo "Checksum: $SHA_PATH"
