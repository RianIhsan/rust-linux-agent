# Agent Linux Release Package

This package contains everything needed to install `agent-linux` on another Linux machine.

## Contents

- `bin/agent-linux`
- `config/agent_config.json` (template, no production secrets)
- `deploy/agent-linux.user.service`
- `deploy/agent-linux.service`
- `install_user_service.sh`
- `install_system_service.sh`

## Quick Start (User Service, Recommended for desktop remote features)

1. Extract the package:
   - `tar -xzf agent-linux-<version>-linux-<arch>.tar.gz`
2. Edit config template:
   - `cd agent-linux-<version>-linux-<arch>`
   - `nano config/agent_config.json`
3. Install and start:
   - `chmod +x install_user_service.sh`
   - `./install_user_service.sh`
4. Check logs:
   - `journalctl --user -u agent-linux.service -f`

## Alternative (System Service, headless/background)

1. Edit config template:
   - `nano config/agent_config.json`
2. Install and start:
   - `chmod +x install_system_service.sh`
   - `sudo ./install_system_service.sh`
3. Check logs:
   - `journalctl -u agent-linux.service -f`

## Config Notes

- Fill `token` and `tenant_id` before running installer.
- Existing enrolled config with `mqtt` block is preserved by default.
- To force overwrite config during install:
  - User service: `FORCE_CONFIG_UPDATE=1 ./install_user_service.sh`
  - System service: `FORCE_CONFIG_UPDATE=1 sudo ./install_system_service.sh`

## Runtime Dependencies (recommended on target host)

- systemd
- iproute2 (`ip` command)
- ffmpeg
- xrandr (X11 environments)
- nmcli / iw / iwgetid (better WiFi telemetry)
- lm-sensors (temperature fallback)

The agent still runs if some optional tools are missing, but related telemetry fields can be empty.
