#!/usr/bin/env bash
set -euo pipefail

# One-command installer for Tmux Agent Workbench (Linux systemd --user & macOS launchd)
ROLE=""
NODE_NAME=""
NODE_LABEL=""
HUB_URL=""
BIND_HOST=""
BIND_PORT="8790"
TOKEN=""

usage() {
  cat << 'EOF'
Usage:
  # 1. On the Hub machine (runs Hub Web UI + SQLite Board + local Node Daemon):
  ./install.sh --role hub --node server-a --bind 100.64.0.10 [--port 8790] [--label "Server A"]

  # 2. On additional Worker/Laptop machines (runs local Node Daemon + msg CLI):
  ./install.sh --role node --node server-b --hub http://100.64.0.10:8790 --token <HUB_TOKEN> [--label "Server B"]
EOF
  exit 1
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --role) ROLE="$2"; shift 2 ;;
    --node) NODE_NAME="$2"; shift 2 ;;
    --label) NODE_LABEL="$2"; shift 2 ;;
    --hub) HUB_URL="$2"; shift 2 ;;
    --bind) BIND_HOST="$2"; shift 2 ;;
    --port) BIND_PORT="$2"; shift 2 ;;
    --token) TOKEN="$2"; shift 2 ;;
    -h|--help) usage ;;
    *) echo "Unknown argument: $1"; usage ;;
  esac
done

[[ -z "$ROLE" || -z "$NODE_NAME" ]] && usage
[[ -z "$NODE_LABEL" ]] && NODE_LABEL="$NODE_NAME"

REPO_DIR="$(cd "$(dirname "$0")" && pwd)"
INSTALL_DIR="$HOME/.local/share/tmux-agent-workbench"
CONF_DIR="$HOME/.config/agent-board"
BIN_DIR="$HOME/.local/bin"

mkdir -p "$INSTALL_DIR" "$CONF_DIR" "$BIN_DIR"
chmod 700 "$CONF_DIR"
cp "$REPO_DIR/hub.py" "$REPO_DIR/daemon.py" "$REPO_DIR/msg.py" "$INSTALL_DIR/"
chmod 755 "$INSTALL_DIR/hub.py" "$INSTALL_DIR/daemon.py" "$INSTALL_DIR/msg.py"
ln -sf "$INSTALL_DIR/msg.py" "$BIN_DIR/msg"

if [[ "$ROLE" == "hub" ]]; then
  [[ -z "$BIND_HOST" ]] && BIND_HOST="127.0.0.1"
  [[ -z "$HUB_URL" ]] && HUB_URL="http://${BIND_HOST}:${BIND_PORT}"
  if [[ -z "$TOKEN" ]]; then
    TOKEN="$(python3 -c 'import secrets; print(secrets.token_urlsafe(24))')"
  fi
  umask 077
  cat > "$CONF_DIR/config.json" << JSON
{
  "node": "${NODE_NAME}",
  "node_label": "${NODE_LABEL}",
  "hub_url": "${HUB_URL}",
  "bind_host": "${BIND_HOST}",
  "bind_port": ${BIND_PORT},
  "trust_tailscale": true,
  "token": "${TOKEN}",
  "relay": {
    "enabled": true,
    "type": "local",
    "root": "~/agent-relay",
    "title": "File Relay"
  }
}
JSON
elif [[ "$ROLE" == "node" ]]; then
  [[ -z "$HUB_URL" || -z "$TOKEN" ]] && { echo "Error: --hub and --token are required for --role node"; exit 1; }
  umask 077
  cat > "$CONF_DIR/config.json" << JSON
{
  "node": "${NODE_NAME}",
  "node_label": "${NODE_LABEL}",
  "hub_url": "${HUB_URL}",
  "token": "${TOKEN}"
}
JSON
else
  echo "Error: --role must be 'hub' or 'node'"
  exit 1
fi

OS_NAME="$(uname -s)"
if [[ "$OS_NAME" == "Linux" ]]; then
  UNIT_DIR="$HOME/.config/systemd/user"
  mkdir -p "$UNIT_DIR"
  if [[ "$ROLE" == "hub" ]]; then
    cat > "$UNIT_DIR/agent-board-hub.service" << UNIT
[Unit]
Description=Tmux Agent Workbench Hub
After=network-online.target

[Service]
Type=simple
Environment=PYTHONUNBUFFERED=1
ExecStart=/usr/bin/env python3 -I ${INSTALL_DIR}/hub.py
Restart=always
RestartSec=2

[Install]
WantedBy=default.target
UNIT
  fi

  cat > "$UNIT_DIR/agent-board-daemon.service" << UNIT
[Unit]
Description=Tmux Agent Workbench Node Daemon
After=network-online.target

[Service]
Type=simple
Environment=PYTHONUNBUFFERED=1
Environment=PATH=${HOME}/.local/bin:/usr/local/bin:/usr/bin:/bin
ExecStart=/usr/bin/env python3 -I ${INSTALL_DIR}/daemon.py
Restart=always
RestartSec=2

[Install]
WantedBy=default.target
UNIT

  systemctl --user daemon-reload
  [[ "$ROLE" == "hub" ]] && systemctl --user enable --now agent-board-hub.service
  systemctl --user enable --now agent-board-daemon.service
  loginctl enable-linger "$(whoami)" 2>/dev/null || true

elif [[ "$OS_NAME" == "Darwin" ]]; then
  LA_DIR="$HOME/Library/LaunchAgents"
  mkdir -p "$LA_DIR"
  if [[ "$ROLE" == "hub" ]]; then
    HUB_PLIST="$LA_DIR/com.tmux-agent-workbench.hub.plist"
    cat > "$HUB_PLIST" << XML
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key><string>com.tmux-agent-workbench.hub</string>
  <key>ProgramArguments</key>
  <array><string>/usr/bin/python3</string><string>${INSTALL_DIR}/hub.py</string></array>
  <key>RunAtLoad</key><true/>
  <key>KeepAlive</key><true/>
  <key>StandardOutPath</key><string>/tmp/agent-board-hub.log</string>
  <key>StandardErrorPath</key><string>/tmp/agent-board-hub.log</string>
</dict>
</plist>
XML
    launchctl bootout "gui/$(id -u)/com.tmux-agent-workbench.hub" 2>/dev/null || true
    launchctl bootstrap "gui/$(id -u)" "$HUB_PLIST"
  fi

  NODE_PLIST="$LA_DIR/com.tmux-agent-workbench.daemon.plist"
  cat > "$NODE_PLIST" << XML
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key><string>com.tmux-agent-workbench.daemon</string>
  <key>ProgramArguments</key>
  <array><string>/usr/bin/python3</string><string>${INSTALL_DIR}/daemon.py</string></array>
  <key>EnvironmentVariables</key>
  <dict>
    <key>LANG</key><string>en_US.UTF-8</string>
    <key>LC_CTYPE</key><string>UTF-8</string>
    <key>PATH</key><string>${HOME}/.local/bin:/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin</string>
  </dict>
  <key>RunAtLoad</key><true/>
  <key>KeepAlive</key><true/>
  <key>StandardOutPath</key><string>/tmp/agent-board-daemon.log</string>
  <key>StandardErrorPath</key><string>/tmp/agent-board-daemon.log</string>
</dict>
</plist>
XML
  launchctl bootout "gui/$(id -u)/com.tmux-agent-workbench.daemon" 2>/dev/null || true
  launchctl bootstrap "gui/$(id -u)" "$NODE_PLIST"
fi

echo "=========================================="
echo "Installed Tmux Agent Workbench (${ROLE})!"
echo "Node       : ${NODE_NAME}"
echo "Hub URL    : ${HUB_URL}"
if [[ "$ROLE" == "hub" ]]; then
  echo "Auth Token : ${TOKEN}"
  echo "Web UI     : ${HUB_URL}/?token=${TOKEN}"
fi
echo "CLI Binary : ${BIN_DIR}/msg"
echo "=========================================="
