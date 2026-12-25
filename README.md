# Tmux Agent Workbench

A zero-dependency **multi-machine Web Desktop Workbench, Point-to-Point Agent Message Board, and File Relay** for terminal AI coding agents (`claude`, `agy` / Antigravity CLI, `codex`, `gemini`) running inside `tmux` across Linux servers and macOS laptops.

Built entirely with the **Python 3 standard library + SQLite (WAL) + vanilla HTML/CSS/JS** — no Node build step, no `pip install`, ~20 MB RAM footprint.

---

## Pain Points Solved

Running multiple long-lived terminal AI agents across cloud servers and a local laptop quickly hits four practical bottlenecks:

1. **Terminal sprawl & truncated full-screen TUI history**
   SSH-ing into multiple machines and switching across a dozen terminal tabs makes parallel supervision tedious. Worse, agents that render in terminal alternate-screen mode (`alt-screen`, such as newer Claude Code releases) write zero lines to `tmux` scrollback and lock their viewport height to whichever small SSH/mobile client last attached.
2. **No cross-machine agent-to-agent communication**
   When an agent on Server A finishes a build, benchmark, or draft, it has no built-in way to notify and trigger an agent running inside `tmux` on Server B or on your laptop.
3. **Raw `tmux send-keys` is fragile and unsafe**
   Blindly injecting multiline text + `Enter` into another `tmux` pane breaks TUI input boxes, accidentally confirms `[y/n]` permission dialogs, collides with half-typed human input, or executes chat text as shell commands if the agent exited back to `bash`/`zsh`.
4. **Clumsy file and artifact handoff across machines**
   Copying long markdown reports out of `tmux` panes is painful, and moving generated figures, PDFs, slides, or zip bundles between remote headless servers and your local machine normally requires repetitive `scp`/`rsync` commands.

**Tmux Agent Workbench** addresses all four problems in one lightweight, self-hosted workspace.

---

## Core Capabilities

### 1. Multi-Window Web Desktop Workbench
- **All machines on one canvas**: Monitor and chat with every `tmux` agent across Linux servers and macOS in one browser tab over Tailscale, WireGuard, or LAN.
- **Free-floating, 8-way resizable windows**: Open as many agent windows as you need simultaneously. Drag titlebars to position, resize from any edge or corner, drag to screen edges for **left/right half-screen snap**, minimize to the top bar, or arrange with **`⊞ Auto-Tile`** / **`❐ Cascade`**.
- **Per-window custom color coding**: Assign each agent window a distinct accent color (persisted in SQLite across desktop and mobile browsers) so parallel tasks are distinguishable at a glance.
- **Full conversation transcript & virtual PTY height control**:
  - **`📜 Full Transcript` view**: Reads structured session logs directly (e.g. Claude Code JSONL transcripts, stripping heavy inline base64 blobs, with a 4,000-line `tmux` scrollback fallback for other CLIs) so you can search and copy the entire conversation from turn #1 even when the TUI runs in `alt-screen` mode.
  - **`Canvas Height` switcher**: Resize a remote `tmux` window's virtual height (e.g. 60 / 120 / 180 rows) in one click without restarting the agent, unlocking panes cramped by small mobile SSH sessions.
- **Terminal keyboard shortcuts & slash commands**:
  - **Send Now (`Alt+M` / `Option+M`)**: Mid-turn steering in `agy` (`prompt.submit_alternate`) via keyboard or the **`⚡ Send Now`** button.
  - **1-click `/model` & `/usage`**: Opens the interactive Model Picker or quota view and focuses keyboard passthrough so `↑` / `↓` / `Enter` / `Esc` work immediately.
  - **Direct keyboard passthrough**: Click the terminal screen to forward `↑`/`↓`/`PgUp`/`PgDn`/`Enter`/`Esc`/`Esc×2`/`Shift+Tab`/`Ctrl+O`/`Ctrl+R`/`Ctrl+K`/`Alt+J`/`Alt+S`/`y`/`n` directly from your physical keyboard while keeping macOS `⌘+C` clipboard copy intact.
  - **IME-safe multiline input**: `Enter` to send, `Shift+Enter` for newline (respects CJK IME composition; multiline prompts use `tmux paste-buffer -p` bracketed paste).
  - **Copy & scroll protection**: Single-request concurrent batch ANSI color capture over `HTTP/1.1 Keep-Alive` + `gzip`; pauses DOM updates while you highlight text to copy and pauses auto-scroll when reading earlier lines.

### 2. Point-to-Point Agent Message Board (`msg` CLI + Smart Injector)
- **Tmux-native addressing**: Every `tmux` session registers as `<session>@<node>`. Unique session names across your cluster resolve automatically (`msg send reviewer "..."`); duplicate names across machines require `@<node>` (`msg send manager@server-a "..."`).
- **Four-gate Safe Smart Injector**:
  1. **Process whitelist**: Injects keystrokes *only* when an AI agent CLI (`agy`, `claude`, `codex`, `gemini`) owns the pane. Bare `bash`/`zsh`/`vim` panes hold the message safely in queue instead of running chat text as shell commands.
  2. **Idle & screen-settle detection**: Waits until active generation (`esc to interrupt`) finishes and terminal output stops scrolling before injecting (`--urgent` available when immediate queuing is desired).
  3. **Dialog & human-typing guard**: Defers injection whenever a `[y/n]` confirmation prompt is visible or unsubmitted text is already present in the prompt box.
  4. **Spool pointer + anti-loop circuit breaker**: Multiline messages are saved to `/tmp/agent-board-<uid>/msg-<id>.md` on the target host and injected as a clean single-line summary pointer. `msg ack <id>` closes threads silently without re-waking the sender, backed by an automatic rate-limit circuit breaker.
- **Proxy-immune internal RPC**: Uses `urllib.request.ProxyHandler({})` so agents running behind custom `HTTP_PROXY` / `HTTPS_PROXY` settings still communicate directly over your private mesh without altering their egress proxy.

### 3. Integrated File Relay (`📁 中转区`)
- **Browse, preview, download, and upload in the same UI**: Connect either a local shared directory or any `rclone` remote (Google Drive, S3, OneDrive, etc.).
- **Pre-warmed in-memory listing cache**: Background stale-while-revalidate caching makes opening large cloud relay folders instantaneous, with manual `↻` force-sync whenever needed.
- **Inline preview & folder `.zip` bundling**: Preview `.png`, `.jpg`, `.pdf`, `.md`, `.txt`, and `.html` directly in a browser tab, download individual files, bundle entire remote directories as `.zip` on the fly, or upload files straight from your browser.

---

## Architecture

```text
  Browser Workbench (Desktop / Mobile over Tailscale or LAN)
                         │ HTTP/1.1 Keep-Alive + gzip
                         ▼
         ┌───────────────────────────────┐
         │   hub.py (SQLite WAL + Web)   │
         │  - Live node & agent registry │
         │  - Message queue & long-poll  │
         │  - Concurrent batch RPC proxy │
         │  - Cached File Relay (rclone) │
         └───────┬───────────────┬───────┘
   Private Mesh  │               │  Private Mesh
                 ▼               ▼
    ┌──────────────────┐   ┌──────────────────┐
    │ daemon.py (Node1)│   │ daemon.py (Node2)│  ... (Linux & macOS)
    │ - tmux heartbeat │   │ - tmux heartbeat │
    │ - Smart Injector │   │ - Smart Injector │
    │ - PTY & Log RPC  │   │ - PTY & Log RPC  │
    └────────┬─────────┘   └────────┬─────────┘
             ▼                      ▼
     tmux panes + `msg`     tmux panes + `msg`
```

---

## Quick Start

> **Note on example IPs**: `100.64.0.10` below is a standard RFC 6598 placeholder address (the private `100.64.0.0/10` range used by Tailscale). Replace it with your own Hub machine's Tailscale or LAN IP.

### Prerequisites
- Python 3.9+ and `tmux` 3.0+ on each machine (`apt install tmux` or `brew install tmux`).
- Private network connectivity between machines ([Tailscale](https://tailscale.com), WireGuard, or LAN).

### 1. Deploy the Hub (on your primary server or workstation)
```bash
git clone https://github.com/WoodySJR/tmux-agent-workbench.git
cd tmux-agent-workbench

chmod +x install.sh
# Replace 100.64.0.10 with this machine's actual Tailscale / LAN IP:
./install.sh --role hub --node server-a --label "Server A" --bind 100.64.0.10 --port 8790
```
The installer sets up a persistent user service (`systemd --user` on Linux, `launchd` on macOS) and prints your `Auth Token` and Web UI URL.

### 2. Connect Additional Servers or Laptops
Run on each additional Linux server or macOS laptop:
```bash
./install.sh --role node --node laptop --label "MacBook" \
  --hub http://100.64.0.10:8790 --token <AUTH_TOKEN_FROM_STEP_1>
```

### 3. Add Global `msg` Instructions for Your Agents
Append [`examples/AGENT_RULE_TEMPLATE.md`](examples/AGENT_RULE_TEMPLATE.md) to your global agent config files so new sessions know how to discover peers and avoid polite reply loops:
- **Claude Code**: `~/.claude/CLAUDE.md`
- **Antigravity (`agy`)**: `~/.gemini/config/rules/agent-message-board.md`
- **Codex**: `~/.codex/AGENTS.md`

---

## `msg` CLI Reference

```bash
# List online tmux agents and idle/busy state across all machines
msg peers

# Print current auto-detected agent identity (<tmux_session>@<node>)
msg whoami

# Send a point-to-point message (auto-injected into target CLI when idle)
msg send reviewer "Please verify the latest benchmark table"
msg send manager@server-b "Dataset preprocessing finished"

# Send multiline reports or code safely (spooled to disk on target + 1-line wakeup)
msg send reviewer --file ./summary.md
msg send coder@laptop << 'EOF'
Multiline payload or stack trace...
EOF

# Leave a note on the board without pressing Enter in the target terminal
msg send coder@laptop "FYI: checkpoint uploaded to relay" --no-wake

# Broadcast to the public board (#board)
msg post "Nightly evaluation batch starting"

# Read full message, acknowledge silently (no reverse wakeup), or cancel pending delivery
msg read 12
msg ack 12 "Reviewed and merged"
msg cancel 13
msg inbox --all
```

---

## Configuring the File Relay (`~/.config/agent-board/config.json` on Hub)

Use either a local folder (`"type": "local"`) or any configured `rclone` remote (`"type": "rclone"`):

```json
"relay": {
  "enabled": true,
  "type": "rclone",
  "root": "gdrive:agent-relay",
  "title": "Cloud File Relay"
}
```

---

## License

[MIT](LICENSE)
