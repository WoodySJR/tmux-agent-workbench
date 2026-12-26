#!/usr/bin/env python3
"""Tmux Agent Workbench - Node Daemon (Cross-Platform: Linux & macOS).

Responsibilities:
1. Scans local tmux sessions/panes, detects running AI agent CLIs (agy, claude, codex, gemini),
   and reports heartbeats to the Hub.
2. Safe Smart Injector for point-to-point Message Board DMs: waits for agent idle state,
   protects bare bash/zsh shells from accidental command execution, avoids confirmation popups
   and half-typed user prompts, and writes multiline bodies to local spool files.
3. Authenticated local RPC server for the Multi-Window Web Workbench: live ANSI color terminal
   capture (single & batch), bracketed-paste multiline input, TUI shortcut keys (including
   agy Send Now `Alt+M`), and creating new tmux sessions.

Zero third-party dependencies. Uses ProxyHandler({}) so it never alters or routes through
any HTTP_PROXY / HTTPS_PROXY environment variables.
"""
from __future__ import annotations
import glob
import gzip
import hashlib
import hmac
import ipaddress
import json
import os
import re
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

IS_MAC = sys.platform == "darwin"
CONF_DIR = os.path.expanduser(os.environ.get("AGENT_BOARD_CONF", "~/.config/agent-board"))
SPOOL_DIR = f"/tmp/agent-board-{os.getuid()}"

DIRECT_OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))
TAILSCALE_NET = ipaddress.ip_network("100.64.0.0/10")
LOOPBACK_NET = ipaddress.ip_network("127.0.0.0/8")
PRIVATE_LAN_NETS = (
    TAILSCALE_NET,
    LOOPBACK_NET,
    ipaddress.ip_network("10.0.0.0/8"),
    ipaddress.ip_network("172.16.0.0/12"),
    ipaddress.ip_network("192.168.0.0/16"),
)

AGENT_PROCESS_NAMES = {"agy", "claude", "codex", "gemini"}
AGENT_CMDLINE_RE = re.compile(r"(?:^|/)(agy|claude|codex|gemini)(?:\s|$)")
ANSI_RE = re.compile(r"\x1b\[[0-9;?]*[A-Za-z]")
SESSION_NAME_RE = re.compile(r"^[A-Za-z0-9_.-]{1,40}$")
B64_DATA_RE = re.compile(r'"data"\s*:\s*"[A-Za-z0-9+/=]{256,}"')
CMD_TAG_RE = re.compile(r"</?(?:command-name|command-message|command-args|local-command-stdout)>")

BUSY_PATTERNS = re.compile(
    r"(esc to interrupt|esc to cancel|ctrl\+c to interrupt)",
    re.IGNORECASE,
)
CONFIRM_PATTERNS = re.compile(
    r"(Do you want to proceed\?|Allow once|Allow always|\[y/n\]|\(y/N\)|\(Y/n\)|Enter to confirm)",
    re.IGNORECASE,
)
RULE_LINE_RE = re.compile(r"^[─━—\-]{12,}$")

ALLOWED_KEYS = {
    # Core & Interrupt
    "enter": "Enter",
    "esc": "Escape",
    "tab": "Tab",
    "stab": "BTab",         # Shift+Tab: cycle execution mode
    "ctrlc": "C-c",         # Ctrl+C: interrupt active turn
    "ctrld": "C-d",         # Ctrl+D: exit / forward delete
    "ctrll": "C-l",         # Ctrl+L: refresh / clear screen
    "ctrlz": "C-z",         # Ctrl+Z: suspend
    # Antigravity (agy) & Claude Code TUI shortcuts
    "altm": "M-m",          # Alt+M (Option+M): agy "Send now" (prompt.submit_alternate)
    "ctrlo": "C-o",         # Ctrl+O: expand/collapse tool reasoning trajectory
    "ctrlr": "C-r",         # Ctrl+R: agy Artifact Review panel
    "ctrlk": "C-k",         # Ctrl+K: agy fast-approve pending subagent action
    "ctrlg": "C-g",         # Ctrl+G: open prompt/command in editor
    "altj": "M-j",          # Alt+J: agy jump to waiting subagent
    "alts": "M-s",          # Alt+S: agy live Swarm board
    "altx": "M-x",          # Alt+X: dismiss finished swarm status row
    "altlbr": "M-[",        # Alt+[: Agent View focus left
    "altrbr": "M-]",        # Alt+]: Agent View focus right
    "altenter": "M-Enter",  # Alt+Enter: insert newline without submitting
    # Navigation & Scrolling
    "up": "Up",
    "down": "Down",
    "left": "Left",
    "right": "Right",
    "sup": "S-Up",          # Shift+Up: half-page up
    "sdown": "S-Down",      # Shift+Down: half-page down
    "pgup": "PPage",        # PageUp
    "pgdn": "NPage",        # PageDown
    "chome": "C-Home",      # Ctrl+Home: jump to top
    "cend": "C-End",        # Ctrl+End: jump to bottom
    "space": "Space",
    "bs": "BSpace",
    # Quick confirmation & panel keys
    "y": "y",
    "n": "n",
    "shifta": "A",          # Shift+A: approve all artifacts
    "qmark": "?",           # ?: open shortcuts help overlay
    "slash": "/",
    "1": "1",
    "2": "2",
    "3": "3",
    "4": "4",
    "5": "5",
    "6": "6",
    "7": "7",
    "8": "8",
    "9": "9",
}


def find_tmux_bin() -> str:
    for candidate in (
        "/opt/homebrew/bin/tmux",
        "/usr/local/bin/tmux",
        os.path.expanduser("~/.local/bin/tmux"),
        "/usr/bin/tmux",
    ):
        if os.path.isfile(candidate) and os.access(candidate, os.X_OK):
            return candidate
    return "tmux"


TMUX_BIN = find_tmux_bin()


def load_config() -> dict:
    cfg_path = os.path.join(CONF_DIR, "config.json")
    with open(cfg_path, "r", encoding="utf-8") as f:
        return json.load(f)


def get_tailscale_ip() -> str:
    for ts_bin in (
        "tailscale",
        "/usr/bin/tailscale",
        "/opt/homebrew/bin/tailscale",
        "/usr/local/bin/tailscale",
        "/Applications/Tailscale.app/Contents/MacOS/Tailscale",
    ):
        try:
            r = subprocess.run([ts_bin, "ip", "-4"], capture_output=True, text=True, timeout=2)
            if r.returncode == 0:
                for ln in r.stdout.splitlines():
                    ip = ln.strip()
                    if ip.startswith("100."):
                        return ip
        except Exception:
            pass
    for cmd in (["ifconfig"], ["ip", "-4", "addr", "show"]):
        try:
            r = subprocess.run(cmd, capture_output=True, text=True, timeout=2)
            for m in re.finditer(r"\binet\s+(100\.\d+\.\d+\.\d+)\b", r.stdout):
                cand = m.group(1)
                if ipaddress.ip_address(cand) in TAILSCALE_NET:
                    return cand
        except Exception:
            pass
    return "127.0.0.1"


def hub_request(cfg: dict, method: str, path: str, body: dict | None = None, timeout: float = 15.0) -> dict:
    url = cfg["hub_url"].rstrip("/") + path
    headers = {"Authorization": f"Bearer {cfg['token'].strip()}"}
    data = None
    if body is not None:
        data = json.dumps(body, ensure_ascii=False).encode("utf-8")
        headers["Content-Type"] = "application/json; charset=utf-8"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    with DIRECT_OPENER.open(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def run_tmux(*args: str, timeout: float = 5.0, input_text: str | None = None) -> subprocess.CompletedProcess:
    env = os.environ.copy()
    env.setdefault("LANG", "en_US.UTF-8")
    env.setdefault("LC_CTYPE", "UTF-8")
    extra_paths = [
        os.path.expanduser("~/.local/bin"),
        "/opt/homebrew/bin",
        "/usr/local/bin",
        "/usr/bin",
        "/bin",
    ]
    cur_path = env.get("PATH", "")
    env["PATH"] = ":".join(extra_paths + ([cur_path] if cur_path else []))
    return subprocess.run(
        [TMUX_BIN, "-u", *args],
        input=input_text,
        capture_output=True,
        text=True,
        timeout=timeout,
        env=env,
    )


def snapshot_process_tree() -> tuple[dict[str, tuple[str, str]], dict[str, list[str]]]:
    """POSIX-compatible single-shot process table snapshot (Linux & macOS BSD)."""
    proc_info: dict[str, tuple[str, str]] = {}
    children: dict[str, list[str]] = {}
    try:
        r = subprocess.run(
            ["ps", "-ax", "-o", "pid=,ppid=,comm=,args="],
            capture_output=True,
            text=True,
            timeout=3,
        )
        for ln in r.stdout.splitlines():
            parts = ln.strip().split(None, 3)
            if len(parts) < 3:
                continue
            pid, ppid, comm = parts[0], parts[1], parts[2]
            args = parts[3] if len(parts) > 3 else comm
            proc_info[pid] = (os.path.basename(comm).lower(), args)
            children.setdefault(ppid, []).append(pid)
    except Exception:
        pass
    return (proc_info, children)


def detect_agent_cmd_from_tree(
    pane_cmd: str,
    pane_pid: str,
    proc_info: dict[str, tuple[str, str]],
    children: dict[str, list[str]],
) -> tuple[str, bool]:
    cmd_lower = os.path.basename(pane_cmd.strip()).lower()
    if cmd_lower in AGENT_PROCESS_NAMES:
        return (cmd_lower, True)

    if pane_pid.isdigit():
        queue = [(pane_pid, 0)]
        visited = set()
        while queue:
            cur_pid, depth = queue.pop(0)
            if cur_pid in visited or depth > 3:
                continue
            visited.add(cur_pid)
            info = proc_info.get(cur_pid)
            if info:
                c_comm, c_args = info
                if c_comm in AGENT_PROCESS_NAMES:
                    return (c_comm, True)
                m = AGENT_CMDLINE_RE.search(c_args)
                if m:
                    return (m.group(1).lower(), True)
            for child_pid in children.get(cur_pid, []):
                queue.append((child_pid, depth + 1))

    return (os.path.basename(pane_cmd.strip()) or "unknown", False)


def capture_pane(pane_target: str, lines: int = 24, ansi: bool = False) -> str:
    args = ["capture-pane", "-p", "-J"]
    if ansi:
        args.append("-e")
    args.extend(["-t", pane_target, "-S", f"-{max(10, min(lines, 2000))}"])
    r = run_tmux(*args)
    if r.returncode != 0:
        return ""
    out = r.stdout.rstrip()
    return out if ansi else ANSI_RE.sub("", out)


def inspect_tui_prompt(screen_text: str) -> tuple[bool, bool, bool]:
    plain = ANSI_RE.sub("", screen_text)
    tail_lines = plain.splitlines()[-20:]
    tail_joined = "\n".join(tail_lines)

    is_busy = bool(BUSY_PATTERNS.search(tail_joined))
    has_confirm = bool(CONFIRM_PATTERNS.search(tail_joined))

    has_input = False
    rule_indices = [
        i for i, ln in enumerate(tail_lines) if RULE_LINE_RE.match(ln.strip())
    ]
    if len(rule_indices) >= 2:
        r_top, r_bot = rule_indices[-2], rule_indices[-1]
        if r_bot >= len(tail_lines) - 5 and 1 < (r_bot - r_top) <= 8:
            box_lines = tail_lines[r_top + 1 : r_bot]
            first = box_lines[0].replace("\xa0", " ").strip()
            if first.startswith("❯") or first.startswith(">"):
                after_prompt = first[1:].strip()
                extra_lines = [
                    x.replace("\xa0", " ").strip()
                    for x in box_lines[1:]
                    if x.replace("\xa0", " ").strip()
                ]
                if (after_prompt and not after_prompt.startswith("Try ")) or extra_lines:
                    has_input = True
    else:
        for raw_ln in reversed(tail_lines[-3:]):
            cleaned = raw_ln.replace("\xa0", " ").strip()
            if cleaned.startswith("❯") or cleaned.startswith(">"):
                after_prompt = cleaned[1:].strip()
                if after_prompt and not after_prompt.startswith("Try "):
                    has_input = True
                break

    return (is_busy, has_confirm, has_input)


def list_all_local_panes() -> list[dict]:
    r = run_tmux(
        "list-panes",
        "-a",
        "-F",
        "#{session_name}\t#{session_name}:#{window_index}.#{pane_index}\t#{pane_current_command}\t#{pane_pid}\t#{pane_title}\t#{window_active}\t#{pane_active}\t#{pane_current_path}\t#{window_name}\t#{alternate_on}\t#{pane_height}\t#{pane_width}",
    )
    if r.returncode != 0 or not r.stdout.strip():
        return []
    proc_info, children = snapshot_process_tree()
    out = []
    for ln in r.stdout.splitlines():
        parts = (ln.split("\t") + [""] * 12)[:12]
        sess, target, p_cmd, p_pid, title, win_act, pane_act, cwd, win_name, alt_on, p_h, p_w = parts
        if not sess:
            continue
        eff_cmd, is_agent = detect_agent_cmd_from_tree(p_cmd, p_pid, proc_info, children)
        out.append(
            {
                "session": sess,
                "pane_target": target,
                "pane_pid": p_pid,
                "cmd": eff_cmd,
                "raw_cmd": p_cmd,
                "is_agent": is_agent,
                "title": title,
                "cwd": cwd,
                "window_name": win_name,
                "active": (win_act == "1" and pane_act == "1"),
                "alt_on": alt_on == "1",
                "pane_height": int(p_h) if p_h.isdigit() else 0,
                "pane_width": int(p_w) if p_w.isdigit() else 0,
            }
        )
    return out


_PANE_LIST_LOCK = threading.Lock()
_PANE_LIST_CACHE: tuple[float, list[dict]] = (0.0, [])


def get_cached_local_panes(max_age: float = 1.5) -> list[dict]:
    global _PANE_LIST_CACHE
    now = time.time()
    with _PANE_LIST_LOCK:
        if (now - _PANE_LIST_CACHE[0]) <= max_age and _PANE_LIST_CACHE[1]:
            return _PANE_LIST_CACHE[1]
    fresh = list_all_local_panes()
    with _PANE_LIST_LOCK:
        _PANE_LIST_CACHE = (time.time(), fresh)
    return fresh


def invalidate_pane_cache():
    global _PANE_LIST_CACHE
    with _PANE_LIST_LOCK:
        _PANE_LIST_CACHE = (0.0, [])


def scan_local_sessions(rpc_url: str = "") -> dict[str, dict]:
    all_panes = list_all_local_panes()
    sessions: dict[str, dict] = {}
    panes_by_sess: dict[str, list[dict]] = {}
    for p in all_panes:
        panes_by_sess.setdefault(p["session"], []).append(p)

    for sess, plist in panes_by_sess.items():
        best = max(plist, key=lambda x: (2 if x["is_agent"] else 0) + (1 if x["active"] else 0))
        target = best["pane_target"]
        snap = capture_pane(target, 20, ansi=False)
        non_empty_lines = [ln for ln in snap.splitlines() if ln.strip()]
        preview = "\n".join(non_empty_lines[-10:])
        state = "non_agent"
        if best["is_agent"]:
            busy, confirm, typing = inspect_tui_prompt(snap)
            if confirm:
                state = "confirm_wait"
            elif busy:
                state = "busy"
            elif typing:
                state = "typing"
            else:
                state = "idle"
        sessions[sess] = {
            "session": sess,
            "pane_target": target,
            "cmd": best["cmd"],
            "is_agent": best["is_agent"],
            "state": state,
            "title": best["title"],
            "cwd": best["cwd"],
            "preview": preview,
            "rpc_url": rpc_url,
            "panes": [
                {
                    "pane_target": x["pane_target"],
                    "cmd": x["cmd"],
                    "window_name": x["window_name"],
                    "cwd": x["cwd"],
                    "active": x["active"],
                }
                for x in plist
            ],
        }
    return sessions


def extract_pane_transcript(meta: dict, limit: int = 300) -> dict:
    """Extract full structured conversation history for Claude Code JSONL (bypasses alt-screen 29-row limit)
    or fallback to deep 4000-line tmux scrollback capture for other agents.
    """
    sess = meta["session"]
    pane_pid = meta.get("pane_pid", "")
    cwd = meta.get("cwd", "")
    cmd = meta.get("cmd", "")

    if cmd == "claude":
        jsonl_path = _find_claude_jsonl(sess, pane_pid, cwd)
        if jsonl_path and os.path.isfile(jsonl_path):
            turns = _parse_claude_jsonl(jsonl_path, limit=limit)
            return {
                "ok": True,
                "source": "claude_jsonl",
                "total_turns": len(turns),
                "turns": turns,
            }

    # Universal fallback: deep 4000-line tmux scrollback capture
    deep_text = capture_pane(meta["pane_target"], lines=4000, ansi=False)
    return {
        "ok": True,
        "source": "tmux_scrollback",
        "total_turns": 1,
        "turns": [{"role": "terminal", "ts": "", "text": deep_text or "(No terminal history available)"}],
    }


def _find_claude_jsonl(session_name: str, pane_pid: str, cwd: str) -> str:
    claude_dir = os.path.expanduser("~/.claude")
    sess_dir = os.path.join(claude_dir, "sessions")
    proj_dir = os.path.join(claude_dir, "projects")
    if not os.path.isdir(proj_dir):
        return ""

    # Collect descendant PIDs of pane_pid to match ~/.claude/sessions/<pid>.json accurately
    subtree_pids: set[str] = set()
    if pane_pid.isdigit():
        _, children = snapshot_process_tree()
        q = [pane_pid]
        while q:
            cur = q.pop(0)
            if cur in subtree_pids:
                continue
            subtree_pids.add(cur)
            q.extend(children.get(cur, []))

    session_id = ""
    if os.path.isdir(sess_dir):
        best_updated = -1
        for fn in os.listdir(sess_dir):
            if not fn.endswith(".json"):
                continue
            fp = os.path.join(sess_dir, fn)
            try:
                with open(fp, "r", encoding="utf-8") as f:
                    meta = json.load(f)
                pid_str = str(meta.get("pid", ""))
                tmux_tag = str(meta.get("tmux", ""))
                if (pid_str and pid_str in subtree_pids) or tmux_tag.startswith(f"{session_name}:"):
                    upd = int(meta.get("updatedAt", 0))
                    if upd >= best_updated and meta.get("sessionId"):
                        best_updated = upd
                        session_id = str(meta["sessionId"])
            except Exception:
                continue

    if session_id:
        matches = glob.glob(os.path.join(proj_dir, "*", f"{session_id}.jsonl"))
        if matches:
            return matches[0]

    # Fallback: newest .jsonl in encoded cwd folder (e.g. /home/ubuntu -> -home-ubuntu)
    if cwd:
        enc = "-" + cwd.strip("/").replace("/", "-").replace("_", "-")
        cand_dir = os.path.join(proj_dir, enc)
        if not os.path.isdir(cand_dir):
            cand_dir = os.path.join(proj_dir, "-" + cwd.strip("/").replace("/", "-"))
        if os.path.isdir(cand_dir):
            files = glob.glob(os.path.join(cand_dir, "*.jsonl"))
            if files:
                return max(files, key=os.path.getmtime)
    return ""


def _clean_user_text(raw: str) -> str:
    if "<command-name>" in raw or "<local-command-stdout>" in raw:
        cleaned = CMD_TAG_RE.sub(" ", raw)
        return " ".join(cleaned.split())
    return raw.strip()


def _parse_claude_jsonl(path: str, limit: int = 300) -> list[dict]:
    turns: list[dict] = []
    with open(path, "r", encoding="utf-8", errors="replace") as f:
        for ln in f:
            if '"type":"user"' not in ln and '"type":"assistant"' not in ln and '"type": "user"' not in ln and '"type": "assistant"' not in ln:
                continue
            if len(ln) > 40000:
                ln = B64_DATA_RE.sub('"data":"[binary/image omitted]"', ln)
            try:
                d = json.loads(ln)
            except Exception:
                continue
            if d.get("isSidechain") or d.get("isMeta"):
                continue
            t = d.get("type")
            msg = d.get("message") or {}
            content = msg.get("content")
            ts = str(d.get("timestamp", ""))

            if t == "user":
                if isinstance(content, str) and content.strip():
                    txt = _clean_user_text(content)
                    if txt:
                        turns.append({"role": "user", "ts": ts, "text": txt})
                elif isinstance(content, list):
                    texts = [
                        _clean_user_text(c.get("text", ""))
                        for c in content
                        if isinstance(c, dict) and c.get("type") == "text" and c.get("text", "").strip()
                    ]
                    texts = [x for x in texts if x]
                    if texts:
                        turns.append({"role": "user", "ts": ts, "text": "\n".join(texts)})

            elif t == "assistant" and isinstance(content, list):
                parts = []
                tools = []
                for c in content:
                    if not isinstance(c, dict):
                        continue
                    ct = c.get("type")
                    if ct == "text" and c.get("text", "").strip():
                        parts.append(c["text"].strip())
                    elif ct == "tool_use":
                        inp = c.get("input") or {}
                        hint = (
                            inp.get("command")
                            or inp.get("file_path")
                            or inp.get("pattern")
                            or inp.get("description")
                            or ""
                        )
                        tname = c.get("name", "tool")
                        one_line_hint = " ".join(str(hint).split())[:110]
                        tools.append(f"🔧 {tname}" + (f": {one_line_hint}" if one_line_hint else ""))
                if parts or tools:
                    txt = "\n\n".join(parts)
                    if tools:
                        txt = "\n".join(tools) + ("\n\n" + txt if txt else "")
                    req_id = d.get("requestId")
                    if turns and turns[-1]["role"] == "assistant" and req_id and turns[-1].get("req") == req_id:
                        turns[-1]["text"] += "\n\n" + txt
                    else:
                        turns.append({"role": "assistant", "ts": ts, "text": txt, "req": req_id})

    for item in turns:
        item.pop("req", None)
    return turns[-max(20, min(limit, 1000)) :]


def send_text_to_pane(
    pane_target: str,
    text: str,
    enter: bool = True,
    submit_key: str = "Enter",
) -> tuple[bool, str]:
    """Type single/multi-line text into pane and optionally trigger submit_key ('Enter' or 'M-m' for Send Now)."""
    if text:
        normalized = text.replace("\r\n", "\n").replace("\r", "\n")
        if "\n" not in normalized:
            r = run_tmux("send-keys", "-t", pane_target, "-l", normalized)
            if r.returncode != 0:
                return (False, r.stderr.strip() or "send-keys failed")
        else:
            buf_name = f"wb_{threading.get_ident()}_{int(time.time()*1000)}"
            r_load = run_tmux("load-buffer", "-b", buf_name, "-", input_text=normalized)
            if r_load.returncode != 0:
                return (False, r_load.stderr.strip() or "load-buffer failed")
            r_paste = run_tmux("paste-buffer", "-p", "-d", "-b", buf_name, "-t", pane_target)
            if r_paste.returncode != 0:
                return (False, r_paste.stderr.strip() or "paste-buffer failed")
    if enter and submit_key:
        time.sleep(0.32 if text else 0.02)
        r_ent = run_tmux("send-keys", "-t", pane_target, submit_key)
        if r_ent.returncode != 0:
            return (False, r_ent.stderr.strip() or f"send-keys {submit_key} failed")
    return (True, "")


def write_spool_file(msg: dict) -> str:
    os.makedirs(SPOOL_DIR, mode=0o700, exist_ok=True)
    path = os.path.join(SPOOL_DIR, f"msg-{msg['id']}.md")
    ts_str = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(msg["created_at"]))
    content = (
        f"# Board Message #{msg['id']}\n"
        f"- From: {msg['sender']}\n"
        f"- To: {msg['recipient']}\n"
        f"- Time: {ts_str}\n"
        f"- Reply-To: {msg.get('reply_to') or 'None'}\n\n"
        f"{msg['body'].rstrip()}\n"
    )
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as f:
        f.write(content)
    return path


def build_injection_line(msg: dict, spool_path: str) -> str:
    msg_id = msg["id"]
    sender = msg["sender"]
    body = msg["body"].strip()
    single_line = " ".join(body.split())
    is_multiline = ("\n" in body) or (len(single_line) > 160)

    if not is_multiline:
        return (
            f"[Board #{msg_id} from {sender}] Message: \"{single_line}\" | "
            f"To reply, run: msg send {sender} \"your reply\" --reply-to {msg_id} ; "
            f"if only acknowledging receipt with no reply needed, run: msg ack {msg_id} (do not send polite-only replies to avoid loops)"
        )

    preview = single_line[:80] + ("..." if len(single_line) > 80 else "")
    return (
        f"[Board #{msg_id} from {sender}] Summary: \"{preview}\" ({len(body)} chars; run `msg read {msg_id}` or read {spool_path} for full text) | "
        f"After handling, reply via `msg send {sender} \"...\" --reply-to {msg_id}`, or close silently via `msg ack {msg_id}` (avoid polite-only replies)"
    )


class NodeDaemon:
    def __init__(self, cfg: dict):
        self.cfg = cfg
        self.node = cfg["node"]
        self.node_label = cfg.get("node_label", "")
        self.token = cfg["token"].strip()
        self.rpc_port = int(cfg.get("rpc_port", 8791))

        hub_host = urlparse_host(cfg.get("hub_url", ""))
        is_local_hub = bool(cfg.get("bind_host")) or hub_host in ("127.0.0.1", "localhost")
        if is_local_hub and not cfg.get("rpc_bind"):
            self.rpc_bind = "127.0.0.1"
            self.rpc_url = f"http://127.0.0.1:{self.rpc_port}"
        else:
            ts_ip = cfg.get("rpc_bind") or get_tailscale_ip()
            self.rpc_bind = ts_ip
            self.rpc_url = f"http://{ts_ip}:{self.rpc_port}"

        self.pane_locks: dict[str, threading.Lock] = {}
        self.queue_lock = threading.Lock()
        self.pending_msgs: dict[int, dict] = {}
        self.wake_event = threading.Event()

    def _get_pane_lock(self, target: str) -> threading.Lock:
        with self.queue_lock:
            if target not in self.pane_locks:
                self.pane_locks[target] = threading.Lock()
            return self.pane_locks[target]

    def push_heartbeat_once(self):
        if not self.cfg.get("bind_host") and "127.0.0.1" in self.rpc_url and not self.cfg.get("rpc_bind"):
            ts_ip = get_tailscale_ip()
            if ts_ip != "127.0.0.1":
                self.rpc_url = f"http://{ts_ip}:{self.rpc_port}"
        sessions = scan_local_sessions(self.rpc_url)
        panes = list(sessions.values())
        hub_request(
            self.cfg,
            "POST",
            "/api/heartbeat",
            {
                "node": self.node,
                "node_label": self.node_label,
                "rpc_url": self.rpc_url,
                "panes": panes,
            },
            timeout=10.0,
        )

    def heartbeat_loop(self):
        while True:
            try:
                self.push_heartbeat_once()
            except Exception as e:
                print(f"[daemon:{self.node}] heartbeat error: {e}", file=sys.stderr, flush=True)
            time.sleep(2.2)

    def poll_loop(self):
        version = 0
        while True:
            try:
                res = hub_request(
                    self.cfg,
                    "GET",
                    f"/api/poll?node={urllib.parse.quote(self.node)}&wait=25&version={version}",
                    timeout=34.0,
                )
                version = int(res.get("version", version))
                msgs = res.get("messages", [])
                if msgs:
                    with self.queue_lock:
                        for m in msgs:
                            self.pending_msgs[int(m["id"])] = m
                    self.wake_event.set()
            except Exception as e:
                print(f"[daemon:{self.node}] poll error: {e}", file=sys.stderr, flush=True)
                time.sleep(3.0)

    def try_deliver_one(self, msg: dict, sessions: dict[str, dict]) -> tuple[bool, str]:
        sess_name = msg["target_session"]
        info = sessions.get(sess_name)
        if not info:
            return (False, f"tmux session '{sess_name}' does not exist yet; waiting")

        pane_target = info["pane_target"]
        if not info["is_agent"]:
            run_tmux(
                "display-message",
                "-d",
                "4000",
                "-t",
                pane_target,
                f"[AgentBoard] New message #{msg['id']} from {msg['sender']} (foreground is {info['cmd']}; run msg read {msg['id']})",
            )
            return (
                False,
                f"Foreground process is '{info['cmd']}' (not an AI agent CLI); held safely to avoid executing chat text as shell commands",
            )

        lock = self._get_pane_lock(pane_target)
        with lock:
            snap1 = capture_pane(pane_target, 24, ansi=False)
            busy1, confirm1, typing1 = inspect_tui_prompt(snap1)
            if confirm1:
                return (False, "Target pane has an active confirmation dialog; holding Enter injection")
            if typing1:
                return (False, "Target prompt box has unsubmitted text; deferring injection")

            is_urgent = msg.get("priority") == "urgent"
            if not is_urgent:
                if busy1:
                    return (False, "Target agent is busy; queued until idle")
                time.sleep(1.0)
                snap2 = capture_pane(pane_target, 24, ansi=False)
                busy2, confirm2, typing2 = inspect_tui_prompt(snap2)
                if confirm2:
                    return (False, "Target pane has an active confirmation dialog; holding injection")
                if typing2:
                    return (False, "Target prompt box has unsubmitted text; deferring injection")
                if busy2 or snap1 != snap2:
                    return (False, "Target terminal output is still streaming; waiting for screen to settle")

            spool_path = write_spool_file(msg)
            prompt_line = build_injection_line(msg, spool_path)
            ok, err = send_text_to_pane(pane_target, prompt_line, enter=True)
            if not ok:
                return (False, f"tmux injection failed: {err}")
            return (True, "")

    def injector_loop(self):
        last_reasons: dict[int, str] = {}
        while True:
            self.wake_event.wait(timeout=2.5)
            self.wake_event.clear()

            with self.queue_lock:
                items = sorted(self.pending_msgs.values(), key=lambda x: int(x["id"]))
            if not items:
                continue

            sessions = scan_local_sessions(self.rpc_url)
            for msg in items:
                mid = int(msg["id"])
                try:
                    latest = hub_request(self.cfg, "GET", f"/api/messages/{mid}", timeout=6.0).get(
                        "message", {}
                    )
                    if latest.get("status") != "pending":
                        with self.queue_lock:
                            self.pending_msgs.pop(mid, None)
                        last_reasons.pop(mid, None)
                        continue
                except Exception:
                    pass

                ok, reason = self.try_deliver_one(msg, sessions)
                if ok:
                    try:
                        hub_request(self.cfg, "POST", f"/api/messages/{mid}/delivered", {}, timeout=8.0)
                    except Exception as e:
                        print(
                            f"[daemon:{self.node}] mark delivered #{mid} error: {e}",
                            file=sys.stderr,
                            flush=True,
                        )
                    with self.queue_lock:
                        self.pending_msgs.pop(mid, None)
                    last_reasons.pop(mid, None)
                    print(
                        f"[daemon:{self.node}] delivered #{mid} ({msg['sender']} -> {msg['recipient']})",
                        flush=True,
                    )
                else:
                    if last_reasons.get(mid) != reason:
                        last_reasons[mid] = reason
                        try:
                            hub_request(
                                self.cfg,
                                "POST",
                                f"/api/messages/{mid}/defer",
                                {"reason": reason},
                                timeout=5.0,
                            )
                        except Exception:
                            pass

    def start_rpc_server(self):
        daemon_self = self

        class RPCHandler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, fmt, *args):
                pass

            def _authed(self) -> bool:
                try:
                    ip = ipaddress.ip_address(self.client_address[0])
                    if not any(ip in net for net in PRIVATE_LAN_NETS):
                        return False
                except ValueError:
                    return False
                auth = self.headers.get("Authorization", "")
                if auth.startswith("Bearer ") and hmac.compare_digest(
                    auth[7:].strip(), daemon_self.token
                ):
                    return True
                return False

            def _json(self, code: int, obj: dict):
                raw = json.dumps(obj, ensure_ascii=False).encode("utf-8")
                use_gzip = len(raw) > 1024 and "gzip" in self.headers.get("Accept-Encoding", "")
                if use_gzip:
                    raw = gzip.compress(raw, compresslevel=5)
                self.send_response(code)
                self.send_header("Content-Type", "application/json; charset=utf-8")
                if use_gzip:
                    self.send_header("Content-Encoding", "gzip")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

            def _read_body(self) -> dict:
                n = int(self.headers.get("Content-Length", "0"))
                return json.loads(self.rfile.read(n).decode("utf-8")) if n > 0 else {}

            def _resolve_pane(self, target: str) -> tuple[str, dict | None]:
                all_p = list_all_local_panes()
                for p in all_p:
                    if p["pane_target"] == target:
                        return (target, p)
                sess_p = [p for p in all_p if p["session"] == target]
                if sess_p:
                    best = max(
                        sess_p,
                        key=lambda x: (2 if x["is_agent"] else 0) + (1 if x["active"] else 0),
                    )
                    return (best["pane_target"], best)
                return ("", None)

            def _capture_single_pane(self, req_target: str, lines: int, ansi: bool, all_p: list[dict], prev_hash: str = "") -> dict:
                pane_target = ""
                meta = None
                for p in all_p:
                    if p["pane_target"] == req_target:
                        pane_target, meta = req_target, p
                        break
                if not meta:
                    sess_p = [p for p in all_p if p["session"] == req_target]
                    if sess_p:
                        meta = max(
                            sess_p,
                            key=lambda x: (2 if x["is_agent"] else 0) + (1 if x["active"] else 0),
                        )
                        pane_target = meta["pane_target"]
                if not meta:
                    return {"ok": False, "error": f"Pane {req_target} not found"}

                text = capture_pane(pane_target, lines=lines, ansi=ansi)
                h = hashlib.sha1(text.encode("utf-8", "ignore")).hexdigest()[:16]
                unchanged = bool(prev_hash and prev_hash == h)
                state = "non_agent"
                if meta["is_agent"]:
                    busy, confirm, typing = inspect_tui_prompt(text)
                    if confirm:
                        state = "confirm_wait"
                    elif busy:
                        state = "busy"
                    elif typing:
                        state = "typing"
                    else:
                        state = "idle"
                all_in_sess = [
                    {
                        "pane_target": x["pane_target"],
                        "cmd": x["cmd"],
                        "window_name": x["window_name"],
                        "cwd": x["cwd"],
                        "active": x["active"],
                    }
                    for x in all_p
                    if x["session"] == meta["session"]
                ]
                return {
                    "ok": True,
                    "node": daemon_self.node,
                    "session": meta["session"],
                    "pane_target": pane_target,
                    "cmd": meta["cmd"],
                    "is_agent": meta["is_agent"],
                    "state": state,
                    "cwd": meta["cwd"],
                    "title": meta["title"],
                    "alt_on": meta.get("alt_on", False),
                    "pane_height": meta.get("pane_height", 0),
                    "pane_width": meta.get("pane_width", 0),
                    "panes": all_in_sess,
                    "hash": h,
                    "unchanged": unchanged,
                    "content": "" if unchanged else text,
                    "ts": time.time(),
                }

            def do_GET(self):
                if not self._authed():
                    return self._json(401, {"ok": False, "error": "unauthorized"})
                parsed = urllib.parse.urlparse(self.path)
                qs = urllib.parse.parse_qs(parsed.query)

                if parsed.path == "/rpc/capture":
                    req_target = qs.get("target", [""])[0]
                    lines = int(qs.get("lines", ["250"])[0])
                    ansi = qs.get("ansi", ["1"])[0] != "0"
                    prev_hash = qs.get("prev_hash", [""])[0]
                    all_p = get_cached_local_panes(1.5)
                    res = self._capture_single_pane(req_target, lines, ansi, all_p, prev_hash=prev_hash)
                    return self._json(200 if res.get("ok") else 404, res)

                if parsed.path == "/rpc/transcript":
                    req_target = qs.get("target", [""])[0]
                    limit = int(qs.get("limit", ["300"])[0])
                    _, meta = self._resolve_pane(req_target)
                    if not meta:
                        return self._json(404, {"ok": False, "error": f"Pane {req_target} not found"})
                    return self._json(200, extract_pane_transcript(meta, limit=limit))

                return self._json(404, {"ok": False, "error": "not found"})

            def do_POST(self):
                if not self._authed():
                    return self._json(401, {"ok": False, "error": "unauthorized"})
                parsed = urllib.parse.urlparse(self.path)
                body = self._read_body()

                if parsed.path == "/rpc/batch_capture":
                    items = body.get("items", [])
                    all_p = get_cached_local_panes(1.5)
                    results = {}
                    for it in items[:24]:
                        key = str(it.get("key", ""))
                        req_target = str(it.get("target", ""))
                        lines = int(it.get("lines", 300))
                        ansi = bool(it.get("ansi", True))
                        prev_hash = str(it.get("prev_hash", ""))
                        results[key] = self._capture_single_pane(req_target, lines, ansi, all_p, prev_hash=prev_hash)
                    return self._json(200, {"ok": True, "results": results})

                if parsed.path == "/rpc/send":
                    req_target = str(body.get("target", ""))
                    text = str(body.get("text", ""))
                    enter = bool(body.get("enter", True))
                    raw_sub = str(body.get("submit_key", "enter")).lower()
                    submit_tmux_key = ALLOWED_KEYS.get(raw_sub, "Enter")
                    pane_target, meta = self._resolve_pane(req_target)
                    if not meta:
                        return self._json(404, {"ok": False, "error": f"Pane {req_target} not found"})
                    lock = daemon_self._get_pane_lock(pane_target)
                    with lock:
                        ok, err = send_text_to_pane(
                            pane_target, text, enter=enter, submit_key=submit_tmux_key
                        )
                    if not ok:
                        return self._json(500, {"ok": False, "error": err})
                    return self._json(200, {"ok": True, "pane_target": pane_target})

                if parsed.path == "/rpc/key":
                    req_target = str(body.get("target", ""))
                    key_name = str(body.get("key", "")).lower()
                    tmux_key = ALLOWED_KEYS.get(key_name)
                    if not tmux_key:
                        return self._json(400, {"ok": False, "error": f"Unsupported key: {key_name}"})
                    pane_target, meta = self._resolve_pane(req_target)
                    if not meta:
                        return self._json(404, {"ok": False, "error": f"Pane {req_target} not found"})
                    lock = daemon_self._get_pane_lock(pane_target)
                    with lock:
                        r = run_tmux("send-keys", "-t", pane_target, tmux_key)
                    if r.returncode != 0:
                        return self._json(500, {"ok": False, "error": r.stderr.strip()})
                    return self._json(200, {"ok": True, "pane_target": pane_target})

                if parsed.path == "/rpc/resize":
                    req_target = str(body.get("target", ""))
                    mode = str(body.get("mode", "manual"))
                    rows = int(body.get("rows", 120))
                    cols = int(body.get("cols", 125))
                    pane_target, meta = self._resolve_pane(req_target)
                    if not meta:
                        return self._json(404, {"ok": False, "error": f"Pane {req_target} not found"})
                    win_target = pane_target.rsplit(".", 1)[0]
                    if mode == "auto":
                        run_tmux("set-window-option", "-t", win_target, "window-size", "latest")
                    elif mode == "fit":
                        cols = max(48, min(cols, 260))
                        cur_h = int(meta.get("pane_height") or 0)
                        cur_w = int(meta.get("pane_width") or 0)
                        if meta.get("alt_on") and cur_h >= 60:
                            rows = max(rows, cur_h)
                        rows = max(24, min(rows, 300))
                        if abs(cols - cur_w) >= 2 or abs(rows - cur_h) >= 2:
                            run_tmux("set-window-option", "-t", win_target, "window-size", "manual")
                            r = run_tmux("resize-window", "-t", win_target, "-x", str(cols), "-y", str(rows))
                            if r.returncode != 0:
                                return self._json(500, {"ok": False, "error": r.stderr.strip()})
                    else:
                        rows = max(24, min(rows, 300))
                        cols = max(48, min(cols, 260))
                        run_tmux("set-window-option", "-t", win_target, "window-size", "manual")
                        r = run_tmux("resize-window", "-t", win_target, "-x", str(cols), "-y", str(rows))
                        if r.returncode != 0:
                            return self._json(500, {"ok": False, "error": r.stderr.strip()})
                    invalidate_pane_cache()
                    return self._json(200, {"ok": True, "pane_target": pane_target, "rows": rows, "cols": cols, "mode": mode})

                if parsed.path == "/rpc/kill_session":
                    sess = str(body.get("session", "")).strip()
                    if not sess:
                        return self._json(400, {"ok": False, "error": "Missing session name"})
                    existing = [p for p in list_all_local_panes() if p["session"] == sess]
                    if not existing:
                        return self._json(404, {"ok": False, "error": f"tmux session {sess} not found"})
                    r = run_tmux("kill-session", "-t", sess)
                    if r.returncode != 0:
                        return self._json(500, {"ok": False, "error": r.stderr.strip() or "kill-session failed"})
                    invalidate_pane_cache()
                    try:
                        daemon_self.push_heartbeat_once()
                    except Exception:
                        pass
                    return self._json(200, {"ok": True, "agent_id": f"{sess}@{daemon_self.node}"})

                if parsed.path == "/rpc/new_session":
                    sess = str(body.get("session", "")).strip()
                    if not SESSION_NAME_RE.match(sess):
                        return self._json(
                            400,
                            {"ok": False, "error": "Session name must be 1-40 alphanumeric, underscore, dot, or hyphen chars"},
                        )
                    cwd = os.path.expanduser(str(body.get("cwd", "~")).strip() or "~")
                    if not os.path.isdir(cwd):
                        return self._json(400, {"ok": False, "error": f"Directory not found: {cwd}"})
                    agent_type = str(body.get("agent_type", "agy")).strip().lower()

                    existing = [p for p in list_all_local_panes() if p["session"] == sess]
                    if existing:
                        return self._json(409, {"ok": False, "error": f"Session already exists on this node: {sess}"})

                    r = run_tmux("new-session", "-d", "-x", "130", "-y", "45", "-s", sess, "-c", cwd)
                    if r.returncode != 0:
                        return self._json(500, {"ok": False, "error": r.stderr.strip()})

                    time.sleep(0.45)
                    launch_cmd = ""
                    if agent_type == "agy":
                        launch_cmd = "agy --dangerously-skip-permissions"
                    elif agent_type == "claude":
                        launch_cmd = "claude" if IS_MAC else "source ~/.bashrc >/dev/null 2>&1; claude"
                    elif agent_type == "codex":
                        launch_cmd = "codex"
                    if launch_cmd:
                        send_text_to_pane(f"{sess}:0.0", launch_cmd, enter=True)
                        time.sleep(0.6)

                    invalidate_pane_cache()
                    try:
                        daemon_self.push_heartbeat_once()
                    except Exception:
                        pass
                    return self._json(
                        200,
                        {
                            "ok": True,
                            "agent_id": f"{sess}@{daemon_self.node}",
                            "pane_target": f"{sess}:0.0",
                        },
                    )

                return self._json(404, {"ok": False, "error": "not found"})

        while True:
            bind_ip = self.rpc_bind
            if not self.cfg.get("bind_host") and (not bind_ip or bind_ip == "127.0.0.1") and not self.cfg.get("rpc_bind"):
                bind_ip = get_tailscale_ip()
            try:
                srv = ThreadingHTTPServer((bind_ip, self.rpc_port), RPCHandler)
                self.rpc_bind = bind_ip
                self.rpc_url = f"http://{bind_ip}:{self.rpc_port}"
                print(
                    f"[agent-board-daemon:{self.node}] RPC listening on {self.rpc_url}",
                    flush=True,
                )
                srv.serve_forever()
            except OSError as e:
                print(
                    f"[daemon:{self.node}] waiting for network interface ({bind_ip}:{self.rpc_port}): {e}",
                    file=sys.stderr,
                    flush=True,
                )
                time.sleep(4.0)

    def run(self):
        print(
            f"[agent-board-daemon] started node={self.node} hub={self.cfg['hub_url']} tmux={TMUX_BIN}",
            flush=True,
        )
        threading.Thread(target=self.start_rpc_server, daemon=True).start()
        threading.Thread(target=self.heartbeat_loop, daemon=True).start()
        threading.Thread(target=self.poll_loop, daemon=True).start()
        self.injector_loop()


def urlparse_host(url: str) -> str:
    try:
        return urllib.parse.urlparse(url).hostname or ""
    except Exception:
        return ""


def main():
    cfg = load_config()
    NodeDaemon(cfg).run()


if __name__ == "__main__":
    main()
