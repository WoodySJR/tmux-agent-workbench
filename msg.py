#!/usr/bin/env python3
"""msg: CLI for cross-machine point-to-point & board messaging between tmux AI agents.

Auto-detects the current tmux session as sender, and uses ProxyHandler({}) to talk
directly over Tailscale/LAN to the Hub without altering HTTP_PROXY/HTTPS_PROXY.
"""
from __future__ import annotations
import argparse
import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

CONF_DIR = os.path.expanduser(os.environ.get("AGENT_BOARD_CONF", "~/.config/agent-board"))
DIRECT_OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def load_config() -> dict:
    cfg_path = os.path.join(CONF_DIR, "config.json")
    if not os.path.exists(cfg_path):
        sys.exit(f"Error: config file not found at {cfg_path}")
    with open(cfg_path, "r", encoding="utf-8") as f:
        return json.load(f)


def find_tmux_bin() -> str:
    for c in (
        "/opt/homebrew/bin/tmux",
        "/usr/local/bin/tmux",
        os.path.expanduser("~/.local/bin/tmux"),
        "/usr/bin/tmux",
    ):
        if os.path.isfile(c) and os.access(c, os.X_OK):
            return c
    return "tmux"


def detect_sender(cfg: dict, override: str | None = None) -> str:
    if override:
        return override.strip()
    node = cfg["node"]
    pane = os.environ.get("TMUX_PANE", "")
    if os.environ.get("TMUX"):
        cmd = [find_tmux_bin(), "display-message", "-p"]
        if pane:
            cmd.extend(["-t", pane])
        cmd.append("#S")
        try:
            r = subprocess.run(cmd, capture_output=True, text=True, timeout=2)
            if r.returncode == 0 and r.stdout.strip():
                return f"{r.stdout.strip()}@{node}"
        except Exception:
            pass
    return f"cli@{node}"


def api_call(cfg: dict, method: str, path: str, body: dict | None = None) -> dict:
    url = cfg["hub_url"].rstrip("/") + path
    headers = {"Authorization": f"Bearer {cfg['token'].strip()}"}
    data = None
    if body is not None:
        data = json.dumps(body, ensure_ascii=False).encode("utf-8")
        headers["Content-Type"] = "application/json; charset=utf-8"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with DIRECT_OPENER.open(req, timeout=12.0) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as e:
        raw = e.read().decode("utf-8", errors="replace")
        try:
            err_obj = json.loads(raw)
            sys.exit(f"Error: {err_obj.get('error', raw)}")
        except Exception:
            sys.exit(f"HTTP {e.code}: {raw}")
    except Exception as e:
        sys.exit(f"Failed to connect to Hub ({cfg['hub_url']}): {e}")


def fmt_ts(ts: float | None) -> str:
    if not ts:
        return "-"
    return time.strftime("%m-%d %H:%M:%S", time.localtime(ts))


def cmd_whoami(cfg: dict, args):
    print(detect_sender(cfg, None))


def cmd_peers(cfg: dict, args):
    me = detect_sender(cfg, None)
    res = api_call(cfg, "GET", "/api/agents")
    agents = res.get("agents", [])
    if args.json:
        print(json.dumps(agents, ensure_ascii=False, indent=2))
        return
    if not agents:
        print("No online tmux sessions found.")
        return

    counts: dict[str, int] = {}
    for a in agents:
        counts[a["session"]] = counts.get(a["session"], 0) + 1

    print(f"Identity: {me}")
    print(f"{'AGENT ID':<24} {'SHORT NAME':<16} {'CMD':<10} {'STATE':<13} {'PANE':<16}")
    print("-" * 82)
    for a in agents:
        aid = a["agent_id"]
        short_ok = a["session"] if counts[a["session"]] == 1 else "(use @node)"
        mark = " *" if aid == me else ""
        print(
            f"{aid + mark:<24} {short_ok:<16} {a['cmd']:<10} {a['state']:<13} {a['pane_target']:<16}"
        )


def _read_body_arg(args) -> str:
    if getattr(args, "file", None):
        with open(args.file, "r", encoding="utf-8") as f:
            return f.read()
    if getattr(args, "text", None):
        return " ".join(args.text)
    if not sys.stdin.isatty():
        return sys.stdin.read()
    sys.exit("Error: message body required (pass inline arguments, --file <path>, or stdin/heredoc)")


def cmd_send(cfg: dict, args):
    sender = detect_sender(cfg, args.sender)
    body = _read_body_arg(args)
    kind = "note" if args.no_wake else "dm"
    payload = {
        "sender": sender,
        "recipient": args.target,
        "kind": kind,
        "priority": "urgent" if args.urgent else "normal",
        "subject": args.subject or "",
        "body": body,
        "reply_to": args.reply_to,
        "force": args.force,
    }
    res = api_call(cfg, "POST", "/api/messages", payload)
    m = res["message"]
    if m["status"] == "throttled":
        print(f"[Recorded / Throttled #{m['id']}] {m['sender']} -> {m['recipient']}: {m['defer_reason']}")
    elif kind == "note":
        print(f"[Note Posted (no wakeup) #{m['id']}] {m['sender']} -> {m['recipient']}")
    else:
        print(
            f"[Sent #{m['id']}] {m['sender']} -> {m['recipient']} (status: {m['status']}; will auto-deliver when target is idle)"
        )


def cmd_post(cfg: dict, args):
    sender = detect_sender(cfg, args.sender)
    body = _read_body_arg(args)
    payload = {
        "sender": sender,
        "recipient": "#board",
        "kind": "broadcast",
        "subject": args.subject or "",
        "body": body,
    }
    res = api_call(cfg, "POST", "/api/messages", payload)
    m = res["message"]
    print(f"[Broadcast Posted #{m['id']}] from {m['sender']} to #board")


def cmd_read(cfg: dict, args):
    res = api_call(cfg, "GET", f"/api/messages/{args.id}")
    m = res["message"]
    if args.json:
        print(json.dumps(m, ensure_ascii=False, indent=2))
        return
    print(f"=== Message #{m['id']} [{m['status']}] ===")
    print(f"From     : {m['sender']}")
    print(f"To       : {m['recipient']} ({m['kind']})")
    print(f"Time     : {fmt_ts(m['created_at'])}")
    if m.get("reply_to"):
        print(f"Reply-To : #{m['reply_to']}")
    if m.get("defer_reason"):
        print(f"Deferred : {m['defer_reason']}")
    if m.get("ack_note"):
        print(f"Ack Note : {m['ack_note']} ({fmt_ts(m.get('acked_at'))})")
    print("-" * 44)
    print(m["body"].rstrip())


def cmd_ack(cfg: dict, args):
    me = detect_sender(cfg, args.sender)
    note = " ".join(args.note) if args.note else ""
    res = api_call(
        cfg,
        "POST",
        f"/api/messages/{args.id}/ack",
        {"reader": me, "note": note},
    )
    m = res["message"]
    print(f"[Acknowledged #{m['id']}] status={m['status']}" + (f" note: {m['ack_note']}" if m.get("ack_note") else ""))


def cmd_cancel(cfg: dict, args):
    note = " ".join(args.note) if args.note else ""
    res = api_call(cfg, "POST", f"/api/messages/{args.id}/cancel", {"note": note})
    m = res["message"]
    print(f"[Cancelled #{m['id']}] status={m['status']}")


def cmd_board_url(cfg: dict, args):
    print(f"{cfg['hub_url'].rstrip('/')}")


def cmd_inbox(cfg: dict, args):
    target = args.agent or ("" if args.all else detect_sender(cfg, None))
    qs = [f"limit={args.limit}"]
    if target:
        qs.append(f"agent={urllib.parse.quote(target)}")
    if args.status:
        qs.append(f"status={urllib.parse.quote(args.status)}")
    res = api_call(cfg, "GET", "/api/messages?" + "&".join(qs))
    msgs = res.get("messages", [])
    if args.json:
        print(json.dumps(msgs, ensure_ascii=False, indent=2))
        return
    if not msgs:
        print("No messages.")
        return
    for m in reversed(msgs):
        defer = f" [deferred: {m['defer_reason']}]" if m.get("defer_reason") else ""
        ack = f" [ack: {m['ack_note']}]" if m.get("ack_note") else ""
        print(
            f"#{m['id']:<4} [{m['status']:<9}] {fmt_ts(m['created_at'])}  {m['sender']} -> {m['recipient']}: {m['subject']}{defer}{ack}"
        )


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="msg",
        description="Cross-machine point-to-point messaging and automatic CLI delivery for tmux AI agents",
    )
    sub = p.add_subparsers(dest="subcmd", required=True)

    sub.add_parser("whoami", help="Print auto-detected agent identity (<tmux_session>@<node>)")

    p_peers = sub.add_parser("peers", help="List online tmux agents and status across all connected nodes")
    p_peers.add_argument("--json", action="store_true")

    p_send = sub.add_parser("send", help="Send a point-to-point message and auto-inject into target tmux CLI")
    p_send.add_argument("target", help="Target session, e.g. reviewer, coder@server-a, manager@laptop")
    p_send.add_argument("text", nargs="*", help="Message text (use --file or stdin for multiline payloads)")
    p_send.add_argument("-f", "--file", help="Read message body from file")
    p_send.add_argument("-s", "--subject", help="Optional short summary")
    p_send.add_argument("-r", "--reply-to", type=int, help="Message ID being replied to")
    p_send.add_argument("--no-wake", action="store_true", help="Post to recipient inbox without pressing Enter in its terminal")
    p_send.add_argument("--urgent", action="store_true", help="Inject into prompt queue immediately even if target is busy")
    p_send.add_argument("--force", action="store_true", help="Bypass anti-ping-pong rate limiter")
    p_send.add_argument("--from", dest="sender", help="Override sender identity")

    p_post = sub.add_parser("post", help="Broadcast an announcement to #board without waking any terminal")
    p_post.add_argument("text", nargs="*", help="Announcement body")
    p_post.add_argument("-f", "--file", help="Read body from file")
    p_post.add_argument("-s", "--subject", help="Optional subject")
    p_post.add_argument("--from", dest="sender", help="Override sender identity")

    p_read = sub.add_parser("read", help="Read full message body by ID")
    p_read.add_argument("id", type=int, help="Message ID")
    p_read.add_argument("--json", action="store_true")

    p_ack = sub.add_parser("ack", help="Acknowledge/close a message silently (prevents polite reply loops)")
    p_ack.add_argument("id", type=int, help="Message ID")
    p_ack.add_argument("note", nargs="*", help="Optional closing note")
    p_ack.add_argument("--from", dest="sender")

    p_cancel = sub.add_parser("cancel", help="Cancel a pending message before CLI injection")
    p_cancel.add_argument("id", type=int, help="Message ID")
    p_cancel.add_argument("note", nargs="*", help="Optional cancellation reason")

    sub.add_parser("url", help="Print the Web Workbench URL")

    p_inbox = sub.add_parser("inbox", help="List messages for current agent or all agents")
    p_inbox.add_argument("-a", "--all", action="store_true", help="Show all messages across all agents")
    p_inbox.add_argument("--agent", help="Filter by agent ID (e.g. coder@server-a)")
    p_inbox.add_argument("--status", help="Filter by status (pending/delivered/acked/throttled)")
    p_inbox.add_argument("-n", "--limit", type=int, default=25)
    p_inbox.add_argument("--json", action="store_true")

    return p


def main():
    parser = build_parser()
    args = parser.parse_args()
    cfg = load_config()
    dispatch = {
        "whoami": cmd_whoami,
        "peers": cmd_peers,
        "send": cmd_send,
        "post": cmd_post,
        "read": cmd_read,
        "ack": cmd_ack,
        "cancel": cmd_cancel,
        "url": cmd_board_url,
        "inbox": cmd_inbox,
    }
    dispatch[args.subcmd](cfg, args)


if __name__ == "__main__":
    main()
