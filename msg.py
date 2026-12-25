#!/usr/bin/env python3
"""msg: CLI for cross-VPS point-to-point & board messaging between tmux agents.

Auto-detects current tmux session as sender, bypasses HTTP_PROXY/HTTPS_PROXY
to talk directly over Tailscale to the Agent Board Hub.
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
        sys.exit(f"错误: 配置文件不存在 {cfg_path}")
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
            sys.exit(f"错误: {err_obj.get('error', raw)}")
        except Exception:
            sys.exit(f"HTTP {e.code}: {raw}")
    except Exception as e:
        sys.exit(f"连接留言板 Hub ({cfg['hub_url']}) 失败: {e}")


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
        print("当前没有在线的 tmux 会话。")
        return

    # Count session name occurrences to mark duplicates
    counts: dict[str, int] = {}
    for a in agents:
        counts[a["session"]] = counts.get(a["session"], 0) + 1

    print(f"当前身份: {me}")
    print(f"{'AGENT ID':<22} {'短名可用':<10} {'CMD':<10} {'STATE':<13} {'PANE':<16}")
    print("-" * 74)
    for a in agents:
        aid = a["agent_id"]
        short_ok = a["session"] if counts[a["session"]] == 1 else "(重名需带@)"
        mark = " *" if aid == me else ""
        print(
            f"{aid + mark:<22} {short_ok:<10} {a['cmd']:<10} {a['state']:<13} {a['pane_target']:<16}"
        )


def _read_body_arg(args) -> str:
    if getattr(args, "file", None):
        with open(args.file, "r", encoding="utf-8") as f:
            return f.read()
    if getattr(args, "text", None):
        return " ".join(args.text)
    if not sys.stdin.isatty():
        return sys.stdin.read()
    sys.exit("错误: 请提供消息正文（作为参数、--file 文件路径，或通过标准输入管道/heredoc 传入）")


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
        print(f"[已记录但触发限流 #{m['id']}] {m['sender']} -> {m['recipient']}: {m['defer_reason']}")
    elif kind == "note":
        print(f"[已留板(不敲回车) #{m['id']}] {m['sender']} -> {m['recipient']}")
    else:
        print(
            f"[已发送 #{m['id']}] {m['sender']} -> {m['recipient']} (状态: {m['status']}，目标空闲时将自动发往其命令行)"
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
    print(f"[公共留言板已发布 #{m['id']}] 来自 {m['sender']}")


def cmd_read(cfg: dict, args):
    res = api_call(cfg, "GET", f"/api/messages/{args.id}")
    m = res["message"]
    if args.json:
        print(json.dumps(m, ensure_ascii=False, indent=2))
        return
    print(f"=== 消息 #{m['id']} [{m['status']}] ===")
    print(f"发件人  : {m['sender']}")
    print(f"收件人  : {m['recipient']} ({m['kind']})")
    print(f"时间    : {fmt_ts(m['created_at'])}")
    if m.get("reply_to"):
        print(f"回复引用: #{m['reply_to']}")
    if m.get("defer_reason"):
        print(f"投递提示: {m['defer_reason']}")
    if m.get("ack_note"):
        print(f"结单备注: {m['ack_note']} ({fmt_ts(m.get('acked_at'))})")
    print("-" * 40)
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
    print(f"[已结单 #{m['id']}] 状态={m['status']}" + (f" 备注: {m['ack_note']}" if m.get("ack_note") else ""))


def cmd_cancel(cfg: dict, args):
    note = " ".join(args.note) if args.note else ""
    res = api_call(cfg, "POST", f"/api/messages/{args.id}/cancel", {"note": note})
    m = res["message"]
    print(f"[已取消投递 #{m['id']}] 状态={m['status']}")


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
        print("暂无消息。")
        return
    for m in reversed(msgs):
        defer = f" [暂缓: {m['defer_reason']}]" if m.get("defer_reason") else ""
        ack = f" [ack: {m['ack_note']}]" if m.get("ack_note") else ""
        print(
            f"#{m['id']:<4} [{m['status']:<9}] {fmt_ts(m['created_at'])}  {m['sender']} -> {m['recipient']}: {m['subject']}{defer}{ack}"
        )


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="msg",
        description="跨机器 tmux Agent 点对点留言板与自动命令行投递工具",
    )
    sub = p.add_subparsers(dest="subcmd", required=True)

    sub.add_parser("whoami", help="查看当前自动识别的 Agent 身份 (<tmux>@<node>)")

    p_peers = sub.add_parser("peers", help="列出所有已连接机器上的在线 tmux Agent 及状态")
    p_peers.add_argument("--json", action="store_true")

    p_send = sub.add_parser("send", help="发点对点消息并自动敲入对方 tmux 命令行")
    p_send.add_argument("target", help="目标名称，如 reviewer、coder@server-a、manager@laptop")
    p_send.add_argument("text", nargs="*", help="消息正文（长多行文本可用 --file 或 stdin 传入）")
    p_send.add_argument("-f", "--file", help="从文件读取正文")
    p_send.add_argument("-s", "--subject", help="可选简短摘要")
    p_send.add_argument("-r", "--reply-to", type=int, help="关联回复的消息 ID")
    p_send.add_argument("--no-wake", action="store_true", help="仅写入对方留言板，不自动敲入对方命令行")
    p_send.add_argument("--urgent", action="store_true", help="即使对方正忙也立即敲入输入框排队")
    p_send.add_argument("--force", action="store_true", help="跳过防死循环频控限制")
    p_send.add_argument("--from", dest="sender", help="手动覆盖发件人名称")

    p_post = sub.add_parser("post", help="向公共留言板 #board 发广播留言（不打断任何命令行）")
    p_post.add_argument("text", nargs="*", help="留言正文")
    p_post.add_argument("-f", "--file", help="从文件读取正文")
    p_post.add_argument("-s", "--subject", help="可选标题")
    p_post.add_argument("--from", dest="sender", help="手动覆盖发件人名称")

    p_read = sub.add_parser("read", help="读取指定 ID 消息的完整正文")
    p_read.add_argument("id", type=int, help="消息 ID")
    p_read.add_argument("--json", action="store_true")

    p_ack = sub.add_parser("ack", help="确认已读/结单（不向对方发回车，防止礼貌回复死循环）")
    p_ack.add_argument("id", type=int, help="消息 ID")
    p_ack.add_argument("note", nargs="*", help="可选结单备注")
    p_ack.add_argument("--from", dest="sender")

    p_cancel = sub.add_parser("cancel", help="取消尚未敲入命令行的待投递消息")
    p_cancel.add_argument("id", type=int, help="消息 ID")
    p_cancel.add_argument("note", nargs="*", help="可选取消原因")

    sub.add_parser("url", help="打印可视化 Web 留言板访问地址（仅 Tailscale 内网可访问）")

    p_inbox = sub.add_parser("inbox", help="查看与当前 Agent 相关的留言或全局留言板")
    p_inbox.add_argument("-a", "--all", action="store_true", help="查看全局所有 Agent 之间的消息")
    p_inbox.add_argument("--agent", help="按指定 Agent 过滤（如 coder@server-a）")
    p_inbox.add_argument("--status", help="按状态过滤 (pending/delivered/acked/throttled)")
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
