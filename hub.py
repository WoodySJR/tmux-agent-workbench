#!/usr/bin/env python3
"""Tmux Agent Workbench - Hub Server (SQLite Message Board + Multi-Window Web Desktop).

Features:
1. Dynamic Multi-Machine Desktop Workbench: view & chat directly with any tmux agent
   across Linux & macOS machines over Tailscale / WireGuard / LAN.
2. Free-floating windows with 8-way resize, titlebar drag, edge snap, 1-click Auto-Tile Grid,
   per-window custom accent colors (persisted across devices), full terminal keyboard shortcuts
   passthrough (including Antigravity `agy` Send Now `Alt+M`), and single-request batch capture.
3. Point-to-point & broadcast SQLite Message Board for agent-to-agent CLI communication.

Zero third-party dependencies. All node names, IPs, and tokens are read from config.json.
"""
from __future__ import annotations
import concurrent.futures
import gzip
import hmac
import http.client
import ipaddress
import json
import mimetypes
import os
import shutil
import sqlite3
import subprocess
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import zipfile
from http.cookies import SimpleCookie
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

CONF_DIR = os.path.expanduser(os.environ.get("AGENT_BOARD_CONF", "~/.config/agent-board"))
DB_PATH = os.path.join(CONF_DIR, "board.db")

DIRECT_OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))
TAILSCALE_NET = ipaddress.ip_network("100.64.0.0/10")
LOOPBACK_NET = ipaddress.ip_network("127.0.0.0/8")
RPC_POOL = concurrent.futures.ThreadPoolExecutor(max_workers=10)

AGENT_ONLINE_TTL = 45.0
PING_PONG_WINDOW = 180.0
PING_PONG_MAX = 8


def load_config():
    os.makedirs(CONF_DIR, mode=0o700, exist_ok=True)
    cfg_path = os.path.join(CONF_DIR, "config.json")
    with open(cfg_path, "r", encoding="utf-8") as f:
        return json.load(f)


class BoardStore:
    def __init__(self, db_path: str, cfg: dict):
        self.db_path = db_path
        self.cfg = cfg
        self.lock = threading.Lock()
        self.cond = threading.Condition(self.lock)
        self.version = 1
        self.node_aliases: dict[str, str] = {
            k.lower(): v for k, v in cfg.get("node_aliases", {}).items()
        }
        self.node_rpc: dict[str, str] = dict(cfg.get("node_rpc", {}))
        self.node_labels: dict[str, str] = dict(cfg.get("node_labels", {}))
        self._init_db()

    def _connect(self):
        conn = sqlite3.connect(self.db_path, timeout=15, check_same_thread=False)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA synchronous=NORMAL;")
        return conn

    def _init_db(self):
        with self._connect() as conn:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS nodes (
                    node TEXT PRIMARY KEY,
                    label TEXT NOT NULL DEFAULT '',
                    rpc_url TEXT NOT NULL DEFAULT '',
                    updated_at REAL NOT NULL
                );
                CREATE TABLE IF NOT EXISTS agent_prefs (
                    agent_id TEXT PRIMARY KEY,
                    color TEXT NOT NULL DEFAULT ''
                );
                CREATE TABLE IF NOT EXISTS agents (
                    agent_id TEXT PRIMARY KEY,
                    node TEXT NOT NULL,
                    session TEXT NOT NULL,
                    pane_target TEXT NOT NULL,
                    cmd TEXT NOT NULL,
                    state TEXT NOT NULL,
                    title TEXT NOT NULL DEFAULT '',
                    preview TEXT NOT NULL DEFAULT '',
                    cwd TEXT NOT NULL DEFAULT '',
                    panes_json TEXT NOT NULL DEFAULT '[]',
                    updated_at REAL NOT NULL
                );
                CREATE TABLE IF NOT EXISTS messages (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    sender TEXT NOT NULL,
                    recipient TEXT NOT NULL,
                    target_node TEXT NOT NULL DEFAULT '',
                    target_session TEXT NOT NULL DEFAULT '',
                    kind TEXT NOT NULL DEFAULT 'dm',
                    priority TEXT NOT NULL DEFAULT 'normal',
                    subject TEXT NOT NULL DEFAULT '',
                    body TEXT NOT NULL,
                    reply_to INTEGER,
                    status TEXT NOT NULL DEFAULT 'pending',
                    defer_reason TEXT NOT NULL DEFAULT '',
                    created_at REAL NOT NULL,
                    delivered_at REAL,
                    acked_at REAL,
                    ack_note TEXT NOT NULL DEFAULT ''
                );
                CREATE INDEX IF NOT EXISTS idx_msg_target_status
                    ON messages(target_node, status, id);
                CREATE INDEX IF NOT EXISTS idx_msg_recipient
                    ON messages(recipient, id);
                """
            )
            cols = {r["name"] for r in conn.execute("PRAGMA table_info(agents)").fetchall()}
            if "cwd" not in cols:
                conn.execute("ALTER TABLE agents ADD COLUMN cwd TEXT NOT NULL DEFAULT ''")
            if "panes_json" not in cols:
                conn.execute("ALTER TABLE agents ADD COLUMN panes_json TEXT NOT NULL DEFAULT '[]'")

            for r in conn.execute("SELECT node, label, rpc_url FROM nodes").fetchall():
                if r["rpc_url"] and r["node"] not in self.node_rpc:
                    self.node_rpc[r["node"]] = r["rpc_url"]
                if r["label"] and r["node"] not in self.node_labels:
                    self.node_labels[r["node"]] = r["label"]

    def normalize_node(self, raw: str) -> str:
        key = raw.strip().lower()
        return self.node_aliases.get(key, key)

    def get_node_rpc(self, node: str) -> str:
        n = self.normalize_node(node)
        with self.lock:
            url = self.node_rpc.get(n, "")
        if not url:
            raise ValueError(f"Node '{node}' has not reported a heartbeat or is offline")
        return url

    def remove_agent(self, agent_id: str):
        with self.cond:
            with self._connect() as conn:
                conn.execute("DELETE FROM agents WHERE agent_id = ?", (agent_id,))
                conn.execute(
                    "UPDATE messages SET status='cancelled', ack_note='Target tmux session terminated', defer_reason='' WHERE recipient = ? AND status = 'pending'",
                    (agent_id,),
                )
            self.version += 1
            self.cond.notify_all()

    def set_agent_color(self, agent_id: str, color: str):
        with self.lock:
            with self._connect() as conn:
                conn.execute(
                    """
                    INSERT INTO agent_prefs(agent_id, color) VALUES (?, ?)
                    ON CONFLICT(agent_id) DO UPDATE SET color=excluded.color
                    """,
                    (agent_id.strip(), color.strip()[:32]),
                )

    def update_heartbeat(self, node: str, panes: list[dict], rpc_url: str = "", node_label: str = ""):
        now = time.time()
        node = self.normalize_node(node)
        with self.cond:
            if rpc_url:
                self.node_rpc[node] = rpc_url.rstrip("/")
            if node_label:
                self.node_labels[node] = node_label.strip()
            eff_label = self.node_labels.get(node, node)
            eff_rpc = self.node_rpc.get(node, "")

            with self._connect() as conn:
                conn.execute(
                    """
                    INSERT INTO nodes(node, label, rpc_url, updated_at)
                    VALUES (?, ?, ?, ?)
                    ON CONFLICT(node) DO UPDATE SET
                        label=CASE WHEN excluded.label != '' THEN excluded.label ELSE nodes.label END,
                        rpc_url=CASE WHEN excluded.rpc_url != '' THEN excluded.rpc_url ELSE nodes.rpc_url END,
                        updated_at=excluded.updated_at
                    """,
                    (node, eff_label, eff_rpc, now),
                )
                seen_ids = []
                for p in panes:
                    sess = str(p.get("session", "")).strip()
                    if not sess:
                        continue
                    aid = f"{sess}@{node}"
                    seen_ids.append(aid)
                    p_rpc = str(p.get("rpc_url", "")).strip()
                    if p_rpc:
                        self.node_rpc[node] = p_rpc.rstrip("/")
                    conn.execute(
                        """
                        INSERT INTO agents(
                            agent_id, node, session, pane_target, cmd, state,
                            title, preview, cwd, panes_json, updated_at
                        )
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        ON CONFLICT(agent_id) DO UPDATE SET
                            pane_target=excluded.pane_target,
                            cmd=excluded.cmd,
                            state=excluded.state,
                            title=excluded.title,
                            preview=excluded.preview,
                            cwd=excluded.cwd,
                            panes_json=excluded.panes_json,
                            updated_at=excluded.updated_at
                        """,
                        (
                            aid,
                            node,
                            sess,
                            str(p.get("pane_target", f"{sess}:0.0")),
                            str(p.get("cmd", "")),
                            str(p.get("state", "unknown")),
                            str(p.get("title", "")),
                            str(p.get("preview", ""))[:1200],
                            str(p.get("cwd", "")),
                            json.dumps(p.get("panes", []), ensure_ascii=False),
                            now,
                        ),
                    )
                if seen_ids:
                    placeholders = ",".join("?" for _ in seen_ids)
                    conn.execute(
                        f"DELETE FROM agents WHERE node = ? AND agent_id NOT IN ({placeholders})",
                        [node, *seen_ids],
                    )
                else:
                    conn.execute("DELETE FROM agents WHERE node = ?", (node,))

    def list_nodes(self) -> list[dict]:
        now = time.time()
        with self.lock:
            with self._connect() as conn:
                rows = conn.execute("SELECT * FROM nodes ORDER BY node ASC").fetchall()
            known = {r["node"]: dict(r) for r in rows}
            for n, lbl in self.node_labels.items():
                if n not in known:
                    known[n] = {"node": n, "label": lbl, "rpc_url": self.node_rpc.get(n, ""), "updated_at": 0}
                elif lbl:
                    known[n]["label"] = lbl

        order = self.cfg.get("node_order", [])
        def sort_key(item):
            n = item["node"]
            return (order.index(n) if n in order else 999, n)

        out = []
        for d in sorted(known.values(), key=sort_key):
            age = (now - d["updated_at"]) if d["updated_at"] else 999999
            d["online"] = age <= AGENT_ONLINE_TTL
            d["label"] = d.get("label") or d["node"]
            out.append(d)
        return out

    def list_agents(self, include_stale: bool = False) -> list[dict]:
        now = time.time()
        with self.lock:
            with self._connect() as conn:
                rows = conn.execute(
                    "SELECT * FROM agents ORDER BY node ASC, session ASC"
                ).fetchall()
                prefs = {
                    r["agent_id"]: r["color"]
                    for r in conn.execute("SELECT agent_id, color FROM agent_prefs").fetchall()
                }
        out = []
        for r in rows:
            d = dict(r)
            age = now - d["updated_at"]
            d["online"] = age <= AGENT_ONLINE_TTL
            d["age_sec"] = round(age, 1)
            d["color"] = prefs.get(d["agent_id"], "")
            try:
                d["panes"] = json.loads(d.pop("panes_json", "[]"))
            except Exception:
                d["panes"] = []
            if include_stale or d["online"]:
                out.append(d)
        return out

    def resolve_target(self, raw_target: str) -> tuple[str, str, str]:
        t = raw_target.strip()
        if t in ("*", "all", "#board", "board"):
            return ("#board", "", "")

        node = ""
        session = ""
        if "@" in t:
            session, node = t.rsplit("@", 1)
        elif "/" in t:
            node, session = t.split("/", 1)
        elif ":" in t:
            node, session = t.split(":", 1)
        else:
            session = t

        session = session.strip()
        if not session:
            raise ValueError(f"Invalid target name: {raw_target}")

        if node:
            node = self.normalize_node(node)
            return (f"{session}@{node}", node, session)

        online = self.list_agents(include_stale=False)
        matches = [a for a in online if a["session"] == session]
        if len(matches) == 1:
            m = matches[0]
            return (m["agent_id"], m["node"], m["session"])
        if len(matches) > 1:
            choices = ", ".join(m["agent_id"] for m in matches)
            raise ValueError(
                f"Ambiguous session '{session}' exists on multiple nodes ({choices}); specify node explicitly, e.g. {matches[0]['agent_id']}"
            )

        avail = ", ".join(a["agent_id"] for a in online) or "none online"
        raise ValueError(
            f"No online tmux session named '{session}' (to pre-queue for an offline session, specify '{session}@<node>'). Online: {avail}"
        )

    def create_message(self, payload: dict) -> dict:
        sender = str(payload.get("sender", "")).strip() or "web@board"
        if "@" in sender:
            s_sess, s_node = sender.rsplit("@", 1)
            sender = f"{s_sess.strip()}@{self.normalize_node(s_node)}"

        raw_recipient = str(payload.get("recipient", "")).strip()
        if not raw_recipient:
            raise ValueError("Missing recipient")

        kind = str(payload.get("kind", "dm")).strip().lower()
        if kind not in ("dm", "note", "broadcast"):
            raise ValueError(f"Unknown message kind={kind}")

        if kind == "broadcast" or raw_recipient in ("*", "all", "#board", "board"):
            recipient, target_node, target_session = ("#board", "", "")
            kind = "broadcast"
        else:
            recipient, target_node, target_session = self.resolve_target(raw_recipient)

        priority = str(payload.get("priority", "normal")).strip().lower()
        if priority not in ("normal", "urgent"):
            priority = "normal"

        body = str(payload.get("body", ""))
        if not body.strip():
            raise ValueError("Message body cannot be empty")

        subject = str(payload.get("subject", "")).strip()
        if not subject:
            first_line = " ".join(body.strip().splitlines()[0].split())
            subject = first_line[:72] + ("…" if len(first_line) > 72 else "")

        reply_to = payload.get("reply_to")
        if reply_to is not None and str(reply_to).strip() != "":
            reply_to = int(reply_to)
        else:
            reply_to = None

        force = bool(payload.get("force", False))
        now = time.time()

        with self.cond:
            with self._connect() as conn:
                status = "pending" if kind == "dm" else "posted"
                defer_reason = ""

                if kind == "dm" and not force and sender != recipient:
                    rows = conn.execute(
                        """
                        SELECT kind, status FROM messages
                        WHERE created_at >= ?
                          AND ((sender = ? AND recipient = ?) OR (sender = ? AND recipient = ?))
                        ORDER BY id DESC LIMIT ?
                        """,
                        (
                            now - PING_PONG_WINDOW,
                            sender,
                            recipient,
                            recipient,
                            sender,
                            PING_PONG_MAX,
                        ),
                    ).fetchall()
                    dm_unacked = [
                        r for r in rows
                        if r["kind"] == "dm" and r["status"] not in ("acked", "cancelled")
                    ]
                    if len(dm_unacked) >= PING_PONG_MAX:
                        status = "throttled"
                        defer_reason = (
                            f"Auto-wakeup circuit breaker: {sender} <-> {recipient} reached {PING_PONG_MAX} consecutive DMs in 3 min; auto-Enter paused to prevent loops (recipient can still `msg read`, or pass --force)"
                        )

                cur = conn.execute(
                    """
                    INSERT INTO messages(
                        sender, recipient, target_node, target_session,
                        kind, priority, subject, body, reply_to,
                        status, defer_reason, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        sender,
                        recipient,
                        target_node,
                        target_session,
                        kind,
                        priority,
                        subject,
                        body,
                        reply_to,
                        status,
                        defer_reason,
                        now,
                    ),
                )
                msg_id = cur.lastrowid
                row = conn.execute(
                    "SELECT * FROM messages WHERE id = ?", (msg_id,)
                ).fetchone()

            self.version += 1
            self.cond.notify_all()
            return dict(row)

    def poll_pending(self, node: str, wait_sec: float, client_version: int) -> dict:
        node = self.normalize_node(node)
        deadline = time.time() + max(0.0, min(wait_sec, 30.0))
        with self.cond:
            while True:
                with self._connect() as conn:
                    rows = conn.execute(
                        """
                        SELECT * FROM messages
                        WHERE target_node = ? AND kind = 'dm' AND status = 'pending'
                        ORDER BY id ASC LIMIT 50
                        """,
                        (node,),
                    ).fetchall()
                if rows or self.version != client_version:
                    return {
                        "version": self.version,
                        "messages": [dict(r) for r in rows],
                    }
                rem = deadline - time.time()
                if rem <= 0:
                    return {"version": self.version, "messages": []}
                self.cond.wait(timeout=rem)

    def mark_delivered(self, msg_id: int) -> dict:
        now = time.time()
        with self.cond:
            with self._connect() as conn:
                conn.execute(
                    """
                    UPDATE messages
                    SET status = CASE WHEN status IN ('acked', 'cancelled') THEN status ELSE 'delivered' END,
                        defer_reason = '',
                        delivered_at = COALESCE(delivered_at, ?)
                    WHERE id = ?
                    """,
                    (now, msg_id),
                )
                row = conn.execute("SELECT * FROM messages WHERE id = ?", (msg_id,)).fetchone()
            if not row:
                raise KeyError(f"Message #{msg_id} not found")
            self.version += 1
            self.cond.notify_all()
            return dict(row)

    def mark_deferred(self, msg_id: int, reason: str) -> dict:
        with self.lock:
            with self._connect() as conn:
                conn.execute(
                    "UPDATE messages SET defer_reason = ? WHERE id = ? AND status = 'pending'",
                    (reason[:200], msg_id),
                )
                row = conn.execute("SELECT * FROM messages WHERE id = ?", (msg_id,)).fetchone()
            if not row:
                raise KeyError(f"Message #{msg_id} not found")
            return dict(row)

    def mark_acked(self, msg_id: int, note: str = "", reader: str = "") -> dict:
        now = time.time()
        with self.cond:
            with self._connect() as conn:
                conn.execute(
                    """
                    UPDATE messages
                    SET status = 'acked',
                        acked_at = ?,
                        ack_note = CASE WHEN ? != '' THEN ? ELSE ack_note END,
                        defer_reason = ''
                    WHERE id = ?
                    """,
                    (now, note, note, msg_id),
                )
                row = conn.execute("SELECT * FROM messages WHERE id = ?", (msg_id,)).fetchone()
            if not row:
                raise KeyError(f"Message #{msg_id} not found")
            self.version += 1
            self.cond.notify_all()
            return dict(row)

    def mark_cancelled(self, msg_id: int, note: str = "") -> dict:
        now = time.time()
        with self.cond:
            with self._connect() as conn:
                conn.execute(
                    """
                    UPDATE messages
                    SET status = 'cancelled',
                        acked_at = ?,
                        ack_note = CASE WHEN ? != '' THEN ? ELSE 'Cancelled manually' END,
                        defer_reason = ''
                    WHERE id = ? AND status IN ('pending', 'throttled')
                    """,
                    (now, note, note, msg_id),
                )
                row = conn.execute("SELECT * FROM messages WHERE id = ?", (msg_id,)).fetchone()
            if not row:
                raise KeyError(f"Message #{msg_id} not found")
            self.version += 1
            self.cond.notify_all()
            return dict(row)

    def get_message(self, msg_id: int) -> dict:
        with self.lock:
            with self._connect() as conn:
                row = conn.execute("SELECT * FROM messages WHERE id = ?", (msg_id,)).fetchone()
        if not row:
            raise KeyError(f"Message #{msg_id} not found")
        return dict(row)

    def list_messages(
        self,
        agent: str = "",
        status: str = "",
        limit: int = 80,
        include_broadcast: bool = True,
    ) -> list[dict]:
        limit = max(1, min(int(limit), 300))
        clauses = []
        params: list = []
        if agent:
            if "@" in agent:
                s, n = agent.rsplit("@", 1)
                agent = f"{s.strip()}@{self.normalize_node(n)}"
            if include_broadcast:
                clauses.append("(recipient = ? OR sender = ? OR recipient = '#board')")
                params.extend([agent, agent])
            else:
                clauses.append("(recipient = ? OR sender = ?)")
                params.extend([agent, agent])
        if status:
            clauses.append("status = ?")
            params.append(status)
        where = ("WHERE " + " AND ".join(clauses)) if clauses else ""
        with self.lock:
            with self._connect() as conn:
                rows = conn.execute(
                    f"SELECT * FROM messages {where} ORDER BY id DESC LIMIT ?",
                    [*params, limit],
                ).fetchall()
        return [dict(r) for r in rows]


_RPC_POOL_LOCK = threading.Lock()
_RPC_CONNS: dict[str, list[http.client.HTTPConnection]] = {}


def call_node_rpc(rpc_base: str, token: str, method: str, path: str, body: dict | None = None) -> tuple[int, dict]:
    parsed = urlparse(rpc_base.rstrip("/"))
    host = parsed.hostname or "127.0.0.1"
    port = parsed.port or 8791
    netloc = f"{host}:{port}"
    headers = {
        "Authorization": f"Bearer {token}",
        "Accept-Encoding": "gzip",
        "Connection": "keep-alive",
    }
    data = None
    if body is not None:
        data = json.dumps(body, ensure_ascii=False).encode("utf-8")
        headers["Content-Type"] = "application/json; charset=utf-8"
        headers["Content-Length"] = str(len(data))

    last_err: Exception | None = None
    for attempt in range(2):
        conn = None
        reused = False
        if attempt == 0:
            with _RPC_POOL_LOCK:
                pool = _RPC_CONNS.get(netloc)
                if pool:
                    conn = pool.pop()
                    reused = True
        if conn is None:
            conn = http.client.HTTPConnection(host, port, timeout=10.0)
        try:
            conn.request(method, path, body=data, headers=headers)
            resp = conn.getresponse()
            raw = resp.read()
            status = resp.status
            enc = (resp.getheader("Content-Encoding") or "").lower()
            will_close = resp.will_close
            if not will_close:
                with _RPC_POOL_LOCK:
                    pool = _RPC_CONNS.setdefault(netloc, [])
                    if len(pool) < 6:
                        pool.append(conn)
                    else:
                        conn.close()
            else:
                conn.close()
            if enc == "gzip":
                raw = gzip.decompress(raw)
            text = raw.decode("utf-8", errors="replace")
            try:
                return (status, json.loads(text))
            except Exception:
                return (status, {"ok": False, "error": text})
        except Exception as e:
            last_err = e
            try:
                conn.close()
            except Exception:
                pass
            if not reused:
                break
    return (502, {"ok": False, "error": f"Failed to reach node daemon ({rpc_base}): {last_err}"})


def sanitize_rel_path(rel: str) -> str:
    cleaned = rel.replace("\\", "/").strip("/")
    if not cleaned:
        return ""
    parts = [p for p in cleaned.split("/") if p and p != "."]
    if any(p == ".." for p in parts):
        raise ValueError("Invalid path")
    return "/".join(parts)


class RelayManager:
    """Configurable file relay browser/downloader/uploader ('rclone' remote or 'local' folder)
    with in-memory caching + background pre-warming for instant (<5ms) directory opens.
    """

    CACHE_FRESH_SEC = 45.0
    BG_REFRESH_SEC = 180.0

    def __init__(self, cfg: dict):
        rcfg = cfg.get("relay") or {}
        self.enabled = bool(rcfg.get("enabled", bool(rcfg)))
        self.backend = str(rcfg.get("type", "local")).lower()
        self.root = str(rcfg.get("root", "")).strip()
        self.title = str(rcfg.get("title", "File Relay")).strip() or "File Relay"
        self.rclone_bin = shutil.which("rclone") or "/usr/local/bin/rclone"
        self._cache_lock = threading.Lock()
        self._cache: dict[str, tuple[float, list[dict]]] = {}
        self._refreshing: set[str] = set()
        # rel_full -> {"local_path": str, "size": int, "mod_time": str, "dir": str, "name": str, "error": str}
        self._staging: dict[str, dict] = {}
        self._stage_root = os.path.join(tempfile.gettempdir(), f"ab_relay_stage_{os.getuid()}")
        os.makedirs(self._stage_root, exist_ok=True)
        if self.enabled and self.root:
            threading.Thread(target=self._bg_warmer_loop, daemon=True).start()

    def _bg_warmer_loop(self):
        while True:
            try:
                self._fetch_and_store("")
            except Exception:
                pass
            time.sleep(self.BG_REFRESH_SEC)

    def _trigger_async_refresh(self, sub: str):
        with self._cache_lock:
            if sub in self._refreshing:
                return
            self._refreshing.add(sub)

        def _worker():
            try:
                self._fetch_and_store(sub)
            except Exception:
                pass
            finally:
                with self._cache_lock:
                    self._refreshing.discard(sub)

        threading.Thread(target=_worker, daemon=True).start()

    def invalidate(self, rel: str = ""):
        sub = sanitize_rel_path(rel)
        with self._cache_lock:
            self._cache.pop(sub, None)

    def _rclone_target(self, rel: str) -> str:
        sub = sanitize_rel_path(rel)
        base = self.root.rstrip("/")
        return f"{base}/{sub}" if sub else base

    def _local_target(self, rel: str) -> str:
        base = os.path.realpath(os.path.expanduser(self.root))
        os.makedirs(base, exist_ok=True)
        sub = sanitize_rel_path(rel)
        full = os.path.realpath(os.path.join(base, sub))
        if full != base and not full.startswith(base + os.sep):
            raise ValueError("Path traversal blocked")
        return full

    @staticmethod
    def _clean_rclone_err(stderr_text: str, fallback: str) -> str:
        lines = [
            ln.strip()
            for ln in (stderr_text or "").splitlines()
            if ln.strip() and "shared Google Drive client_id" not in ln
        ]
        return (lines[-1] if lines else fallback)[:220]

    def _fetch_and_store(self, sub: str) -> list[dict]:
        items = []
        if self.backend == "rclone":
            target = self._rclone_target(sub)
            r = subprocess.run(
                [
                    self.rclone_bin,
                    "lsjson",
                    target,
                    "--max-depth",
                    "1",
                    "--no-mimetype",
                    "--tpslimit",
                    "4",
                    "--retries",
                    "4",
                    "--retries-sleep",
                    "6s",
                ],
                capture_output=True,
                text=True,
                timeout=60,
            )
            if r.returncode != 0:
                raise RuntimeError(self._clean_rclone_err(r.stderr, "rclone lsjson failed"))
            raw_list = json.loads(r.stdout or "[]")
            for it in raw_list:
                name = it.get("Name", "")
                if not name or name == ".DS_Store":
                    continue
                is_dir = bool(it.get("IsDir"))
                items.append(
                    {
                        "name": name,
                        "path": f"{sub}/{name}".strip("/"),
                        "is_dir": is_dir,
                        "size": int(it.get("Size", 0)),
                        "mod_time": str(it.get("ModTime", "")),
                        "mime": "inode/directory" if is_dir else (mimetypes.guess_type(name)[0] or ""),
                    }
                )
        else:
            full = self._local_target(sub)
            if not os.path.isdir(full):
                raise ValueError("Directory not found")
            for name in os.listdir(full):
                if name.startswith("."):
                    continue
                p = os.path.join(full, name)
                st = os.stat(p)
                is_dir = os.path.isdir(p)
                mtime_iso = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(st.st_mtime))
                items.append(
                    {
                        "name": name,
                        "path": f"{sub}/{name}".strip("/"),
                        "is_dir": is_dir,
                        "size": 0 if is_dir else int(st.st_size),
                        "mod_time": mtime_iso,
                        "mime": mimetypes.guess_type(name)[0] or "",
                    }
                )

        items.sort(key=lambda x: x.get("mod_time", ""), reverse=True)
        with self._cache_lock:
            self._cache[sub] = (time.time(), items)
        return items

    def list_dir(self, rel: str = "", force_refresh: bool = False) -> dict:
        if not self.enabled or not self.root:
            return {"ok": True, "enabled": False, "title": self.title, "path": "", "items": []}
        sub = sanitize_rel_path(rel)
        cached_age = None
        items = None

        if not force_refresh:
            with self._cache_lock:
                entry = self._cache.get(sub)
                if entry is not None:
                    ts, items = entry
                    cached_age = round(time.time() - ts, 1)
            if items is not None:
                if cached_age > self.CACHE_FRESH_SEC:
                    self._trigger_async_refresh(sub)
                return {
                    "ok": True,
                    "enabled": True,
                    "backend": self.backend,
                    "title": self.title,
                    "path": sub,
                    "cached": True,
                    "cache_age_sec": cached_age,
                    "items": self._merge_staging(sub, items),
                }

        items = self._fetch_and_store(sub)
        return {
            "ok": True,
            "enabled": True,
            "backend": self.backend,
            "title": self.title,
            "path": sub,
            "cached": False,
            "cache_age_sec": 0.0,
            "items": self._merge_staging(sub, items),
        }

    def _merge_staging(self, sub: str, items: list[dict]) -> list[dict]:
        with self._cache_lock:
            staged = [v.copy() for v in self._staging.values() if v["dir"] == sub]
        if not staged:
            return items
        staged_names = {s["name"] for s in staged}
        merged = [
            {
                "name": s["name"],
                "path": f"{sub}/{s['name']}".strip("/"),
                "is_dir": False,
                "size": s["size"],
                "mod_time": s["mod_time"],
                "mime": mimetypes.guess_type(s["name"])[0] or "",
                "syncing": not bool(s.get("error")),
                "sync_error": s.get("error", ""),
            }
            for s in staged
        ] + [it for it in items if it["name"] not in staged_names]
        merged.sort(key=lambda x: x.get("mod_time", ""), reverse=True)
        return merged

    def open_download_stream(self, rel: str):
        """Return (filename, mime_type, file_like_or_popen, cleanup_fn)."""
        sub = sanitize_rel_path(rel)
        if not sub:
            raise ValueError("Missing file path")
        filename = os.path.basename(sub)
        mime = mimetypes.guess_type(filename)[0] or "application/octet-stream"
        if filename.endswith(".md"):
            mime = "text/plain; charset=utf-8"

        # Serve directly from local NVMe staging file if still syncing to cloud remote!
        with self._cache_lock:
            st_info = self._staging.get(sub)
        if st_info and os.path.isfile(st_info["local_path"]):
            fh = open(st_info["local_path"], "rb")
            return (filename, mime, fh, fh.close)

        if self.backend == "rclone":
            target = self._rclone_target(sub)
            proc = subprocess.Popen(
                [self.rclone_bin, "cat", target],
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
            )
            return (filename, mime, proc.stdout, lambda: proc.wait(timeout=3))
        else:
            full = self._local_target(sub)
            if not os.path.isfile(full):
                raise KeyError("File not found")
            fh = open(full, "rb")
            return (filename, mime, fh, fh.close)

    def create_folder_zip(self, rel: str) -> tuple[str, str]:
        """Download/pack a folder into a temp .zip file; return (zip_filename, temp_zip_path)."""
        sub = sanitize_rel_path(rel)
        folder_name = os.path.basename(sub) or "relay"
        tmp_dir = tempfile.mkdtemp(prefix="ab_zip_")
        stage_dir = os.path.join(tmp_dir, folder_name)
        os.makedirs(stage_dir, exist_ok=True)

        try:
            if self.backend == "rclone":
                target = self._rclone_target(sub)
                r = subprocess.run(
                    [self.rclone_bin, "copy", target, stage_dir],
                    capture_output=True,
                    text=True,
                    timeout=120,
                )
                if r.returncode != 0:
                    raise RuntimeError(r.stderr.strip() or "rclone copy failed")
            else:
                src_dir = self._local_target(sub)
                if not os.path.isdir(src_dir):
                    raise KeyError("Directory not found")
                stage_dir = src_dir

            zip_path = os.path.join(tmp_dir, f"{folder_name}.zip")
            with zipfile.ZipFile(zip_path, "w", zipfile.ZIP_DEFLATED) as zf:
                for root, _, files in os.walk(stage_dir):
                    for fn in files:
                        abs_p = os.path.join(root, fn)
                        arc_name = os.path.relpath(abs_p, stage_dir)
                        zf.write(abs_p, os.path.join(folder_name, arc_name))
            return (f"{folder_name}.zip", zip_path)
        except Exception:
            shutil.rmtree(tmp_dir, ignore_errors=True)
            raise

    def save_upload(self, rel_dir: str, filename: str, stream, length: int):
        safe_name = os.path.basename(filename.replace("\\", "/")).strip()
        if not safe_name or safe_name in (".", ".."):
            raise ValueError("Invalid filename")
        sub_dir = sanitize_rel_path(rel_dir)
        rel_full = f"{sub_dir}/{safe_name}".strip("/")

        if self.backend == "rclone":
            # Stage to local disk at full network speed first (avoids slow rclone rcat streaming & OAuth stall),
            # then push to rclone in background with known file size & 64M chunk size!
            fd, stage_path = tempfile.mkstemp(prefix="up_", suffix="_" + safe_name, dir=self._stage_root)
            rem = length
            written = 0
            try:
                with os.fdopen(fd, "wb") as f:
                    while rem > 0:
                        chunk = stream.read(min(262144, rem))
                        if not chunk:
                            break
                        f.write(chunk)
                        rem -= len(chunk)
                        written += len(chunk)
            except Exception:
                try:
                    os.remove(stage_path)
                except OSError:
                    pass
                raise

            mtime_iso = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
            with self._cache_lock:
                old = self._staging.get(rel_full)
                if old and os.path.exists(old["local_path"]):
                    try:
                        os.remove(old["local_path"])
                    except OSError:
                        pass
                self._staging[rel_full] = {
                    "local_path": stage_path,
                    "size": written,
                    "mod_time": mtime_iso,
                    "dir": sub_dir,
                    "name": safe_name,
                    "error": "",
                }

            target = self._rclone_target(rel_full)

            def _bg_rclone_push():
                try:
                    # Cross-minute retry backoff handles transient 1/min shared client_id quota spikes on Google Drive
                    r = subprocess.run(
                        [
                            self.rclone_bin,
                            "moveto",
                            stage_path,
                            target,
                            "--drive-chunk-size",
                            "64M",
                            "--tpslimit",
                            "3",
                            "--retries",
                            "6",
                            "--retries-sleep",
                            "12s",
                        ],
                        capture_output=True,
                        text=True,
                        timeout=600,
                    )
                    if r.returncode != 0:
                        with self._cache_lock:
                            if rel_full in self._staging:
                                self._staging[rel_full]["error"] = self._clean_rclone_err(
                                    r.stderr, "rclone sync failed"
                                )
                        return
                    try:
                        self._fetch_and_store(sub_dir)
                    except Exception:
                        self.invalidate(sub_dir)
                    with self._cache_lock:
                        self._staging.pop(rel_full, None)
                except Exception as exc:
                    with self._cache_lock:
                        if rel_full in self._staging:
                            self._staging[rel_full]["error"] = str(exc)[:160]

            threading.Thread(target=_bg_rclone_push, daemon=True).start()
            return {"ok": True, "path": rel_full, "size": written, "syncing": True}

        full = self._local_target(rel_full)
        os.makedirs(os.path.dirname(full), exist_ok=True)
        rem = length
        written = 0
        with open(full, "wb") as f:
            while rem > 0:
                chunk = stream.read(min(262144, rem))
                if not chunk:
                    break
                f.write(chunk)
                rem -= len(chunk)
                written += len(chunk)
        self.invalidate(rel_dir)
        return {"ok": True, "path": rel_full, "size": written, "syncing": False}

    def make_dir(self, rel_parent: str, folder_name: str) -> dict:
        clean_name = folder_name.replace("\\", "/").strip().strip("/")
        if not clean_name or "/" in clean_name or clean_name in (".", ".."):
            raise ValueError("Folder name cannot contain slashes or special path segments")
        rel_full = f"{sanitize_rel_path(rel_parent)}/{clean_name}".strip("/")
        if self.backend == "rclone":
            target = self._rclone_target(rel_full)
            r = subprocess.run(
                [
                    self.rclone_bin,
                    "mkdir",
                    target,
                    "--tpslimit",
                    "3",
                    "--retries",
                    "5",
                    "--retries-sleep",
                    "8s",
                ],
                capture_output=True,
                text=True,
                timeout=65,
            )
            if r.returncode != 0:
                raise RuntimeError(self._clean_rclone_err(r.stderr, "rclone mkdir failed"))
        else:
            full = self._local_target(rel_full)
            os.makedirs(full, exist_ok=True)
        self.invalidate(rel_parent)
        return {"ok": True, "path": rel_full}


WEB_HTML = r"""<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1,maximum-scale=1">
<title>Tmux Agent Workbench</title>
<style>
  :root {
    color-scheme: dark;
    --bg: #080c12;
    --canvas: #0b1018;
    --sidebar: #0e1420;
    --panel: #131b29;
    --panel2: #192438;
    --term-bg: #05080d;
    --bd: #243147;
    --fg: #e6edf3;
    --muted: #8b98ad;
    --ok: #22c55e;
    --warn: #f59e0b;
    --danger: #ef4444;
    --acc: #3b82f6;
  }
  * { box-sizing: border-box; }
  html, body { height: 100%; margin: 0; overflow: hidden; background: var(--bg); color: var(--fg); font: 13px/1.45 -apple-system, BlinkMacSystemFont, "SF Pro Text", "PingFang SC", "Segoe UI", Roboto, sans-serif; }
  body.dragging-active { user-select: none !important; cursor: grabbing; }

  .app { display: flex; height: 100vh; width: 100vw; overflow: hidden; }

  /* Left Sidebar */
  .sidebar {
    width: 242px; min-width: 242px; background: var(--sidebar); border-right: 1px solid var(--bd);
    display: flex; flex-direction: column; z-index: 60; transition: margin-left 0.18s ease;
  }
  .sidebar.collapsed { margin-left: -242px; }
  .sb-head {
    padding: 10px 12px; border-bottom: 1px solid var(--bd);
    display: flex; justify-content: space-between; align-items: center; gap: 6px;
  }
  .brand { font-weight: 700; font-size: 14px; display: flex; align-items: center; gap: 7px; }
  .live-dot { width: 8px; height: 8px; border-radius: 50%; background: var(--ok); box-shadow: 0 0 8px var(--ok); }
  .sb-tools { padding: 8px 10px; border-bottom: 1px solid var(--bd); }
  .sb-search { width: 100%; background: #070b11; border: 1px solid var(--bd); color: var(--fg); border-radius: 7px; padding: 5px 9px; font-size: 12px; }
  .sb-list { flex: 1; overflow-y: auto; padding: 8px 8px; }

  .node-group { margin-bottom: 12px; }
  .node-title {
    display: flex; justify-content: space-between; align-items: center;
    padding: 0 4px 5px; font-size: 10.5px; font-weight: 700; color: var(--muted); letter-spacing: 0.04em; text-transform: uppercase;
  }
  .node-badge {
    padding: 1px 7px; border-radius: 99px; font-size: 10.5px; font-family: ui-monospace, monospace;
    background: rgba(148,163,184,0.12); border: 1px solid rgba(148,163,184,0.28); color: #cbd5e1;
  }

  .sess-row {
    display: flex; align-items: center; justify-content: space-between; gap: 6px;
    padding: 7px 9px; margin-bottom: 3px; border-radius: 7px; cursor: pointer;
    border: 1px solid transparent; border-left: 3px solid var(--item-color, transparent);
    transition: 0.12s;
  }
  .sess-row:hover { background: var(--panel2); }
  .sess-row.is-open { background: rgba(255,255,255,0.04); border-color: rgba(148,163,184,0.25); border-left-color: var(--item-color, var(--acc)); }
  .sess-row.is-focused { background: rgba(59,130,246,0.16); border-color: var(--item-color, var(--acc)); border-left-width: 4px; }
  .sess-left { display: flex; align-items: center; gap: 7px; min-width: 0; }
  .st-dot { width: 7.5px; height: 7.5px; border-radius: 50%; flex-shrink: 0; }
  .dot-idle { background: var(--ok); }
  .dot-busy { background: var(--warn); box-shadow: 0 0 6px var(--warn); animation: pulse 1.4s infinite; }
  .dot-typing, .dot-confirm_wait { background: #eab308; }
  .dot-non_agent { background: #64748b; }
  @keyframes pulse { 0%, 100% { opacity: 1; } 50% { opacity: 0.35; } }
  .sess-name { font-family: ui-monospace, SFMono-Regular, Menlo, monospace; font-weight: 600; font-size: 12.5px; white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
  .cmd-chip { font-size: 10.5px; color: var(--muted); background: rgba(255,255,255,0.05); padding: 1px 5px; border-radius: 4px; flex-shrink: 0; }
  .sess-kill-btn {
    opacity: 0; background: transparent; border: 1px solid transparent; color: #f87171;
    border-radius: 4px; padding: 0 4px; font-size: 11px; cursor: pointer; line-height: 1.3; transition: 0.12s;
  }
  .sess-row:hover .sess-kill-btn { opacity: 0.78; }
  .sess-kill-btn:hover { opacity: 1 !important; background: rgba(239,68,68,0.18); border-color: rgba(239,68,68,0.45); }

  .sb-foot { padding: 8px 10px; border-top: 1px solid var(--bd); font-size: 11.5px; color: var(--muted); line-height: 1.45; }

  /* Common buttons */
  button, select, input, textarea { font: inherit; color: var(--fg); }
  .btn {
    background: var(--panel2); border: 1px solid var(--bd); border-radius: 6px;
    padding: 4px 9px; font-size: 12px; cursor: pointer; display: inline-flex; align-items: center; justify-content: center; gap: 4px;
    white-space: nowrap;
  }
  .btn:hover { border-color: #4c648a; background: #212f48; }
  .btn.active { background: rgba(59,130,246,0.22); border-color: var(--acc); color: #93c5fd; }
  .btn-primary { background: #2563eb; border-color: #3b82f6; color: #fff; font-weight: 600; }
  .btn-primary:hover { background: #1d4ed8; }
  .btn-amber { background: rgba(245, 158, 11, 0.18); border-color: rgba(245, 158, 11, 0.55); color: #fcd34d; font-weight: 600; }
  .btn-amber:hover { background: rgba(245, 158, 11, 0.3); color: #fff; }
  .btn-sm { padding: 2px 7px; font-size: 11.5px; border-radius: 5px; }

  /* Center Desktop */
  .main-area { flex: 1; display: flex; flex-direction: column; min-width: 0; background: var(--canvas); }
  .top-bar {
    height: 40px; background: var(--sidebar); border-bottom: 1px solid var(--bd);
    display: flex; align-items: center; justify-content: space-between; padding: 0 10px; gap: 8px; z-index: 50;
  }
  .taskbar { display: flex; align-items: center; gap: 5px; overflow-x: auto; flex: 1; scrollbar-width: none; }
  .taskbar::-webkit-scrollbar { display: none; }
  .task-chip {
    display: inline-flex; align-items: center; gap: 6px; padding: 4px 9px;
    border-radius: 6px; background: rgba(255,255,255,0.04); border: 1px solid var(--bd);
    border-top: 2.5px solid var(--chip-color, var(--bd));
    cursor: pointer; font-size: 12px; font-family: ui-monospace, monospace; white-space: nowrap;
  }
  .task-chip:hover { background: var(--panel2); }
  .task-chip.focused { background: rgba(255,255,255,0.09); border-color: var(--chip-color, var(--acc)); color: #fff; font-weight: 600; }
  .task-chip.minimized { opacity: 0.58; border-style: dashed; }
  .task-chip .x { color: var(--muted); padding: 0 2px; border-radius: 3px; }
  .task-chip .x:hover { color: #fff; background: rgba(255,255,255,0.14); }

  .stage-row { flex: 1; display: flex; min-height: 0; position: relative; overflow: hidden; }

  .desktop-canvas {
    flex: 1; position: relative; overflow: auto;
    background-color: var(--canvas);
    background-image: radial-gradient(rgba(148, 163, 184, 0.1) 1px, transparent 1px);
    background-size: 22px 22px;
  }

  .snap-ghost {
    position: absolute; pointer-events: none; z-index: 99990;
    background: rgba(59, 130, 246, 0.18); border: 2px dashed rgba(96, 165, 250, 0.85);
    border-radius: 10px; display: none; transition: all 0.08s ease;
  }

  /* Floating Resizable Colored Window */
  .fwin {
    --win-color: #3b82f6;
    position: absolute; display: flex; flex-direction: column;
    background: var(--panel);
    border: 1.5px solid color-mix(in srgb, var(--win-color) 48%, #1e293b);
    border-top: 3px solid var(--win-color);
    border-radius: 10px;
    box-shadow: 0 12px 32px rgba(0, 0, 0, 0.55);
    overflow: hidden; min-width: 260px; min-height: 190px;
  }
  .fwin.focused {
    border-color: var(--win-color);
    box-shadow: 0 16px 44px rgba(0, 0, 0, 0.75), 0 0 16px color-mix(in srgb, var(--win-color) 32%, transparent);
  }
  .fwin.minimized { display: none !important; }
  .fwin.maximized {
    left: 0 !important; top: 0 !important; width: 100% !important; height: 100% !important;
    border-radius: 0;
  }

  .win-titlebar {
    height: 30px; min-height: 30px; padding: 0 6px 0 8px;
    background: linear-gradient(90deg, color-mix(in srgb, var(--win-color) 22%, #131b29) 0%, #131b29 75%);
    border-bottom: 1px solid color-mix(in srgb, var(--win-color) 30%, var(--bd));
    display: flex; align-items: center; justify-content: space-between; gap: 4px;
    cursor: grab; user-select: none; position: relative;
  }
  .fwin.focused .win-titlebar {
    background: linear-gradient(90deg, color-mix(in srgb, var(--win-color) 34%, #152033) 0%, #152033 80%);
  }
  .win-titlebar:active { cursor: grabbing; }
  .win-title-left { display: flex; align-items: center; gap: 7px; min-width: 0; flex: 1; }
  .win-id-tag {
    font-family: ui-monospace, SFMono-Regular, Menlo, monospace; font-weight: 700; font-size: 12px;
    padding: 1px 7px; border-radius: 99px; color: #fff;
    background: color-mix(in srgb, var(--win-color) 38%, rgba(0,0,0,0.4));
    border: 1px solid color-mix(in srgb, var(--win-color) 65%, transparent);
    white-space: nowrap;
  }
  .color-dot-btn {
    width: 14px; height: 14px; border-radius: 50%; background: var(--win-color);
    border: 2px solid rgba(255,255,255,0.8); cursor: pointer; flex-shrink: 0; padding: 0;
  }
  .color-dot-btn:hover { transform: scale(1.15); }
  .color-popover {
    position: absolute; top: 31px; left: 8px; z-index: 60;
    background: #0f1623; border: 1px solid var(--bd); border-radius: 8px;
    padding: 6px 8px; display: none; gap: 6px; align-items: center;
    box-shadow: 0 8px 24px rgba(0,0,0,0.65);
  }
  .color-popover.open { display: flex; }
  .win-menu-pop {
    position: absolute; top: 31px; right: 6px; z-index: 60;
    background: #0f1623; border: 1px solid var(--bd); border-radius: 8px;
    padding: 8px 10px; display: none; flex-direction: column; gap: 7px; min-width: 185px;
    box-shadow: 0 10px 28px rgba(0,0,0,0.72); font-size: 11.5px; cursor: default;
  }
  .win-menu-pop.open { display: flex; }
  .win-menu-row { display: flex; justify-content: space-between; align-items: center; gap: 8px; }
  .swatch {
    width: 18px; height: 18px; border-radius: 50%; cursor: pointer;
    border: 2px solid rgba(255,255,255,0.25); transition: transform 0.1s;
  }
  .swatch:hover { transform: scale(1.2); border-color: #fff; }

  .win-cwd { color: var(--muted); font-family: ui-monospace, monospace; font-size: 11px; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
  .win-ctrls { display: flex; align-items: center; gap: 3px; flex-shrink: 0; }
  .wctl {
    background: transparent; border: 1px solid transparent; color: var(--muted);
    width: 24px; height: 22px; border-radius: 5px; cursor: pointer; font-size: 12px;
    display: inline-flex; align-items: center; justify-content: center; padding: 0;
  }
  .wctl:hover { background: rgba(255,255,255,0.12); color: #fff; }
  .wctl-close:hover { background: #dc2626; color: #fff; }

  .win-body { flex: 1; display: flex; flex-direction: column; min-height: 0; position: relative; background: var(--term-bg); }
  .term-screen {
    flex: 1; overflow-y: auto; overflow-x: auto;
    padding: 10px 12px; margin: 0;
    font: 12.5px/1.44 "JetBrains Mono", "SF Mono", Menlo, Monaco, Consolas, "PingFang SC", monospace;
    white-space: pre-wrap; word-break: break-word; color: #dbe5f0;
    user-select: text; outline: none;
  }
  .term-screen:focus {
    box-shadow: inset 0 0 0 1px color-mix(in srgb, var(--win-color) 55%, transparent);
  }
  .kbd-badge {
    position: absolute; top: 6px; right: 14px; z-index: 9; pointer-events: none;
    background: rgba(37, 99, 235, 0.25); border: 1px solid rgba(96, 165, 250, 0.5);
    color: #93c5fd; border-radius: 99px; padding: 1px 8px; font-size: 10.5px; display: none;
  }
  .term-screen:focus + .kbd-badge { display: inline-block; }

  /* Full Conversation Transcript View inside Window */
  .transcript-panel {
    flex: 1; display: none; flex-direction: column; min-height: 0; background: #070b12;
  }
  .transcript-panel.open { display: flex; }
  .tr-toolbar {
    padding: 6px 10px; background: #0f1726; border-bottom: 1px solid var(--bd);
    display: flex; align-items: center; justify-content: space-between; gap: 6px; flex-wrap: wrap; font-size: 11.5px;
  }
  .tr-list { flex: 1; overflow-y: auto; padding: 10px 12px; display: flex; flex-direction: column; gap: 9px; }
  .tr-turn {
    border: 1px solid #1e2b42; border-radius: 8px; padding: 8px 11px; background: #0d1422;
  }
  .tr-turn.role-user {
    border-color: color-mix(in srgb, var(--win-color) 50%, #1e2b42);
    background: color-mix(in srgb, var(--win-color) 11%, #0d1422);
  }
  .tr-meta {
    display: flex; justify-content: space-between; align-items: center; gap: 8px;
    font-size: 11px; color: var(--muted); margin-bottom: 5px;
  }
  .tr-text {
    white-space: pre-wrap; word-break: break-word;
    font: 12.5px/1.5 ui-monospace, SFMono-Regular, Menlo, "PingFang SC", monospace;
    color: #e2e8f0; user-select: text;
  }

  .scroll-jump {
    position: absolute; right: 12px; bottom: 52px; z-index: 8;
    background: rgba(37, 99, 235, 0.92); color: #fff; border: 1px solid #60a5fa;
    border-radius: 99px; padding: 2px 10px; font-size: 11px; cursor: pointer;
    box-shadow: 0 4px 12px rgba(0,0,0,0.45); display: none;
  }

  /* Single-line non-wrapping collapsible shortcut strip (never bloats narrow windows!) */
  .key-bar {
    height: 27px; min-height: 27px; padding: 0 6px;
    background: var(--sidebar); border-top: 1px solid var(--bd);
    display: flex; align-items: center; gap: 4px;
    flex-wrap: nowrap; overflow-x: auto; overflow-y: hidden; scrollbar-width: none;
  }
  .key-bar::-webkit-scrollbar { display: none; }
  .key-bar.collapsed { display: none !important; }
  .kbtn {
    background: #161f30; border: 1px solid #2a3954; color: #cbd5e1; border-radius: 4px;
    padding: 1px 6px; height: 20px; font-size: 10.8px; font-family: ui-monospace, monospace;
    cursor: pointer; flex-shrink: 0; white-space: nowrap; display: inline-flex; align-items: center;
  }
  .kbtn:hover { background: #22304a; border-color: var(--acc); color: #fff; }
  .kbtn-warn { color: #fca5a5; border-color: rgba(239,68,68,0.35); }
  .kbtn-gold { color: #fcd34d; border-color: rgba(245,158,11,0.45); background: rgba(245,158,11,0.12); font-weight: 600; }
  .kbtn-gold:hover { background: rgba(245,158,11,0.26); color: #fff; }
  .kbtn-ok { color: #86efac; border-color: rgba(34,197,94,0.38); }

  /* Ultra-compact single-row chat dock */
  .chat-dock {
    padding: 4px 6px; background: var(--panel); border-top: 1px solid var(--bd);
    display: flex; gap: 4px; align-items: flex-end;
  }
  .chat-input {
    flex: 1; min-width: 0; background: #060a10; border: 1px solid var(--bd); border-radius: 6px;
    padding: 4px 8px; min-height: 28px; height: 28px; max-height: 130px; resize: vertical;
    font: 12px/1.38 ui-monospace, SFMono-Regular, Menlo, "PingFang SC", monospace;
  }
  .chat-input:focus { outline: none; border-color: var(--win-color); }
  .dock-btn {
    height: 28px; padding: 0 7px; border-radius: 6px; font-size: 11.5px; flex-shrink: 0;
    display: inline-flex; align-items: center; justify-content: center; cursor: pointer;
  }

  /* 8-Way Resize Handles */
  .rh { position: absolute; z-index: 15; }
  .rh-n { top: -3px; left: 10px; right: 10px; height: 7px; cursor: ns-resize; }
  .rh-s { bottom: -3px; left: 10px; right: 10px; height: 7px; cursor: ns-resize; }
  .rh-w { left: -3px; top: 10px; bottom: 10px; width: 7px; cursor: ew-resize; }
  .rh-e { right: -3px; top: 10px; bottom: 10px; width: 7px; cursor: ew-resize; }
  .rh-nw { top: -4px; left: -4px; width: 13px; height: 13px; cursor: nwse-resize; z-index: 16; }
  .rh-ne { top: -4px; right: -4px; width: 13px; height: 13px; cursor: nesw-resize; z-index: 16; }
  .rh-sw { bottom: -4px; left: -4px; width: 13px; height: 13px; cursor: nesw-resize; z-index: 16; }
  .rh-se {
    bottom: 0; right: 0; width: 16px; height: 16px; cursor: nwse-resize; z-index: 16;
    background: linear-gradient(135deg, transparent 50%, var(--win-color) 50%);
    opacity: 0.65; border-bottom-right-radius: 8px;
  }

  .canvas-hint {
    position: absolute; inset: 0; display: flex; flex-direction: column; align-items: center; justify-content: center;
    color: var(--muted); pointer-events: none; text-align: center; padding: 24px;
  }

  /* Right Message Board Drawer */
  .board-drawer {
    width: 340px; min-width: 340px; background: var(--sidebar); border-left: 1px solid var(--bd);
    display: flex; flex-direction: column; min-height: 0; z-index: 45;
  }
  .board-drawer.hidden { display: none; }
  .bd-head {
    padding: 9px 12px; border-bottom: 1px solid var(--bd);
    display: flex; justify-content: space-between; align-items: center; gap: 6px;
  }
  .bd-feed { flex: 1; overflow-y: auto; padding: 9px 10px; }
  .mcard {
    background: var(--panel); border: 1px solid var(--bd); border-radius: 8px;
    padding: 9px 11px; margin-bottom: 8px; font-size: 12px;
  }
  .mcard-top { display: flex; justify-content: space-between; align-items: center; gap: 5px; flex-wrap: wrap; margin-bottom: 5px; }
  .mcard-body {
    background: #070b11; border: 1px solid #1b2538; border-radius: 6px; padding: 6px 8px;
    white-space: pre-wrap; word-break: break-word; font: 11.8px/1.42 ui-monospace, monospace;
  }
  .pill { padding: 1px 6px; border-radius: 99px; font-size: 10.5px; font-weight: 600; border: 1px solid var(--bd); }
  .ftype-tile {
    width: 34px; height: 34px; min-width: 34px; border-radius: 8px;
    display: inline-flex; flex-direction: column; align-items: center; justify-content: center;
    font: 800 9.5px/1 ui-monospace, SFMono-Regular, Menlo, monospace; letter-spacing: 0.02em;
    border: 1px solid rgba(255,255,255,0.14); user-select: none;
  }
  .ftype-tile svg { width: 14px; height: 14px; margin-bottom: 2px; }
  .p-idle, .p-delivered { color: #60a5fa; border-color: rgba(96,165,250,0.4); background: rgba(96,165,250,0.1); }
  .p-pending, .p-busy { color: var(--warn); border-color: rgba(245,158,11,0.4); background: rgba(245,158,11,0.1); }
  .p-acked { color: var(--muted); }
  .p-cancelled, .p-throttled { color: #f87171; border-color: rgba(239,68,68,0.4); }

  /* Modal */
  .modal-mask {
    position: fixed; inset: 0; background: rgba(0,0,0,0.65); backdrop-filter: blur(4px);
    display: none; align-items: center; justify-content: center; z-index: 99999;
  }
  .modal-mask.open { display: flex; }
  .modal-card {
    background: var(--panel); border: 1px solid var(--bd); border-radius: 12px;
    width: 430px; max-width: 92vw; padding: 18px 20px;
  }
  .form-row { margin-bottom: 12px; }
  .form-row label { display: block; font-size: 12px; color: var(--muted); margin-bottom: 5px; font-weight: 600; }
  .form-row input, .form-row select {
    width: 100%; background: #070b11; border: 1px solid var(--bd); border-radius: 7px; padding: 7px 10px;
  }
</style>
</head>
<body>
<div class="app">
  <!-- Left Sidebar -->
  <aside class="sidebar" id="sidebar">
    <div class="sb-head">
      <div class="brand">
        <span class="live-dot" id="liveDot"></span>
        <span>Tmux Agent Workbench</span>
      </div>
      <button class="btn btn-primary btn-sm" onclick="openNewModal()">+ New</button>
    </div>
    <div class="sb-tools">
      <input class="sb-search" id="sessFilter" placeholder="Filter session / node / CLI..." oninput="renderSidebar()">
    </div>
    <div class="sb-list" id="sidebarNodes"></div>
    <div class="sb-foot">
      <div>• Click the <b>color dot</b> on any titlebar to theme a window</div>
      <div>• <b>Enter</b> to send, <b>⌥M / Alt+M</b> for mid-turn Send Now</div>
      <div>• Click terminal canvas to activate direct keyboard passthrough</div>
    </div>
  </aside>

  <!-- Main Multi-Window Desktop -->
  <div class="main-area">
    <div class="top-bar">
      <button class="btn btn-sm" onclick="toggleSidebar()" title="Toggle left sidebar">☰ Sidebar</button>
      <div class="taskbar" id="taskbar"></div>
      <div style="display:flex;gap:5px;align-items:center;flex-shrink:0">
        <button class="btn btn-sm" onclick="tileWindows()" title="Auto-tile all open windows in a grid">⊞ Tile</button>
        <button class="btn btn-sm" onclick="cascadeWindows()" title="Cascade open windows">❐ Cascade</button>
        <select id="pollIntervalSel" class="btn btn-sm" onchange="restartTermPoll(true)" title="Live terminal refresh rate">
          <option value="200">⚡ Ultra 0.2s</option>
          <option value="400" selected>🚀 Fast 0.4s</option>
          <option value="700">Smooth 0.7s</option>
          <option value="1000">Normal 1s</option>
          <option value="2000">Eco 2s</option>
          <option value="0">Paused</option>
        </select>
        <a class="btn btn-sm" href="/m" style="text-decoration:none" title="Switch to mobile touch UI">📱 Mobile</a>
        <button class="btn btn-sm" id="btnRelay" onclick="switchDrawer('relay')">📁 Relay</button>
        <button class="btn btn-sm" id="btnDrawer" onclick="switchDrawer('board')">💬 Board <span id="pendingBadge"></span></button>
      </div>
    </div>

    <div class="stage-row">
      <div class="desktop-canvas" id="canvas">
        <div class="snap-ghost" id="snapGhost"></div>
        <div class="canvas-hint" id="canvasHint">
          <div style="font-size:16px;font-weight:650;color:var(--fg);margin-bottom:8px">Multi-Machine Tmux Agent Workbench</div>
          <div style="max-width:480px;line-height:1.65">
            Click any tmux session in the sidebar to open multiple floating agent terminals simultaneously.<br>
            Supports <b>free drag</b>, <b>8-way resize</b>, <b>edge snap</b>, <b>per-window color themes</b>, <b>Send Now (⌥M / Alt+M)</b>, and <b>direct keyboard passthrough</b>.
          </div>
        </div>
      </div>

      <!-- Right Collapsible Drawer (Message Board + File Relay) -->
      <aside class="board-drawer" id="boardDrawer" style="width:365px;min-width:365px">
        <!-- Pane A: Message Board -->
        <div id="paneBoard" style="display:flex;flex-direction:column;flex:1;min-height:0">
          <div class="bd-head">
            <strong style="font-size:13px">💬 Agent Message Stream</strong>
            <div style="display:flex;gap:4px">
              <select id="boardFilter" class="btn btn-sm" onchange="renderBoard()">
                <option value="all">All Activity</option>
                <option value="focused">Focused Window</option>
                <option value="queue">Pending Queue</option>
                <option value="board">#board Broadcasts</option>
              </select>
              <button class="btn btn-sm" onclick="refreshMeta()">↻</button>
            </div>
          </div>
          <form style="padding:8px 10px;border-bottom:1px solid var(--bd);background:var(--panel)" onsubmit="postBoardQuick(event)">
            <div style="display:flex;gap:5px;margin-bottom:5px">
              <select id="quickTarget" style="flex:1;background:#070b11;border:1px solid var(--bd);border-radius:6px;padding:3px 6px;font-size:11.5px">
                <option value="#board">#board (Broadcast · no Enter wakeup)</option>
              </select>
              <button type="submit" class="btn btn-primary btn-sm">Send</button>
            </div>
            <input id="quickBody" placeholder="Broadcast to #board or queue a DM for a busy agent..." style="width:100%;background:#070b11;border:1px solid var(--bd);border-radius:6px;padding:5px 8px;font-size:12px" required>
          </form>
          <div class="bd-feed" id="boardFeed"></div>
        </div>

        <!-- Pane B: File Relay Browser & Downloader -->
        <div id="paneRelay" style="display:none;flex-direction:column;flex:1;min-height:0">
          <div class="bd-head">
            <strong style="font-size:13px" id="relayTitle">📁 File Relay</strong>
            <div style="display:flex;gap:4px">
              <button type="button" class="btn btn-sm" onclick="createRelayFolder()" title="Create a new folder in current directory">+ Folder</button>
              <label class="btn btn-primary btn-sm" style="cursor:pointer">
                ⬆ Upload
                <input type="file" id="relayUploadInput" multiple style="display:none" onchange="uploadRelayFiles(this)">
              </label>
              <button class="btn btn-sm" onclick="loadRelay(STATE.relayPath, true)" title="Force refresh directory listing from remote">↻</button>
            </div>
          </div>
          <div style="padding:7px 10px;border-bottom:1px solid var(--bd);background:var(--panel);display:flex;flex-direction:column;gap:6px">
            <div id="relayUploadBox" style="display:none;background:#0b1322;border:1px solid #2563eb;border-radius:7px;padding:7px 9px;font-size:11.5px">
              <div style="display:flex;justify-content:space-between;align-items:center;gap:6px;margin-bottom:4px">
                <span id="upFileName" style="font-weight:600;overflow:hidden;text-overflow:ellipsis;white-space:nowrap">Uploading...</span>
                <button type="button" class="kbtn kbtn-warn" onclick="abortRelayUpload()">Cancel</button>
              </div>
              <div style="height:6px;background:#162033;border-radius:99px;overflow:hidden;margin-bottom:4px">
                <div id="upBarFill" style="height:100%;width:0%;background:linear-gradient(90deg,#3b82f6,#22d3ee);transition:width 0.12s"></div>
              </div>
              <div id="upStats" style="color:var(--muted);font-family:ui-monospace,monospace;font-size:11px">0%</div>
            </div>
            <div id="relayCrumb" style="font-size:11.5px;color:var(--muted);display:flex;align-items:center;gap:4px;flex-wrap:wrap"></div>
            <div style="display:flex;gap:5px;align-items:center">
              <input id="relaySearch" placeholder="Filter files..." oninput="renderRelay()" style="flex:1;min-width:0;background:#070b11;border:1px solid var(--bd);border-radius:6px;padding:5px 8px;font-size:12px">
              <select id="relaySort" class="btn btn-sm" onchange="changeRelaySort(this.value)" title="Sort files" style="height:28px">
                <option value="time_desc">Time ↓ Newest</option>
                <option value="time_asc">Time ↑ Oldest</option>
                <option value="name_asc">Name A → Z</option>
                <option value="name_desc">Name Z → A</option>
                <option value="type_asc">By Type</option>
                <option value="size_desc">Size ↓ Largest</option>
              </select>
            </div>
          </div>
          <div class="bd-feed" id="relayFeed"></div>
        </div>
      </aside>
    </div>
  </div>
</div>

<!-- New tmux session modal -->
<div class="modal-mask" id="newModal" onclick="if(event.target===this)closeNewModal()">
  <div class="modal-card">
    <h3 style="margin:0 0 14px;font-size:15.5px">New Agent Window (tmux)</h3>
    <form onsubmit="createNewSession(event)">
      <div class="form-row">
        <label>Target Machine</label>
        <select id="newNode"></select>
      </div>
      <div class="form-row">
        <label>tmux Session Name (also used as agent messaging address)</label>
        <input id="newSessName" placeholder="e.g. backend_api or exp_v2" pattern="[A-Za-z0-9_.-]{1,40}" required>
      </div>
      <div class="form-row">
        <label>Startup CLI</label>
        <select id="newAgentType">
          <option value="agy">Antigravity (agy --dangerously-skip-permissions)</option>
          <option value="claude">Claude Code (claude)</option>
          <option value="codex">Codex CLI (codex)</option>
          <option value="bash">Plain Shell (bash / zsh)</option>
        </select>
      </div>
      <div class="form-row">
        <label>Working Directory (optional)</label>
        <input id="newCwd" value="~" placeholder="~ or ~/workspace/project">
      </div>
      <div style="display:flex;justify-content:flex-end;gap:8px;margin-top:16px">
        <button type="button" class="btn" onclick="closeNewModal()">Cancel</button>
        <button type="submit" class="btn btn-primary" id="btnCreateSess">Create & Open Window</button>
      </div>
    </form>
  </div>
</div>

<script>
/* --- Palette for Per-Window Color Customization --- */
const PALETTE = [
  { hex: '#3b82f6', name: 'Ocean Blue' },
  { hex: '#10b981', name: 'Emerald' },
  { hex: '#a855f7', name: 'Violet' },
  { hex: '#f59e0b', name: 'Amber' },
  { hex: '#f43f5e', name: 'Rose' },
  { hex: '#06b6d4', name: 'Cyan' },
  { hex: '#ec4899', name: 'Pink' },
  { hex: '#84cc16', name: 'Lime' },
];

function hashColor(aid) {
  let h = 0;
  for (let i = 0; i < aid.length; i++) h = ((h << 5) - h + aid.charCodeAt(i)) | 0;
  return PALETTE[Math.abs(h) % PALETTE.length].hex;
}

/* --- ANSI SGR Color -> HTML Renderer --- */
const ANSI_16 = [
  '#1e293b','#ef4444','#22c55e','#eab308','#3b82f6','#c084fc','#06b6d4','#e2e8f0',
  '#64748b','#f87171','#4ade80','#facc15','#60a5fa','#e879f9','#22d3ee','#ffffff'
];
function xterm256(n) {
  if (n < 16) return ANSI_16[n];
  if (n >= 232) { const g = 8 + (n - 232) * 10; return `rgb(${g},${g},${g})`; }
  n -= 16;
  const r = Math.floor(n / 36), g = Math.floor((n % 36) / 6), b = n % 6;
  const v = x => x === 0 ? 0 : 55 + x * 40;
  return `rgb(${v(r)},${v(g)},${v(b)})`;
}
function escHtml(s) {
  return (s ?? '').replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;').replace(/"/g,'&quot;');
}
function ansiToHtml(raw) {
  if (!raw) return '';
  const re = /\x1b\[([0-9;]*)m/g;
  let out = '', last = 0, m;
  let fg = null, bg = null, bold = false, dim = false, ul = false, open = false;
  const styleStr = () => {
    const st = [];
    if (fg) st.push('color:' + fg);
    if (bg) st.push('background-color:' + bg);
    if (bold) st.push('font-weight:700');
    if (dim) st.push('opacity:0.68');
    if (ul) st.push('text-decoration:underline');
    return st.join(';');
  };
  while ((m = re.exec(raw)) !== null) {
    if (m.index > last) out += escHtml(raw.slice(last, m.index));
    last = re.lastIndex;
    const codes = m[1] === '' ? [0] : m[1].split(';').map(Number);
    for (let i = 0; i < codes.length; i++) {
      const c = codes[i];
      if (c === 0) { fg = bg = null; bold = dim = ul = false; }
      else if (c === 1) bold = true;
      else if (c === 2) dim = true;
      else if (c === 4) ul = true;
      else if (c === 22) { bold = false; dim = false; }
      else if (c === 24) ul = false;
      else if (c >= 30 && c <= 37) fg = ANSI_16[c - 30];
      else if (c === 39) fg = null;
      else if (c >= 40 && c <= 47) bg = ANSI_16[c - 40];
      else if (c === 49) bg = null;
      else if (c >= 90 && c <= 97) fg = ANSI_16[c - 90 + 8];
      else if (c >= 100 && c <= 107) bg = ANSI_16[c - 100 + 8];
      else if (c === 38 || c === 48) {
        const isFg = (c === 38);
        if (codes[i + 1] === 5 && codes[i + 2] !== undefined) {
          const col = xterm256(codes[i + 2]);
          if (isFg) fg = col; else bg = col;
          i += 2;
        } else if (codes[i + 1] === 2 && codes[i + 4] !== undefined) {
          const col = `rgb(${codes[i+2]},${codes[i+3]},${codes[i+4]})`;
          if (isFg) fg = col; else bg = col;
          i += 4;
        }
      }
    }
    if (open) { out += '</span>'; open = false; }
    const st = styleStr();
    if (st) { out += `<span style="${st}">`; open = true; }
  }
  if (last < raw.length) out += escHtml(raw.slice(last));
  if (open) out += '</span>';
  return out.replace(/\x1b\[[0-9;?]*[A-Za-z]/g, '');
}

/* --- State --- */
const STATE_NAMES = {
  idle: 'idle', busy: 'busy', typing: 'typing', confirm_wait: 'confirm', non_agent: 'shell',
  pending: 'pending', delivered: 'delivered', posted: 'posted', acked: 'acked', throttled: 'throttled', cancelled: 'cancelled'
};

let savedWins = {}, savedColors = {};
try { savedWins = JSON.parse(localStorage.getItem('wb_windows_v2') || '{}'); } catch (e) {}
try { savedColors = JSON.parse(localStorage.getItem('wb_colors_v1') || '{}'); } catch (e) {}

const STATE = {
  nodes: [],
  agents: [],
  messages: [],
  windows: savedWins,
  colors: savedColors,
  zTop: Object.values(savedWins).reduce((m, w) => Math.max(m, w.z || 10), 10),
  focusedId: localStorage.getItem('wb_focused_v2') || '',
  sidebarCollapsed: localStorage.getItem('wb_sb_col') === '1',
  drawerOpen: localStorage.getItem('wb_drawer_v2') === '1',
  drawerTab: localStorage.getItem('wb_drawer_tab') || 'board',
  relayPath: '',
  relayItems: [],
  relaySort: localStorage.getItem('wb_relay_sort') || 'time_desc',
  relayLoading: false,
  transcripts: {},
  transcriptOpen: {},
  lastContent: {},
  lastHash: {},
  pinnedBottom: {},
  termTimer: null,
  pollBusy: false,
  lastBgPollAt: 0,
};

function saveWindows() {
  localStorage.setItem('wb_windows_v2', JSON.stringify(STATE.windows));
  localStorage.setItem('wb_colors_v1', JSON.stringify(STATE.colors));
  localStorage.setItem('wb_focused_v2', STATE.focusedId || '');
  localStorage.setItem('wb_sb_col', STATE.sidebarCollapsed ? '1' : '0');
  localStorage.setItem('wb_drawer_v2', STATE.drawerOpen ? '1' : '0');
  localStorage.setItem('wb_drawer_tab', STATE.drawerTab);
}

function getAgentColor(aid) {
  const a = getAgent(aid);
  return STATE.colors[aid] || (a && a.color) || hashColor(aid);
}

async function setAgentColor(aid, hex) {
  STATE.colors[aid] = hex;
  saveWindows();
  const el = document.getElementById('win-' + domKey(aid));
  if (el) el.style.setProperty('--win-color', hex);
  const pop = document.getElementById('cpop-' + domKey(aid));
  if (pop) pop.classList.remove('open');
  renderSidebar();
  renderTaskbar();
  try {
    await api('/api/agents/color', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({ agent_id: aid, color: hex })
    });
  } catch (e) {}
}

function domKey(aid) {
  return aid.replace(/[^A-Za-z0-9_-]/g, '_');
}

async function api(path, opts) {
  const r = await fetch(path, opts);
  return await r.json();
}

function getAgent(aid) {
  return STATE.agents.find(a => a.agent_id === aid) || null;
}

/* --- Window Management --- */
function defaultGeometry(index) {
  const cv = document.getElementById('canvas');
  const cw = Math.max(680, cv.clientWidth);
  const ch = Math.max(460, cv.clientHeight);
  const w = Math.min(Math.max(530, Math.floor(cw * 0.48)), cw - 30);
  const h = Math.min(Math.max(410, Math.floor(ch * 0.63)), ch - 30);
  const step = 34;
  const x = Math.min(20 + (index % 6) * step, Math.max(10, cw - w - 16));
  const y = Math.min(18 + (index % 6) * step, Math.max(10, ch - h - 16));
  return { x, y, w, h };
}

function openWindow(aid) {
  let win = STATE.windows[aid];
  if (!win) {
    const idx = Object.keys(STATE.windows).length;
    const g = defaultGeometry(idx);
    win = {
      x: g.x, y: g.y, w: g.w, h: g.h,
      z: ++STATE.zTop,
      minimized: false,
      maximized: false,
      pane: '',
      lines: 300,
      mode: 'direct',
      hideKeys: true
    };
    STATE.windows[aid] = win;
  } else {
    win.minimized = false;
    win.z = ++STATE.zTop;
  }
  STATE.focusedId = aid;
  STATE.pinnedBottom[aid] = true;
  ensureWindowDOM(aid);
  applyWindowGeometry(aid);
  updateFocusStyles();
  saveWindows();
  renderSidebar();
  renderTaskbar();
  pullBatchTerminals(true);
}

function focusWindow(aid) {
  const win = STATE.windows[aid];
  if (!win) return;
  if (win.minimized) win.minimized = false;
  win.z = ++STATE.zTop;
  STATE.focusedId = aid;
  applyWindowGeometry(aid);
  updateFocusStyles();
  saveWindows();
  renderSidebar();
  renderTaskbar();
  if (document.getElementById('boardFilter').value === 'focused') renderBoard();
}

function closeWindow(e, aid) {
  if (e) e.stopPropagation();
  if (_ptyFitTimers[aid]) { clearTimeout(_ptyFitTimers[aid]); delete _ptyFitTimers[aid]; }
  delete _lastPtyFit[aid];
  delete STATE.windows[aid];
  delete STATE.lastContent[aid];
  delete STATE.lastHash[aid];
  const el = document.getElementById('win-' + domKey(aid));
  if (el) {
    if (el._ptyResizeObserver) { try { el._ptyResizeObserver.disconnect(); } catch (err) {} }
    el.remove();
  }
  if (STATE.focusedId === aid) {
    const rem = Object.entries(STATE.windows).filter(([,w]) => !w.minimized).sort((a,b) => b[1].z - a[1].z);
    STATE.focusedId = rem.length ? rem[0][0] : '';
  }
  updateFocusStyles();
  updateCanvasHint();
  saveWindows();
  renderSidebar();
  renderTaskbar();
}

async function killTmuxSession(e, aid) {
  if (e) e.stopPropagation();
  document.querySelectorAll('.win-menu-pop.open').forEach(x => x.classList.remove('open'));
  const ok = confirm(`Permanently terminate background tmux session [${aid}]?\n\nThis will stop the running agent process inside tmux (to only hide the UI window, use top-right ✕).`);
  if (!ok) return;
  const res = await api('/api/term/kill_session', {
    method: 'POST',
    headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({ agent: aid })
  });
  if (!res.ok) {
    alert(res.error || 'Failed to terminate tmux session');
    return;
  }
  closeWindow(null, aid);
  await refreshMeta();
}

function toggleMinimize(e, aid) {
  if (e) e.stopPropagation();
  const win = STATE.windows[aid];
  if (!win) return;
  win.minimized = !win.minimized;
  if (!win.minimized) {
    win.z = ++STATE.zTop;
    STATE.focusedId = aid;
  } else if (STATE.focusedId === aid) {
    const rem = Object.entries(STATE.windows).filter(([,w]) => !w.minimized).sort((a,b) => b[1].z - a[1].z);
    STATE.focusedId = rem.length ? rem[0][0] : '';
  }
  applyWindowGeometry(aid);
  updateFocusStyles();
  saveWindows();
  renderTaskbar();
}

function toggleMaximize(e, aid) {
  if (e) e.stopPropagation();
  const win = STATE.windows[aid];
  if (!win) return;
  win.maximized = !win.maximized;
  win.minimized = false;
  win.z = ++STATE.zTop;
  STATE.focusedId = aid;
  applyWindowGeometry(aid);
  updateFocusStyles();
  saveWindows();
}

function snapWindowHalf(e, aid, side) {
  if (e) e.stopPropagation();
  const win = STATE.windows[aid];
  if (!win) return;
  const cv = document.getElementById('canvas');
  const cw = cv.clientWidth, ch = cv.clientHeight;
  win.maximized = false;
  win.minimized = false;
  win.y = 0;
  win.h = ch;
  win.w = Math.floor(cw / 2);
  win.x = (side === 'left') ? 0 : cw - win.w;
  win.z = ++STATE.zTop;
  STATE.focusedId = aid;
  applyWindowGeometry(aid);
  updateFocusStyles();
  saveWindows();
}

function tileWindows() {
  const entries = Object.keys(STATE.windows).filter(id => !STATE.windows[id].minimized);
  if (!entries.length) return;
  const cv = document.getElementById('canvas');
  const gap = 6;
  const cw = cv.clientWidth - gap * 2;
  const ch = cv.clientHeight - gap * 2;
  const n = entries.length;
  const cols = Math.ceil(Math.sqrt(n));
  const rows = Math.ceil(n / cols);
  const cellW = Math.floor((cw - gap * (cols - 1)) / cols);
  const cellH = Math.floor((ch - gap * (rows - 1)) / rows);

  entries.forEach((aid, idx) => {
    const r = Math.floor(idx / cols);
    const c = idx % cols;
    const w = STATE.windows[aid];
    w.maximized = false;
    w.x = gap + c * (cellW + gap);
    w.y = gap + r * (cellH + gap);
    w.w = (r === rows - 1 && idx === n - 1 && c < cols - 1) ? (cw - c * (cellW + gap)) : cellW;
    w.h = cellH;
    applyWindowGeometry(aid);
  });
  saveWindows();
}

function cascadeWindows() {
  const entries = Object.keys(STATE.windows).filter(id => !STATE.windows[id].minimized);
  if (!entries.length) return;
  const cv = document.getElementById('canvas');
  const w = Math.min(680, Math.max(420, Math.floor(cv.clientWidth * 0.56)));
  const h = Math.min(500, Math.max(320, Math.floor(cv.clientHeight * 0.66)));
  entries.forEach((aid, idx) => {
    const win = STATE.windows[aid];
    win.maximized = false;
    win.x = 18 + (idx % 8) * 34;
    win.y = 16 + (idx % 8) * 32;
    win.w = w;
    win.h = h;
    win.z = ++STATE.zTop;
    applyWindowGeometry(aid);
  });
  STATE.focusedId = entries[entries.length - 1];
  updateFocusStyles();
  saveWindows();
  renderTaskbar();
}

function applyWindowGeometry(aid) {
  const win = STATE.windows[aid];
  const el = document.getElementById('win-' + domKey(aid));
  if (!win || !el) return;
  el.style.setProperty('--win-color', getAgentColor(aid));
  el.classList.toggle('minimized', !!win.minimized);
  el.classList.toggle('maximized', !!win.maximized);
  el.style.left = Math.max(0, Math.round(win.x)) + 'px';
  el.style.top = Math.max(0, Math.round(win.y)) + 'px';
  el.style.width = Math.max(260, Math.round(win.w)) + 'px';
  el.style.height = Math.max(190, Math.round(win.h)) + 'px';
  el.style.zIndex = String(win.z || 10);
  updateCanvasHint();
}

function updateFocusStyles() {
  for (const aid of Object.keys(STATE.windows)) {
    const el = document.getElementById('win-' + domKey(aid));
    if (el) el.classList.toggle('focused', aid === STATE.focusedId && !STATE.windows[aid].minimized);
  }
}

function updateCanvasHint() {
  const anyVisible = Object.values(STATE.windows).some(w => !w.minimized);
  document.getElementById('canvasHint').style.display = anyVisible ? 'none' : 'flex';
}

/* --- Build Floating Window DOM + Shortcuts + Color Picker --- */
function ensureWindowDOM(aid) {
  const k = domKey(aid);
  if (document.getElementById('win-' + k)) return;

  const win = STATE.windows[aid];
  const a = getAgent(aid);
  const lines = win.lines || 300;
  const mode = win.mode || 'direct';
  const isHidden = (win.hideKeys !== false);
  STATE.pinnedBottom[aid] = true;

  const el = document.createElement('div');
  el.className = 'fwin';
  el.id = 'win-' + k;
  el.style.setProperty('--win-color', getAgentColor(aid));
  el.addEventListener('pointerdown', () => {
    if (STATE.focusedId !== aid) focusWindow(aid);
  });

  const swatchesHtml = PALETTE.map(p =>
    `<span class="swatch" style="background:${p.hex}" title="${p.name}" onclick="setAgentColor('${escHtml(aid)}','${p.hex}')"></span>`
  ).join('');

  el.innerHTML = `
    <div class="rh rh-n" data-dir="n"></div>
    <div class="rh rh-s" data-dir="s"></div>
    <div class="rh rh-w" data-dir="w"></div>
    <div class="rh rh-e" data-dir="e"></div>
    <div class="rh rh-nw" data-dir="nw"></div>
    <div class="rh rh-ne" data-dir="ne"></div>
    <div class="rh rh-sw" data-dir="sw"></div>
    <div class="rh rh-se" data-dir="se"></div>

    <div class="win-titlebar" id="tb-${k}">
      <div class="win-title-left">
        <button type="button" class="color-dot-btn" title="Pick a custom theme color for this window"
          onpointerdown="event.stopPropagation()"
          onclick="toggleColorPop(event, '${k}')"></button>
        <span class="win-id-tag">${escHtml(aid)}</span>
        <span class="pill p-idle" id="pill-${k}">${escHtml(a ? (a.cmd + ' · ' + (STATE_NAMES[a.state]||a.state)) : 'connecting')}</span>
        <span class="win-cwd" id="cwd-${k}" title="${escHtml(a?.cwd || '')}">${escHtml(a?.cwd || '')}</span>
      </div>
      <div class="color-popover" id="cpop-${k}" onpointerdown="event.stopPropagation()">${swatchesHtml}</div>
      <div class="win-menu-pop" id="wmenu-${k}" onpointerdown="event.stopPropagation()" onclick="event.stopPropagation()">
        <div class="win-menu-row" id="panerow-${k}" style="display:none">
          <span>Active Pane</span>
          <select class="kbtn" id="panesel-${k}" onchange="changeWinPane('${escHtml(aid)}', this.value)"></select>
        </div>
        <div class="win-menu-row">
          <span>Virtual Rows</span>
          <select class="kbtn" onchange="resizeWinPty('${escHtml(aid)}', this.value)">
            <option value="">Select...</option>
            <option value="120">120 rows</option>
            <option value="180">180 rows</option>
            <option value="60">60 rows</option>
            <option value="auto">Auto fit</option>
          </select>
        </div>
        <div class="win-menu-row">
          <span>Scrollback</span>
          <select class="kbtn" onchange="changeWinLines('${escHtml(aid)}', this.value)">
            <option value="300" ${lines==300?'selected':''}>300 lines</option>
            <option value="800" ${lines==800?'selected':''}>800 lines</option>
            <option value="2000" ${lines==2000?'selected':''}>2000 lines</option>
          </select>
        </div>
        <div class="win-menu-row">
          <span>Snap Half</span>
          <div style="display:flex;gap:4px">
            <button type="button" class="kbtn" onclick="snapWindowHalf(event, '${escHtml(aid)}', 'left')">◧ Left</button>
            <button type="button" class="kbtn" onclick="snapWindowHalf(event, '${escHtml(aid)}', 'right')">◨ Right</button>
          </div>
        </div>
        <div style="border-top:1px solid var(--bd);margin:3px 0"></div>
        <button type="button" class="kbtn kbtn-warn" style="width:100%;justify-content:center;height:25px;font-weight:600"
          onclick="killTmuxSession(event, '${escHtml(aid)}')"
          title="Permanently terminate background tmux session (unlike top-right ✕ which only hides this UI window)">
          🗑 Kill tmux Session
        </button>
      </div>
      <div class="win-ctrls" onpointerdown="event.stopPropagation()">
        <button type="button" class="wctl" id="trbtn-${k}" onclick="toggleTranscript('${escHtml(aid)}')" title="Toggle full conversation transcript from turn #1">📜</button>
        <button type="button" class="wctl" onclick="toggleWinMenu(event, '${k}')" title="Window options / PTY height / Kill background tmux">⋯</button>
        <button type="button" class="wctl" title="Minimize to top taskbar" onclick="toggleMinimize(event, '${escHtml(aid)}')">—</button>
        <button type="button" class="wctl" title="Maximize / Restore" onclick="toggleMaximize(event, '${escHtml(aid)}')">□</button>
        <button type="button" class="wctl wctl-close" title="Hide floating UI window only (keeps background tmux running)" onclick="closeWindow(event, '${escHtml(aid)}')">✕</button>
      </div>
    </div>

    <div class="win-body">
      <pre class="term-screen" id="scr-${k}" tabindex="0" onkeydown="onTermDirectKey(event, '${escHtml(aid)}')"></pre>
      <span class="kbd-badge">⌨ Direct Keyboard Active</span>
      <button type="button" class="scroll-jump" id="jmp-${k}" onclick="scrollWinBottom('${escHtml(aid)}', true)">↓ Bottom</button>

      <div class="transcript-panel" id="trp-${k}">
        <div class="tr-toolbar">
          <span id="trinfo-${k}" style="color:var(--muted)">Loading...</span>
          <div style="display:flex;gap:4px;align-items:center">
            <input id="trq-${k}" placeholder="Search transcript..." oninput="renderTranscriptList('${escHtml(aid)}')"
              style="background:#060a10;border:1px solid var(--bd);border-radius:5px;padding:2px 6px;font-size:11px;width:110px">
            <button type="button" class="kbtn" onclick="loadTranscript('${escHtml(aid)}')">↻</button>
            <button type="button" class="kbtn" onclick="scrollTrBottom('${escHtml(aid)}')">↓</button>
            <button type="button" class="kbtn kbtn-gold" onclick="toggleTranscript('${escHtml(aid)}')">🖥 Live PTY</button>
          </div>
        </div>
        <div class="tr-list" id="trlist-${k}"></div>
      </div>

      <div class="key-bar ${isHidden ? 'collapsed' : ''}" id="kbar-${k}" title="Scroll horizontally for more shortcuts">
        <button type="button" class="kbtn kbtn-warn" onclick="sendWinKey('${escHtml(aid)}', 'esc')" title="Esc: interrupt or close panel">Esc</button>
        <button type="button" class="kbtn kbtn-gold" onclick="triggerSendNow('${escHtml(aid)}')" title="Send Now (⌥M / Alt+M): steer immediately after current step">⚡SendNow</button>
        <button type="button" class="kbtn" onclick="sendSlashCmd('${escHtml(aid)}', '/model')" title="/model: open interactive model picker">Model</button>
        <button type="button" class="kbtn" onclick="sendSlashCmd('${escHtml(aid)}', '/usage')" title="/usage: view plan quota and token usage">Usage</button>
        <button type="button" class="kbtn" onclick="sendWinKey('${escHtml(aid)}', 'stab')" title="Shift+Tab: cycle execution mode">S+Tab</button>
        <button type="button" class="kbtn" onclick="sendWinKey('${escHtml(aid)}', 'ctrlo')" title="Ctrl+O: expand/collapse tool output">^O</button>
        <button type="button" class="kbtn" onclick="sendWinKey('${escHtml(aid)}', 'pgup')">PgUp</button>
        <button type="button" class="kbtn" onclick="sendWinKey('${escHtml(aid)}', 'pgdn')">PgDn</button>
        <button type="button" class="kbtn kbtn-ok" onclick="sendWinKey('${escHtml(aid)}', 'y')">y</button>
        <button type="button" class="kbtn kbtn-warn" onclick="sendWinKey('${escHtml(aid)}', 'n')">n</button>
        <button type="button" class="kbtn" onclick="sendWinKey('${escHtml(aid)}', 'up')">↑</button>
        <button type="button" class="kbtn" onclick="sendWinKey('${escHtml(aid)}', 'down')">↓</button>
        <button type="button" class="kbtn" onclick="sendWinKey('${escHtml(aid)}', 'enter')">↵</button>
        <select class="kbtn" onchange="runMoreKey('${escHtml(aid)}', this)" title="More slash commands & TUI hotkeys">
          <option value="">More▾</option>
          <optgroup label="Slash Commands">
            <option value="cmd:/effort">/effort (Reasoning effort)</option>
            <option value="cmd:/context">/context (Context usage)</option>
            <option value="cmd:/compact">/compact (Compact context)</option>
            <option value="cmd:/diff">/diff (View changes)</option>
            <option value="cmd:/tasks">/tasks (Background tasks)</option>
            <option value="cmd:/resume">/resume (Switch session)</option>
            <option value="cmd:/help">/help</option>
          </optgroup>
          <optgroup label="TUI Hotkeys">
            <option value="tab">Tab</option>
            <option value="esc2">Esc×2 (Rewind / Transcript)</option>
            <option value="ctrlr">Ctrl+R (Review artifact)</option>
            <option value="ctrlk">Ctrl+K (Approve subagent)</option>
            <option value="altj">Alt+J (Next waiting subagent)</option>
            <option value="alts">Alt+S (Live Swarm board)</option>
            <option value="shifta">Shift+A (Approve all artifacts)</option>
            <option value="ctrll">Ctrl+L (Redraw screen)</option>
            <option value="ctrlc">Ctrl+C (Interrupt turn)</option>
            <option value="qmark">? (Shortcuts help)</option>
          </optgroup>
        </select>
        <select class="kbtn" id="collab-${k}" onchange="insertCollab('${escHtml(aid)}', this)" style="max-width:92px">
          <option value="">@Collab▾</option>
        </select>
      </div>

      <div class="chat-dock">
        <button type="button" class="btn dock-btn ${isHidden ? '' : 'active'}" id="ktog-${k}"
          onclick="toggleKeyBar('${escHtml(aid)}')" title="Expand / collapse shortcut strip">⌨</button>
        <textarea class="chat-input" id="inp-${k}" rows="1"
          placeholder="Chat (Enter to send · ⌥M Send Now)..."
          onkeydown="onChatKey(event, '${escHtml(aid)}')"></textarea>
        <button type="button" class="btn dock-btn ${mode==='queue' ? 'btn-amber' : ''}" id="mode-${k}"
          onclick="cycleWinMode('${escHtml(aid)}')"
          title="${mode==='queue' ? 'Mode: Queue until idle (click to switch to Direct PTY)' : 'Mode: Direct PTY (click to switch to Queue until idle)'}">${mode==='queue' ? '⏳' : '⚡'}</button>
        <button type="button" class="btn btn-primary dock-btn" style="padding:0 10px" onclick="submitWinChat('${escHtml(aid)}', 'enter')" title="Send (Enter)">↵</button>
      </div>
    </div>
  `;

  document.getElementById('canvas').appendChild(el);
  refreshCollabDropdown(aid);

  const scr = document.getElementById('scr-' + k);
  scr.addEventListener('scroll', () => {
    const dist = scr.scrollHeight - scr.scrollTop - scr.clientHeight;
    STATE.pinnedBottom[aid] = dist < 32;
    document.getElementById('jmp-' + k).style.display = STATE.pinnedBottom[aid] ? 'none' : 'block';
  });
  if (typeof ResizeObserver !== 'undefined') {
    const ro = new ResizeObserver(() => scheduleFitWinPty(aid, 220));
    ro.observe(scr);
    el._ptyResizeObserver = ro;
  } else {
    scheduleFitWinPty(aid, 300);
  }

  const tb = document.getElementById('tb-' + k);
  tb.addEventListener('dblclick', e => toggleMaximize(e, aid));

  // Titlebar Drag + Edge Snap
  tb.addEventListener('pointerdown', e => {
    if (e.button !== 0) return;
    const w = STATE.windows[aid];
    if (!w) return;
    focusWindow(aid);

    const cv = document.getElementById('canvas');
    const ghost = document.getElementById('snapGhost');
    let startX = e.clientX, startY = e.clientY;

    if (w.maximized) {
      w.maximized = false;
      const ratio = Math.min(0.85, Math.max(0.15, (e.clientX - cv.getBoundingClientRect().left) / cv.clientWidth));
      w.x = Math.max(0, (e.clientX - cv.getBoundingClientRect().left) - Math.round(w.w * ratio));
      w.y = 4;
      applyWindowGeometry(aid);
    }

    const origX = w.x, origY = w.y;
    let snapTarget = null;
    tb.setPointerCapture(e.pointerId);
    document.body.classList.add('dragging-active');

    const onMove = ev => {
      const dx = ev.clientX - startX, dy = ev.clientY - startY;
      const rect = cv.getBoundingClientRect();
      w.x = Math.max(0, Math.min(origX + dx, Math.max(0, cv.clientWidth - 120)));
      w.y = Math.max(0, Math.min(origY + dy, Math.max(0, cv.clientHeight - 42)));
      el.style.left = Math.round(w.x) + 'px';
      el.style.top = Math.round(w.y) + 'px';

      const relX = ev.clientX - rect.left, relY = ev.clientY - rect.top;
      if (relX <= 14) {
        snapTarget = 'left';
        Object.assign(ghost.style, { display: 'block', left: '4px', top: '4px', width: (cv.clientWidth/2 - 8)+'px', height: (cv.clientHeight - 8)+'px' });
      } else if (relX >= cv.clientWidth - 14) {
        snapTarget = 'right';
        Object.assign(ghost.style, { display: 'block', left: (cv.clientWidth/2 + 4)+'px', top: '4px', width: (cv.clientWidth/2 - 8)+'px', height: (cv.clientHeight - 8)+'px' });
      } else if (relY <= 8) {
        snapTarget = 'max';
        Object.assign(ghost.style, { display: 'block', left: '4px', top: '4px', width: (cv.clientWidth - 8)+'px', height: (cv.clientHeight - 8)+'px' });
      } else {
        snapTarget = null;
        ghost.style.display = 'none';
      }
    };

    const onUp = ev => {
      tb.releasePointerCapture(ev.pointerId);
      tb.removeEventListener('pointermove', onMove);
      tb.removeEventListener('pointerup', onUp);
      tb.removeEventListener('pointercancel', onUp);
      document.body.classList.remove('dragging-active');
      ghost.style.display = 'none';
      if (snapTarget === 'left' || snapTarget === 'right') snapWindowHalf(null, aid, snapTarget);
      else if (snapTarget === 'max') { w.maximized = true; applyWindowGeometry(aid); }
      saveWindows();
    };

    tb.addEventListener('pointermove', onMove);
    tb.addEventListener('pointerup', onUp);
    tb.addEventListener('pointercancel', onUp);
  });

  // 8-Direction Resize
  el.querySelectorAll('.rh').forEach(handle => {
    handle.addEventListener('pointerdown', e => {
      if (e.button !== 0) return;
      e.stopPropagation();
      const w = STATE.windows[aid];
      if (!w || w.maximized) return;
      focusWindow(aid);

      const dir = handle.dataset.dir;
      const startX = e.clientX, startY = e.clientY;
      const origX = w.x, origY = w.y, origW = w.w, origH = w.h;
      const minW = 260, minH = 190;

      handle.setPointerCapture(e.pointerId);
      document.body.classList.add('dragging-active');

      const onMove = ev => {
        const dx = ev.clientX - startX, dy = ev.clientY - startY;
        if (dir.includes('e')) w.w = Math.max(minW, origW + dx);
        if (dir.includes('s')) w.h = Math.max(minH, origH + dy);
        if (dir.includes('w')) {
          const nw = Math.max(minW, origW - dx);
          w.x = Math.max(0, origX + (origW - nw));
          w.w = nw;
        }
        if (dir.includes('n')) {
          const nh = Math.max(minH, origH - dy);
          w.y = Math.max(0, origY + (origH - nh));
          w.h = nh;
        }
        applyWindowGeometry(aid);
      };

      const onUp = ev => {
        handle.releasePointerCapture(ev.pointerId);
        handle.removeEventListener('pointermove', onMove);
        handle.removeEventListener('pointerup', onUp);
        handle.removeEventListener('pointercancel', onUp);
        document.body.classList.remove('dragging-active');
        saveWindows();
      };

      handle.addEventListener('pointermove', onMove);
      handle.addEventListener('pointerup', onUp);
      handle.addEventListener('pointercancel', onUp);
    });
  });
}

function toggleColorPop(e, k) {
  e.stopPropagation();
  const pop = document.getElementById('cpop-' + k);
  const wasOpen = pop.classList.contains('open');
  document.querySelectorAll('.color-popover.open, .win-menu-pop.open').forEach(x => x.classList.remove('open'));
  if (!wasOpen) pop.classList.add('open');
}
function toggleWinMenu(e, k) {
  e.stopPropagation();
  const pop = document.getElementById('wmenu-' + k);
  const wasOpen = pop.classList.contains('open');
  document.querySelectorAll('.color-popover.open, .win-menu-pop.open').forEach(x => x.classList.remove('open'));
  if (!wasOpen) pop.classList.add('open');
}
document.addEventListener('click', () => {
  document.querySelectorAll('.color-popover.open, .win-menu-pop.open').forEach(x => x.classList.remove('open'));
});

function refreshCollabDropdown(aid) {
  const sel = document.getElementById('collab-' + domKey(aid));
  if (!sel) return;
  const opts = ['<option value="">@Collab▾</option>'].concat(
    STATE.agents.filter(x => x.agent_id !== aid).map(x => `<option value="${escHtml(x.agent_id)}">${escHtml(x.agent_id)} (${escHtml(x.cmd)})</option>`)
  );
  sel.innerHTML = opts.join('');
}

function scrollWinBottom(aid, force = false) {
  const k = domKey(aid);
  const scr = document.getElementById('scr-' + k);
  if (!scr) return;
  if (force || STATE.pinnedBottom[aid]) {
    scr.scrollTop = scr.scrollHeight;
    STATE.pinnedBottom[aid] = true;
    const jmp = document.getElementById('jmp-' + k);
    if (jmp) jmp.style.display = 'none';
  }
}

function changeWinPane(aid, val) {
  if (STATE.windows[aid]) { STATE.windows[aid].pane = val; delete STATE.lastHash[aid]; saveWindows(); pullBatchTerminals(true); }
}
function changeWinLines(aid, val) {
  if (STATE.windows[aid]) { STATE.windows[aid].lines = Number(val); delete STATE.lastHash[aid]; saveWindows(); pullBatchTerminals(true); }
}
function changeWinMode(aid, val) {
  if (STATE.windows[aid]) { STATE.windows[aid].mode = val; saveWindows(); }
}

function toggleKeyBar(aid) {
  const w = STATE.windows[aid];
  if (!w) return;
  const curHidden = (w.hideKeys !== false);
  w.hideKeys = !curHidden;
  const k = domKey(aid);
  document.getElementById('kbar-' + k)?.classList.toggle('collapsed', !!w.hideKeys);
  document.getElementById('ktog-' + k)?.classList.toggle('active', !w.hideKeys);
  saveWindows();
}

function cycleWinMode(aid) {
  const w = STATE.windows[aid];
  if (!w) return;
  w.mode = (w.mode === 'queue') ? 'direct' : 'queue';
  const btn = document.getElementById('mode-' + domKey(aid));
  if (btn) {
    const isQ = w.mode === 'queue';
    btn.textContent = isQ ? '⏳' : '⚡';
    btn.classList.toggle('btn-amber', isQ);
    btn.title = isQ ? 'Mode: Queue until idle (click to switch to Direct PTY)' : 'Mode: Direct PTY (click to switch to Queue until idle)';
  }
  saveWindows();
}

let _termCellCache = null;
const _ptyFitTimers = {};
const _lastPtyFit = {};
window.addEventListener('resize', () => { _termCellCache = null; });

function measureTermGrid(scr) {
  if (!scr || scr.clientWidth < 120 || scr.clientHeight < 60) return null;
  if (!_termCellCache) {
    const probe = document.createElement('span');
    probe.style.cssText = 'position:fixed;left:-9999px;top:-9999px;visibility:hidden;white-space:pre;font:12.5px/1.44 "JetBrains Mono","SF Mono",Menlo,Monaco,Consolas,monospace;';
    probe.textContent = 'MMMMMMMMMMMMMMMMMMMMMMMMMMMMMMMMMMMMMMMMMMMMMMMMMM';
    document.body.appendChild(probe);
    const rect = probe.getBoundingClientRect();
    document.body.removeChild(probe);
    const cw = (rect.width > 50) ? (rect.width / 50) : 7.55;
    const ch = (rect.height > 8) ? rect.height : 18.0;
    _termCellCache = { cw, ch };
  }
  const availW = Math.max(80, scr.clientWidth - 24);
  const availH = Math.max(40, scr.clientHeight - 20);
  const cols = Math.max(48, Math.min(250, Math.floor(availW / _termCellCache.cw) - 2));
  const rows = Math.max(24, Math.min(200, Math.floor(availH / _termCellCache.ch)));
  return { cols, rows };
}

function scheduleFitWinPty(aid, delayMs = 220) {
  if (_ptyFitTimers[aid]) clearTimeout(_ptyFitTimers[aid]);
  _ptyFitTimers[aid] = setTimeout(async () => {
    if (document.body.classList.contains('dragging-active')) {
      scheduleFitWinPty(aid, 180);
      return;
    }
    const w = STATE.windows[aid];
    if (!w || w.minimized || STATE.transcriptOpen[aid]) return;
    const scr = document.getElementById('scr-' + domKey(aid));
    const grid = measureTermGrid(scr);
    if (!grid) return;
    const targetCols = grid.cols;
    const targetRows = (w.ptyRows && w.ptyRows >= 24) ? Number(w.ptyRows) : grid.rows;
    const prev = _lastPtyFit[aid];
    if (prev && Math.abs(prev.cols - targetCols) < 2 && Math.abs(prev.rows - targetRows) < 2) return;
    _lastPtyFit[aid] = { cols: targetCols, rows: targetRows };
    const a = getAgent(aid);
    const pane = w.pane || a?.pane_target || (aid.split('@')[0] + ':0.0');
    try {
      const res = await api('/api/term/resize', {
        method: 'POST',
        headers: {'Content-Type': 'application/json'},
        body: JSON.stringify({ agent: aid, pane, mode: 'fit', cols: targetCols, rows: targetRows })
      });
      if (res && res.ok) setTimeout(() => pullBatchTerminals(true), 160);
    } catch (e) {}
  }, delayMs);
}

async function resizeWinPty(aid, val) {
  if (!val) return;
  const w = STATE.windows[aid] || {};
  const scr = document.getElementById('scr-' + domKey(aid));
  const grid = measureTermGrid(scr);
  const cols = grid ? grid.cols : 130;
  if (val === 'auto') {
    delete w.ptyRows;
    delete _lastPtyFit[aid];
    saveWindows();
    scheduleFitWinPty(aid, 20);
    return;
  }
  w.ptyRows = Number(val);
  saveWindows();
  _lastPtyFit[aid] = { cols, rows: w.ptyRows };
  const a = getAgent(aid);
  const pane = w.pane || a?.pane_target || (aid.split('@')[0] + ':0.0');
  const payload = { agent: aid, pane, mode: 'manual', rows: w.ptyRows, cols };
  const res = await api('/api/term/resize', {
    method: 'POST',
    headers: {'Content-Type': 'application/json'},
    body: JSON.stringify(payload)
  });
  if (!res.ok) alert(res.error || 'Failed to resize PTY canvas');
  setTimeout(() => pullBatchTerminals(true), 250);
}

/* --- Full Conversation Transcript Viewer --- */
function toggleTranscript(aid) {
  const k = domKey(aid);
  const open = !STATE.transcriptOpen[aid];
  STATE.transcriptOpen[aid] = open;
  const scr = document.getElementById('scr-' + k);
  const trp = document.getElementById('trp-' + k);
  const btn = document.getElementById('trbtn-' + k);
  const jmp = document.getElementById('jmp-' + k);
  if (scr) scr.style.display = open ? 'none' : 'block';
  if (jmp && open) jmp.style.display = 'none';
  if (trp) trp.classList.toggle('open', open);
  if (btn) {
    btn.classList.toggle('kbtn-gold', open);
    btn.textContent = open ? '🖥' : '📜';
  }
  if (open) loadTranscript(aid);
}

async function loadTranscript(aid) {
  const k = domKey(aid);
  const info = document.getElementById('trinfo-' + k);
  if (info) info.textContent = 'Loading full conversation transcript...';
  const w = STATE.windows[aid] || {};
  const a = getAgent(aid);
  const pane = w.pane || a?.pane_target || (aid.split('@')[0] + ':0.0');
  try {
    const res = await api(`/api/term/transcript?agent=${encodeURIComponent(aid)}&pane=${encodeURIComponent(pane)}&limit=400`);
    if (!res.ok) {
      if (info) info.textContent = 'Failed to load: ' + (res.error || '');
      return;
    }
    STATE.transcripts[aid] = res.turns || [];
    const srcLabel = res.source === 'claude_jsonl' ? 'Claude JSONL Transcript' : 'tmux Deep Scrollback';
    if (info) info.textContent = `${srcLabel} · ${STATE.transcripts[aid].length} turns`;
    renderTranscriptList(aid, true);
  } catch (e) {
    if (info) info.textContent = 'Error loading transcript';
  }
}

function renderTranscriptList(aid, scrollEnd = false) {
  const k = domKey(aid);
  const listEl = document.getElementById('trlist-' + k);
  if (!listEl) return;
  const q = (document.getElementById('trq-' + k)?.value || '').trim().toLowerCase();
  const turns = (STATE.transcripts[aid] || []).filter(t => !q || (t.text || '').toLowerCase().includes(q));
  if (!turns.length) {
    listEl.innerHTML = `<div style="color:var(--muted);text-align:center;padding:24px">No matching turns</div>`;
    return;
  }
  listEl.innerHTML = turns.map((t, idx) => {
    const roleLabel = t.role === 'user' ? '🧑 User' : (t.role === 'assistant' ? '🤖 Agent' : '🖥 Terminal History');
    const tsText = t.ts ? fmtIsoDate(t.ts) : '';
    return `
      <div class="tr-turn role-${escHtml(t.role)}">
        <div class="tr-meta">
          <strong>${roleLabel}</strong>
          <div style="display:flex;align-items:center;gap:8px">
            <span>${escHtml(tsText)}</span>
            <button type="button" class="kbtn" onclick="copyTurnText('${escHtml(aid)}', ${idx})">Copy</button>
          </div>
        </div>
        <div class="tr-text">${escHtml(t.text)}</div>
      </div>
    `;
  }).join('');
  if (scrollEnd) scrollTrBottom(aid);
}

function scrollTrBottom(aid) {
  const listEl = document.getElementById('trlist-' + domKey(aid));
  if (listEl) listEl.scrollTop = listEl.scrollHeight;
}

function copyTurnText(aid, filteredIdx) {
  const k = domKey(aid);
  const q = (document.getElementById('trq-' + k)?.value || '').trim().toLowerCase();
  const turns = (STATE.transcripts[aid] || []).filter(t => !q || (t.text || '').toLowerCase().includes(q));
  const item = turns[filteredIdx];
  if (item && navigator.clipboard) navigator.clipboard.writeText(item.text);
}

function insertCollab(aid, sel) {
  const target = sel.value;
  sel.value = '';
  if (!target) return;
  const inp = document.getElementById('inp-' + domKey(aid));
  if (!inp) return;
  const prefix = inp.value ? inp.value.trimEnd() + '\n' : '';
  inp.value = `${prefix}Please coordinate with ${target} via \`msg send ${target} "..."\`: `;
  inp.focus();
}

/* --- Keyboard Shortcuts in Chat Box & Direct Terminal Viewport --- */
function mapComboToKey(e) {
  // Alt / Option combos (use e.code so macOS Option special chars like 'µ' still match KeyM!)
  if (e.altKey && !e.metaKey && !e.ctrlKey) {
    if (e.code === 'KeyM') return 'altm';
    if (e.code === 'KeyJ') return 'altj';
    if (e.code === 'KeyS') return 'alts';
    if (e.code === 'KeyX') return 'altx';
    if (e.code === 'BracketLeft') return 'altlbr';
    if (e.code === 'BracketRight') return 'altrbr';
  }
  // Ctrl combos (keep Cmd/metaKey untouched for macOS browser copy/shortcuts)
  if (e.ctrlKey && !e.metaKey && !e.altKey) {
    if (e.code === 'KeyO') return 'ctrlo';
    if (e.code === 'KeyR') return 'ctrlr';
    if (e.code === 'KeyK') return 'ctrlk';
    if (e.code === 'KeyL') return 'ctrll';
    if (e.code === 'KeyG') return 'ctrlg';
    if (e.code === 'KeyD') return 'ctrld';
    if (e.code === 'Home') return 'chome';
    if (e.code === 'End') return 'cend';
  }
  if (e.key === 'Tab' && e.shiftKey) return 'stab';
  if (e.key === 'Escape') return 'esc';
  return null;
}

function onChatKey(e, aid) {
  if (e.isComposing || e.keyCode === 229) return;

  // Alt+M / Option+M inside chat box -> Send Now!
  if (e.altKey && !e.metaKey && !e.ctrlKey && e.code === 'KeyM') {
    e.preventDefault();
    triggerSendNow(aid);
    return;
  }
  // Forward TUI hotkeys (Shift+Tab, Esc, Ctrl+O, Ctrl+R, Ctrl+K, Alt+J, Alt+S) even while cursor is in input box!
  const mapped = mapComboToKey(e);
  if (mapped) {
    e.preventDefault();
    sendWinKey(aid, mapped);
    return;
  }
  // Ctrl+C when input box has no highlighted text -> send interrupt to terminal
  if (e.ctrlKey && !e.metaKey && e.code === 'KeyC') {
    const inp = e.target;
    if (inp.selectionStart === inp.selectionEnd) {
      e.preventDefault();
      sendWinKey(aid, 'ctrlc');
      return;
    }
  }
  if (e.key === 'Enter' && !e.shiftKey && !e.altKey) {
    e.preventDefault();
    submitWinChat(aid, 'enter');
  }
}

function onTermDirectKey(e, aid) {
  // Never hijack Cmd+C / Cmd+R / Cmd+V on macOS
  if (e.metaKey) return;
  // If user selected text and presses Ctrl+C on Windows/Linux, allow normal clipboard copy
  if (e.ctrlKey && e.code === 'KeyC' && window.getSelection() && !window.getSelection().isCollapsed) {
    return;
  }

  const mapped = mapComboToKey(e);
  if (mapped) {
    e.preventDefault();
    sendWinKey(aid, mapped);
    return;
  }
  if (e.ctrlKey && e.code === 'KeyC') { e.preventDefault(); sendWinKey(aid, 'ctrlc'); return; }

  const navMap = {
    ArrowUp: e.shiftKey ? 'sup' : 'up',
    ArrowDown: e.shiftKey ? 'sdown' : 'down',
    ArrowLeft: 'left',
    ArrowRight: 'right',
    PageUp: 'pgup',
    PageDown: 'pgdn',
    Enter: 'enter',
    Tab: 'tab',
    Backspace: 'bs',
    ' ': 'space',
    '?': 'qmark',
    '/': 'slash',
    y: 'y',
    n: 'n',
    A: 'shifta',
  };
  if (navMap[e.key]) {
    e.preventDefault();
    sendWinKey(aid, navMap[e.key]);
    return;
  }
  if (/^[1-9]$/.test(e.key)) {
    e.preventDefault();
    sendWinKey(aid, e.key);
  }
}

async function triggerSendNow(aid) {
  const inp = document.getElementById('inp-' + domKey(aid));
  if (inp && inp.value.trim()) {
    await submitWinChat(aid, 'altm');
  } else {
    await sendWinKey(aid, 'altm');
  }
}

async function sendSlashCmd(aid, cmdStr) {
  const w = STATE.windows[aid] || {};
  const a = getAgent(aid);
  const pane = w.pane || a?.pane_target || (aid.split('@')[0] + ':0.0');
  await api('/api/term/send', {
    method: 'POST',
    headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({ agent: aid, pane: pane, text: cmdStr, enter: true, submit_key: 'enter' })
  });
  // Focus terminal screen so user can immediately navigate interactive picker (/model, /resume, etc.) with arrow keys!
  const scr = document.getElementById('scr-' + domKey(aid));
  if (scr) scr.focus();
  setTimeout(() => pullBatchTerminals(true), 220);
  setTimeout(() => pullBatchTerminals(true), 800);
}

async function runMoreKey(aid, sel) {
  const val = sel.value;
  sel.value = '';
  if (!val) return;
  if (val.startsWith('cmd:')) {
    await sendSlashCmd(aid, val.slice(4));
  } else if (val === 'esc2') {
    await sendWinKey(aid, 'esc');
    setTimeout(() => sendWinKey(aid, 'esc'), 120);
  } else {
    await sendWinKey(aid, val);
  }
}

/* --- Batch Terminal Capture --- */
function isSelectingInside(el) {
  const sel = window.getSelection();
  if (!sel || sel.isCollapsed || !sel.anchorNode) return false;
  return el.contains(sel.anchorNode) || (sel.focusNode && el.contains(sel.focusNode));
}

async function pullBatchTerminals(forceScroll = false) {
  if (!forceScroll && document.hidden && (Date.now() - STATE.lastBgPollAt < 2500)) return;
  if (document.hidden) STATE.lastBgPollAt = Date.now();
  if (STATE.pollBusy && !forceScroll) return;
  const visibleIds = Object.keys(STATE.windows).filter(aid => !STATE.windows[aid].minimized);
  if (!visibleIds.length) return;

  const items = visibleIds.map(aid => {
    const w = STATE.windows[aid];
    const a = getAgent(aid);
    return {
      agent: aid,
      pane: w.pane || a?.pane_target || (aid.split('@')[0] + ':0.0'),
      lines: w.lines || 300,
      ansi: true,
      prev_hash: STATE.lastHash[aid] || ''
    };
  });

  STATE.pollBusy = true;
  try {
    const res = await api('/api/term/batch_capture', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({ items })
    });
    if (!res.ok || !res.results) return;

    for (const aid of visibleIds) {
      const r = res.results[aid];
      if (!r || !r.ok) continue;
      const k = domKey(aid);
      const scr = document.getElementById('scr-' + k);
      if (!scr) continue;

      const pill = document.getElementById('pill-' + k);
      if (pill) {
        pill.textContent = `${r.cmd} · ${STATE_NAMES[r.state] || r.state}`;
        pill.className = `pill p-${r.state === 'busy' ? 'busy' : 'idle'}`;
      }
      const cwdEl = document.getElementById('cwd-' + k);
      if (cwdEl && r.cwd) { cwdEl.textContent = r.cwd; cwdEl.title = r.cwd; }

      const psel = document.getElementById('panesel-' + k);
      const prow = document.getElementById('panerow-' + k);
      if (psel && r.panes) {
        if (r.panes.length > 1) {
          if (prow) prow.style.display = 'flex';
          const curP = STATE.windows[aid]?.pane || r.pane_target;
          const htmlOpts = r.panes.map(p => `<option value="${escHtml(p.pane_target)}" ${p.pane_target===curP?'selected':''}>${escHtml(p.pane_target)}</option>`).join('');
          if (psel.dataset.sig !== htmlOpts) { psel.innerHTML = htmlOpts; psel.dataset.sig = htmlOpts; }
        } else if (prow) {
          prow.style.display = 'none';
        }
      }

      if (!forceScroll && isSelectingInside(scr)) continue;

      if (r.unchanged) {
        if (forceScroll) scrollWinBottom(aid, true);
        continue;
      }

      if (r.hash) STATE.lastHash[aid] = r.hash;
      if (STATE.lastContent[aid] !== r.content) {
        STATE.lastContent[aid] = r.content;
        const wasPinned = STATE.pinnedBottom[aid] || forceScroll;
        scr.innerHTML = ansiToHtml(r.content);
        if (wasPinned) scrollWinBottom(aid, true);
      } else if (forceScroll) {
        scrollWinBottom(aid, true);
      }
    }
  } catch (err) {
  } finally {
    STATE.pollBusy = false;
  }
}

function restartTermPoll(savePref = false) {
  if (STATE.termTimer) clearInterval(STATE.termTimer);
  const sel = document.getElementById('pollIntervalSel');
  const ms = Number(sel.value);
  if (savePref) localStorage.setItem('wb_poll_ms', String(ms));
  if (ms > 0) STATE.termTimer = setInterval(() => pullBatchTerminals(false), ms);
}

async function submitWinChat(aid, submitKey = 'enter') {
  const k = domKey(aid);
  const inp = document.getElementById('inp-' + k);
  if (!inp) return;
  const text = inp.value;
  if (!text.trim()) return;

  const w = STATE.windows[aid] || {};
  const a = getAgent(aid);
  const pane = w.pane || a?.pane_target || (aid.split('@')[0] + ':0.0');
  const mode = (submitKey === 'altm') ? 'direct' : (w.mode || 'direct');

  inp.value = '';

  if (mode === 'queue') {
    const res = await api('/api/messages', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({ sender: 'web@workbench', recipient: aid, kind: 'dm', priority: 'normal', body: text })
    });
    if (!res.ok) { inp.value = text; alert(res.error || 'Failed to queue message'); return; }
    refreshMeta();
  } else {
    const res = await api('/api/term/send', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({ agent: aid, pane: pane, text: text, enter: true, submit_key: submitKey })
    });
    if (!res.ok) { inp.value = text; alert(res.error || 'Failed to send'); return; }
    STATE.pinnedBottom[aid] = true;
    setTimeout(() => pullBatchTerminals(true), 180);
    setTimeout(() => pullBatchTerminals(true), 700);
  }
}

async function sendWinKey(aid, keyName) {
  const w = STATE.windows[aid] || {};
  const a = getAgent(aid);
  const pane = w.pane || a?.pane_target || (aid.split('@')[0] + ':0.0');
  await api('/api/term/key', {
    method: 'POST',
    headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({ agent: aid, pane: pane, key: keyName })
  });
  setTimeout(() => pullBatchTerminals(false), 160);
  setTimeout(() => pullBatchTerminals(false), 550);
}

/* --- Dynamic Multi-Node Sidebar, Taskbar & Message Board --- */
function toggleSidebar() {
  STATE.sidebarCollapsed = !STATE.sidebarCollapsed;
  document.getElementById('sidebar').classList.toggle('collapsed', STATE.sidebarCollapsed);
  saveWindows();
}

function switchDrawer(tab) {
  if (STATE.drawerOpen && STATE.drawerTab === tab) {
    STATE.drawerOpen = false;
  } else {
    STATE.drawerOpen = true;
    STATE.drawerTab = tab;
  }
  applyDrawerUI();
  saveWindows();
  if (STATE.drawerOpen && STATE.drawerTab === 'relay') {
    loadRelay(STATE.relayPath);
  }
}

function applyDrawerUI() {
  document.getElementById('boardDrawer').classList.toggle('hidden', !STATE.drawerOpen);
  document.getElementById('btnDrawer').classList.toggle('active', STATE.drawerOpen && STATE.drawerTab === 'board');
  document.getElementById('btnRelay').classList.toggle('active', STATE.drawerOpen && STATE.drawerTab === 'relay');
  document.getElementById('paneBoard').style.display = (STATE.drawerTab === 'board') ? 'flex' : 'none';
  document.getElementById('paneRelay').style.display = (STATE.drawerTab === 'relay') ? 'flex' : 'none';
}

/* --- File Relay Browser & Downloader --- */
function fmtBytes(n) {
  if (!n || n <= 0) return '-';
  const units = ['B', 'KB', 'MB', 'GB'];
  let i = 0, val = n;
  while (val >= 1024 && i < units.length - 1) { val /= 1024; i++; }
  return `${val.toFixed(i === 0 ? 0 : 1)} ${units[i]}`;
}

function fmtIsoDate(iso) {
  if (!iso) return '';
  const d = new Date(iso);
  if (isNaN(d.getTime())) return iso.slice(0, 16);
  const p = n => String(n).padStart(2, '0');
  return `${p(d.getMonth()+1)}-${p(d.getDate())} ${p(d.getHours())}:${p(d.getMinutes())}`;
}

function isPreviewable(name) {
  return /\.(png|jpe?g|gif|webp|svg|pdf|md|txt|json|log|csv|html?)$/i.test(name);
}

function getFileTypeMeta(name, isDir) {
  if (isDir) return { tag: 'DIR', fg: '#38bdf8', bg: 'rgba(56,189,248,0.14)', kind: 'folder' };
  const ext = (name.includes('.') ? name.split('.').pop() : '').toLowerCase();
  if (ext === 'pdf') return { tag: 'PDF', fg: '#f87171', bg: 'rgba(239,68,68,0.16)', kind: 'doc' };
  if (['png','jpg','jpeg','gif','webp','svg','bmp'].includes(ext))
    return { tag: 'IMG', fg: '#34d399', bg: 'rgba(16,185,129,0.16)', kind: 'img' };
  if (['ppt','pptx','key'].includes(ext))
    return { tag: 'PPT', fg: '#fb923c', bg: 'rgba(249,115,22,0.16)', kind: 'slide' };
  if (['doc','docx','rtf'].includes(ext))
    return { tag: 'DOC', fg: '#60a5fa', bg: 'rgba(59,130,246,0.16)', kind: 'doc' };
  if (['xls','xlsx','csv','tsv','parquet'].includes(ext))
    return { tag: ext === 'csv' ? 'CSV' : 'XLS', fg: '#4ade80', bg: 'rgba(34,197,94,0.16)', kind: 'grid' };
  if (['zip','tar','gz','tgz','bz2','xz','7z','rar'].includes(ext))
    return { tag: 'ZIP', fg: '#facc15', bg: 'rgba(234,179,8,0.16)', kind: 'zip' };
  if (['md','markdown'].includes(ext))
    return { tag: 'MD', fg: '#c084fc', bg: 'rgba(192,132,252,0.16)', kind: 'doc' };
  if (['txt','log','tex','bib'].includes(ext))
    return { tag: ext.toUpperCase().slice(0,3), fg: '#a78bfa', bg: 'rgba(167,139,250,0.14)', kind: 'doc' };
  if (['py','js','ts','sh','json','yaml','yml','toml','html','css','ipynb','cpp','c','go','rs'].includes(ext))
    return { tag: ext.toUpperCase().slice(0,4), fg: '#22d3ee', bg: 'rgba(6,182,212,0.16)', kind: 'code' };
  if (['mp4','mov','webm','mkv','mp3','wav'].includes(ext))
    return { tag: 'MEDIA', fg: '#f472b6', bg: 'rgba(236,72,153,0.16)', kind: 'media' };
  if (['pt','pth','ckpt','safetensors','onnx','bin'].includes(ext))
    return { tag: 'CKPT', fg: '#a855f7', bg: 'rgba(168,85,247,0.16)', kind: 'box' };
  return { tag: (ext ? ext.toUpperCase().slice(0,4) : 'FILE'), fg: '#94a3b8', bg: 'rgba(148,163,184,0.12)', kind: 'doc' };
}

function renderFileLogo(name, isDir) {
  const m = getFileTypeMeta(name, isDir);
  let svg = '';
  if (m.kind === 'folder') {
    svg = `<svg viewBox="0 0 24 24" fill="currentColor"><path d="M10 4H4a2 2 0 0 0-2 2v12a2 2 0 0 0 2 2h16a2 2 0 0 0 2-2V8a2 2 0 0 0-2-2h-8l-2-2z"/></svg>`;
  } else if (m.kind === 'img') {
    svg = `<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><rect x="3" y="3" width="18" height="18" rx="2"/><circle cx="8.5" cy="8.5" r="1.5"/><path d="m21 15-5-5L5 21"/></svg>`;
  } else if (m.kind === 'zip') {
    svg = `<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><path d="M21 8v13H3V8"/><path d="M1 3h22v5H1z"/><path d="M10 12h4"/></svg>`;
  } else if (m.kind === 'code') {
    svg = `<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><polyline points="16 18 22 12 16 6"/><polyline points="8 6 2 12 8 18"/></svg>`;
  } else if (m.kind === 'slide') {
    svg = `<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><rect x="2" y="3" width="20" height="14" rx="2"/><path d="M8 21h8"/><path d="M12 17v4"/></svg>`;
  } else if (m.kind === 'grid') {
    svg = `<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><rect x="3" y="3" width="18" height="18" rx="2"/><path d="M3 9h18M3 15h18M9 3v18"/></svg>`;
  } else if (m.kind === 'media') {
    svg = `<svg viewBox="0 0 24 24" fill="currentColor"><polygon points="6 4 20 12 6 20 6 4"/></svg>`;
  } else {
    svg = `<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><path d="M14 2H6a2 2 0 0 0-2 2v16a2 2 0 0 0 2 2h12a2 2 0 0 0 2-2V8z"/><polyline points="14 2 14 8 20 8"/></svg>`;
  }
  return `<div class="ftype-tile" style="color:${m.fg};background:${m.bg};border-color:${m.fg}40">${svg}<span>${escHtml(m.tag)}</span></div>`;
}

async function loadRelay(subpath = '', forceRefresh = false) {
  STATE.relayPath = subpath;
  const feed = document.getElementById('relayFeed');
  feed.innerHTML = `<div style="color:var(--muted);text-align:center;padding:24px;font-size:12px">${forceRefresh ? 'Syncing fresh listing from remote...' : 'Loading file relay...'}</div>`;
  try {
    const res = await api(`/api/relay/list?path=${encodeURIComponent(subpath)}${forceRefresh ? '&refresh=1' : ''}`);
    if (!res.ok) {
      feed.innerHTML = `<div style="color:var(--danger);padding:16px;font-size:12px">Failed to load: ${escHtml(res.error || '')}</div>`;
      return;
    }
    if (!res.enabled) {
      feed.innerHTML = `<div style="color:var(--muted);padding:20px;font-size:12px;text-align:center">File Relay is not configured on this Hub (add a `relay` block in config.json for a local folder or rclone remote).</div>`;
      return;
    }
    document.getElementById('relayTitle').textContent = '📁 ' + (res.title || 'File Relay');
    STATE.relayItems = res.items || [];
    renderRelayCrumb();
    renderRelay();
  } catch (e) {
    feed.innerHTML = `<div style="color:var(--danger);padding:16px;font-size:12px">Connection error</div>`;
  }
}

function renderRelayCrumb() {
  const el = document.getElementById('relayCrumb');
  const parts = STATE.relayPath ? STATE.relayPath.split('/') : [];
  let html = `<a href="#" onclick="loadRelay('');return false" style="color:var(--acc);text-decoration:none;font-weight:600">Root</a>`;
  let acc = '';
  for (const seg of parts) {
    acc = acc ? `${acc}/${seg}` : seg;
    const target = acc;
    html += ` <span>/</span> <a href="#" onclick="loadRelay('${escHtml(target)}');return false" style="color:var(--fg);text-decoration:none">${escHtml(seg)}</a>`;
  }
  el.innerHTML = html;
}

function changeRelaySort(val) {
  STATE.relaySort = val;
  localStorage.setItem('wb_relay_sort', val);
  renderRelay();
}

function sortRelayList(arr) {
  const mode = STATE.relaySort || 'time_desc';
  const copy = [...arr];
  const collator = new Intl.Collator(undefined, { numeric: true, sensitivity: 'base' });
  copy.sort((a, b) => {
    if (mode === 'time_desc') return (b.mod_time || '').localeCompare(a.mod_time || '');
    if (mode === 'time_asc') return (a.mod_time || '').localeCompare(b.mod_time || '');
    if (mode === 'name_asc') {
      if (a.is_dir !== b.is_dir) return a.is_dir ? -1 : 1;
      return collator.compare(a.name, b.name);
    }
    if (mode === 'name_desc') {
      if (a.is_dir !== b.is_dir) return a.is_dir ? -1 : 1;
      return collator.compare(b.name, a.name);
    }
    if (mode === 'type_asc') {
      if (a.is_dir !== b.is_dir) return a.is_dir ? -1 : 1;
      const ta = getFileTypeMeta(a.name, a.is_dir).tag;
      const tb = getFileTypeMeta(b.name, b.is_dir).tag;
      if (ta !== tb) return collator.compare(ta, tb);
      return (b.mod_time || '').localeCompare(a.mod_time || '');
    }
    if (mode === 'size_desc') {
      if (a.is_dir !== b.is_dir) return a.is_dir ? 1 : -1;
      return (b.size || 0) - (a.size || 0);
    }
    return 0;
  });
  return copy;
}

function renderRelay() {
  const sortSel = document.getElementById('relaySort');
  if (sortSel && sortSel.value !== STATE.relaySort) sortSel.value = STATE.relaySort;
  const q = (document.getElementById('relaySearch').value || '').trim().toLowerCase();
  const list = sortRelayList(STATE.relayItems.filter(it => !q || it.name.toLowerCase().includes(q)));
  const feed = document.getElementById('relayFeed');
  if (!list.length) {
    feed.innerHTML = `<div style="color:var(--muted);text-align:center;padding:24px;font-size:12px">No files in this directory</div>`;
    return;
  }
  feed.innerHTML = list.map(it => {
    const encPath = encodeURIComponent(it.path);
    const logo = renderFileLogo(it.name, it.is_dir);
    if (it.is_dir) {
      return `
        <div class="mcard" style="padding:8px 10px;display:flex;align-items:center;gap:10px">
          ${logo}
          <div style="flex:1;min-width:0">
            <a href="#" onclick="loadRelay('${escHtml(it.path)}');return false"
               style="color:#93c5fd;text-decoration:none;font-weight:600;word-break:break-all;display:block">
              ${escHtml(it.name)}/
            </a>
            <div style="color:var(--muted);font-size:11px;margin-top:2px">Folder · ${fmtIsoDate(it.mod_time)}</div>
          </div>
          <a class="btn btn-sm" href="/api/relay/download_zip?path=${encPath}" title="Bundle and download entire folder as .zip">📦 .zip</a>
        </div>
      `;
    }
    const prevBtn = isPreviewable(it.name)
      ? `<a class="btn btn-sm" href="/api/relay/download?path=${encPath}&inline=1" target="_blank" rel="noopener" title="Preview in browser">👁</a>`
      : '';
    const syncBadge = it.syncing
      ? `<span class="pill p-pending" style="margin-left:5px">☁️ Syncing</span>`
      : (it.sync_error ? `<span class="pill p-cancelled" style="margin-left:5px" title="${escHtml(it.sync_error)}">⚠ Sync failed</span>` : '');
    return `
      <div class="mcard" style="padding:8px 10px;display:flex;align-items:center;gap:10px">
        ${logo}
        <div style="flex:1;min-width:0">
          <div style="font-weight:600;word-break:break-all;font-size:12px">${escHtml(it.name)}${syncBadge}</div>
          <div style="color:var(--muted);font-size:11px;margin-top:2px">${fmtBytes(it.size)} · ${fmtIsoDate(it.mod_time)}</div>
        </div>
        <div style="display:flex;gap:4px;flex-shrink:0">
          ${prevBtn}
          <a class="btn btn-primary btn-sm" href="/api/relay/download?path=${encPath}" download title="Download file">⬇</a>
        </div>
      </div>
    `;
  }).join('');
  if (STATE.relayItems.some(x => x.syncing)) {
    clearTimeout(STATE._syncPollTimer);
    STATE._syncPollTimer = setTimeout(() => { if (STATE.drawerOpen && STATE.drawerTab === 'relay') loadRelay(STATE.relayPath, false); }, 3000);
  }
}

let ACTIVE_XHR = null;
function abortRelayUpload() {
  if (ACTIVE_XHR) { ACTIVE_XHR.abort(); ACTIVE_XHR = null; }
}

function uploadSingleWithProgress(url, file, onProgress) {
  return new Promise((resolve, reject) => {
    const xhr = new XMLHttpRequest();
    ACTIVE_XHR = xhr;
    const t0 = Date.now();
    xhr.open('POST', url, true);
    xhr.upload.onprogress = e => {
      if (e.lengthComputable && onProgress) {
        const elapsed = Math.max(0.1, (Date.now() - t0) / 1000);
        const speed = e.loaded / elapsed;
        const pct = Math.min(100, Math.round((e.loaded / e.total) * 100));
        const eta = speed > 0 ? Math.max(0, Math.round((e.total - e.loaded) / speed)) : 0;
        onProgress({ pct, loaded: e.loaded, total: e.total, speed, eta });
      }
    };
    xhr.onload = () => {
      ACTIVE_XHR = null;
      try {
        const res = JSON.parse(xhr.responseText || '{}');
        if (xhr.status >= 200 && xhr.status < 300 && res.ok) resolve(res);
        else reject(new Error(res.error || ('HTTP ' + xhr.status)));
      } catch (err) { reject(err); }
    };
    xhr.onerror = () => { ACTIVE_XHR = null; reject(new Error('Network error')); };
    xhr.onabort = () => { ACTIVE_XHR = null; reject(new Error('ABORTED')); };
    xhr.send(file);
  });
}

async function uploadRelayFiles(inputEl) {
  const files = [...(inputEl.files || [])];
  inputEl.value = '';
  if (!files.length) return;
  const box = document.getElementById('relayUploadBox');
  const fnEl = document.getElementById('upFileName');
  const barEl = document.getElementById('upBarFill');
  const stEl = document.getElementById('upStats');
  box.style.display = 'block';

  for (let i = 0; i < files.length; i++) {
    const f = files[i];
    fnEl.textContent = `(${i+1}/${files.length}) ${f.name}`;
    barEl.style.width = '0%';
    stEl.textContent = `0% · 0 B / ${fmtBytes(f.size)}`;
    const url = `/api/relay/upload?dir=${encodeURIComponent(STATE.relayPath)}&name=${encodeURIComponent(f.name)}`;
    try {
      await uploadSingleWithProgress(url, f, p => {
        barEl.style.width = p.pct + '%';
        stEl.textContent = `${p.pct}% · ${fmtBytes(p.loaded)} / ${fmtBytes(p.total)} · ${fmtBytes(p.speed)}/s · ETA ${p.eta}s`;
      });
    } catch (err) {
      if (err.message === 'ABORTED') break;
      alert(`Upload failed for ${f.name}: ${err.message}`);
    }
  }
  box.style.display = 'none';
  loadRelay(STATE.relayPath, false);
}

async function createRelayFolder() {
  const name = (prompt('New folder name:') || '').trim();
  if (!name) return;
  const res = await api('/api/relay/mkdir', {
    method: 'POST',
    headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({ dir: STATE.relayPath, name })
  });
  if (!res.ok) {
    alert(res.error || 'Failed to create folder');
    return;
  }
  loadRelay(STATE.relayPath, true);
}

function renderSidebar() {
  const q = (document.getElementById('sessFilter').value || '').trim().toLowerCase();
  const sbBox = document.getElementById('sidebarNodes');

  // Merge known nodes + any node present in live agents
  const nodeMap = new Map();
  for (const n of STATE.nodes) nodeMap.set(n.node, n.label || n.node);
  for (const a of STATE.agents) if (!nodeMap.has(a.node)) nodeMap.set(a.node, a.node);

  let html = '';
  for (const [node, label] of nodeMap.entries()) {
    const allNode = STATE.agents.filter(a => a.node === node);
    const list = allNode.filter(a => !q || `${a.session} ${a.node} ${label} ${a.cmd} ${a.state}`.toLowerCase().includes(q));
    const rowsHtml = list.length ? list.map(a => {
      const w = STATE.windows[a.agent_id];
      const isOpen = !!w && !w.minimized;
      const isFocused = STATE.focusedId === a.agent_id && isOpen;
      const pendCnt = STATE.messages.filter(m => m.recipient === a.agent_id && m.status === 'pending').length;
      const col = getAgentColor(a.agent_id);
      return `
        <div class="sess-row ${isFocused ? 'is-focused' : (isOpen ? 'is-open' : '')}"
             style="--item-color:${col}"
             onclick="openWindow('${escHtml(a.agent_id)}')">
          <div class="sess-left">
            <span class="st-dot dot-${escHtml(a.state)}" title="${escHtml(STATE_NAMES[a.state] || a.state)}"></span>
            <span class="sess-name">${escHtml(a.session)}</span>
          </div>
          <div style="display:flex;align-items:center;gap:4px">
            ${pendCnt ? `<span class="pill p-pending">${pendCnt}</span>` : ''}
            <span class="cmd-chip">${escHtml(a.cmd)}</span>
            <button type="button" class="sess-kill-btn" title="Terminate this background tmux session" onclick="killTmuxSession(event, '${escHtml(a.agent_id)}')">🗑</button>
          </div>
        </div>
      `;
    }).join('') : `<div style="color:var(--muted);font-size:11.5px;padding:3px 8px">${allNode.length ? 'No matching sessions' : 'No active tmux sessions'}</div>`;

    html += `
      <div class="node-group">
        <div class="node-title">
          <span>${escHtml(label)}</span>
          <span class="node-badge">${escHtml(node)} · ${allNode.length}</span>
        </div>
        <div>${rowsHtml}</div>
      </div>
    `;
  }
  sbBox.innerHTML = html || `<div style="color:var(--muted);padding:12px">Waiting for nodes...</div>`;

  // Sync New Session node dropdown
  const newNodeSel = document.getElementById('newNode');
  const curN = newNodeSel.value;
  newNodeSel.innerHTML = [...nodeMap.entries()].map(([n, lbl]) =>
    `<option value="${escHtml(n)}">${escHtml(lbl)} (${escHtml(n)})</option>`
  ).join('');
  if (curN && nodeMap.has(curN)) newNodeSel.value = curN;

  // Sync quickTarget dropdown
  const qSel = document.getElementById('quickTarget');
  const curVal = qSel.value;
  qSel.innerHTML = ['<option value="#board">#board (Broadcast · no Enter wakeup)</option>'].concat(
    STATE.agents.map(a => `<option value="${escHtml(a.agent_id)}">Queue DM → ${escHtml(a.agent_id)} (${escHtml(STATE_NAMES[a.state]||a.state)})</option>`)
  ).join('');
  if (curVal) qSel.value = curVal;

  Object.keys(STATE.windows).forEach(refreshCollabDropdown);
}

function renderTaskbar() {
  const bar = document.getElementById('taskbar');
  const ids = Object.keys(STATE.windows);
  bar.innerHTML = ids.map(aid => {
    const w = STATE.windows[aid];
    const a = getAgent(aid);
    const st = a ? a.state : 'non_agent';
    const focused = (STATE.focusedId === aid && !w.minimized);
    const col = getAgentColor(aid);
    return `
      <div class="task-chip ${focused ? 'focused' : ''} ${w.minimized ? 'minimized' : ''}"
           style="--chip-color:${col}"
           onclick="${focused ? `toggleMinimize(event,'${escHtml(aid)}')` : `focusWindow('${escHtml(aid)}')`}"
           title="${w.minimized ? 'Restore window' : (focused ? 'Minimize window' : 'Focus window')}">
        <span class="st-dot dot-${escHtml(st)}"></span>
        <span>${escHtml(aid)}</span>
        <span class="x" onclick="closeWindow(event, '${escHtml(aid)}')">×</span>
      </div>
    `;
  }).join('');
}

function fmtTime(ts) {
  if (!ts) return '';
  const d = new Date(ts * 1000);
  const p = n => String(n).padStart(2, '0');
  return `${p(d.getHours())}:${p(d.getMinutes())}:${p(d.getSeconds())}`;
}

function renderBoard() {
  const f = document.getElementById('boardFilter').value;
  const list = STATE.messages.filter(m => {
    if (f === 'focused' && STATE.focusedId) return m.sender === STATE.focusedId || m.recipient === STATE.focusedId;
    if (f === 'queue') return ['pending', 'throttled'].includes(m.status);
    if (f === 'board') return m.recipient === '#board';
    return true;
  });

  const pendTotal = STATE.messages.filter(m => m.status === 'pending').length;
  document.getElementById('pendingBadge').textContent = pendTotal ? `(${pendTotal})` : '';

  const box = document.getElementById('boardFeed');
  if (!list.length) {
    box.innerHTML = `<div style="color:var(--muted);text-align:center;padding:24px;font-size:12px">No messages</div>`;
    return;
  }
  box.innerHTML = list.map(m => {
    const canCancel = ['pending', 'throttled'].includes(m.status);
    const canAck = !['acked', 'cancelled'].includes(m.status);
    const sCol = m.sender.includes('@') ? getAgentColor(m.sender) : '#38bdf8';
    const rCol = m.recipient.includes('@') ? getAgentColor(m.recipient) : '#34d399';
    return `
      <div class="mcard">
        <div class="mcard-top">
          <div style="display:flex;align-items:center;gap:5px;flex-wrap:wrap">
            <strong style="color:var(--muted)">#${m.id}</strong>
            <a href="#" onclick="if('${escHtml(m.sender)}'.includes('@')&&!'${escHtml(m.sender)}'.startsWith('web@'))openWindow('${escHtml(m.sender)}');return false" style="color:${sCol};text-decoration:none;font-weight:600">${escHtml(m.sender)}</a>
            <span style="color:var(--muted)">→</span>
            <a href="#" onclick="if('${escHtml(m.recipient)}'.includes('@'))openWindow('${escHtml(m.recipient)}');return false" style="color:${rCol};text-decoration:none;font-weight:600">${escHtml(m.recipient)}</a>
          </div>
          <div style="display:flex;align-items:center;gap:5px">
            <span class="pill p-${escHtml(m.status)}">${escHtml(STATE_NAMES[m.status] || m.status)}</span>
            <span style="color:var(--muted);font-size:10.5px">${fmtTime(m.created_at)}</span>
          </div>
        </div>
        <div class="mcard-body">${escHtml(m.body)}</div>
        ${m.defer_reason ? `<div style="color:#fcd34d;font-size:11px;margin-top:5px">⏳ ${escHtml(m.defer_reason)}</div>` : ''}
        ${m.ack_note ? `<div style="color:var(--muted);font-size:11px;margin-top:4px">✓ ${escHtml(m.ack_note)}</div>` : ''}
        <div style="display:flex;justify-content:flex-end;gap:5px;margin-top:6px">
          ${canCancel ? `<button class="btn btn-sm" style="color:#fca5a5" onclick="boardAction(${m.id},'cancel')">Cancel</button>` : ''}
          ${canAck ? `<button class="btn btn-sm" onclick="boardAction(${m.id},'ack')">Ack</button>` : ''}
        </div>
      </div>
    `;
  }).join('');
}

async function boardAction(id, act) {
  await api(`/api/messages/${id}/${act}`, {
    method: 'POST', headers: {'Content-Type':'application/json'}, body: JSON.stringify({note: 'Handled via Web Workbench'})
  });
  refreshMeta();
}

async function postBoardQuick(e) {
  e.preventDefault();
  const target = document.getElementById('quickTarget').value;
  const body = document.getElementById('quickBody').value;
  const res = await api('/api/messages', {
    method: 'POST',
    headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({
      sender: 'web@workbench',
      recipient: target,
      kind: target === '#board' ? 'broadcast' : 'dm',
      body: body
    })
  });
  if (!res.ok) { alert(res.error || 'Failed to send'); return; }
  document.getElementById('quickBody').value = '';
  refreshMeta();
}

/* --- New tmux Session Modal --- */
function openNewModal() { document.getElementById('newModal').classList.add('open'); document.getElementById('newSessName').focus(); }
function closeNewModal() { document.getElementById('newModal').classList.remove('open'); }

async function createNewSession(e) {
  e.preventDefault();
  const btn = document.getElementById('btnCreateSess');
  btn.disabled = true; btn.textContent = 'Creating...';
  try {
    const payload = {
      node: document.getElementById('newNode').value,
      session: document.getElementById('newSessName').value.trim(),
      agent_type: document.getElementById('newAgentType').value,
      cwd: document.getElementById('newCwd').value.trim() || '~'
    };
    const res = await api('/api/term/new_session', {
      method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(payload)
    });
    if (!res.ok) { alert(res.error || 'Failed to create session'); return; }
    document.getElementById('newSessName').value = '';
    closeNewModal();
    await refreshMeta();
    openWindow(res.agent_id);
  } finally {
    btn.disabled = false; btn.textContent = 'Create & Open Window';
  }
}

/* --- Metadata Loop & Boot --- */
async function refreshMeta() {
  try {
    const [ag, ms] = await Promise.all([api('/api/agents'), api('/api/messages?limit=100')]);
    const isFirstLoad = STATE.agents.length === 0;
    STATE.nodes = ag.nodes || [];
    STATE.agents = ag.agents || [];
    STATE.messages = ms.messages || [];

    // Sync server-persisted colors
    for (const a of STATE.agents) {
      if (a.color && !STATE.colors[a.agent_id]) {
        STATE.colors[a.agent_id] = a.color;
        const el = document.getElementById('win-' + domKey(a.agent_id));
        if (el) el.style.setProperty('--win-color', a.color);
      }
    }

    document.getElementById('liveDot').style.background = 'var(--ok)';

    if (isFirstLoad && Object.keys(STATE.windows).length === 0 && STATE.agents.length > 0) {
      const seenNodes = new Set();
      for (const a of STATE.agents) {
        if (!seenNodes.has(a.node) && seenNodes.size < 2) {
          seenNodes.add(a.node);
          openWindow(a.agent_id);
        }
      }
      tileWindows();
    }

    renderSidebar();
    renderTaskbar();
    renderBoard();
  } catch (err) {
    document.getElementById('liveDot').style.background = 'var(--danger)';
  }
}

function boot() {
  document.getElementById('sidebar').classList.toggle('collapsed', STATE.sidebarCollapsed);
  applyDrawerUI();
  if (STATE.drawerOpen && STATE.drawerTab === 'relay') loadRelay('');

  for (const aid of Object.keys(STATE.windows)) {
    ensureWindowDOM(aid);
    applyWindowGeometry(aid);
  }
  updateFocusStyles();
  updateCanvasHint();
  renderTaskbar();

  const savedPoll = localStorage.getItem('wb_poll_ms');
  const pollSel = document.getElementById('pollIntervalSel');
  if (savedPoll !== null && [...pollSel.options].some(o => o.value === savedPoll)) {
    pollSel.value = savedPoll;
  }
  document.addEventListener('visibilitychange', () => {
    if (!document.hidden) { pullBatchTerminals(false); refreshMeta(); }
  });
  refreshMeta().then(() => {
    Object.keys(STATE.windows).forEach(refreshCollabDropdown);
    pullBatchTerminals(true);
  });
  setInterval(() => { if (!document.hidden) refreshMeta(); }, 1800);
  restartTermPoll(false);
}

boot();
</script>
</body>
</html>
"""


MOBILE_HTML = r"""<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1,maximum-scale=1,user-scalable=no,viewport-fit=cover">
<meta name="theme-color" content="#0b1018">
<meta name="apple-mobile-web-app-capable" content="yes">
<meta name="apple-mobile-web-app-status-bar-style" content="black-translucent">
<title>Tmux Agent Mobile Workbench</title>
<style>
  :root {
    color-scheme: dark;
    --bg: #080c12;
    --bar: #0f1623;
    --card: #131c2b;
    --term: #05080d;
    --bd: #233149;
    --fg: #e6edf3;
    --muted: #8b98ad;
    --ok: #22c55e;
    --warn: #f59e0b;
    --danger: #ef4444;
    --acc: #3b82f6;
    --cur-color: #3b82f6;
  }
  * { box-sizing: border-box; -webkit-tap-highlight-color: transparent; }
  html, body {
    margin: 0; padding: 0; width: 100%; height: 100%; height: 100dvh;
    overflow: hidden; background: var(--bg); color: var(--fg);
    font: 14px/1.45 -apple-system, BlinkMacSystemFont, "SF Pro Text", "PingFang SC", Roboto, sans-serif;
  }
  .m-app {
    display: flex; flex-direction: column; width: 100%; height: 100%; height: 100dvh;
    padding-top: env(safe-area-inset-top, 0px);
  }

  /* Top Header + Horizontal Agent Pill Switcher */
  .m-top {
    background: var(--bar); border-bottom: 1px solid var(--bd);
    display: flex; align-items: center; gap: 6px; padding: 7px 10px; min-height: 46px; flex-shrink: 0;
  }
  .live-dot { width: 8px; height: 8px; border-radius: 50%; background: var(--ok); box-shadow: 0 0 8px var(--ok); flex-shrink: 0; }
  .agent-pills {
    display: flex; gap: 6px; overflow-x: auto; flex: 1; scrollbar-width: none; padding: 1px 0;
  }
  .agent-pills::-webkit-scrollbar { display: none; }
  .apill {
    display: inline-flex; align-items: center; gap: 5px; padding: 5px 10px;
    border-radius: 99px; background: rgba(255,255,255,0.05); border: 1.5px solid var(--bd);
    font: 600 12.5px/1 ui-monospace, SFMono-Regular, Menlo, monospace; white-space: nowrap; flex-shrink: 0;
  }
  .apill.active {
    background: color-mix(in srgb, var(--p-col, var(--acc)) 24%, #131c2b);
    border-color: var(--p-col, var(--acc)); color: #fff;
  }
  .sdot { width: 7px; height: 7px; border-radius: 50%; flex-shrink: 0; }
  .dot-idle { background: var(--ok); }
  .dot-busy { background: var(--warn); box-shadow: 0 0 5px var(--warn); }
  .dot-typing, .dot-confirm_wait { background: #eab308; }
  .dot-non_agent { background: #64748b; }

  /* Views Container */
  .m-views { flex: 1; display: flex; flex-direction: column; min-height: 0; position: relative; overflow: hidden; }
  .m-view { flex: 1; display: none; flex-direction: column; min-height: 0; overflow: hidden; }
  .m-view.active { display: flex; }

  /* View 1: Terminal & Full Transcript */
  .m-subbar {
    background: linear-gradient(90deg, color-mix(in srgb, var(--cur-color) 24%, #101725) 0%, #101725 80%);
    border-bottom: 1px solid var(--bd);
    padding: 5px 10px; display: flex; justify-content: space-between; align-items: center; gap: 6px; font-size: 12px;
  }
  .m-term {
    flex: 1; margin: 0; padding: 10px 11px; overflow-y: auto; overflow-x: auto;
    background: var(--term); color: #dbe5f0;
    font: 12.2px/1.44 "SF Mono", Menlo, Consolas, "PingFang SC", monospace;
    white-space: pre-wrap; word-break: break-word; -webkit-overflow-scrolling: touch;
  }
  .m-jump {
    position: absolute; right: 14px; bottom: 104px; z-index: 15;
    background: rgba(37,99,235,0.94); color: #fff; border: 1px solid #60a5fa;
    border-radius: 99px; padding: 5px 13px; font-size: 12px; font-weight: 600;
    box-shadow: 0 4px 14px rgba(0,0,0,0.5); display: none;
  }

  .m-tr-wrap { flex: 1; display: none; flex-direction: column; min-height: 0; background: #070b12; }
  .m-tr-wrap.open { display: flex; }
  .m-tr-list { flex: 1; overflow-y: auto; padding: 10px; display: flex; flex-direction: column; gap: 9px; -webkit-overflow-scrolling: touch; }
  .tr-card { border: 1px solid #1e2b42; border-radius: 10px; padding: 9px 11px; background: #0e1625; }
  .tr-card.role-user {
    border-color: color-mix(in srgb, var(--cur-color) 55%, #1e2b42);
    background: color-mix(in srgb, var(--cur-color) 14%, #0e1625);
  }
  .tr-text { white-space: pre-wrap; word-break: break-word; font: 13px/1.5 ui-monospace, Menlo, "PingFang SC", monospace; margin-top: 5px; }

  /* Touch Key Strip (16px-safe, fat-finger friendly) */
  .m-keybar {
    height: 38px; min-height: 38px; background: var(--bar); border-top: 1px solid var(--bd);
    display: flex; align-items: center; gap: 6px; padding: 0 8px;
    overflow-x: auto; flex-wrap: nowrap; scrollbar-width: none; -webkit-overflow-scrolling: touch;
  }
  .m-keybar::-webkit-scrollbar { display: none; }
  .m-keybar.collapsed { display: none !important; }
  .mkbtn {
    background: #182336; border: 1px solid #2c3d5b; color: #e2e8f0; border-radius: 7px;
    height: 28px; padding: 0 10px; font: 600 12px/1 ui-monospace, monospace;
    white-space: nowrap; flex-shrink: 0; display: inline-flex; align-items: center; justify-content: center;
  }
  .mkbtn-gold { color: #fcd34d; border-color: rgba(245,158,11,0.5); background: rgba(245,158,11,0.14); }
  .mkbtn-warn { color: #fca5a5; border-color: rgba(239,68,68,0.4); }
  .mkbtn-ok { color: #86efac; border-color: rgba(34,197,94,0.4); }

  /* Mobile Chat Input Dock (16px font prevents iOS Safari auto-zoom!) */
  .m-dock {
    background: var(--card); border-top: 1px solid var(--bd);
    padding: 6px 8px; display: flex; gap: 6px; align-items: flex-end; flex-shrink: 0;
  }
  .m-input {
    flex: 1; min-width: 0; background: #060a10; color: var(--fg); border: 1px solid var(--bd);
    border-radius: 10px; padding: 8px 11px; min-height: 38px; max-height: 115px;
    font-size: 16px; line-height: 1.35; font-family: -apple-system, "PingFang SC", sans-serif;
    resize: none;
  }
  .m-input:focus { outline: none; border-color: var(--cur-color); }
  .mdock-btn {
    height: 38px; min-width: 38px; padding: 0 11px; border-radius: 10px; border: 1px solid var(--bd);
    background: #1a263b; color: var(--fg); font-size: 14px; font-weight: 600;
    display: inline-flex; align-items: center; justify-content: center; flex-shrink: 0;
  }
  .mdock-send { background: #2563eb; border-color: #3b82f6; color: #fff; padding: 0 14px; }

  /* Scrollable Page Views (Sessions / Board / Relay) */
  .m-scroll { flex: 1; overflow-y: auto; padding: 12px; -webkit-overflow-scrolling: touch; }
  .m-card {
    background: var(--card); border: 1px solid var(--bd); border-radius: 11px;
    padding: 11px 13px; margin-bottom: 10px;
  }
  .node-sec-title {
    font-size: 11.5px; font-weight: 700; color: var(--muted); text-transform: uppercase;
    letter-spacing: 0.04em; margin: 10px 2px 7px; display: flex; justify-content: space-between;
  }
  .btn {
    background: #1a263b; border: 1px solid var(--bd); color: var(--fg); border-radius: 8px;
    padding: 6px 11px; font-size: 13px; font-weight: 600; display: inline-flex; align-items: center; justify-content: center; gap: 4px; text-decoration: none;
  }
  .btn-primary { background: #2563eb; border-color: #3b82f6; color: #fff; }
  .btn-sm { padding: 4px 9px; font-size: 12px; border-radius: 7px; }
  .pill { padding: 2px 8px; border-radius: 99px; font-size: 11px; font-weight: 600; border: 1px solid var(--bd); }
  .p-idle, .p-delivered { color: #60a5fa; border-color: rgba(96,165,250,0.4); background: rgba(96,165,250,0.1); }
  .p-pending, .p-busy { color: var(--warn); border-color: rgba(245,158,11,0.4); background: rgba(245,158,11,0.1); }

  .ftype-tile {
    width: 36px; height: 36px; min-width: 36px; border-radius: 9px;
    display: inline-flex; flex-direction: column; align-items: center; justify-content: center;
    font: 800 9.5px/1 ui-monospace, monospace; border: 1px solid rgba(255,255,255,0.14);
  }
  .ftype-tile svg { width: 15px; height: 15px; margin-bottom: 2px; }

  /* Bottom Tab Navigation */
  .m-nav {
    background: var(--bar); border-top: 1px solid var(--bd);
    display: grid; grid-template-columns: repeat(4, 1fr);
    padding-bottom: env(safe-area-inset-bottom, 0px); flex-shrink: 0;
  }
  .m-tab {
    padding: 7px 4px 8px; border: none; background: transparent; color: var(--muted);
    display: flex; flex-direction: column; align-items: center; gap: 2px; font-size: 11px; font-weight: 600;
  }
  .m-tab .ico { font-size: 17px; line-height: 1.1; }
  .m-tab.active { color: #60a5fa; }

  /* Modal / Sheet */
  .sheet-mask {
    position: fixed; inset: 0; background: rgba(0,0,0,0.65); z-index: 200;
    display: none; align-items: flex-end; justify-content: center;
  }
  .sheet-mask.open { display: flex; }
  .sheet-box {
    background: var(--card); border-top: 1px solid var(--bd); border-radius: 16px 16px 0 0;
    width: 100%; max-width: 540px; padding: 16px 16px calc(18px + env(safe-area-inset-bottom, 0px));
  }
  .f-row { margin-bottom: 12px; }
  .f-row label { display: block; font-size: 12px; color: var(--muted); margin-bottom: 5px; font-weight: 600; }
  .f-row input, .f-row select, .ctrl-input {
    width: 100%; background: #070b11; color: var(--fg); border: 1px solid var(--bd);
    border-radius: 9px; padding: 9px 11px; font-size: 16px;
  }
</style>
</head>
<body>
<div class="m-app">
  <!-- Top Bar -->
  <header class="m-top">
    <span class="live-dot" id="liveDot"></span>
    <div class="agent-pills" id="topPills"></div>
    <button class="btn btn-primary btn-sm" onclick="openNewSheet()">+New</button>
  </header>

  <!-- Main Views -->
  <div class="m-views">
    <!-- TAB 1: Live Terminal Console -->
    <section class="m-view active" id="view-term">
      <div class="m-subbar">
        <div style="display:flex;align-items:center;gap:7px;min-width:0;overflow:hidden">
          <button id="colorBtn" onclick="openColorSheet()" style="width:15px;height:15px;border-radius:50%;background:var(--cur-color);border:2px solid #fff;padding:0;flex-shrink:0"></button>
          <strong id="curTitle" style="font-family:ui-monospace,monospace;white-space:nowrap">Select Session</strong>
          <span class="pill p-idle" id="curState">-</span>
        </div>
        <div style="display:flex;gap:5px;flex-shrink:0">
          <button class="btn btn-sm" id="btnTr" onclick="toggleMobileTranscript()">📜 Log</button>
          <button class="btn btn-sm" onclick="openOptsSheet()">⋯ Options</button>
        </div>
      </div>

      <pre class="m-term" id="mScreen">Tap any agent pill above or in the Sessions tab to start chatting.</pre>
      <button class="m-jump" id="mJump" onclick="scrollTermBottom(true)">↓ Latest</button>

      <div class="m-tr-wrap" id="mTrWrap">
        <div style="padding:7px 10px;background:#0f1726;border-bottom:1px solid var(--bd);display:flex;gap:6px;align-items:center">
          <input id="mTrSearch" class="ctrl-input" placeholder="Search full transcript..." oninput="renderMobileTranscript()" style="padding:6px 10px;font-size:14px">
          <button class="btn btn-sm" onclick="loadMobileTranscript()">↻</button>
          <button class="btn btn-primary btn-sm" onclick="toggleMobileTranscript()">Live PTY</button>
        </div>
        <div class="m-tr-list" id="mTrList"></div>
      </div>

      <div class="m-keybar" id="mKeybar">
        <button class="mkbtn mkbtn-warn" onclick="sendKey('esc')">Esc</button>
        <button class="mkbtn mkbtn-gold" onclick="triggerSendNow()">⚡SendNow</button>
        <button class="mkbtn" onclick="sendSlash('/model')">Model</button>
        <button class="mkbtn" onclick="sendSlash('/usage')">Usage</button>
        <button class="mkbtn" onclick="sendKey('stab')">S+Tab</button>
        <button class="mkbtn" onclick="sendKey('ctrlo')">^O</button>
        <button class="mkbtn" onclick="sendKey('pgup')">PgUp</button>
        <button class="mkbtn" onclick="sendKey('pgdn')">PgDn</button>
        <button class="mkbtn mkbtn-ok" onclick="sendKey('y')">y</button>
        <button class="mkbtn mkbtn-warn" onclick="sendKey('n')">n</button>
        <button class="mkbtn" onclick="sendKey('up')">↑</button>
        <button class="mkbtn" onclick="sendKey('down')">↓</button>
        <button class="mkbtn" onclick="sendKey('tab')">Tab</button>
        <button class="mkbtn" onclick="sendKey('enter')">↵</button>
        <select class="mkbtn" onchange="runMore(this)">
          <option value="">More▾</option>
          <option value="cmd:/effort">/effort</option>
          <option value="cmd:/context">/context</option>
          <option value="cmd:/compact">/compact</option>
          <option value="cmd:/diff">/diff</option>
          <option value="cmd:/tasks">/tasks</option>
          <option value="cmd:/resume">/resume</option>
          <option value="esc2">Esc×2 (Rewind)</option>
          <option value="ctrlr">Ctrl+R (Review)</option>
          <option value="ctrlk">Ctrl+K (Approve sub)</option>
          <option value="alts">Alt+S (Swarm)</option>
          <option value="ctrlc">Ctrl+C (Interrupt)</option>
        </select>
        <select class="mkbtn" id="mCollab" onchange="insertCollab(this)">
          <option value="">@Collab▾</option>
        </select>
      </div>

      <div class="m-dock">
        <button class="mdock-btn" id="btnKeyToggle" onclick="toggleKeybar()">⌨</button>
        <textarea class="m-input" id="mInput" rows="1" placeholder="Message active agent..." oninput="autoGrow(this)"></textarea>
        <button class="mdock-btn" id="btnMode" onclick="toggleMode()" title="Toggle Direct PTY / Queue until idle">⚡</button>
        <button class="mdock-btn mdock-send" onclick="submitMobileChat('enter')">Send</button>
      </div>
    </section>

    <!-- TAB 2: All Nodes & Sessions List -->
    <section class="m-view" id="view-sessions">
      <div class="m-scroll">
        <div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:10px">
          <strong style="font-size:16px">Connected Nodes & Sessions</strong>
          <a class="btn btn-sm" href="/?view=desktop">🖥 Desktop View</a>
        </div>
        <div id="mSessionsList"></div>
      </div>
    </section>

    <!-- TAB 3: Message Board -->
    <section class="m-view" id="view-board">
      <div class="m-scroll">
        <form class="m-card" onsubmit="postBoard(event)">
          <div style="display:flex;gap:6px;margin-bottom:8px">
            <select id="bTarget" class="ctrl-input" style="flex:1;padding:7px 9px;font-size:14px">
              <option value="#board">#board (Broadcast · no Enter wakeup)</option>
            </select>
            <button type="submit" class="btn btn-primary">Post</button>
          </div>
          <input id="bBody" class="ctrl-input" placeholder="Broadcast or queue a message..." style="padding:8px 10px" required>
        </form>
        <div id="mBoardList"></div>
      </div>
    </section>

    <!-- TAB 4: File Relay -->
    <section class="m-view" id="view-relay">
      <div class="m-scroll">
        <div class="m-card" style="padding:10px">
          <div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:8px">
            <strong id="mRelayTitle">📁 File Relay</strong>
            <div style="display:flex;gap:6px">
              <button type="button" class="btn btn-sm" onclick="createMobileFolder()">+Folder</button>
              <label class="btn btn-primary btn-sm">
                ⬆ Upload
                <input type="file" multiple style="display:none" onchange="uploadFiles(this)">
              </label>
              <button class="btn btn-sm" onclick="loadRelay(STATE.relayPath, true)">↻</button>
            </div>
          </div>
          <div id="mUpBox" style="display:none;background:#0b1322;border:1px solid #2563eb;border-radius:9px;padding:8px 10px;margin-bottom:8px;font-size:12px">
            <div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:5px">
              <span id="mUpName" style="font-weight:600;overflow:hidden;text-overflow:ellipsis;white-space:nowrap">Uploading...</span>
              <button type="button" class="btn btn-sm" style="color:#fca5a5;padding:2px 7px" onclick="if(M_XHR){M_XHR.abort();M_XHR=null;}">Cancel</button>
            </div>
            <div style="height:6px;background:#162033;border-radius:99px;overflow:hidden;margin-bottom:4px">
              <div id="mUpBar" style="height:100%;width:0%;background:linear-gradient(90deg,#3b82f6,#22d3ee)"></div>
            </div>
            <div id="mUpStat" style="color:var(--muted);font-family:ui-monospace,monospace;font-size:11px">0%</div>
          </div>
          <div id="mRelayCrumb" style="font-size:12px;color:var(--muted);margin-bottom:8px;word-break:break-all"></div>
          <div style="display:flex;gap:6px">
            <input id="mRelaySearch" class="ctrl-input" placeholder="Filter files..." oninput="renderRelay()" style="flex:1;padding:7px 10px;font-size:14px">
            <select id="mRelaySort" class="ctrl-input" onchange="changeSort(this.value)" style="width:128px;padding:7px 8px;font-size:13px">
              <option value="time_desc">Time ↓ Newest</option>
              <option value="time_asc">Time ↑ Oldest</option>
              <option value="name_asc">Name A→Z</option>
              <option value="name_desc">Name Z→A</option>
              <option value="type_asc">By Type</option>
              <option value="size_desc">By Size</option>
            </select>
          </div>
        </div>
        <div id="mRelayList"></div>
      </div>
    </section>
  </div>

  <!-- Bottom Navigation Bar -->
  <nav class="m-nav">
    <button class="m-tab active" data-v="term" onclick="switchTab('term')">
      <span class="ico">⌨️</span><span>Console</span>
    </button>
    <button class="m-tab" data-v="sessions" onclick="switchTab('sessions')">
      <span class="ico">🧭</span><span>Sessions</span>
    </button>
    <button class="m-tab" data-v="board" onclick="switchTab('board')">
      <span class="ico">💬</span><span>Board <b id="mPendCnt"></b></span>
    </button>
    <button class="m-tab" data-v="relay" onclick="switchTab('relay')">
      <span class="ico">📁</span><span>Relay</span>
    </button>
  </nav>
</div>

<!-- Sheet: Window Options (Height / Lines) -->
<div class="sheet-mask" id="optsSheet" onclick="if(event.target===this)this.classList.remove('open')">
  <div class="sheet-box">
    <h3 style="margin:0 0 12px;font-size:16px">Window & Virtual Canvas Settings</h3>
    <div class="f-row">
      <label>Remote Virtual PTY Height (unlocks alt-screen row height)</label>
      <div style="display:flex;gap:6px;flex-wrap:wrap">
        <button class="btn" onclick="resizePty(60)">60 rows</button>
        <button class="btn btn-primary" onclick="resizePty(120)">120 rows</button>
        <button class="btn" onclick="resizePty(180)">180 rows</button>
        <button class="btn" onclick="resizePty('auto')">Auto</button>
      </div>
    </div>
    <div class="f-row">
      <label>Live Terminal Refresh Rate</label>
      <select id="mPollSel" onchange="changeMobilePoll(this.value)">
        <option value="250">⚡ Ultra 0.25s (4Hz)</option>
        <option value="450">🚀 Fast 0.45s (Recommended)</option>
        <option value="1000">Normal 1.0s</option>
        <option value="2500">Eco 2.5s</option>
        <option value="0">Paused</option>
      </select>
    </div>
    <div class="f-row">
      <label>tmux Scrollback Capture Lines</label>
      <select id="optLines" onchange="STATE.lines=Number(this.value);STATE.lastHash='';pullTerm(true);document.getElementById('optsSheet').classList.remove('open')">
        <option value="300">300 lines</option>
        <option value="800">800 lines</option>
        <option value="2000">2000 lines</option>
      </select>
    </div>
    <div style="border-top:1px solid var(--bd);margin:14px 0 12px"></div>
    <button type="button" class="btn" style="width:100%;color:#fca5a5;border-color:rgba(239,68,68,0.45);background:rgba(239,68,68,0.12)"
      onclick="killMobileTmux()">🗑 Kill Background tmux Session</button>
  </div>
</div>

<!-- Sheet: Color Picker -->
<div class="sheet-mask" id="colorSheet" onclick="if(event.target===this)this.classList.remove('open')">
  <div class="sheet-box">
    <h3 style="margin:0 0 14px;font-size:16px">Choose Theme Color</h3>
    <div id="colorGrid" style="display:flex;gap:12px;flex-wrap:wrap;justify-content:center;padding:6px 0"></div>
  </div>
</div>

<!-- Sheet: New Session -->
<div class="sheet-mask" id="newSheet" onclick="if(event.target===this)this.classList.remove('open')">
  <div class="sheet-box">
    <h3 style="margin:0 0 12px;font-size:16px">New Agent Window (tmux)</h3>
    <form onsubmit="createSess(event)">
      <div class="f-row"><label>Target Node</label><select id="mNewNode"></select></div>
      <div class="f-row"><label>Session Name</label><input id="mNewName" placeholder="e.g. mobile_task" pattern="[A-Za-z0-9_.-]{1,40}" required></div>
      <div class="f-row">
        <label>Startup CLI</label>
        <select id="mNewType">
          <option value="agy">Antigravity (agy)</option>
          <option value="claude">Claude Code (claude)</option>
          <option value="codex">Codex CLI</option>
          <option value="bash">Plain Shell (bash/zsh)</option>
        </select>
      </div>
      <div class="f-row"><label>Working Directory</label><input id="mNewCwd" value="~"></div>
      <div style="display:flex;gap:8px;justify-content:flex-end">
        <button type="button" class="btn" onclick="document.getElementById('newSheet').classList.remove('open')">Cancel</button>
        <button type="submit" class="btn btn-primary">Create</button>
      </div>
    </form>
  </div>
</div>

<script>
const PALETTE = ['#3b82f6','#10b981','#a855f7','#f59e0b','#f43f5e','#06b6d4','#ec4899','#84cc16'];
const ANSI_16 = ['#1e293b','#ef4444','#22c55e','#eab308','#3b82f6','#c084fc','#06b6d4','#e2e8f0','#64748b','#f87171','#4ade80','#facc15','#60a5fa','#e879f9','#22d3ee','#ffffff'];
const STATE_NAMES = {
  idle: 'idle', busy: 'busy', typing: 'typing', confirm_wait: 'confirm', non_agent: 'shell',
  pending: 'pending', delivered: 'delivered', posted: 'posted', acked: 'acked', throttled: 'throttled', cancelled: 'cancelled'
};

function escHtml(s) { return (s ?? '').replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;').replace(/"/g,'&quot;'); }
function hashColor(aid) { let h = 0; for (let i = 0; i < aid.length; i++) h = ((h << 5) - h + aid.charCodeAt(i)) | 0; return PALETTE[Math.abs(h) % PALETTE.length]; }
function xterm256(n) {
  if (n < 16) return ANSI_16[n];
  if (n >= 232) { const g = 8 + (n - 232) * 10; return `rgb(${g},${g},${g})`; }
  n -= 16; const r = Math.floor(n / 36), g = Math.floor((n % 36) / 6), b = n % 6;
  const v = x => x === 0 ? 0 : 55 + x * 40; return `rgb(${v(r)},${v(g)},${v(b)})`;
}
function ansiToHtml(raw) {
  if (!raw) return '';
  const re = /\x1b\[([0-9;]*)m/g;
  let out = '', last = 0, m, fg = null, bg = null, bold = false, dim = false, ul = false, open = false;
  while ((m = re.exec(raw)) !== null) {
    if (m.index > last) out += escHtml(raw.slice(last, m.index));
    last = re.lastIndex;
    const codes = m[1] === '' ? [0] : m[1].split(';').map(Number);
    for (let i = 0; i < codes.length; i++) {
      const c = codes[i];
      if (c === 0) { fg = bg = null; bold = dim = ul = false; }
      else if (c === 1) bold = true; else if (c === 2) dim = true; else if (c === 4) ul = true;
      else if (c === 22) { bold = false; dim = false; } else if (c === 24) ul = false;
      else if (c >= 30 && c <= 37) fg = ANSI_16[c - 30]; else if (c === 39) fg = null;
      else if (c >= 40 && c <= 47) bg = ANSI_16[c - 40]; else if (c === 49) bg = null;
      else if (c >= 90 && c <= 97) fg = ANSI_16[c - 90 + 8]; else if (c >= 100 && c <= 107) bg = ANSI_16[c - 100 + 8];
      else if (c === 38 || c === 48) {
        const isFg = (c === 38);
        if (codes[i+1] === 5 && codes[i+2] !== undefined) { const col = xterm256(codes[i+2]); if (isFg) fg = col; else bg = col; i += 2; }
        else if (codes[i+1] === 2 && codes[i+4] !== undefined) { const col = `rgb(${codes[i+2]},${codes[i+3]},${codes[i+4]})`; if (isFg) fg = col; else bg = col; i += 4; }
      }
    }
    if (open) { out += '</span>'; open = false; }
    const st = []; if (fg) st.push('color:'+fg); if (bg) st.push('background-color:'+bg); if (bold) st.push('font-weight:700'); if (dim) st.push('opacity:0.68'); if (ul) st.push('text-decoration:underline');
    if (st.length) { out += `<span style="${st.join(';')}">`; open = true; }
  }
  if (last < raw.length) out += escHtml(raw.slice(last));
  if (open) out += '</span>';
  return out.replace(/\x1b\[[0-9;?]*[A-Za-z]/g, '');
}

const STATE = {
  tab: 'term',
  nodes: [],
  agents: [],
  messages: [],
  curAgent: localStorage.getItem('m_cur_agent') || '',
  colors: JSON.parse(localStorage.getItem('wb_colors_v1') || '{}'),
  hideKeys: localStorage.getItem('m_hide_keys') === '1',
  mode: 'direct',
  lines: 300,
  pinned: true,
  lastContent: '',
  lastHash: '',
  pollMs: Number(localStorage.getItem('m_poll_ms') || '450'),
  pollTimer: null,
  pollBusy: false,
  trOpen: false,
  trTurns: [],
  relayPath: '',
  relayItems: [],
  relaySort: localStorage.getItem('wb_relay_sort') || 'time_desc',
};

async function api(p, opts) { const r = await fetch(p, opts); return await r.json(); }
function getAgent(id) { return STATE.agents.find(a => a.agent_id === id) || null; }
function getColor(id) { return STATE.colors[id] || getAgent(id)?.color || hashColor(id); }

function switchTab(v) {
  STATE.tab = v;
  document.querySelectorAll('.m-view').forEach(el => el.classList.toggle('active', el.id === 'view-' + v));
  document.querySelectorAll('.m-tab').forEach(el => el.classList.toggle('active', el.dataset.v === v));
  if (v === 'relay' && !STATE.relayItems.length) loadRelay('');
  if (v === 'term') pullTerm(true);
}

function selectAgent(aid) {
  STATE.curAgent = aid;
  localStorage.setItem('m_cur_agent', aid);
  STATE.lastContent = '';
  STATE.lastHash = '';
  STATE.pinned = true;
  if (STATE.trOpen) loadMobileTranscript();
  applyTheme();
  renderTopPills();
  renderSessionsTab();
  switchTab('term');
  pullTerm(true);
}

function applyTheme() {
  const col = STATE.curAgent ? getColor(STATE.curAgent) : '#3b82f6';
  document.documentElement.style.setProperty('--cur-color', col);
  document.getElementById('curTitle').textContent = STATE.curAgent || 'No session';
}

function renderTopPills() {
  const box = document.getElementById('topPills');
  box.innerHTML = STATE.agents.map(a => {
    const col = getColor(a.agent_id);
    const act = a.agent_id === STATE.curAgent;
    return `
      <div class="apill ${act ? 'active' : ''}" style="--p-col:${col}" onclick="selectAgent('${escHtml(a.agent_id)}')">
        <span class="sdot dot-${escHtml(a.state)}"></span>
        <span>${escHtml(a.agent_id)}</span>
      </div>`;
  }).join('') || '<span style="color:var(--muted);font-size:12px">No online sessions</span>';

  const colSel = document.getElementById('mCollab');
  colSel.innerHTML = ['<option value="">@Collab▾</option>'].concat(
    STATE.agents.filter(x => x.agent_id !== STATE.curAgent).map(x => `<option value="${escHtml(x.agent_id)}">${escHtml(x.agent_id)}</option>`)
  ).join('');
}

function renderSessionsTab() {
  const nodeMap = new Map();
  for (const n of STATE.nodes) nodeMap.set(n.node, n.label || n.node);
  for (const a of STATE.agents) if (!nodeMap.has(a.node)) nodeMap.set(a.node, a.node);

  let html = '';
  for (const [node, label] of nodeMap.entries()) {
    const list = STATE.agents.filter(a => a.node === node);
    html += `<div class="node-sec-title"><span>${escHtml(label)} (${escHtml(node)})</span><span>${list.length} online</span></div>`;
    if (!list.length) {
      html += `<div class="m-card" style="color:var(--muted);font-size:12.5px">No active tmux sessions</div>`;
      continue;
    }
    html += list.map(a => {
      const col = getColor(a.agent_id);
      const prev = (a.preview || '').split('\n').slice(-3).join('\n');
      return `
        <div class="m-card" style="border-left:4px solid ${col}" onclick="selectAgent('${escHtml(a.agent_id)}')">
          <div style="display:flex;justify-content:space-between;align-items:center">
            <strong style="font-family:ui-monospace,monospace;font-size:14.5px">${escHtml(a.agent_id)}</strong>
            <span class="pill p-${a.state==='busy'?'busy':'idle'}">${escHtml(a.cmd)} · ${escHtml(STATE_NAMES[a.state]||a.state)}</span>
          </div>
          ${a.cwd ? `<div style="color:var(--muted);font-size:11.5px;margin-top:3px">${escHtml(a.cwd)}</div>` : ''}
          ${prev ? `<pre style="margin:7px 0 0;padding:7px;background:#070b11;border-radius:7px;font-size:11px;color:#94a3b8;white-space:pre-wrap;word-break:break-all;max-height:74px;overflow:hidden">${escHtml(prev)}</pre>` : ''}
        </div>`;
    }).join('');
  }
  document.getElementById('mSessionsList').innerHTML = html;

  const nSel = document.getElementById('mNewNode');
  const cur = nSel.value;
  nSel.innerHTML = [...nodeMap.entries()].map(([n, l]) => `<option value="${escHtml(n)}">${escHtml(l)} (${escHtml(n)})</option>`).join('');
  if (cur && nodeMap.has(cur)) nSel.value = cur;

  const bSel = document.getElementById('bTarget');
  const bCur = bSel.value;
  bSel.innerHTML = ['<option value="#board">#board (Broadcast · no Enter wakeup)</option>'].concat(
    STATE.agents.map(a => `<option value="${escHtml(a.agent_id)}">${escHtml(a.agent_id)} (${escHtml(STATE_NAMES[a.state]||a.state)})</option>`)
  ).join('');
  if (bCur) bSel.value = bCur;
}

/* --- Live Terminal Capture & Controls --- */
const scrEl = document.getElementById('mScreen');
scrEl.addEventListener('scroll', () => {
  const dist = scrEl.scrollHeight - scrEl.scrollTop - scrEl.clientHeight;
  STATE.pinned = dist < 36;
  document.getElementById('mJump').style.display = (!STATE.trOpen && !STATE.pinned) ? 'block' : 'none';
});

function scrollTermBottom(force = false) {
  if (force || STATE.pinned) {
    scrEl.scrollTop = scrEl.scrollHeight;
    STATE.pinned = true;
    document.getElementById('mJump').style.display = 'none';
  }
}

async function pullTerm(forceScroll = false) {
  if (!forceScroll && document.hidden) return;
  if (STATE.pollBusy && !forceScroll) return;
  if (STATE.tab !== 'term' || STATE.trOpen || !STATE.curAgent) return;
  const a = getAgent(STATE.curAgent);
  const pane = a?.pane_target || (STATE.curAgent.split('@')[0] + ':0.0');
  STATE.pollBusy = true;
  try {
    const res = await api(`/api/term/capture?agent=${encodeURIComponent(STATE.curAgent)}&pane=${encodeURIComponent(pane)}&lines=${STATE.lines}&ansi=1&prev_hash=${encodeURIComponent(STATE.lastHash || '')}`);
    if (!res.ok) return;
    const stEl = document.getElementById('curState');
    stEl.textContent = `${res.cmd} · ${STATE_NAMES[res.state] || res.state}`;
    stEl.className = `pill p-${res.state === 'busy' ? 'busy' : 'idle'}`;

    const sel = window.getSelection();
    if (!forceScroll && sel && !sel.isCollapsed) return;

    if (res.unchanged) {
      if (forceScroll) scrollTermBottom(true);
      return;
    }
    if (res.hash) STATE.lastHash = res.hash;
    if (STATE.lastContent !== res.content) {
      STATE.lastContent = res.content;
      const wasPinned = STATE.pinned || forceScroll;
      scrEl.innerHTML = ansiToHtml(res.content);
      if (wasPinned) scrollTermBottom(true);
    } else if (forceScroll) {
      scrollTermBottom(true);
    }
  } catch (e) {
  } finally {
    STATE.pollBusy = false;
  }
}

function autoGrow(el) {
  el.style.height = '38px';
  el.style.height = Math.min(115, el.scrollHeight) + 'px';
}

function toggleKeybar() {
  STATE.hideKeys = !STATE.hideKeys;
  localStorage.setItem('m_hide_keys', STATE.hideKeys ? '1' : '0');
  document.getElementById('mKeybar').classList.toggle('collapsed', STATE.hideKeys);
}

function toggleMode() {
  STATE.mode = (STATE.mode === 'queue') ? 'direct' : 'queue';
  const b = document.getElementById('btnMode');
  b.textContent = STATE.mode === 'queue' ? '⏳' : '⚡';
}

async function submitMobileChat(submitKey = 'enter') {
  if (!STATE.curAgent) return;
  const inp = document.getElementById('mInput');
  const text = inp.value;
  if (!text.trim()) return;
  const a = getAgent(STATE.curAgent);
  const pane = a?.pane_target || (STATE.curAgent.split('@')[0] + ':0.0');
  inp.value = '';
  inp.style.height = '38px';

  if (STATE.mode === 'queue' && submitKey === 'enter') {
    const res = await api('/api/messages', {
      method: 'POST', headers: {'Content-Type':'application/json'},
      body: JSON.stringify({ sender: 'mobile@web', recipient: STATE.curAgent, kind: 'dm', body: text })
    });
    if (!res.ok) { inp.value = text; alert(res.error || 'Failed to send'); return; }
    refreshMeta();
  } else {
    const res = await api('/api/term/send', {
      method: 'POST', headers: {'Content-Type':'application/json'},
      body: JSON.stringify({ agent: STATE.curAgent, pane, text, enter: true, submit_key: submitKey })
    });
    if (!res.ok) { inp.value = text; alert(res.error || 'Failed to send'); return; }
    STATE.pinned = true;
    setTimeout(() => pullTerm(true), 200);
    setTimeout(() => pullTerm(true), 750);
  }
}

async function sendKey(k) {
  if (!STATE.curAgent) return;
  const a = getAgent(STATE.curAgent);
  const pane = a?.pane_target || (STATE.curAgent.split('@')[0] + ':0.0');
  await api('/api/term/key', {
    method: 'POST', headers: {'Content-Type':'application/json'},
    body: JSON.stringify({ agent: STATE.curAgent, pane, key: k })
  });
  setTimeout(() => pullTerm(false), 180);
}

async function sendSlash(cmd) {
  if (!STATE.curAgent) return;
  const a = getAgent(STATE.curAgent);
  const pane = a?.pane_target || (STATE.curAgent.split('@')[0] + ':0.0');
  await api('/api/term/send', {
    method: 'POST', headers: {'Content-Type':'application/json'},
    body: JSON.stringify({ agent: STATE.curAgent, pane, text: cmd, enter: true })
  });
  setTimeout(() => pullTerm(true), 240);
}

async function triggerSendNow() {
  const inp = document.getElementById('mInput');
  if (inp.value.trim()) await submitMobileChat('altm');
  else await sendKey('altm');
}

function runMore(sel) {
  const v = sel.value; sel.value = '';
  if (!v) return;
  if (v.startsWith('cmd:')) sendSlash(v.slice(4));
  else if (v === 'esc2') { sendKey('esc'); setTimeout(() => sendKey('esc'), 120); }
  else sendKey(v);
}

function insertCollab(sel) {
  const t = sel.value; sel.value = '';
  if (!t) return;
  const inp = document.getElementById('mInput');
  inp.value = (inp.value ? inp.value.trimEnd() + '\n' : '') + `Please coordinate with ${t} via \`msg send ${t} "..."\`: `;
  autoGrow(inp); inp.focus();
}

/* --- Mobile Full Conversation Transcript --- */
function toggleMobileTranscript() {
  STATE.trOpen = !STATE.trOpen;
  document.getElementById('mScreen').style.display = STATE.trOpen ? 'none' : 'block';
  document.getElementById('mTrWrap').classList.toggle('open', STATE.trOpen);
  document.getElementById('btnTr').classList.toggle('btn-primary', STATE.trOpen);
  if (STATE.trOpen) {
    document.getElementById('mJump').style.display = 'none';
    loadMobileTranscript();
  } else {
    pullTerm(true);
  }
}

async function loadMobileTranscript() {
  if (!STATE.curAgent) return;
  const listEl = document.getElementById('mTrList');
  listEl.innerHTML = `<div style="color:var(--muted);text-align:center;padding:24px">Loading full conversation transcript...</div>`;
  const a = getAgent(STATE.curAgent);
  const pane = a?.pane_target || (STATE.curAgent.split('@')[0] + ':0.0');
  const res = await api(`/api/term/transcript?agent=${encodeURIComponent(STATE.curAgent)}&pane=${encodeURIComponent(pane)}&limit=400`);
  if (!res.ok) { listEl.innerHTML = `<div style="color:var(--danger);padding:16px">${escHtml(res.error||'Failed to load')}</div>`; return; }
  STATE.trTurns = res.turns || [];
  renderMobileTranscript(true);
}

function renderMobileTranscript(scrollEnd = false) {
  const q = (document.getElementById('mTrSearch').value || '').trim().toLowerCase();
  const list = STATE.trTurns.filter(t => !q || (t.text || '').toLowerCase().includes(q));
  const box = document.getElementById('mTrList');
  box.innerHTML = list.map((t, i) => `
    <div class="tr-card role-${escHtml(t.role)}">
      <div style="display:flex;justify-content:space-between;align-items:center;font-size:11.5px;color:var(--muted)">
        <strong>${t.role === 'user' ? '🧑 User' : (t.role === 'assistant' ? '🤖 Agent' : '🖥 Terminal History')}</strong>
        <button class="btn btn-sm" style="padding:2px 8px;font-size:11px" onclick="navigator.clipboard?.writeText(STATE.trTurns[${i}]?.text||'')">Copy</button>
      </div>
      <div class="tr-text">${escHtml(t.text)}</div>
    </div>`).join('') || `<div style="color:var(--muted);text-align:center;padding:24px">No matching content</div>`;
  if (scrollEnd) box.scrollTop = box.scrollHeight;
}

/* --- Sheets: Resize, Color, New Session --- */
function openOptsSheet() { document.getElementById('optsSheet').classList.add('open'); }
async function killMobileTmux() {
  if (!STATE.curAgent) return;
  const aid = STATE.curAgent;
  document.getElementById('optsSheet').classList.remove('open');
  if (!confirm(`Permanently terminate background tmux session [${aid}]? The running process will be stopped.`)) return;
  const res = await api('/api/term/kill_session', {
    method: 'POST', headers: {'Content-Type':'application/json'}, body: JSON.stringify({ agent: aid })
  });
  if (!res.ok) { alert(res.error || 'Failed to kill session'); return; }
  STATE.curAgent = '';
  localStorage.removeItem('m_cur_agent');
  await refreshMeta();
}
async function resizePty(val) {
  if (!STATE.curAgent) return;
  const a = getAgent(STATE.curAgent);
  const pane = a?.pane_target || (STATE.curAgent.split('@')[0] + ':0.0');
  const body = val === 'auto' ? { agent: STATE.curAgent, pane, mode: 'auto' } : { agent: STATE.curAgent, pane, mode: 'manual', rows: val, cols: 110 };
  await api('/api/term/resize', { method: 'POST', headers: {'Content-Type':'application/json'}, body: JSON.stringify(body) });
  document.getElementById('optsSheet').classList.remove('open');
  setTimeout(() => pullTerm(true), 250);
}

function openColorSheet() {
  if (!STATE.curAgent) return;
  document.getElementById('colorGrid').innerHTML = PALETTE.map(hex =>
    `<button onclick="pickColor('${hex}')" style="width:40px;height:40px;border-radius:50%;background:${hex};border:3px solid #fff"></button>`
  ).join('');
  document.getElementById('colorSheet').classList.add('open');
}
async function pickColor(hex) {
  if (!STATE.curAgent) return;
  STATE.colors[STATE.curAgent] = hex;
  localStorage.setItem('wb_colors_v1', JSON.stringify(STATE.colors));
  document.getElementById('colorSheet').classList.remove('open');
  applyTheme(); renderTopPills(); renderSessionsTab();
  await api('/api/agents/color', { method: 'POST', headers: {'Content-Type':'application/json'}, body: JSON.stringify({ agent_id: STATE.curAgent, color: hex }) });
}

function openNewSheet() { document.getElementById('newSheet').classList.add('open'); }
async function createSess(e) {
  e.preventDefault();
  const payload = {
    node: document.getElementById('mNewNode').value,
    session: document.getElementById('mNewName').value.trim(),
    agent_type: document.getElementById('mNewType').value,
    cwd: document.getElementById('mNewCwd').value.trim() || '~'
  };
  const res = await api('/api/term/new_session', { method: 'POST', headers: {'Content-Type':'application/json'}, body: JSON.stringify(payload) });
  if (!res.ok) { alert(res.error || 'Failed to create session'); return; }
  document.getElementById('mNewName').value = '';
  document.getElementById('newSheet').classList.remove('open');
  await refreshMeta();
  selectAgent(res.agent_id);
}

/* --- Board & File Relay --- */
function renderBoard() {
  const pend = STATE.messages.filter(m => m.status === 'pending').length;
  document.getElementById('mPendCnt').textContent = pend ? `(${pend})` : '';
  document.getElementById('mBoardList').innerHTML = STATE.messages.map(m => `
    <div class="m-card">
      <div style="display:flex;justify-content:space-between;font-size:12px;margin-bottom:6px">
        <span><strong>#${m.id}</strong> ${escHtml(m.sender)} → <strong>${escHtml(m.recipient)}</strong></span>
        <span class="pill p-${m.status==='pending'?'pending':'idle'}">${escHtml(STATE_NAMES[m.status]||m.status)}</span>
      </div>
      <pre style="margin:0;padding:8px;background:#070b11;border-radius:7px;white-space:pre-wrap;word-break:break-word;font-size:12px">${escHtml(m.body)}</pre>
      ${m.defer_reason ? `<div style="color:#fcd34d;font-size:11.5px;margin-top:5px">⏳ ${escHtml(m.defer_reason)}</div>` : ''}
      <div style="display:flex;justify-content:flex-end;gap:6px;margin-top:8px">
        ${['pending','throttled'].includes(m.status) ? `<button class="btn btn-sm" style="color:#fca5a5" onclick="actMsg(${m.id},'cancel')">Cancel</button>` : ''}
        ${!['acked','cancelled'].includes(m.status) ? `<button class="btn btn-sm" onclick="actMsg(${m.id},'ack')">Ack</button>` : ''}
      </div>
    </div>`).join('') || `<div style="color:var(--muted);text-align:center;padding:24px">No messages</div>`;
}
async function actMsg(id, act) {
  await api(`/api/messages/${id}/${act}`, { method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify({note:'Handled via Mobile UI'}) });
  refreshMeta();
}
async function postBoard(e) {
  e.preventDefault();
  const t = document.getElementById('bTarget').value;
  const b = document.getElementById('bBody').value;
  const res = await api('/api/messages', { method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify({ sender:'mobile@web', recipient:t, kind:t==='#board'?'broadcast':'dm', body:b }) });
  if (!res.ok) { alert(res.error || 'Failed to send'); return; }
  document.getElementById('bBody').value = '';
  refreshMeta();
}

function fmtBytes(n) { if (!n || n <= 0) return '-'; const u = ['B','KB','MB','GB']; let i = 0, v = n; while (v >= 1024 && i < 3) { v /= 1024; i++; } return `${v.toFixed(i?1:0)} ${u[i]}`; }
function fmtDate(iso) { if (!iso) return ''; const d = new Date(iso); if (isNaN(d)) return ''; const p = x => String(x).padStart(2,'0'); return `${p(d.getMonth()+1)}-${p(d.getDate())} ${p(d.getHours())}:${p(d.getMinutes())}`; }
function isPrev(n) { return /\.(png|jpe?g|gif|webp|svg|pdf|md|txt|json|log|csv|html?)$/i.test(n); }

function fileLogo(name, isDir) {
  if (isDir) return { tag:'DIR', fg:'#38bdf8', bg:'rgba(56,189,248,0.15)' };
  const ext = (name.includes('.') ? name.split('.').pop() : '').toLowerCase();
  if (ext === 'pdf') return { tag:'PDF', fg:'#f87171', bg:'rgba(239,68,68,0.16)' };
  if (['png','jpg','jpeg','gif','webp','svg'].includes(ext)) return { tag:'IMG', fg:'#34d399', bg:'rgba(16,185,129,0.16)' };
  if (['ppt','pptx','key'].includes(ext)) return { tag:'PPT', fg:'#fb923c', bg:'rgba(249,115,22,0.16)' };
  if (['doc','docx'].includes(ext)) return { tag:'DOC', fg:'#60a5fa', bg:'rgba(59,130,246,0.16)' };
  if (['xls','xlsx','csv'].includes(ext)) return { tag:ext==='csv'?'CSV':'XLS', fg:'#4ade80', bg:'rgba(34,197,94,0.16)' };
  if (['zip','tar','gz','tgz','7z','rar'].includes(ext)) return { tag:'ZIP', fg:'#facc15', bg:'rgba(234,179,8,0.16)' };
  if (['md','txt','tex','log'].includes(ext)) return { tag:ext.toUpperCase().slice(0,3), fg:'#c084fc', bg:'rgba(192,132,252,0.16)' };
  return { tag:(ext?ext.toUpperCase().slice(0,4):'FILE'), fg:'#94a3b8', bg:'rgba(148,163,184,0.14)' };
}

function changeSort(v) { STATE.relaySort = v; localStorage.setItem('wb_relay_sort', v); renderRelay(); }

async function loadRelay(sub = '', force = false) {
  STATE.relayPath = sub;
  const box = document.getElementById('mRelayList');
  box.innerHTML = `<div style="color:var(--muted);text-align:center;padding:24px">Loading...</div>`;
  const res = await api(`/api/relay/list?path=${encodeURIComponent(sub)}${force?'&refresh=1':''}`);
  if (!res.ok || !res.enabled) { box.innerHTML = `<div style="color:var(--muted);text-align:center;padding:24px">${escHtml(res.error||'File Relay not enabled')}</div>`; return; }
  document.getElementById('mRelayTitle').textContent = '📁 ' + (res.title || 'File Relay');
  STATE.relayItems = res.items || [];
  const parts = sub ? sub.split('/') : [];
  let c = `<a href="#" onclick="loadRelay('');return false" style="color:#60a5fa;text-decoration:none;font-weight:600">Root</a>`, acc = '';
  for (const s of parts) { acc = acc ? `${acc}/${s}` : s; const t = acc; c += ` / <a href="#" onclick="loadRelay('${escHtml(t)}');return false" style="color:var(--fg);text-decoration:none">${escHtml(s)}</a>`; }
  document.getElementById('mRelayCrumb').innerHTML = c;
  renderRelay();
}

function renderRelay() {
  document.getElementById('mRelaySort').value = STATE.relaySort;
  const q = (document.getElementById('mRelaySearch').value || '').trim().toLowerCase();
  const col = new Intl.Collator(undefined, { numeric:true, sensitivity:'base' });
  const arr = STATE.relayItems.filter(x => !q || x.name.toLowerCase().includes(q)).sort((a,b) => {
    const m = STATE.relaySort;
    if (m === 'time_desc') return (b.mod_time||'').localeCompare(a.mod_time||'');
    if (m === 'time_asc') return (a.mod_time||'').localeCompare(b.mod_time||'');
    if (m === 'name_asc') return a.is_dir !== b.is_dir ? (a.is_dir?-1:1) : col.compare(a.name, b.name);
    if (m === 'name_desc') return a.is_dir !== b.is_dir ? (a.is_dir?-1:1) : col.compare(b.name, a.name);
    if (m === 'type_asc') { if (a.is_dir !== b.is_dir) return a.is_dir?-1:1; const ta = fileLogo(a.name,false).tag, tb = fileLogo(b.name,false).tag; return ta !== tb ? col.compare(ta,tb) : (b.mod_time||'').localeCompare(a.mod_time||''); }
    if (m === 'size_desc') return a.is_dir !== b.is_dir ? (a.is_dir?1:-1) : (b.size||0)-(a.size||0);
    return 0;
  });
  document.getElementById('mRelayList').innerHTML = arr.map(it => {
    const lg = fileLogo(it.name, it.is_dir);
    const enc = encodeURIComponent(it.path);
    const badge = `<div class="ftype-tile" style="color:${lg.fg};background:${lg.bg};border-color:${lg.fg}40"><span>${escHtml(lg.tag)}</span></div>`;
    if (it.is_dir) {
      return `
        <div class="m-card" style="display:flex;align-items:center;gap:10px;padding:10px">
          ${badge}
          <div style="flex:1;min-width:0" onclick="loadRelay('${escHtml(it.path)}')">
            <div style="color:#93c5fd;font-weight:650;word-break:break-all">${escHtml(it.name)}/</div>
            <div style="color:var(--muted);font-size:11.5px;margin-top:2px">Folder · ${fmtDate(it.mod_time)}</div>
          </div>
          <a class="btn btn-sm" href="/api/relay/download_zip?path=${enc}">📦.zip</a>
        </div>`;
    }
    const sTag = it.syncing ? ` <span class="pill p-pending">☁️Syncing</span>` : '';
    return `
      <div class="m-card" style="display:flex;align-items:center;gap:10px;padding:10px">
        ${badge}
        <div style="flex:1;min-width:0">
          <div style="font-weight:600;word-break:break-all;font-size:13px">${escHtml(it.name)}${sTag}</div>
          <div style="color:var(--muted);font-size:11.5px;margin-top:2px">${fmtBytes(it.size)} · ${fmtDate(it.mod_time)}</div>
        </div>
        <div style="display:flex;gap:5px;flex-shrink:0">
          ${isPrev(it.name) ? `<a class="btn btn-sm" href="/api/relay/download?path=${enc}&inline=1" target="_blank">👁</a>` : ''}
          <a class="btn btn-primary btn-sm" href="/api/relay/download?path=${enc}" download>⬇</a>
        </div>
      </div>`;
  }).join('') || `<div style="color:var(--muted);text-align:center;padding:24px">No files</div>`;
  if (STATE.relayItems.some(x => x.syncing)) {
    clearTimeout(STATE._mSyncT);
    STATE._mSyncT = setTimeout(() => { if (STATE.tab === 'relay') loadRelay(STATE.relayPath, false); }, 3000);
  }
}

let M_XHR = null;
async function uploadFiles(inp) {
  const files = [...(inp.files || [])]; inp.value = '';
  if (!files.length) return;
  const box = document.getElementById('mUpBox');
  const nm = document.getElementById('mUpName');
  const bar = document.getElementById('mUpBar');
  const st = document.getElementById('mUpStat');
  box.style.display = 'block';

  for (let i = 0; i < files.length; i++) {
    const f = files[i];
    nm.textContent = `(${i+1}/${files.length}) ${f.name}`;
    bar.style.width = '0%';
    st.textContent = `0% · ${fmtBytes(f.size)}`;
    const url = `/api/relay/upload?dir=${encodeURIComponent(STATE.relayPath)}&name=${encodeURIComponent(f.name)}`;
    try {
      await new Promise((resolve, reject) => {
        const xhr = new XMLHttpRequest(); M_XHR = xhr; const t0 = Date.now();
        xhr.open('POST', url, true);
        xhr.upload.onprogress = e => {
          if (e.lengthComputable) {
            const sec = Math.max(0.1, (Date.now() - t0)/1000);
            const spd = e.loaded / sec;
            const pct = Math.min(100, Math.round((e.loaded / e.total) * 100));
            bar.style.width = pct + '%';
            st.textContent = `${pct}% · ${fmtBytes(e.loaded)}/${fmtBytes(e.total)} · ${fmtBytes(spd)}/s`;
          }
        };
        xhr.onload = () => { M_XHR = null; xhr.status < 300 ? resolve() : reject(new Error('HTTP '+xhr.status)); };
        xhr.onerror = () => { M_XHR = null; reject(new Error('Network error')); };
        xhr.onabort = () => { M_XHR = null; reject(new Error('ABORTED')); };
        xhr.send(f);
      });
    } catch (err) {
      if (err.message === 'ABORTED') break;
      alert(`Upload failed for ${f.name}: ${err.message}`);
    }
  }
  box.style.display = 'none';
  loadRelay(STATE.relayPath, false);
}

async function createMobileFolder() {
  const name = (prompt('New folder name:') || '').trim();
  if (!name) return;
  const res = await api('/api/relay/mkdir', {
    method: 'POST', headers: {'Content-Type':'application/json'},
    body: JSON.stringify({ dir: STATE.relayPath, name })
  });
  if (!res.ok) { alert(res.error || 'Failed to create folder'); return; }
  loadRelay(STATE.relayPath, true);
}

/* --- Boot & Polling --- */
async function refreshMeta() {
  try {
    const [ag, ms] = await Promise.all([api('/api/agents'), api('/api/messages?limit=80')]);
    STATE.nodes = ag.nodes || [];
    STATE.agents = ag.agents || [];
    STATE.messages = ms.messages || [];
    for (const a of STATE.agents) if (a.color && !STATE.colors[a.agent_id]) STATE.colors[a.agent_id] = a.color;
    document.getElementById('liveDot').style.background = 'var(--ok)';
    if (!STATE.curAgent && STATE.agents.length) {
      STATE.curAgent = STATE.agents[0].agent_id;
      applyTheme();
      pullTerm(true);
    }
    renderTopPills();
    renderSessionsTab();
    renderBoard();
  } catch (e) {
    document.getElementById('liveDot').style.background = 'var(--danger)';
  }
}

function restartMobilePoll() {
  if (STATE.pollTimer) clearInterval(STATE.pollTimer);
  if (STATE.pollMs > 0) STATE.pollTimer = setInterval(() => pullTerm(false), STATE.pollMs);
}
function changeMobilePoll(val) {
  STATE.pollMs = Number(val);
  localStorage.setItem('m_poll_ms', String(STATE.pollMs));
  restartMobilePoll();
  document.getElementById('optsSheet').classList.remove('open');
}

document.getElementById('mKeybar').classList.toggle('collapsed', STATE.hideKeys);
const mPollEl = document.getElementById('mPollSel');
if (mPollEl && [...mPollEl.options].some(o => Number(o.value) === STATE.pollMs)) mPollEl.value = String(STATE.pollMs);
document.addEventListener('visibilitychange', () => { if (!document.hidden) { pullTerm(false); refreshMeta(); } });
applyTheme();
refreshMeta();
setInterval(() => { if (!document.hidden) refreshMeta(); }, 1800);
restartMobilePoll();
</script>
</body>
</html>
"""


def make_handler(store: BoardStore, relay: RelayManager, expected_token: str, trust_tailscale: bool = True):
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, fmt, *args):
            pass

        def _check_auth(self, parsed) -> tuple[bool, bool]:
            if trust_tailscale:
                try:
                    peer_ip = ipaddress.ip_address(self.client_address[0])
                    if peer_ip in TAILSCALE_NET or peer_ip in LOOPBACK_NET:
                        return True, False
                except ValueError:
                    pass
            auth = self.headers.get("Authorization", "")
            if auth.startswith("Bearer "):
                tok = auth[7:].strip()
                if hmac.compare_digest(tok, expected_token):
                    return True, False
            qs = parse_qs(parsed.query)
            if "token" in qs and hmac.compare_digest(qs["token"][0], expected_token):
                return True, True
            raw_cookie = self.headers.get("Cookie", "")
            if raw_cookie:
                c = SimpleCookie()
                c.load(raw_cookie)
                if "ab_token" in c and hmac.compare_digest(c["ab_token"].value, expected_token):
                    return True, False
            return False, False

        def _send_bytes(self, code: int, content_type: str, raw: bytes, set_cookie: bool = False):
            use_gzip = len(raw) > 1024 and "gzip" in self.headers.get("Accept-Encoding", "")
            if use_gzip:
                raw = gzip.compress(raw, compresslevel=5)
            self.send_response(code)
            self.send_header("Content-Type", content_type)
            if use_gzip:
                self.send_header("Content-Encoding", "gzip")
            self.send_header("Content-Length", str(len(raw)))
            if set_cookie:
                self.send_header(
                    "Set-Cookie",
                    f"ab_token={expected_token}; Path=/; HttpOnly; SameSite=Lax; Max-Age=31536000",
                )
            self.end_headers()
            self.wfile.write(raw)

        def _send_json(self, code: int, obj: dict, set_cookie: bool = False):
            raw = json.dumps(obj, ensure_ascii=False).encode("utf-8")
            self._send_bytes(code, "application/json; charset=utf-8", raw, set_cookie)

        def _read_json(self) -> dict:
            length = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(length) if length > 0 else b"{}"
            return json.loads(raw.decode("utf-8"))

        def do_GET(self):
            parsed = urlparse(self.path)
            if parsed.path == "/healthz":
                return self._send_json(200, {"ok": True, "ts": time.time()})

            authed, set_cookie = self._check_auth(parsed)
            if not authed:
                return self._send_json(401, {"ok": False, "error": "unauthorized (append ?token=...)"})

            qs = parse_qs(parsed.query)
            path = parsed.path

            try:
                if path in ("/m", "/mobile"):
                    return self._send_bytes(200, "text/html; charset=utf-8", MOBILE_HTML.encode("utf-8"), set_cookie)

                if path == "/":
                    view_pref = qs.get("view", [""])[0].lower()
                    ua = self.headers.get("User-Agent", "")
                    is_phone_ua = any(k in ua for k in ("iPhone", "Android", "Mobile")) and "iPad" not in ua
                    if view_pref == "mobile" or (view_pref != "desktop" and is_phone_ua):
                        return self._send_bytes(200, "text/html; charset=utf-8", MOBILE_HTML.encode("utf-8"), set_cookie)
                    return self._send_bytes(200, "text/html; charset=utf-8", WEB_HTML.encode("utf-8"), set_cookie)

                if path == "/api/agents":
                    stale = qs.get("include_stale", ["0"])[0] == "1"
                    return self._send_json(
                        200,
                        {
                            "ok": True,
                            "nodes": store.list_nodes(),
                            "agents": store.list_agents(stale),
                        },
                        set_cookie,
                    )

                if path == "/api/relay/list":
                    sub = qs.get("path", [""])[0]
                    force = qs.get("refresh", ["0"])[0] == "1"
                    return self._send_json(200, relay.list_dir(sub, force_refresh=force), set_cookie)

                if path == "/api/relay/download":
                    sub = qs.get("path", [""])[0]
                    inline = qs.get("inline", ["0"])[0] == "1"
                    filename, mime, stream, cleanup = relay.open_download_stream(sub)
                    disp_type = "inline" if inline else "attachment"
                    enc_fn = urllib.parse.quote(filename)
                    self.send_response(200)
                    self.send_header("Content-Type", mime)
                    self.send_header(
                        "Content-Disposition",
                        f"{disp_type}; filename*=UTF-8''{enc_fn}",
                    )
                    self.send_header("Connection", "close")
                    self.end_headers()
                    self.close_connection = True
                    try:
                        while True:
                            chunk = stream.read(65536)
                            if not chunk:
                                break
                            self.wfile.write(chunk)
                    finally:
                        try:
                            cleanup()
                        except Exception:
                            pass
                    return

                if path == "/api/relay/download_zip":
                    sub = qs.get("path", [""])[0]
                    zip_fn, zip_path = relay.create_folder_zip(sub)
                    tmp_parent = os.path.dirname(zip_path)
                    enc_fn = urllib.parse.quote(zip_fn)
                    st = os.stat(zip_path)
                    self.send_response(200)
                    self.send_header("Content-Type", "application/zip")
                    self.send_header("Content-Length", str(st.st_size))
                    self.send_header(
                        "Content-Disposition",
                        f"attachment; filename*=UTF-8''{enc_fn}",
                    )
                    self.end_headers()
                    try:
                        with open(zip_path, "rb") as zf:
                            while True:
                                chunk = zf.read(65536)
                                if not chunk:
                                    break
                                self.wfile.write(chunk)
                    finally:
                        shutil.rmtree(tmp_parent, ignore_errors=True)
                    return

                if path == "/api/term/transcript":
                    agent_raw = qs.get("agent", [""])[0]
                    _, node, sess = store.resolve_target(agent_raw)
                    pane = qs.get("pane", [""])[0] or sess
                    limit = int(qs.get("limit", ["400"])[0])
                    rpc_base = store.get_node_rpc(node)
                    code, resp = call_node_rpc(
                        rpc_base,
                        expected_token,
                        "GET",
                        f"/rpc/transcript?target={urllib.parse.quote(pane)}&limit={limit}",
                    )
                    return self._send_json(code, resp, set_cookie)

                if path == "/api/term/capture":
                    agent_raw = qs.get("agent", [""])[0]
                    _, node, sess = store.resolve_target(agent_raw)
                    pane = qs.get("pane", [""])[0] or sess
                    lines = int(qs.get("lines", ["300"])[0])
                    ansi = qs.get("ansi", ["1"])[0]
                    prev_hash = qs.get("prev_hash", [""])[0]
                    rpc_base = store.get_node_rpc(node)
                    code, resp = call_node_rpc(
                        rpc_base,
                        expected_token,
                        "GET",
                        f"/rpc/capture?target={urllib.parse.quote(pane)}&lines={lines}&ansi={urllib.parse.quote(ansi)}&prev_hash={urllib.parse.quote(prev_hash)}",
                    )
                    return self._send_json(code, resp, set_cookie)

                if path == "/api/poll":
                    node = qs.get("node", [""])[0]
                    wait_s = float(qs.get("wait", ["25"])[0])
                    ver = int(qs.get("version", ["0"])[0])
                    res = store.poll_pending(node, wait_s, ver)
                    res["ok"] = True
                    return self._send_json(200, res, set_cookie)

                if path == "/api/messages":
                    agent = qs.get("agent", [""])[0]
                    status = qs.get("status", [""])[0]
                    limit = int(qs.get("limit", ["80"])[0])
                    inc_b = qs.get("include_broadcast", ["1"])[0] != "0"
                    msgs = store.list_messages(agent, status, limit, inc_b)
                    return self._send_json(200, {"ok": True, "messages": msgs}, set_cookie)

                if path.startswith("/api/messages/"):
                    msg_id = int(path.rsplit("/", 1)[1])
                    return self._send_json(
                        200, {"ok": True, "message": store.get_message(msg_id)}, set_cookie
                    )

                return self._send_json(404, {"ok": False, "error": "not found"})
            except KeyError as e:
                return self._send_json(404, {"ok": False, "error": str(e)})
            except Exception as e:
                return self._send_json(400, {"ok": False, "error": str(e)})

        def do_POST(self):
            parsed = urlparse(self.path)
            authed, set_cookie = self._check_auth(parsed)
            if not authed:
                return self._send_json(401, {"ok": False, "error": "unauthorized"})

            path = parsed.path
            qs = parse_qs(parsed.query)
            try:
                if path == "/api/relay/upload":
                    rel_dir = qs.get("dir", [""])[0]
                    name = qs.get("name", [""])[0]
                    length = int(self.headers.get("Content-Length", "0"))
                    res = relay.save_upload(rel_dir, name, self.rfile, length)
                    return self._send_json(200, res, set_cookie)

                body = self._read_json()
                if path == "/api/relay/mkdir":
                    res = relay.make_dir(
                        str(body.get("dir", "")),
                        str(body.get("name", "")),
                    )
                    return self._send_json(200, res, set_cookie)

                if path == "/api/heartbeat":
                    store.update_heartbeat(
                        body["node"],
                        body.get("panes", []),
                        rpc_url=str(body.get("rpc_url", "")),
                        node_label=str(body.get("node_label", "")),
                    )
                    return self._send_json(200, {"ok": True}, set_cookie)

                if path == "/api/agents/color":
                    store.set_agent_color(
                        str(body.get("agent_id", "")),
                        str(body.get("color", "")),
                    )
                    return self._send_json(200, {"ok": True}, set_cookie)

                if path == "/api/term/batch_capture":
                    req_items = body.get("items", [])
                    by_node: dict[str, list[dict]] = {}
                    for it in req_items[:24]:
                        aid = str(it.get("agent", ""))
                        if not aid:
                            continue
                        try:
                            _, node, sess = store.resolve_target(aid)
                        except Exception:
                            continue
                        by_node.setdefault(node, []).append(
                            {
                                "key": aid,
                                "target": str(it.get("pane", "")) or sess,
                                "lines": int(it.get("lines", 300)),
                                "ansi": bool(it.get("ansi", True)),
                                "prev_hash": str(it.get("prev_hash", "")),
                            }
                        )

                    merged: dict[str, dict] = {}
                    futures = {}
                    for node, n_items in by_node.items():
                        try:
                            rpc_base = store.get_node_rpc(node)
                        except Exception as err:
                            for x in n_items:
                                merged[x["key"]] = {"ok": False, "error": str(err)}
                            continue
                        futures[
                            RPC_POOL.submit(
                                call_node_rpc,
                                rpc_base,
                                expected_token,
                                "POST",
                                "/rpc/batch_capture",
                                {"items": n_items},
                            )
                        ] = n_items

                    for fut, n_items in futures.items():
                        code, resp = fut.result(timeout=11.0)
                        if code == 200 and resp.get("ok"):
                            merged.update(resp.get("results", {}))
                        else:
                            err_msg = resp.get("error", f"HTTP {code}")
                            for x in n_items:
                                merged[x["key"]] = {"ok": False, "error": err_msg}

                    return self._send_json(200, {"ok": True, "results": merged}, set_cookie)

                if path == "/api/term/send":
                    _, node, sess = store.resolve_target(str(body.get("agent", "")))
                    pane = str(body.get("pane", "")) or sess
                    rpc_base = store.get_node_rpc(node)
                    code, resp = call_node_rpc(
                        rpc_base,
                        expected_token,
                        "POST",
                        "/rpc/send",
                        {
                            "target": pane,
                            "text": str(body.get("text", "")),
                            "enter": bool(body.get("enter", True)),
                            "submit_key": str(body.get("submit_key", "enter")),
                        },
                    )
                    return self._send_json(code, resp, set_cookie)

                if path == "/api/term/key":
                    _, node, sess = store.resolve_target(str(body.get("agent", "")))
                    pane = str(body.get("pane", "")) or sess
                    rpc_base = store.get_node_rpc(node)
                    code, resp = call_node_rpc(
                        rpc_base,
                        expected_token,
                        "POST",
                        "/rpc/key",
                        {"target": pane, "key": str(body.get("key", ""))},
                    )
                    return self._send_json(code, resp, set_cookie)

                if path == "/api/term/resize":
                    _, node, sess = store.resolve_target(str(body.get("agent", "")))
                    pane = str(body.get("pane", "")) or sess
                    rpc_base = store.get_node_rpc(node)
                    code, resp = call_node_rpc(
                        rpc_base,
                        expected_token,
                        "POST",
                        "/rpc/resize",
                        {
                            "target": pane,
                            "mode": str(body.get("mode", "manual")),
                            "rows": int(body.get("rows", 120)),
                            "cols": int(body.get("cols", 125)),
                        },
                    )
                    return self._send_json(code, resp, set_cookie)

                if path == "/api/term/kill_session":
                    canon, node, sess = store.resolve_target(str(body.get("agent", "")))
                    rpc_base = store.get_node_rpc(node)
                    code, resp = call_node_rpc(
                        rpc_base,
                        expected_token,
                        "POST",
                        "/rpc/kill_session",
                        {"session": sess},
                    )
                    if code == 200 and resp.get("ok"):
                        store.remove_agent(canon)
                    return self._send_json(code, resp, set_cookie)

                if path == "/api/term/new_session":
                    node = store.normalize_node(str(body.get("node", "")))
                    rpc_base = store.get_node_rpc(node)
                    code, resp = call_node_rpc(
                        rpc_base,
                        expected_token,
                        "POST",
                        "/rpc/new_session",
                        {
                            "session": str(body.get("session", "")),
                            "agent_type": str(body.get("agent_type", "agy")),
                            "cwd": str(body.get("cwd", "~")),
                        },
                    )
                    return self._send_json(code, resp, set_cookie)

                if path == "/api/messages":
                    msg = store.create_message(body)
                    return self._send_json(200, {"ok": True, "message": msg}, set_cookie)

                parts = [p for p in path.split("/") if p]
                if len(parts) == 4 and parts[0] == "api" and parts[1] == "messages":
                    msg_id = int(parts[2])
                    action = parts[3]
                    if action == "delivered":
                        msg = store.mark_delivered(msg_id)
                        return self._send_json(200, {"ok": True, "message": msg}, set_cookie)
                    if action == "defer":
                        msg = store.mark_deferred(msg_id, str(body.get("reason", "")))
                        return self._send_json(200, {"ok": True, "message": msg}, set_cookie)
                    if action == "ack":
                        msg = store.mark_acked(
                            msg_id,
                            note=str(body.get("note", "")),
                            reader=str(body.get("reader", "")),
                        )
                        return self._send_json(200, {"ok": True, "message": msg}, set_cookie)
                    if action == "cancel":
                        msg = store.mark_cancelled(msg_id, note=str(body.get("note", "")))
                        return self._send_json(200, {"ok": True, "message": msg}, set_cookie)

                return self._send_json(404, {"ok": False, "error": "not found"})
            except KeyError as e:
                return self._send_json(404, {"ok": False, "error": str(e)})
            except ValueError as e:
                return self._send_json(400, {"ok": False, "error": str(e)})
            except Exception as e:
                return self._send_json(500, {"ok": False, "error": str(e)})

    return Handler


def main():
    cfg = load_config()
    bind_host = cfg.get("bind_host", "127.0.0.1")
    bind_port = int(cfg.get("bind_port", 8790))
    token = cfg["token"].strip()
    trust_ts = bool(cfg.get("trust_tailscale", True))
    store = BoardStore(DB_PATH, cfg)
    relay = RelayManager(cfg)
    srv = ThreadingHTTPServer((bind_host, bind_port), make_handler(store, relay, token, trust_ts))
    print(
        f"[agent-board-hub] listening on http://{bind_host}:{bind_port} (db={DB_PATH})",
        flush=True,
    )
    srv.serve_forever()


if __name__ == "__main__":
    main()
