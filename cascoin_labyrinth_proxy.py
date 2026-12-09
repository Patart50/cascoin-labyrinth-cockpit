#!/usr/bin/env python3
"""
===============================================================================
Nom du script   : cascoin_labyrinth_proxy.py
Identification  : cascoin_labyrinth_proxy (client_name Redis)
Rôle            : Pont HTTP local (port 8067) calibré sur les champs exacts de
                  Cascoin Core v3.3.0.0 (getlabyrinthinfo, getnetworklabyrinthinfo,
                  getmousecost, walletcandecryptrialto + debug.log).
Dépendances     : Bibliothèque standard Python 3 (Redis optionnel).
===============================================================================
"""

import base64
import json
import os
import re
import threading
import time
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

HOST = "127.0.0.1"
PORT = 8067
POLL_INTERVAL_SEC = 4.0
NET_LAB_INTERVAL_SEC = 20.0
RPC_TIMEOUT_SEC = 8.0

CASCOIN_DIR = Path.home() / ".cascoin"
CONF_PATH = CASCOIN_DIR / "cascoin.conf"
DEBUG_LOG_PATH = CASCOIN_DIR / "debug.log"
HTML_PATH = Path(__file__).resolve().parent / "index.html"

# Constantes Cascoin Core v3.3 (75 s / bloc)
BLOCK_SECONDS = 75
MATURATION_BLOCKS_REF = 1152
ACTIVE_LIFESPAN_BLOCKS_REF = 16128

REDIS_HOST = "127.0.0.1"
REDIS_PORT = 6379
REDIS_CLIENT_NAME = "cascoin_labyrinth_proxy"

RE_BUSY_MICE = re.compile(
    r"^(\d{4}-\d{2}-\d{2}\s+\d{2}:\d{2}:\d{2}).*?BusyMice:\s*(.*?)\((\d+)\s+mice checked with\s+(\d+)\s+threads in\s+(\d+)ms\)"
)
RE_UPDATE_TIP = re.compile(
    r"^(\d{4}-\d{2}-\d{2}\s+\d{2}:\d{2}:\d{2}).*?UpdateTip:\s+new best=([0-9a-f]+)\s+height=(\d+).*?progress=([0-9.]+)"
)
LOG_KEYWORDS = ("UpdateTip", "Labyrinth", "BusyMice", "BCTDatabase", "TestBlockValidity", "Mined", "ERROR")


def init_redis():
    try:
        import redis  # type: ignore

        client = redis.Redis(
            host=REDIS_HOST,
            port=REDIS_PORT,
            decode_responses=True,
            client_name=REDIS_CLIENT_NAME,
            socket_connect_timeout=1,
            socket_timeout=1,
        )
        client.ping()
        return client
    except Exception:
        return None


REDIS_CLIENT = init_redis()
CACHE_LOCK = threading.Lock()
NET_LAB_CACHE = {"ts": 0.0, "data": None, "mouse_cost": 0.02}
LATEST_PAYLOAD = {
    "timestamp": int(time.time()),
    "rpc_ok": False,
    "rpc_error": "Initialisation...",
    "rpc_port": 22223,
    "height": None,
    "connections": None,
    "balance": None,
    "immature_balance": None,
    "wallet_lock_state": "unknown",
    "active_mice": 0,
    "immature_mice": 0,
    "bct_count": 0,
    "blocks_found": 0,
    "total_cost": 0.0,
    "total_rewards": 0.0,
    "next_mature": None,
    "next_expire": None,
    "threads": None,
    "check_ms": None,
    "network_mature": None,
    "network_immature": None,
    "global_index": None,
    "cheese_stash": None,
    "mouse_cost": 0.02,
    "bcts": [],
    "logs": [],
}


def load_rpc_config():
    cfg = {
        "rpcuser": os.environ.get("CAS_RPC_USER", ""),
        "rpcpassword": os.environ.get("CAS_RPC_PASS", ""),
        "rpcport": int(os.environ.get("CAS_RPC_PORT", "62457")),
        "rpchost": os.environ.get("CAS_RPC_HOST", "127.0.0.1"),
    }
    if CONF_PATH.exists():
        try:
            for raw_line in CONF_PATH.read_text(encoding="utf-8", errors="replace").splitlines():
                line = raw_line.strip()
                if not line or line.startswith("#") or "=" not in line:
                    continue
                k, v = line.split("=", 1)
                k, v = k.strip().lower(), v.strip()
                if k == "rpcuser":
                    cfg["rpcuser"] = v
                elif k == "rpcpassword":
                    cfg["rpcpassword"] = v
                elif k == "rpcport" and v.isdigit():
                    cfg["rpcport"] = int(v)
        except OSError:
            pass
    return cfg


def rpc_call(cfg, method, params=None, timeout=RPC_TIMEOUT_SEC):
    if not cfg["rpcuser"] or not cfg["rpcpassword"]:
        return None, "rpcuser/rpcpassword absents de ~/.cascoin/cascoin.conf"
    url = f"http://{cfg['rpchost']}:{cfg['rpcport']}/"
    payload = json.dumps({"jsonrpc": "1.0", "id": "cockpit", "method": method, "params": params or []}).encode("utf-8")
    token = base64.b64encode(f"{cfg['rpcuser']}:{cfg['rpcpassword']}".encode("utf-8")).decode("ascii")
    req = urllib.request.Request(
        url,
        data=payload,
        headers={"Content-Type": "text/plain", "Authorization": f"Basic {token}"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            body = json.loads(resp.read().decode("utf-8", errors="replace"))
            if body.get("error"):
                return None, str(body["error"])
            return body.get("result"), None
    except urllib.error.HTTPError as e:
        return None, f"HTTP {e.code}"
    except Exception as e:
        return None, str(e)


def format_duration(seconds):
    if seconds is None or seconds < 0:
        return "—"
    total_min = int(round(seconds / 60))
    days, rem = divmod(total_min, 1440)
    hours, mins = divmod(rem, 60)
    if days > 0:
        return f"{days}j {hours:02d}h {mins:02d}m"
    if hours > 0:
        return f"{hours}h {mins:02d}m"
    return f"{mins}m"


def parse_debug_log(max_bytes=131072):
    data = {
        "mice_checked": None,
        "threads": None,
        "check_ms": None,
        "last_scan_time": None,
        "log_height": None,
        "recent_logs": [],
    }
    if not DEBUG_LOG_PATH.exists():
        return data
    try:
        size = DEBUG_LOG_PATH.stat().st_size
        with DEBUG_LOG_PATH.open("rb") as f:
            if size > max_bytes:
                f.seek(size - max_bytes)
            chunk = f.read().decode("utf-8", errors="replace")
    except OSError:
        return data

    lines = chunk.splitlines()
    if size > max_bytes and lines:
        lines = lines[1:]

    filtered = []
    for line in lines:
        m_busy = RE_BUSY_MICE.search(line)
        if m_busy:
            data["last_scan_time"] = m_busy.group(1)
            data["mice_checked"] = int(m_busy.group(3))
            data["threads"] = int(m_busy.group(4))
            data["check_ms"] = int(m_busy.group(5))
        m_tip = RE_UPDATE_TIP.search(line)
        if m_tip:
            data["log_height"] = int(m_tip.group(3))
        if any(k in line for k in LOG_KEYWORDS):
            filtered.append(line)

    data["recent_logs"] = filtered[-40:]
    return data


def normalize_bct(item):
    raw_status = str(item.get("mouse_status", "unknown")).strip().lower()
    if raw_status in ("immature", "resting"):
        phase = "immature"
    elif raw_status in ("dead", "expired"):
        phase = "expired"
    else:
        phase = "mature"

    total_blocks_left = int(item.get("blocks_left", 0))

    # Dans Cascoin v3.3, blocks_left = blocs jusqu'à expiration finale (16128 = seuil mature)
    if phase == "immature":
        phase_blocks_left = max(0, total_blocks_left - ACTIVE_LIFESPAN_BLOCKS_REF)
        progress_pct = round(max(0.0, min(100.0, (MATURATION_BLOCKS_REF - phase_blocks_left) / MATURATION_BLOCKS_REF * 100.0)), 1)
    elif phase == "mature":
        phase_blocks_left = max(0, total_blocks_left)
        progress_pct = round(max(0.0, min(100.0, phase_blocks_left / ACTIVE_LIFESPAN_BLOCKS_REF * 100.0)), 1)
    else:
        phase_blocks_left = 0
        progress_pct = 0.0

    return {
        "txid": str(item.get("txid", "")),
        "count": int(item.get("mice_count", 0)),
        "status": raw_status,
        "phase": phase,
        "blocks_left": phase_blocks_left,
        "total_blocks_left": total_blocks_left,
        "time_left_str": format_duration(phase_blocks_left * BLOCK_SECONDS),
        "progress_pct": progress_pct,
        "cost": float(item.get("mice_fee_paid", 0.0)),
        "rewards": float(item.get("rewards_paid", 0.0)),
        "blocks_found": int(item.get("blocks_found", 0)),
        "address": str(item.get("cheese_address", "")),
    }


def collect_live_data():
    cfg = load_rpc_config()
    log_data = parse_debug_log()

    bc_info, bc_err = rpc_call(cfg, "getblockchaininfo")
    net_info, _ = rpc_call(cfg, "getnetworkinfo")
    wallet_info, _ = rpc_call(cfg, "getwalletinfo")
    can_decrypt_rialto, _ = rpc_call(cfg, "walletcandecryptrialto")

    rpc_ok = bc_info is not None
    height = bc_info.get("blocks") if rpc_ok else log_data["log_height"]

    # Cache 20 s pour les stats réseau Labyrinthe + coût d'une souris
    now = time.time()
    if rpc_ok and (now - NET_LAB_CACHE["ts"] >= NET_LAB_INTERVAL_SEC or NET_LAB_CACHE["data"] is None):
        net_lab, _ = rpc_call(cfg, "getnetworklabyrinthinfo", [False], timeout=10.0)
        mc_res, _ = rpc_call(cfg, "getmousecost")
        if isinstance(net_lab, dict):
            NET_LAB_CACHE["data"] = net_lab
            NET_LAB_CACHE["ts"] = now
        if isinstance(mc_res, (int, float)) and mc_res > 0:
            NET_LAB_CACHE["mouse_cost"] = float(mc_res)

    net_lab = NET_LAB_CACHE["data"] or {}
    mouse_cost = NET_LAB_CACHE["mouse_cost"]
    network_mature = net_lab.get("mature_mice_count")
    network_immature = net_lab.get("immature_mice_count")
    cheese_pot_sat = net_lab.get("cheese_pot")
    cheese_stash = (cheese_pot_sat / 1e8) if isinstance(cheese_pot_sat, (int, float)) else None

    global_index = None
    if isinstance(network_mature, (int, float)) and cheese_stash and cheese_stash > 0:
        global_index = round((network_mature * mouse_cost) / cheese_stash * 100.0)

    # Lots BCT et résumé du portefeuille
    lab_info, _ = rpc_call(cfg, "getlabyrinthinfo", [False]) if rpc_ok else (None, None)
    summary = lab_info.get("summary", {}) if isinstance(lab_info, dict) else {}
    raw_mice = lab_info.get("mice", []) if isinstance(lab_info, dict) else []

    bcts = [normalize_bct(x) for x in raw_mice]
    order_map = {"immature": 0, "mature": 1, "expired": 2}
    bcts.sort(key=lambda b: (order_map.get(b["phase"], 9), b["blocks_left"]))

    active_mice = int(summary.get("mature_mice", log_data["mice_checked"] or 0))
    immature_mice = int(summary.get("immature_mice", 0))

    immature_lots = [b for b in bcts if b["phase"] == "immature"]
    mature_lots = [b for b in bcts if b["phase"] == "mature"]
    next_mature = immature_lots[0] if immature_lots else None
    next_expire = mature_lots[0] if mature_lots else None

    unlocked_until = wallet_info.get("unlocked_until") if isinstance(wallet_info, dict) else None
    if not rpc_ok:
        wallet_lock_state = "unknown"
    elif unlocked_until is None:
        wallet_lock_state = "unencrypted"
    elif unlocked_until > 0:
        wallet_lock_state = "full"
    elif can_decrypt_rialto is True:
        wallet_lock_state = "labyrinth"
    else:
        wallet_lock_state = "locked"

    payload = {
        "timestamp": int(time.time()),
        "rpc_ok": rpc_ok,
        "rpc_error": bc_err,
        "rpc_port": cfg["rpcport"],
        "height": height,
        "connections": net_info.get("connections") if isinstance(net_info, dict) else None,
        "balance": wallet_info.get("balance") if isinstance(wallet_info, dict) else None,
        "immature_balance": wallet_info.get("immature_balance") if isinstance(wallet_info, dict) else None,
        "wallet_lock_state": wallet_lock_state,
        "active_mice": active_mice,
        "immature_mice": immature_mice,
        "mice_checked_log": log_data["mice_checked"],
        "bct_count": len(bcts),
        "blocks_found": int(summary.get("blocks_found", 0)),
        "total_cost": float(summary.get("mice_fee_paid", 0.0)),
        "total_rewards": float(summary.get("rewards_paid", 0.0)),
        "next_mature": {
            "count": next_mature["count"],
            "blocks_left": next_mature["blocks_left"],
            "time_left_str": next_mature["time_left_str"],
        } if next_mature else None,
        "next_expire": {
            "count": next_expire["count"],
            "blocks_left": next_expire["blocks_left"],
            "time_left_str": next_expire["time_left_str"],
        } if next_expire else None,
        "threads": log_data["threads"],
        "check_ms": log_data["check_ms"],
        "network_mature": network_mature,
        "network_immature": network_immature,
        "global_index": global_index,
        "cheese_stash": cheese_stash,
        "mouse_cost": mouse_cost,
        "bcts": bcts,
        "logs": log_data["recent_logs"],
    }

    if REDIS_CLIENT is not None:
        try:
            REDIS_CLIENT.set("cascoin:labyrinth:live", json.dumps(payload), ex=30)
        except Exception:
            pass

    return payload


def background_collector(stop_event):
    global LATEST_PAYLOAD
    while not stop_event.is_set():
        try:
            fresh = collect_live_data()
            with CACHE_LOCK:
                LATEST_PAYLOAD = fresh
        except Exception as e:
            print(f"[WARN] Erreur collecte : {e}")
        stop_event.wait(POLL_INTERVAL_SEC)


class ReusableThreadingHTTPServer(ThreadingHTTPServer):
    allow_reuse_address = True
    daemon_threads = True


class CockpitHandler(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        return

    def _send_json(self, status, obj):
        raw = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        try:
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Access-Control-Allow-Origin", "*")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def do_GET(self):
        if self.path.startswith("/api/live"):
            with CACHE_LOCK:
                snapshot = LATEST_PAYLOAD
            self._send_json(200, snapshot)
            return

        if self.path in ("/", "/index.html"):
            if not HTML_PATH.exists():
                self.send_error(404, "index.html introuvable")
                return
            raw = HTML_PATH.read_bytes()
            try:
                self.send_response(200)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)
            except (BrokenPipeError, ConnectionResetError):
                pass
            return

        self.send_error(404, "Route inconnue")


if __name__ == "__main__":
    stop_event = threading.Event()
    threading.Thread(target=background_collector, args=(stop_event,), daemon=True).start()
    server = ReusableThreadingHTTPServer((HOST, PORT), CockpitHandler)
    print(f"[OK] Cockpit Labyrinthe Cascoin v3.3.0.0 actif sur http://{HOST}:{PORT}")
    print(f"     Redis ({REDIS_CLIENT_NAME}) : {'connecté' if REDIS_CLIENT else 'inactif'}")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        stop_event.set()
        server.server_close()
