#!/usr/bin/env python3
"""
===============================================================================
Nom du script   : cascoin_labyrinth_proxy.py
Identification  : cascoin_labyrinth_proxy (client_name Redis)
Rôle            : Pont HTTP local (port 8067) calibré sur les champs exacts de
                  Cascoin Core v3.3.0.0 (getlabyrinthinfo, getnetworklabyrinthinfo,
                  getmousecost + debug.log).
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
from urllib.parse import urlparse

HOST = "127.0.0.1"
PORT = 8067
POLL_INTERVAL_SEC = 4.0
NET_LAB_INTERVAL_SEC = 20.0
RPC_TIMEOUT_SEC = 8.0
REDIS_RETRY_SEC = 60.0

CASCOIN_DIR = Path.home() / ".cascoin"
CONF_PATH = CASCOIN_DIR / "cascoin.conf"
COOKIE_PATH = CASCOIN_DIR / ".cookie"
DEBUG_LOG_PATH = CASCOIN_DIR / "debug.log"
HTML_PATH = Path(__file__).resolve().parent / "index.html"

DEFAULT_RPC_PORT = 62457

# Constantes Cascoin Core v3.3 (75 s / bloc)
BLOCK_SECONDS = 75
MATURATION_BLOCKS_REF = 1152
ACTIVE_LIFESPAN_BLOCKS_REF = 16128
# Ratio on-chain : 75 % de blocs Labyrinthe / 25 % PoW (864 blocs Labyrinthe / jour)
LABYRINTH_SHARE = 0.75

ALLOWED_HOSTS = {f"127.0.0.1:{PORT}", f"localhost:{PORT}"}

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


# --------------------------------------------------------------------------- #
# Utilitaires
# --------------------------------------------------------------------------- #
def _int(v, default=0):
    try:
        return int(v)
    except (TypeError, ValueError):
        return default


def _float(v, default=0.0):
    try:
        return float(v)
    except (TypeError, ValueError):
        return default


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


# --------------------------------------------------------------------------- #
# Redis (optionnel, reconnexion périodique)
# --------------------------------------------------------------------------- #
_redis_state = {"client": None, "last_try": 0.0}


def get_redis():
    if _redis_state["client"] is not None:
        return _redis_state["client"]
    now = time.time()
    if now - _redis_state["last_try"] < REDIS_RETRY_SEC:
        return None
    _redis_state["last_try"] = now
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
        _redis_state["client"] = client
        return client
    except Exception:
        return None


def redis_publish(payload):
    client = get_redis()
    if client is None:
        return
    try:
        client.set("cascoin:labyrinth:live", json.dumps(payload), ex=30)
    except Exception:
        _redis_state["client"] = None  # on retentera plus tard


# --------------------------------------------------------------------------- #
# RPC
# --------------------------------------------------------------------------- #
def load_rpc_config():
    cfg = {
        "rpcuser": os.environ.get("CAS_RPC_USER", ""),
        "rpcpassword": os.environ.get("CAS_RPC_PASS", ""),
        "rpcport": _int(os.environ.get("CAS_RPC_PORT"), DEFAULT_RPC_PORT),
        "rpchost": os.environ.get("CAS_RPC_HOST", "127.0.0.1"),
    }
    if CONF_PATH.exists():
        try:
            for raw_line in CONF_PATH.read_text(encoding="utf-8", errors="replace").splitlines():
                line = raw_line.strip()
                if not line or line.startswith(("#", "[")) or "=" not in line:
                    continue
                k, v = line.split("=", 1)
                k, v = k.strip().lower(), v.strip()
                if k == "rpcuser":
                    cfg["rpcuser"] = v
                elif k == "rpcpassword":
                    cfg["rpcpassword"] = v
                elif k == "rpcport" and v.isdigit():
                    cfg["rpcport"] = int(v)
                elif k == "rpcconnect" and v:
                    cfg["rpchost"] = v
        except OSError:
            pass

    # Repli sur l'authentification par cookie
    if (not cfg["rpcuser"] or not cfg["rpcpassword"]) and COOKIE_PATH.exists():
        try:
            user, pwd = COOKIE_PATH.read_text(encoding="utf-8").strip().split(":", 1)
            cfg["rpcuser"], cfg["rpcpassword"] = user, pwd
        except (OSError, ValueError):
            pass
    return cfg


def rpc_call(cfg, method, params=None, timeout=RPC_TIMEOUT_SEC):
    if not cfg["rpcuser"] or not cfg["rpcpassword"]:
        return None, "Identifiants RPC absents (cascoin.conf ou .cookie)"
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
    except urllib.error.HTTPError as e:
        # Le nœud renvoie HTTP 500 + JSON avec le vrai message d'erreur
        try:
            err = json.loads(e.read().decode("utf-8", errors="replace")).get("error") or {}
            msg = err.get("message") if isinstance(err, dict) else str(err)
            return None, f"{method} : {msg or f'HTTP {e.code}'}"
        except Exception:
            return None, f"{method} : HTTP {e.code}"
    except Exception as e:
        return None, f"{method} : {e}"

    err = body.get("error")
    if err:
        msg = err.get("message") if isinstance(err, dict) else str(err)
        return None, f"{method} : {msg}"
    return body.get("result"), None


# --------------------------------------------------------------------------- #
# debug.log
# --------------------------------------------------------------------------- #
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
        lines = lines[1:]  # première ligne probablement tronquée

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


# --------------------------------------------------------------------------- #
# Lots BCT
# --------------------------------------------------------------------------- #
def normalize_bct(item):
    raw_status = str(item.get("mouse_status", "unknown")).strip().lower()
    if raw_status in ("immature", "resting"):
        phase = "immature"
    elif raw_status in ("mature", "active", "adventure"):
        phase = "mature"
    elif raw_status in ("dead", "expired"):
        phase = "expired"
    else:
        phase = "unknown"

    total_blocks_left = _int(item.get("blocks_left"), 0)

    # Cascoin v3.3 : blocks_left = blocs jusqu'à l'expiration finale.
    # Un lot immature a donc blocks_left > 16128 (ex. 16450 -> 322 blocs avant maturité).
    # Repli défensif si une version renvoyait directement les blocs avant maturité.
    if phase == "immature":
        if total_blocks_left > ACTIVE_LIFESPAN_BLOCKS_REF:
            phase_blocks_left = total_blocks_left - ACTIVE_LIFESPAN_BLOCKS_REF
        else:
            phase_blocks_left = total_blocks_left
        phase_blocks_left = min(phase_blocks_left, MATURATION_BLOCKS_REF)
        progress_pct = round((MATURATION_BLOCKS_REF - phase_blocks_left) / MATURATION_BLOCKS_REF * 100.0, 1)
    elif phase == "mature":
        phase_blocks_left = max(0, min(total_blocks_left, ACTIVE_LIFESPAN_BLOCKS_REF))
        progress_pct = round(phase_blocks_left / ACTIVE_LIFESPAN_BLOCKS_REF * 100.0, 1)
    else:
        phase_blocks_left = 0
        progress_pct = None

    return {
        "txid": str(item.get("txid", "")),
        "count": _int(item.get("mice_count"), 0),
        "status": raw_status,
        "phase": phase,
        "blocks_left": phase_blocks_left,
        "total_blocks_left": total_blocks_left,
        "time_left_str": format_duration(phase_blocks_left * BLOCK_SECONDS),
        "progress_pct": progress_pct,
        "cost": _float(item.get("mice_fee_paid")),
        "rewards": _float(item.get("rewards_paid")),
        "profit": _float(item.get("profit")),
        "blocks_found": _int(item.get("blocks_found"), 0),
        "community_contrib": bool(item.get("community_contrib", False)),
        "address": str(item.get("cheese_address", "")),
    }


# --------------------------------------------------------------------------- #
# Collecte
# --------------------------------------------------------------------------- #
NET_LAB_CACHE = {"ts": 0.0, "data": None, "mouse_cost": None}


def base_payload(cfg, log_data):
    return {
        "timestamp": int(time.time()),
        "rpc_ok": False,
        "rpc_error": None,
        "rpc_port": cfg["rpcport"],
        "height": log_data["log_height"],
        "connections": None,
        "balance": None,
        "immature_balance": None,
        "wallet_lock_state": "unknown",
        "active_mice": log_data["mice_checked"],
        "immature_mice": None,
        "mice_checked_log": log_data["mice_checked"],
        "bct_count": None,
        "blocks_found": None,
        "total_cost": None,
        "total_rewards": None,
        "next_mature": None,
        "next_expire": None,
        "threads": log_data["threads"],
        "check_ms": log_data["check_ms"],
        "last_scan_time": log_data["last_scan_time"],
        "network_mature": None,
        "network_immature": None,
        "global_index": None,
        "cheese_stash": None,
        "mouse_cost": NET_LAB_CACHE["mouse_cost"],
        "constants": {
            "block_seconds": BLOCK_SECONDS,
            "maturation_blocks": MATURATION_BLOCKS_REF,
            "lifespan_blocks": ACTIVE_LIFESPAN_BLOCKS_REF,
            "labyrinth_share": LABYRINTH_SHARE,
        },
        "bcts": [],
        "logs": log_data["recent_logs"],
    }


def collect_live_data():
    cfg = load_rpc_config()
    log_data = parse_debug_log()
    payload = base_payload(cfg, log_data)

    bc_info, bc_err = rpc_call(cfg, "getblockchaininfo")
    if not isinstance(bc_info, dict):
        # Nœud injoignable : on s'arrête là (pas d'empilement de timeouts)
        payload["rpc_error"] = bc_err
        return payload

    payload["rpc_ok"] = True
    payload["height"] = bc_info.get("blocks")

    net_info, _ = rpc_call(cfg, "getnetworkinfo")
    wallet_info, _ = rpc_call(cfg, "getwalletinfo")
    if isinstance(net_info, dict):
        payload["connections"] = net_info.get("connections")
    if isinstance(wallet_info, dict):
        payload["balance"] = wallet_info.get("balance")
        payload["immature_balance"] = wallet_info.get("immature_balance")
        unlocked_until = wallet_info.get("unlocked_until")
        if unlocked_until is None:
            payload["wallet_lock_state"] = "unencrypted"
        elif _int(unlocked_until) > 0:
            payload["wallet_lock_state"] = "unlocked"
        else:
            # unlocked_until = 0 : verrouillé, sauf si ouvert via
            # walletpassphrase_labyrinth_rialto (Labyrinthe + Rialto uniquement)
            can_lab, _ = rpc_call(cfg, "walletcandecryptrialto")
            payload["wallet_lock_state"] = "labyrinth" if can_lab is True else "locked"

    # Stats réseau Labyrinthe + coût d'une souris (cache 20 s)
    now = time.time()
    if now - NET_LAB_CACHE["ts"] >= NET_LAB_INTERVAL_SEC or NET_LAB_CACHE["data"] is None:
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
    cheese_stash = net_lab.get("cheese_pot")  # déjà en CAS
    cheese_stash = float(cheese_stash) if isinstance(cheese_stash, (int, float)) else None

    payload["network_mature"] = network_mature
    payload["network_immature"] = net_lab.get("immature_mice_count")
    payload["cheese_stash"] = cheese_stash
    payload["mouse_cost"] = mouse_cost
    if isinstance(network_mature, (int, float)) and mouse_cost and cheese_stash and cheese_stash > 0:
        payload["global_index"] = round((network_mature * mouse_cost) / cheese_stash * 100.0)

    # Lots BCT du portefeuille
    lab_info, lab_err = rpc_call(cfg, "getlabyrinthinfo", [False])
    if not isinstance(lab_info, dict):
        payload["rpc_error"] = lab_err
        return payload

    summary = lab_info.get("summary") or {}
    bcts = [normalize_bct(x) for x in (lab_info.get("mice") or []) if isinstance(x, dict)]
    order_map = {"immature": 0, "mature": 1, "unknown": 2, "expired": 3}
    bcts.sort(key=lambda b: (order_map.get(b["phase"], 9), b["blocks_left"]))

    immature_lots = [b for b in bcts if b["phase"] == "immature"]
    mature_lots = [b for b in bcts if b["phase"] == "mature"]

    def short(b):
        return {"count": b["count"], "blocks_left": b["blocks_left"], "time_left_str": b["time_left_str"]} if b else None

    payload.update({
        "active_mice": _int(summary.get("mature_mice"), sum(b["count"] for b in mature_lots)),
        "immature_mice": _int(summary.get("immature_mice"), sum(b["count"] for b in immature_lots)),
        "bct_count": len(bcts),
        "blocks_found": _int(summary.get("blocks_found"), sum(b["blocks_found"] for b in bcts)),
        "total_cost": _float(summary.get("mice_fee_paid"), sum(b["cost"] for b in bcts)),
        "total_rewards": _float(summary.get("rewards_paid"), sum(b["rewards"] for b in bcts)),
        "next_mature": short(immature_lots[0] if immature_lots else None),
        "next_expire": short(mature_lots[0] if mature_lots else None),
        "bcts": bcts,
    })
    return payload


# --------------------------------------------------------------------------- #
# Boucle de fond
# --------------------------------------------------------------------------- #
CACHE_LOCK = threading.Lock()
_init_cfg = load_rpc_config()
LATEST_PAYLOAD = base_payload(_init_cfg, parse_debug_log())
LATEST_PAYLOAD["rpc_error"] = "Initialisation..."
COLLECTOR_STATE = {"last_error": None}


def background_collector(stop_event):
    global LATEST_PAYLOAD
    while not stop_event.is_set():
        try:
            fresh = collect_live_data()
            COLLECTOR_STATE["last_error"] = None
            redis_publish(fresh)
            with CACHE_LOCK:
                LATEST_PAYLOAD = fresh
        except Exception as e:
            COLLECTOR_STATE["last_error"] = str(e)
            print(f"[WARN] Erreur collecte : {e}")
        stop_event.wait(POLL_INTERVAL_SEC)


# --------------------------------------------------------------------------- #
# HTTP
# --------------------------------------------------------------------------- #
class ReusableThreadingHTTPServer(ThreadingHTTPServer):
    allow_reuse_address = True
    daemon_threads = True


class CockpitHandler(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        return

    def _host_ok(self):
        # Protection contre le DNS rebinding
        return self.headers.get("Host", "") in ALLOWED_HOSTS

    def _send(self, status, raw, ctype):
        try:
            self.send_response(status)
            self.send_header("Content-Type", ctype)
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            # CORS uniquement pour la page ouverte en file:// (Origin: null)
            if self.headers.get("Origin") == "null":
                self.send_header("Access-Control-Allow-Origin", "null")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def do_GET(self):
        if not self._host_ok():
            self.send_error(403, "Host refusé")
            return

        path = urlparse(self.path).path

        if path == "/api/live":
            with CACHE_LOCK:
                snapshot = dict(LATEST_PAYLOAD)
            snapshot["collector_error"] = COLLECTOR_STATE["last_error"]
            snapshot["server_time"] = int(time.time())
            raw = json.dumps(snapshot, ensure_ascii=False).encode("utf-8")
            self._send(200, raw, "application/json; charset=utf-8")
            return

        if path in ("/", "/index.html"):
            if not HTML_PATH.exists():
                self.send_error(404, "index.html introuvable")
                return
            self._send(200, HTML_PATH.read_bytes(), "text/html; charset=utf-8")
            return

        self.send_error(404, "Route inconnue")


if __name__ == "__main__":
    stop_event = threading.Event()
    threading.Thread(target=background_collector, args=(stop_event,), daemon=True).start()
    server = ReusableThreadingHTTPServer((HOST, PORT), CockpitHandler)
    print(f"[OK] Cockpit Labyrinthe Cascoin v3.3.0.0 actif sur http://{HOST}:{PORT}")
    print(f"     Redis ({REDIS_CLIENT_NAME}) : {'connecté' if get_redis() else 'inactif'}")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        stop_event.set()
        server.server_close()
