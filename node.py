#!/usr/bin/env python3
"""
Lab 2 Starter Node (3-node ready)
Lamport Clock + Replicated Key–Value Store (LWW)

Endpoints:
  POST /put        {"key": "...", "value": ...}
  GET  /get?key=...
  POST /replicate  {"key":"...", "value":..., "ts": <lamport>, "origin":"A"}
  GET  /status

Look for '# YOUR CODE HERE' markers for required and optional extensions.
"""

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib import request, parse
import argparse
import json
import threading
import time
import random
from typing import Dict, Any, Tuple, List
from datetime import datetime

lock = threading.Lock()

LAMPORT = 0
STORE: Dict[str, Tuple[Any, int, str]] = {}  # key -> (value, ts, origin)
NODE_ID = ""
PEERS: List[str] = []  # base URLs, e.g. http://10.0.1.12:8000

# Словарь для хранения временных задержек между узлами
# Формат: (источник, получатель): задержка_в_секундах
DELAY_RULES = {}
# YOUR CODE HERE: Add a delay rule to implement Scenario A (delay A -> C by ~2 seconds).

# Для хранения истории событий (для отладки)
EVENT_HISTORY = []

def lamport_tick_local() -> int:
    """Increment Lamport clock for a local event and return new value."""
    global LAMPORT
    with lock:
        # YOUR CODE HERE
        LAMPORT += 1
        EVENT_HISTORY.append({
            'type': 'local_event',
            'time': LAMPORT,
            'node': NODE_ID,
            'timestamp': datetime.now().isoformat()
        })
        return LAMPORT

def lamport_on_receive(received_ts: int) -> int:
    """On receive: L = max(L, received_ts) + 1. Return new value."""
    global LAMPORT
    with lock:
        # YOUR CODE HERE
        LAMPORT = max(LAMPORT, received_ts) + 1
        EVENT_HISTORY.append({
            'type': 'receive',
            'received_ts': received_ts,
            'new_time': LAMPORT,
            'node': NODE_ID,
            'timestamp': datetime.now().isoformat()
        })
        return LAMPORT

def get_lamport() -> int:
    """Return current Lamport clock value."""
    with lock:
        return LAMPORT

def apply_lww(key: str, value: Any, ts: int, origin: str) -> bool:
    """
    Apply Last-Writer-Wins update using Lamport timestamp.
    Tie-breaker: origin lexicographic. Returns True if applied.
    """
    with lock:
        cur = STORE.get(key)
        if cur is None:
            STORE[key] = (value, ts, origin)
            EVENT_HISTORY.append({
                'type': 'apply_new',
                'key': key,
                'value': value,
                'ts': ts,
                'origin': origin,
                'node': NODE_ID,
                'timestamp': datetime.now().isoformat()
            })
            return True
        _, cur_ts, cur_origin = cur
        if ts > cur_ts or (ts == cur_ts and origin > cur_origin):
            STORE[key] = (value, ts, origin)
            EVENT_HISTORY.append({
                'type': 'apply_override',
                'key': key,
                'old_value': cur[0],
                'old_ts': cur_ts,
                'old_origin': cur_origin,
                'new_value': value,
                'new_ts': ts,
                'new_origin': origin,
                'node': NODE_ID,
                'timestamp': datetime.now().isoformat()
            })
            return True
        EVENT_HISTORY.append({
            'type': 'apply_ignored',
            'key': key,
            'incoming_value': value,
            'incoming_ts': ts,
            'incoming_origin': origin,
            'current_value': cur[0],
            'current_ts': cur_ts,
            'current_origin': cur_origin,
            'node': NODE_ID,
            'timestamp': datetime.now().isoformat()
        })
        return False

def replicate_to_peers(key: str, value: Any, ts: int, origin: str, retries: int = 3, timeout_s: float = 2.0) -> None:
    """
    Send update to all peers via POST /replicate.
    Where to add code:
      - Artificial delay to one peer (Scenario A)
      - Exponential backoff (optional)
      - Drop simulation (optional)
    """
    payload = json.dumps({"key": key, "value": value, "ts": ts, "origin": origin}).encode("utf-8")
    headers = {"Content-Type": "application/json"}

    for peer in PEERS:
        url = peer.rstrip("/") + "/replicate"
        
        # YOUR CODE HERE: Artificial delay for Scenario A
        # Добавляем задержку только для репликации от A к C
        delay_key = (NODE_ID, peer)
        if delay_key in DELAY_RULES:
            delay_s = DELAY_RULES[delay_key]
            print(f"[{NODE_ID}] Artificially delaying replication to {peer} by {delay_s} seconds")
            time.sleep(delay_s)
        
        # Для Scenario B: симуляция потери пакетов (опционально)
        # if NODE_ID == "A" and "B" in peer and random.random() < 0.3:  # 30% drop rate
        #     print(f"[{NODE_ID}] Simulating packet loss to {peer}")
        #     continue

        for attempt in range(retries + 1):
            try:
                req = request.Request(url, data=payload, headers=headers, method="POST")
                with request.urlopen(req, timeout=timeout_s) as resp:
                    _ = resp.read()
                print(f"[{NODE_ID}] Replication to {peer} successful (attempt {attempt + 1})")
                break
            except Exception as e:
                if attempt == retries:
                    print(f"[{NODE_ID}] WARN replicate failed to {url}: {e}")
                    # Записываем в историю неудачную репликацию
                    EVENT_HISTORY.append({
                        'type': 'replicate_failed',
                        'to': peer,
                        'key': key,
                        'attempts': attempt + 1,
                        'error': str(e),
                        'node': NODE_ID,
                        'timestamp': datetime.now().isoformat()
                    })
                else:
                    # YOUR CODE HERE: Exponential backoff
                    backoff_time = 0.5 * (2 ** attempt)  # Экспоненциальная задержка
                    print(f"[{NODE_ID}] Retry {attempt + 1} to {peer} in {backoff_time}s")
                    time.sleep(backoff_time)


class Handler(BaseHTTPRequestHandler):
    """HTTP handler implementing /put, /replicate, /get, /status."""

    def _send(self, code: int, obj: Dict[str, Any]) -> None:
        """Serialize obj as JSON and send to client."""
        data = json.dumps(obj).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        """Handle GET /get?key=... and GET /status."""
        if self.path.startswith("/get"):
            qs = parse.urlparse(self.path).query
            params = parse.parse_qs(qs)
            key = params.get("key", [""])[0]
            with lock:
                cur = STORE.get(key)
            if cur is None:
                self._send(404, {"ok": False, "error": "key not found", "key": key, "lamport": get_lamport()})
            else:
                value, ts, origin = cur
                self._send(200, {"ok": True, "key": key, "value": value, "ts": ts, "origin": origin, "lamport": get_lamport()})
            return

        if self.path.startswith("/status"):
            with lock:
                snapshot = {k: {"value": v, "ts": ts, "origin": o} for k, (v, ts, o) in STORE.items()}
            self._send(200, {
                "ok": True, 
                "node": NODE_ID, 
                "lamport": get_lamport(), 
                "peers": PEERS, 
                "store": snapshot,
                "event_count": len(EVENT_HISTORY),
                "last_events": EVENT_HISTORY[-5:] if EVENT_HISTORY else []
            })
            return
        
        if self.path.startswith("/history"):
            self._send(200, {
                "ok": True,
                "node": NODE_ID,
                "events": EVENT_HISTORY,
                "count": len(EVENT_HISTORY)
            })
            return

        self._send(404, {"ok": False, "error": "not found"})

    def do_POST(self):
        """Handle POST /put and POST /replicate."""
        length = int(self.headers.get("Content-Length", "0"))
        raw = self.rfile.read(length) if length > 0 else b"{}"
        try:
            body = json.loads(raw.decode("utf-8"))
        except Exception:
            self._send(400, {"ok": False, "error": "invalid json"})
            return

        if self.path == "/put":
            key = str(body.get("key", ""))
            value = body.get("value", None)
            if not key:
                self._send(400, {"ok": False, "error": "key required"})
                return

            ts = lamport_tick_local()
            applied = apply_lww(key, value, ts, NODE_ID)
            print(f"[{NODE_ID}] PUT key={key} value={value} lamport={ts} applied={applied}")

            t = threading.Thread(target=replicate_to_peers, args=(key, value, ts, NODE_ID), daemon=True)
            t.start()

            self._send(200, {"ok": True, "node": NODE_ID, "key": key, "value": value, "ts": ts, "applied": applied, "lamport": get_lamport()})
            return

        if self.path == "/replicate":
            key = str(body.get("key", ""))
            value = body.get("value", None)
            ts = int(body.get("ts", 0))
            origin = str(body.get("origin", ""))
            if not key or not origin or ts <= 0:
                self._send(400, {"ok": False, "error": "key, origin, ts required"})
                return

            # YOUR CODE HERE: Scenario C - имитация временной недоступности
            # Если узел C "недоступен", мы можем симулировать это здесь
            if NODE_ID == "C" and random.random() < 0.5:  # 50% шанс "отказа"
                print(f"[{NODE_ID}] Simulating temporary outage - dropping replication")
                time.sleep(10)  # Долгая задержка как будто узел недоступен
                # Не отправляем ответ, имитируя таймаут
                return

            new_clock = lamport_on_receive(ts)
            applied = apply_lww(key, value, ts, origin)
            print(f"[{NODE_ID}] RECV replicate key={key} value={value} ts={ts} origin={origin} -> lamport={new_clock} applied={applied}")

            # YOUR CODE HERE (optional):
            # Если вы реализуете векторные часы, объединяйте и обнаруживайте параллелизм здесь.
            # Для сценария B: обнаружение конфликтующих записей
            if key in STORE and STORE[key][1] == ts and STORE[key][2] != origin:
                print(f"[{NODE_ID}] CONCURRENT WRITE DETECTED for key={key}")
                # Записываем в историю обнаружение конфликта
                EVENT_HISTORY.append({
                    'type': 'concurrent_detected',
                    'key': key,
                    'ts': ts,
                    'origin1': STORE[key][2],
                    'origin2': origin,
                    'node': NODE_ID,
                    'timestamp': datetime.now().isoformat()
                })

            self._send(200, {"ok": True, "node": NODE_ID, "lamport": get_lamport(), "applied": applied})
            return

        self._send(404, {"ok": False, "error": "not found"})

    def log_message(self, fmt, *args):
        # Отключаем стандартное логирование, чтобы не засорять вывод
        return


def main():
    """Parse CLI args, set NODE_ID/PEERS, start HTTP server."""
    global NODE_ID, PEERS, LAMPORT, DELAY_RULES
    parser = argparse.ArgumentParser()
    parser.add_argument("--id", required=True, help="Node ID: A, B, or C")
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=8000)
    parser.add_argument("--peers", default="", help="Comma-separated base URLs of peers")
    parser.add_argument("--delay-ac", type=float, default=0, help="Artificial delay from A to C in seconds")
    args = parser.parse_args()

    NODE_ID = args.id
    PEERS = [p.strip() for p in args.peers.split(",") if p.strip()]
    LAMPORT = 0

    # YOUR CODE HERE: Configure DELAY_RULES based on NODE_ID to implement Scenario A deterministically.
    # Добавляем правило задержки для сценария A
    if args.delay_ac > 0 and NODE_ID == "A":
        # Находим URL узла C среди пиров
        for peer in PEERS:
            if ":8002" in peer:  # Порт узла C
                DELAY_RULES[(NODE_ID, peer)] = args.delay_ac
                print(f"[{NODE_ID}] Added delay rule: A -> C = {args.delay_ac}s")
                break
    
    # Также можно настроить статические правила для демонстрации
    # Пример: задержка 5 секунд от A к C
    # if NODE_ID == "A":
    #     for peer in PEERS:
    #         if ":8002" in peer:  # Node C порт
    #             DELAY_RULES[(NODE_ID, peer)] = 5.0

    server = ThreadingHTTPServer((args.host, args.port), Handler)
    print(f"[{NODE_ID}] listening on {args.host}:{args.port} peers={PEERS}")
    print(f"[{NODE_ID}] Delay rules: {DELAY_RULES}")
    server.serve_forever()


if __name__ == "__main__":
    main()