"""One in-memory replica. Every peer has its own reliable FIFO channel."""
import json
import os
import queue
import threading
import time
import uuid
from http.client import HTTPConnection, HTTPException
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import unquote, urlsplit


def covered(x, y):
    """True when y includes all events in x (including equality)."""
    return all(y.get(n, 0) >= k for n, k in x.items())


class Replica:
    def __init__(self, name, peers):
        self.name = name
        self.lock = threading.Lock()
        self.out = {peer: queue.Queue() for peer in peers}
        self.sent = dict.fromkeys(peers, 0)
        self.received = dict.fromkeys(peers, 0)
        self.log = []
        self.lamport = 0
        self.vc = {}
        self.seen = {}
        self.pending = []
        self.store = {}
        self.counters = {}
        self.balance = 1000
        self.snapshots = {}

    def send(self, peer, kind, payload):
        # Called with the state lock held. No network I/O under this lock.
        self.sent[peer] += 1
        self.out[peer].put({"source": self.name, "seq": self.sent[peer],
                            "kind": kind, "payload": payload})

    def broadcast(self, kind, payload):
        for peer in self.out:
            self.send(peer, kind, payload)

    def say(self, text):
        self.lamport += 1
        self.tick()
        message = {"text": text, "from": self.name, "lamport": self.lamport,
                   "vc": self.vc.copy()}
        # Dependencies describe the log immediately BEFORE this send.
        self.broadcast("chat", {"msg": message, "seen": self.seen.copy()})
        self.show(message)
        self.drain()

    def show(self, msg):
        self.log.append(msg)
        sender = msg["from"]
        self.seen[sender] = self.seen.get(sender, 0) + 1

    def drain(self):
        # A delivery can unlock a message earlier in the waiting list.
        while self.pending:
            for i, item in enumerate(self.pending):
                if covered(item["seen"], self.seen):
                    self.accept_chat(self.pending.pop(i)["msg"])
                    break
            else:
                return

    def tick(self):
        self.vc[self.name] = self.vc.get(self.name, 0) + 1

    def accept_chat(self, msg):
        for n, count in msg["vc"].items():
            self.vc[n] = max(count, self.vc.get(n, 0))
        self.tick()
        self.lamport = max(self.lamport, msg["lamport"]) + 1
        self.show(msg)

    def merge(self, key, version):
        # Only maximal versions survive. A delayed old copy cannot reappear.
        old = self.store.get(key, [])
        vc = version["vc"]
        self.counters[key] = max(self.counters.get(key, 0), vc.get(self.name, 0))
        if any(covered(vc, v["vc"]) for v in old):
            return
        self.store[key] = [v for v in old if not covered(v["vc"], vc)] + [version]

    def put(self, key, value, context):
        # The client may not have observed other versions stored on this node.
        vc = context.copy()
        vc[self.name] = max(vc.get(self.name, 0), self.counters.get(key, 0)) + 1
        version = {"value": value, "vc": vc}
        self.merge(key, version)
        self.broadcast("write", {"key": key, "version": version})

    def record(self, sid):
        # Markers share the outgoing FIFO with transfers. A later payment
        # cannot overtake this marker, even after a lost acknowledgement.
        self.snapshots[sid] = {
            "balance": self.balance,
            "open": set(self.out),
            "in_flight": {p: [] for p in self.out},
        }
        self.broadcast("marker", sid)

    def marker(self, src, sid):
        if sid not in self.snapshots:
            self.record(sid)
        self.snapshots[sid]["open"].discard(src)

    def credit(self, src, amount):
        for snapshot in self.snapshots.values():
            if src in snapshot["open"]:
                snapshot["in_flight"][src].append(amount)
        self.balance += amount

    def receive(self, packet):
        src, seq = packet["source"], packet["seq"]
        if seq <= self.received[src]:
            return 200  # the original acknowledgement was lost
        if seq != self.received[src] + 1:
            return 409
        kind, data = packet["kind"], packet["payload"]
        if kind == "chat":
            self.pending.append(data)
            self.drain()
        elif kind == "write":
            self.merge(data["key"], data["version"])
        elif kind == "transfer":
            self.credit(src, data)
        elif kind == "marker":
            self.marker(src, data)
        else:
            return 400
        self.received[src] = seq
        return 200

    def handle(self, method, path, data):
        if method == "GET":
            if path == "/health":
                return 200, {"node": self.name}
            if path == "/balance":
                return 200, {"balance": self.balance}
            if path.startswith("/snapshot/"):
                snap = self.snapshots.get(path[len("/snapshot/"):])
                if snap is None:
                    return 404, {"error": "unknown snapshot"}
                return 200, {"done": not snap["open"], "balance": snap["balance"],
                             "in_flight": snap["in_flight"]}
            if path == "/log":
                return 200, {"messages": self.log}
        if path.startswith("/kv/") and len(path) > 4:
            key = path[4:]
            if method == "GET":
                return 200, {"versions": self.store.get(key, [])}
            if method == "PUT":
                self.put(key, data["value"], data.get("context", {}))
                return 200, {}
        if method == "POST":
            if path == "/snapshot":
                sid = uuid.uuid4().hex
                self.record(sid)
                return 200, {"id": sid}
            if path == "/transfer":
                peer, amount = data["to"], data["amount"]
                if peer not in self.out or type(amount) is not int or amount <= 0:
                    return 400, {"error": "invalid transfer"}
                if amount > self.balance:
                    return 409, {"error": "insufficient balance"}
                self.balance -= amount
                self.send(peer, "transfer", amount)
                return 200, {}
            if path == "/peer":
                return self.receive(data), {}
            if path == "/say":
                self.say(data["text"])
                return 200, {}
        return 404, {"error": "unknown endpoint"}


def deliver(address, outbox):
    """Retry the head until acknowledged before starting the next packet."""
    while True:
        packet = outbox.get()
        if packet is None:
            return
        body = json.dumps(packet).encode()
        while True:
            conn = HTTPConnection(address, timeout=0.65)
            try:
                conn.request("POST", "/peer", body, {"Content-Type": "application/json"})
                response = conn.getresponse()
                response.read()
                if response.status == 200:
                    break
            except (OSError, HTTPException):
                pass
            finally:
                conn.close()
            time.sleep(0.08)
        outbox.task_done()


class Handler(BaseHTTPRequestHandler):
    def dispatch(self):
        state = self.server.replica
        try:
            size = int(self.headers.get("Content-Length", 0))
            data = json.loads(self.rfile.read(size) or b"{}")
            path = unquote(urlsplit(self.path).path)
            with state.lock:
                status, result = state.handle(self.command, path, data)
                body = json.dumps(result).encode()
        except (ValueError, KeyError, TypeError):
            status, body = 400, b'{"error":"invalid request"}'
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        try:
            self.wfile.write(body)
        except OSError:
            pass  # a retry will be acknowledged without repeating the event

    do_GET = do_POST = do_PUT = dispatch

    def log_message(self, *args):
        pass


def make_server(address, name, peers):
    server = ThreadingHTTPServer(address, Handler)
    server.replica = Replica(name, peers)
    for peer, target in peers.items():
        threading.Thread(target=deliver, args=(target, server.replica.out[peer]),
                         daemon=True).start()
    return server


if __name__ == "__main__":
    targets = {p.split(":")[0]: p for p in os.environ["PEERS"].split(",") if p}
    make_server(("0.0.0.0", 8000), os.environ["NODE_ID"], targets).serve_forever()
