"""Part-II: Bully leader election over XML-RPC (5 nodes).
Run once per node (ids 0..4), from the repo root:
    python election\\node.py --id 0
I used xmlrpc (Python stdlib): no install needed, simple request/reply calls."""
import argparse, threading, time, xmlrpc.client
from socketserver import ThreadingMixIn
from xmlrpc.server import SimpleXMLRPCServer

N = 5
BASE_PORT = 9000
HEARTBEAT_EVERY = 1.0
MISS_LIMIT = 3
RPC_TIMEOUT = 1.0
ANSWER_WAIT = 3.0
STARTUP_DELAY = 6.0
LOG_FILE = "election_log.txt"
log_lock = threading.Lock()


class TimeoutTransport(xmlrpc.client.Transport):
    def __init__(self, timeout):
        super().__init__()
        self._timeout = timeout

    def make_connection(self, host):
        conn = super().make_connection(host)
        conn.timeout = self._timeout
        return conn


class Server(ThreadingMixIn, SimpleXMLRPCServer):
    daemon_threads = True
    allow_reuse_address = True


class Node:
    def __init__(self, node_id):
        self.id = node_id
        self.leader = None
        self.electing = False
        self.state_lock = threading.Lock()

    def log(self, text):
        t = time.time()
        stamp = time.strftime("%H:%M:%S", time.localtime(t)) + f".{int(t * 1000) % 1000:03d}"
        line = f"{stamp} node{self.id} {text}"
        with log_lock:
            with open(LOG_FILE, "a") as f:
                f.write(line + "\n")
        print(line, flush=True)

    def proxy(self, peer):
        return xmlrpc.client.ServerProxy(
            f"http://127.0.0.1:{BASE_PORT + peer}",
            transport=TimeoutTransport(RPC_TIMEOUT))

    # ---------- RPC handlers (called by other nodes) ----------
    def on_election(self, sender):
        self.log(f"RECV ELECTION <- node{sender}")
        self.log(f"SEND OK -> node{sender}")
        threading.Thread(target=self.start_election, daemon=True).start()
        return "OK"

    def on_coordinator(self, sender):
        self.log(f"RECV COORDINATOR <- node{sender}")
        with self.state_lock:
            self.leader = sender
            self.electing = False
        self.log(f"leader is now node{sender}")
        return "OK"

    def on_heartbeat(self, sender):
        return "OK"

    # ---------- Bully algorithm ----------
    def start_election(self):
        with self.state_lock:
            if self.electing:
                return
            self.electing = True
        self.log("ELECTION started")
        got_answer = False
        for peer in range(self.id + 1, N):
            self.log(f"SEND ELECTION -> node{peer}")
            try:
                self.proxy(peer).election(self.id)
                self.log(f"RECV OK <- node{peer}")
                got_answer = True
            except Exception:
                self.log(f"NO ANSWER <- node{peer}")
        if not got_answer:
            self.become_leader()
            return
        waited = 0.0
        while waited < ANSWER_WAIT:
            time.sleep(0.1)
            waited += 0.1
            if not self.electing:
                return
        self.log("no COORDINATOR received, retrying election")
        with self.state_lock:
            self.electing = False
        self.start_election()

    def become_leader(self):
        with self.state_lock:
            self.leader = self.id
            self.electing = False
        self.log("I AM LEADER (no higher node answered)")
        for peer in range(N):
            if peer == self.id:
                continue
            self.log(f"SEND COORDINATOR -> node{peer}")
            try:
                self.proxy(peer).coordinator(self.id)
            except Exception:
                self.log(f"NO ANSWER <- node{peer}")

    # ---------- heartbeat ----------
    def heartbeat_loop(self):
        missed = 0
        while True:
            time.sleep(HEARTBEAT_EVERY)
            leader = self.leader
            if leader is None or leader == self.id or self.electing:
                missed = 0
                continue
            try:
                self.proxy(leader).heartbeat(self.id)
                missed = 0
            except Exception:
                missed += 1
                self.log(f"HEARTBEAT missed ({missed}/{MISS_LIMIT}) from leader node{leader}")
                if missed >= MISS_LIMIT:
                    self.log(f"LEADER node{leader} PRESUMED DEAD -> starting election")
                    missed = 0
                    threading.Thread(target=self.start_election, daemon=True).start()

    def run(self):
        server = Server(("127.0.0.1", BASE_PORT + self.id),
                        logRequests=False, allow_none=True)
        server.register_function(self.on_election, "election")
        server.register_function(self.on_coordinator, "coordinator")
        server.register_function(self.on_heartbeat, "heartbeat")
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.log(f"started on port {BASE_PORT + self.id}")
        time.sleep(STARTUP_DELAY)
        threading.Thread(target=self.heartbeat_loop, daemon=True).start()
        self.start_election()
        try:
            while True:
                time.sleep(1)
        except KeyboardInterrupt:
            self.log("shutting down")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--id", type=int, required=True)
    Node(ap.parse_args().id).run()