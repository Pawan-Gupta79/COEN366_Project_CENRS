"""tcp_handler.py - TCP server for GET_ACTIVE_ALERTS (spec 2.10), Member B.

A client that was offline (or registered late) opens a TCP connection and sends ONE
request line

Title, Description and Attachment are percent-encoded; Attachment is NONE if absent.
"""
import socket
import threading

from common import config
from common import logger as logmod
from common.protocol import SEP, build, parse, enc

BUFSIZE = 4096
MAX_REQUEST = 64 * 1024     # a valid request is tiny; refuse anything huge
CLIENT_TIMEOUT = 10.0       # a silent client must not hold a thread forever
DRAIN_LIMIT = 1024 * 1024   # after refusing an oversized request, read at most this much
DRAIN_TIMEOUT = 0.5

log = logmod.setup("server", "server.log")


def encode_record(inc):
    """One incident = one record line (no trailing newline)."""
    return SEP.join([
        inc["incident_id"], str(inc["version"]), inc["category"], inc["location"],
        inc["severity"], inc["status"],
        enc(inc["title"]), enc(inc["description"]),
        enc(inc["attachment"] or "NONE"),
    ])


def matches(subscriptions, inc):
    """ Same wildcard rule as SQLiteStorage.get_matching_subscribers: ALL on either field"""
    return any(loc in (inc["location"], "ALL") and cat in (inc["category"], "ALL")
               for loc, cat in subscriptions)


def handle_request(storage, data):
    """Turn one request line (bytes, no newline) into a LIST of reply lines (bytes)."""
    try:
        msg_type, fields = parse(data)
    except ValueError:
        return [build("ERROR", 0, config.Malformed_Message)]
    rq = fields[0] if fields else "0"
    if msg_type != "GET_ACTIVE_ALERTS" or len(fields) != 2:
        return [build("ERROR", rq, config.Malformed_Message)]

    name = fields[1]
    if storage.get_user(name) is None:
        return [build("ERROR", rq, config.Not_Registered)]

    # Only ACTIVE incidents that match at least one of this user's subscriptions.
    subs = storage.list_subscriptions(name)
    incidents = [i for i in storage.list_active_incidents() if matches(subs, i)]
    header = build("ACTIVE_ALERTS", rq, len(incidents))   # N = 0 -> header only
    return [header] + [encode_record(i).encode("utf-8") for i in incidents]


def read_message(conn):
    """Read until the first '\\n' (TCP may deliver one request in several pieces, so
    one recv() is NOT one message). Returns the line without the newline."""
    buf = b""
    while b"\n" not in buf:
        chunk = conn.recv(BUFSIZE)
        if not chunk:
            break
        buf += chunk
        if len(buf) > MAX_REQUEST:
            raise ValueError("request too long")
    return buf.split(b"\n", 1)[0].strip()


class TCPClientHandler(threading.Thread):
    """Handles ONE TCP connection (one thread per connection, like the UDP side)."""

    def __init__(self, storage, conn, addr):
        super().__init__(daemon=True)
        self.storage = storage
        self.conn = conn
        self.addr = addr

    def _send(self, lines):
        self.conn.sendall(b"\n".join(lines) + b"\n")
        # Log only the header line, never every record (and never file bodies later).
        logmod.tx(log, self.addr, lines[0])
        if len(lines) > 1:
            log.info(f"   ... followed by {len(lines) - 1} record line(s)")

    def _send_error(self):
        try:
            self._send([build("ERROR", 0, config.Malformed_Message)])
        except OSError:
            pass   # the client already went away; nothing more to tell it

    def _drain(self):
        """After refusing an oversized request, read (and discard) what the client is
        still sending."""
        try:
            self.conn.shutdown(socket.SHUT_WR)
            self.conn.settimeout(DRAIN_TIMEOUT)
            total = 0
            while total < DRAIN_LIMIT:
                chunk = self.conn.recv(BUFSIZE)
                if not chunk:
                    break
                total += len(chunk)
        except OSError:
            pass

    def run(self):
        try:
            self.conn.settimeout(CLIENT_TIMEOUT)
            try:
                data = read_message(self.conn)
            except ValueError:
                log.info(f"TCP request from {self.addr} too long, refused")
                self._send_error()
                self._drain()
                return
            except socket.timeout:
                log.info(f"TCP request from {self.addr} timed out")
                self._send_error()
                return
            logmod.rx(log, self.addr, data)
            self._send(handle_request(self.storage, data))
        except Exception as e:  # one bad connection must never kill the server
            log.info(f"TCP error with {self.addr}: {e!r}")
        finally:
            self.conn.close()


class TCPServer(threading.Thread):
    """Listener thread: accepts connections and starts one handler thread for each.
    `storage` must be the SAME object the UDP side uses."""

    def __init__(self, storage, host="0.0.0.0", port=0):
        super().__init__(daemon=True)
        self.storage = storage
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        # Lets server restart immediately on the same port (crash-recovery demo).
        self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.sock.bind((host, port))
        self.sock.listen(16)
        self.sock.settimeout(0.5)   # so run() wakes up regularly and can notice stop()
        self.port = self.sock.getsockname()[1]
        self._stop_event = threading.Event()

    def run(self):
        log.info(f"TCP server listening on port {self.port}")
        while not self._stop_event.is_set():
            try:
                conn, addr = self.sock.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            TCPClientHandler(self.storage, conn, addr).start()
        self.sock.close()

    def stop(self):
        self._stop_event.set()
