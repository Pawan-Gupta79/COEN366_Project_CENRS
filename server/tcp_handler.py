import socket
import threading

from common import config
from common import logger as logmod
from common.protocol import build, parse, enc

BUFSIZE = 4096
MAX_REQUEST = 64 * 1024
CLIENT_TIMEOUT = 10.0

log = logmod.setup("server", "server.log")


def encode_record(inc):
    return ",".join([
        inc["incident_id"], str(inc["version"]), inc["location"], inc["category"],
        inc["severity"], enc(inc["title"]), enc(inc["description"]),
        enc(inc["attachment"] or ""),
    ])


def matches(subscriptions, inc):
    # same wildcard rule as get_matching_subscribers: ALL on either field
    return any(loc in (inc["location"], "ALL") and cat in (inc["category"], "ALL")
               for loc, cat in subscriptions)


def handle_request(storage, data):
    # returns the reply as bytes (without the newline)
    try:
        msg_type, fields = parse(data)
    except ValueError:
        return build("ERROR", 0, config.Malformed_Message)
    rq = fields[0] if fields else "0"
    if msg_type != "GET_ACTIVE_ALERTS" or len(fields) != 2:
        return build("ERROR", rq, config.Malformed_Message)

    name = fields[1]
    if storage.get_user(name) is None:
        return build("ERROR", rq, config.Not_Registered)

    subs = storage.list_subscriptions(name)
    incidents = [i for i in storage.list_active_incidents() if matches(subs, i)]
    if not incidents:
        return build("ACTIVE_ALERTS", rq, 0)
    return build("ACTIVE_ALERTS", rq, len(incidents),
                 ";".join(encode_record(i) for i in incidents))


def read_message(conn):
    # keep reading until the newline that ends the message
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
    # handles ONE TCP connection (thread per connection, same style as the UDP side)

    def __init__(self, storage, conn, addr):
        super().__init__(daemon=True)
        self.storage = storage
        self.conn = conn
        self.addr = addr

    def run(self):
        try:
            self.conn.settimeout(CLIENT_TIMEOUT)
            data = read_message(self.conn)
            logmod.rx(log, self.addr, data)
            reply = handle_request(self.storage, data)
            self.conn.sendall(reply + b"\n")
            logmod.tx(log, self.addr, reply)
        except Exception as e:  # one bad connection must never kill the server
            log.info(f"TCP error with {self.addr}: {e!r}")
        finally:
            self.conn.close()


class TCPServer(threading.Thread):
    # listener thread: accepts connections and starts one handler thread for each
    # storage must be the SAME object the UDP side uses

    def __init__(self, storage, host="0.0.0.0", port=0):
        super().__init__(daemon=True)
        self.storage = storage
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.sock.bind((host, port))
        self.sock.listen(16)
        self.sock.settimeout(0.5)
        self.port = self.sock.getsockname()[1]   # real port when port=0 (tests)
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
