"""CENRS Emergency Server - UDP receive loop, thread per datagram (Lab 3 method)."""
import random
import socket
import sys
import threading

from common import config
from common import log as logmod
from common.protocol import build, parse
from server.memory_storage import MemoryStorage  # swap for Person B's SQLite class later

HOST = "0.0.0.0"          # all available interfaces
PORT = config.SERVER_UDP_PORT
BUFSIZE = 4096            # max bytes read per datagram
LOSS_RATE = 0.0           # 0.0-1.0, simulated outgoing packet loss (demo flag)

log = logmod.setup("server", "server.log")
storage = MemoryStorage()
sock = None               # created in main(); shared by all handler threads


def send_udp(payload: bytes, addr) -> None:
    """Every outgoing UDP message goes through here (logging + loss simulation)."""
    if random.random() < LOSS_RATE:
        logmod.tx(log, addr, payload, dropped=True)
        return
    sock.sendto(payload, addr)   # sendto is safe to call from several threads
    logmod.tx(log, addr, payload)


# ---------------- message handlers: one function per message type ----------------
# Each handler receives (msg_type, fields, addr). Person A (Pawan) fills these.
HANDLERS = {
    # "REGISTER": handle_register,
    # "DE-REGISTER": handle_deregister,
    # "SUBSCRIBE": handle_subscribe,
    # ...
}


class ClientHandler(threading.Thread):
    """Handles ONE received datagram, like the lab's ClientHandler.
    The sender's address is passed in, as the lab notes for UDP."""

    def __init__(self, data: bytes, addr):
        super().__init__(daemon=True)
        self.data = data
        self.addr = addr

    def run(self):
        logmod.rx(log, self.addr, self.data)
        try:
            msg_type, fields = parse(self.data)
            handler = HANDLERS.get(msg_type)
            if handler is None:
                send_udp(build("ERROR", 0, config.ERR_MALFORMED), self.addr)
                return
            handler(msg_type, fields, self.addr)
        except ValueError:
            send_udp(build("ERROR", 0, config.ERR_MALFORMED), self.addr)
        except Exception as e:  # one bad message must never kill the server
            log.info(f"ERROR handling {self.addr}: {e!r}")


def main():
    global sock
    # 1) Create a UDP (datagram) socket
    try:
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        log.info("Socket created")
    except socket.error as e:
        print("Failed to create socket. Error:", e)
        sys.exit(1)

    # 2) Bind so clients know where to send
    try:
        sock.bind((HOST, PORT))
    except socket.error as e:
        print("Bind failed. Error:", e)
        sys.exit(1)
    log.info(f"Socket bind complete, waiting for messages on port {PORT}")

    client_threads = []   # keep track of threads so they can be joined later
    try:
        while True:
            # 3) Block on receive; returns (bytes, (client_ip, client_port))
            data, addr = sock.recvfrom(BUFSIZE)
            # 4) One new thread per datagram, then go straight back to recvfrom
            t = ClientHandler(data, addr)
            t.start()
            client_threads.append(t)
            # drop finished threads so the list doesn't grow forever
            client_threads = [x for x in client_threads if x.is_alive()]
    except KeyboardInterrupt:
        log.info("Server stopped by user")
    finally:
        # 5) Join the threads still running, then close the socket
        for t in client_threads:
            t.join(timeout=2)
        sock.close()


if __name__ == "__main__":
    main()