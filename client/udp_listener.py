"""Send UDP requests and listen for messages from the emergency server.

The listener runs in its own thread so the subscriber can receive alerts while
the user is typing. It also passes replies back to the command that sent them.
"""

from queue import Empty, Queue
from threading import Event, Lock, Thread

from client.state import read_alert
from common import logger
from common.protocol import build, parse


class UDPListener:
    def __init__(self, sock, server, name, state, log, drop_first_ack=False):
        self.sock = sock
        self.server = server
        self.name = name
        self.state = state
        self.log = log
        self.drop_first_ack = drop_first_ack
        self.pending = {}
        self.lock = Lock()
        self.stop = Event()
        self.thread = Thread(target=self.listen, daemon=True)

    def start(self):
        # The receive call wakes up periodically so the thread can check
        # whether the program is closing, even when no messages arrive.
        self.sock.settimeout(0.25)
        self.thread.start()

    def close(self):
        self.stop.set()
        self.thread.join()
        self.sock.close()

    def send(self, message, *fields):
        data = build(message, *fields)
        self.sock.sendto(data, self.server)
        logger.tx(self.log, self.server, data)

    def request(self, message, rq, *fields):
        reply = Queue(maxsize=1)

        # Set up the queue before sending. The server could reply before
        # the command thread gets to the line where it waits.
        with self.lock:
            self.pending[rq] = reply

        try:
            self.send(message, rq, *fields)
            return reply.get(timeout=3)
        except Empty:
            raise TimeoutError(f"No reply to {message}") from None
        finally:
            with self.lock:
                del self.pending[rq]

    def listen(self):
        while not self.stop.is_set():
            try:
                data, sender = self.sock.recvfrom(65535)
            except TimeoutError:
                continue
            except OSError as error:
                self.log.info("UDP receive failed: %s", error)
                break

            if sender != self.server:
                continue

            logger.rx(self.log, sender, data)
            try:
                message, fields = parse(data)
                if not fields:
                    raise ValueError("Missing request number")

                if message in ("ALERT", "ALERT_UPDATE", "ALL_CLEAR"):
                    self.handle_alert(message, fields)
                else:
                    # The server echoes the request number, so the listener
                    # can find the command that is waiting for this reply.
                    with self.lock:
                        reply = self.pending.get(fields[0])
                        if reply is not None and reply.empty():
                            reply.put_nowait((message, fields[1:]))
            except (ValueError, OSError) as error:
                self.log.info("Could not handle UDP message: %s", error)

    def handle_alert(self, message, fields):
        rq, incident, version, changes = read_alert(message, fields)

        if self.state.receive(incident, version, changes):
            title = changes.get("title", changes.get("reason", ""))
            self.log.info("%s %s version %s: %s", message, incident, version, title)
        else:
            self.log.info("Already handled %s version %s", incident, version)

        # ACK a retry even when the incident state stayed the same.
        # The server may be retrying because it never received the first ACK.
        if message == "ALL_CLEAR" or changes.get("severity") == "CRITICAL":
            if self.drop_first_ack:
                # Drop one ACK during the demo and let the next retry through.
                self.drop_first_ack = False
                data = build("ALERT_ACK", rq, incident, version, self.name)
                logger.tx(self.log, self.server, data, dropped=True)
            else:
                self.send("ALERT_ACK", rq, incident, version, self.name)