"""Retransmission engine for CENRS (Step 5) - Person A (Pawan).

Application-level reliability over UDP, PDF section 2.5:

* Which messages need an ACK (see ``needs_ack``):
    - ``ALERT``        only when the incident severity is CRITICAL
    - ``ALERT_UPDATE`` only when the NEW severity is CRITICAL
    - ``ALL_CLEAR``    always, regardless of severity
  INFO and WARNING alerts are send-once.

* How it works:
    - ``send_reliable()`` stores one entry in the pending table, keyed by
      RQ#, then transmits the payload (attempt 1 of MAX_ATTEMPTS).
    - ONE scheduler thread wakes every ``interval`` seconds and scans the
      whole table, so many timers run at once and no handler thread ever
      blocks waiting for an ACK (PDF 2.5: "It must be possible to have
      several alert timers active at the same time").
    - On timeout an entry is retransmitted with the SAME RQ# and the SAME
      payload bytes, until ``attempts == MAX_ATTEMPTS`` (3 TOTAL
      transmissions, not 1 + 3 retries). After the last attempt times out
      the delivery is recorded as UNCONFIRMED in storage and the entry is
      removed; the server keeps serving everyone else.
    - ``handle_ack()`` validates RQ# + Incident_ID + Version + Name
      against the pending entry. A match records ACKED and removes the
      entry. An unknown RQ# (duplicate ACK, or an ACK that arrives after
      UNCONFIRMED) is logged and ignored - never a crash, never a
      double count.

The lock is held only while touching the table. Socket sends and storage
calls always happen AFTER the lock is released, so a slow send can never
stall the scheduler or another handler thread.

This module does not import udp_handler (that would be a circular
import). The server passes its ``send_udp`` function, its storage object
and its logger in when it builds the engine.
"""
import threading
import time

from common import config


def needs_ack(msg_type: str, severity: str) -> bool:
    """True if this outgoing notification must be ACK-tracked."""
    if msg_type == "ALL_CLEAR":
        return True
    if msg_type in ("ALERT", "ALERT_UPDATE"):
        return severity == "CRITICAL"
    return False


class ReliabilityEngine:
    def __init__(self, storage, send_func, log,
                 timeout: float = None, max_attempts: int = None,
                 interval: float = None):
        """send_func(payload_bytes, addr) is udp_handler.send_udp, so
        retransmissions get the same logging and packet-loss simulation
        as first transmissions."""
        self.storage = storage
        self.send = send_func
        self.log = log
        self.timeout = config.ACK_TIMEOUT if timeout is None else timeout
        self.max_attempts = config.MAX_ATTEMPTS if max_attempts is None else max_attempts
        # Scan often enough that a short test timeout still fires on time.
        self.interval = interval if interval is not None else min(0.2, self.timeout / 3.0)
        self._lock = threading.Lock()
        # rq (int) -> {name, addr, payload, attempts, next_deadline,
        #               incident_id, version}
        self._pending = {}
        self._stop = threading.Event()
        self._thread = None

    # ---------------- sending ----------------
    def send_reliable(self, payload: bytes, addr, name: str,
                      rq, incident_id: str, version) -> None:
        """Register `payload` in the pending table and transmit attempt 1."""
        rq = int(rq)
        with self._lock:
            self._pending[rq] = {
                "name": name,
                "addr": addr,
                "payload": payload,
                "attempts": 1,
                "next_deadline": time.monotonic() + self.timeout,
                "incident_id": incident_id,
                "version": int(version),
            }
        self.storage.set_delivery_status(incident_id, version, name,
                                         config.DELIVERY_PENDING)
        self.send(payload, addr)

    # ---------------- acknowledgements ----------------
    def handle_ack(self, rq, incident_id: str, version, name: str) -> bool:
        """Process one ALERT_ACK. Returns True if it matched a pending entry.

        Duplicate / late / mismatched ACKs return False and change nothing.
        """
        try:
            rq = int(rq)
            version = int(version)
        except (TypeError, ValueError):
            self.log.info(f"ALERT_ACK ignored, bad RQ#/Version: {rq!r}/{version!r}")
            return False

        with self._lock:
            entry = self._pending.get(rq)
            if entry is None:
                self.log.info(
                    f"ALERT_ACK ignored (duplicate or late) rq={rq} "
                    f"incident={incident_id} v{version} from {name}")
                return False
            if (entry["incident_id"] != incident_id
                    or entry["version"] != version
                    or entry["name"] != name):
                self.log.info(
                    f"ALERT_ACK ignored (does not match pending rq={rq}) "
                    f"incident={incident_id} v{version} from {name}")
                return False
            del self._pending[rq]

        self.storage.set_delivery_status(incident_id, version, name,
                                         config.DELIVERY_ACKED)
        self.log.info(f"ACK recorded rq={rq} incident={incident_id} "
                      f"v{version} from {name}")
        return True

    # ---------------- scheduler thread ----------------
    def start(self) -> None:
        if self._thread is not None:
            return
        self._thread = threading.Thread(target=self._run, daemon=True,
                                        name="ack-scheduler")
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()

    def _run(self) -> None:
        while not self._stop.is_set():
            self._tick()
            self._stop.wait(self.interval)

    def _tick(self) -> None:
        """One scheduler pass: retransmit or expire every due entry."""
        now = time.monotonic()
        resend, expired = [], []
        with self._lock:
            for rq, entry in list(self._pending.items()):
                if now < entry["next_deadline"]:
                    continue
                if entry["attempts"] >= self.max_attempts:
                    expired.append((rq, entry))
                    del self._pending[rq]
                else:
                    entry["attempts"] += 1
                    entry["next_deadline"] = now + self.timeout
                    resend.append((rq, entry))
        # Sends and storage writes happen outside the lock.
        for rq, entry in resend:
            self.log.info(f"Retransmitting rq={rq} to {entry['name']} "
                          f"(attempt {entry['attempts']}/{self.max_attempts})")
            self.send(entry["payload"], entry["addr"])
        for rq, entry in expired:
            self.storage.set_delivery_status(
                entry["incident_id"], entry["version"], entry["name"],
                config.DELIVERY_UNCONFIRMED)
            self.log.info(f"UNCONFIRMED rq={rq} incident={entry['incident_id']} "
                          f"v{entry['version']} for {entry['name']} "
                          f"after {self.max_attempts} attempts")

    # ---------------- introspection (tests / debugging) ----------------
    def pending_count(self) -> int:
        with self._lock:
            return len(self._pending)
