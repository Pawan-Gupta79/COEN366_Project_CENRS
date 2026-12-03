"""Subscription matching and alert distribution (Step 4) - Person A (Pawan).

One ``distribute()`` function serves all three incident events, so
PUBLISH_ALERT, UPDATE_ALERT and CLOSE_ALERT can never drift apart:

    PUBLISH_ALERT -> distribute("ALERT",        incident)
    UPDATE_ALERT  -> distribute("ALERT_UPDATE", incident)   (updated dict)
    CLOSE_ALERT   -> distribute("ALL_CLEAR",    incident)   (closed dict)

For every recipient ``distribute()``:
    * looks the recipient up in storage and uses the address they
      REGISTERED with - (registered IP, registered UDP port) - never the
      source address of some other packet;
    * generates a FRESH server RQ# for that recipient
      (``storage.next_rq()``), as PDF 2.4 requires ("The server generates
      an RQ# for each outgoing notification");
    * sends through the reliability engine when the message needs an ACK
      (``reliability.needs_ack``), otherwise send-once through
      ``send_udp``.

Title / Description / Attachment are stored DECODED in storage (see
storage_interface.py), so they are re-encoded with ``enc()`` here before
they go on the wire - exactly the inverse of what the handlers do when a
PUBLISH_ALERT arrives.
"""
from common.protocol import build, enc
from server.reliability import needs_ack


def matches(sub_location: str, sub_category: str,
            location: str, category: str) -> bool:
    """Subscription matching, PDF 2.2: exact value or the wildcard ALL
    on either field. (Storage.get_matching_subscribers implements the
    same rule over all users; this pure version is kept for unit tests
    and for the report's explanation.)"""
    return sub_location in (location, "ALL") and sub_category in (category, "ALL")


class AlertManager:
    def __init__(self, storage, reliability_engine, send_func, log):
        self.storage = storage
        self.reliability = reliability_engine
        self.send = send_func          # udp_handler.send_udp
        self.log = log

    def _payload(self, msg_type, rq, incident, close_reason=None) -> bytes:
        """Wire format per message type, matching client/state.py read_alert().

        ALERT:        RQ Incident Version Category Location Severity
                      Title Description Attachment
        ALERT_UPDATE: RQ Incident Version Severity Title Description
        ALL_CLEAR:    RQ Incident Version Message
        """
        if msg_type == "ALERT":
            return build("ALERT", rq, incident["incident_id"], incident["version"],
                         incident["category"], incident["location"],
                         incident["severity"], enc(incident["title"]),
                         enc(incident["description"]), enc(incident["attachment"]))
        if msg_type == "ALERT_UPDATE":
            return build("ALERT_UPDATE", rq, incident["incident_id"],
                         incident["version"], incident["severity"],
                         enc(incident["title"]), enc(incident["description"]))
        if msg_type == "ALL_CLEAR":
            message = close_reason if close_reason is not None \
                else incident.get("close_reason") or ""
            return build("ALL_CLEAR", rq, incident["incident_id"],
                         incident["version"], enc(message))
        raise ValueError(f"distribute() cannot send {msg_type}")

    def distribute(self, msg_type: str, incident, close_reason=None):
        """Send `msg_type` for `incident` to every matching subscriber.

        Returns the list of recipient names (useful for logging/tests).
        Matching uses the incident's Location/Category, which UPDATE and
        CLOSE never change, so all three events reach the same audience.
        For ALL_CLEAR this is the "currently match" half of PDF 2.7.
        """
        names = self.storage.get_matching_subscribers(
            incident["location"], incident["category"])
        track = needs_ack(msg_type, incident["severity"])
        recipients = []
        for name in names:
            user = self.storage.get_user(name)
            if user is None:
                continue  # de-registered between matching and sending
            addr = (user["ip"], user["udp_port"])
            rq = self.storage.next_rq()
            payload = self._payload(msg_type, rq, incident, close_reason)
            if track:
                self.reliability.send_reliable(
                    payload, addr, name, rq,
                    incident["incident_id"], incident["version"])
            else:
                self.send(payload, addr)
            recipients.append(name)
        self.log.info(f"{msg_type} {incident['incident_id']} "
                      f"v{incident['version']} -> {recipients} "
                      f"(ack-tracked={track})")
        return recipients
