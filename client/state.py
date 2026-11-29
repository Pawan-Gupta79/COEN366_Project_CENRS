"""Keep track of the incidents received by the subscriber.

Reads the fields in an alert and stores the latest version of each
incident. Both the UDP listener and the TCP sync use this state.
"""

from threading import Lock

from common.protocol import dec


def read_alert(message, fields):
    rq, incident, version, *details = fields
    version = int(version)
    if version < 1:
        raise ValueError("Invalid incident version")

    # A new alert includes the whole incident. An update only includes the
    # fields that can change, so the stored category and location are kept.
    if message == "ALERT":
        category, location, severity, title, description, attachment = details
        changes = dict(
            category=category,
            location=location,
            severity=severity,
            title=dec(title),
            description=dec(description),
            attachment=dec(attachment),
            status="ACTIVE",
        )
    elif message == "ALERT_UPDATE":
        severity, title, description = details
        changes = dict(
            severity=severity,
            title=dec(title),
            description=dec(description),
        )
    else:
        reason, = details
        changes = dict(status="CLOSED", reason=dec(reason))

    return rq, incident, version, changes


class AlertState:
    def __init__(self):
        self.lock = Lock()
        self.latest = {}
        self.active = {}

    def receive(self, incident, version, changes):
        # The version check and the update belong inside the same lock.
        # The command thread can be syncing while the listener receives UDP.
        with self.lock:
            if version <= self.latest.get(incident, 0):
                return False

            # Keep the last version even after removing a closed incident.
            # A late copy of an older alert should not reopen the incident.
            self.latest[incident] = version
            if changes.get("status") == "CLOSED":
                self.active.pop(incident, None)
            else:
                current = self.active.get(incident, {})
                self.active[incident] = {**current, **changes, "version": version}

            return True

    def versions(self):
        with self.lock:
            return self.latest.copy()

    def sync(self, records, before):
        with self.lock:
            # A missing incident can be removed if its version stayed the same
            # while we were waiting for the server's list.
            for incident in set(self.active) - records.keys():
                if self.latest[incident] == before.get(incident):
                    del self.active[incident]

            # If UDP delivered a newer alert during the sync, keep that version.
            for incident, record in records.items():
                current = self.latest.get(incident, 0)
                if current != before.get(incident, 0) and record["version"] <= current:
                    continue
                if record["version"] >= current:
                    self.active[incident] = record
                    self.latest[incident] = record["version"]

    def listing(self):
        with self.lock:
            return self.active.copy()