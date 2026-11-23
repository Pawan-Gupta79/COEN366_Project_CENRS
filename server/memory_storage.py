"""In-memory Storage implementation (dict-backed, NOT persistent).

Lets Person A build and test the server before Person B's SQLite layer exists.
Swap later by changing one line in server.py.
"""
import threading

from common import config
from server.storage_iface import Storage


class MemoryStorage(Storage):
    def __init__(self, first_incident=101):
        self._lock = threading.RLock()
        self._users = {}          # name -> user dict
        self._subs = {}           # name -> set of (location, category)
        self._incidents = {}      # incident_id -> incident dict
        self._delivery = {}       # (incident_id, version, name) -> status
        self._reports = {}        # (incident_id, name) -> status
        self._rq = 0
        self._inc = first_incident - 1

    # ---------- users ----------
    def add_user(self, name, role, ip, udp_port, tcp_port):
        with self._lock:
            if name in self._users:
                return False
            self._users[name] = {"name": name, "role": role, "ip": ip,
                                 "udp_port": int(udp_port), "tcp_port": int(tcp_port)}
            self._subs[name] = set()
            return True

    def get_user(self, name):
        with self._lock:
            u = self._users.get(name)
            return dict(u) if u else None

    def list_users(self):
        with self._lock:
            return [dict(u) for u in self._users.values()]

    def remove_user(self, name):
        with self._lock:
            self._users.pop(name, None)
            self._subs.pop(name, None)

    # ---------- subscriptions ----------
    def add_subscription(self, name, location, category):
        with self._lock:
            subs = self._subs.setdefault(name, set())
            if (location, category) in subs:
                return False
            subs.add((location, category))
            return True

    def remove_subscription(self, name, location, category):
        with self._lock:
            subs = self._subs.get(name, set())
            if (location, category) in subs:
                subs.remove((location, category))
                return True
            return False

    def list_subscriptions(self, name):
        with self._lock:
            return sorted(self._subs.get(name, set()))

    def get_matching_subscribers(self, location, category):
        with self._lock:
            result = []
            for name, subs in self._subs.items():
                for sub_loc, sub_cat in subs:
                    if sub_loc in (location, "ALL") and sub_cat in (category, "ALL"):
                        result.append(name)
                        break
            return result

    # ---------- incidents ----------
    def create_incident(self, publisher, category, location, severity,
                        title, description, attachment):
        with self._lock:
            self._inc += 1
            incident_id = f"INC{self._inc}"
            self._incidents[incident_id] = {
                "incident_id": incident_id, "publisher": publisher,
                "category": category, "location": location, "severity": severity,
                "title": title, "description": description,
                "attachment": attachment, "version": 1,
                "status": config.INCIDENT_ACTIVE, "close_reason": None,
            }
            return incident_id

    def get_incident(self, incident_id):
        with self._lock:
            inc = self._incidents.get(incident_id)
            return dict(inc) if inc else None

    def update_incident(self, incident_id, severity, title, description):
        with self._lock:
            inc = self._incidents[incident_id]
            inc.update(severity=severity, title=title, description=description)
            inc["version"] += 1
            return inc["version"]

    def close_incident(self, incident_id, reason):
        with self._lock:
            inc = self._incidents[incident_id]
            inc["status"] = config.INCIDENT_CLOSED
            inc["close_reason"] = reason
            inc["version"] += 1
            return inc["version"]

    def list_active_incidents(self):
        with self._lock:
            return [dict(i) for i in self._incidents.values()
                    if i["status"] == config.INCIDENT_ACTIVE]

    # ---------- delivery ----------
    def set_delivery_status(self, incident_id, version, name, status):
        with self._lock:
            self._delivery[(incident_id, int(version), name)] = status

    def get_delivery_status(self, incident_id, version, name):
        with self._lock:
            return self._delivery.get((incident_id, int(version), name))

    # ---------- status reports ----------
    def record_status_report(self, incident_id, name, status):
        with self._lock:
            self._reports[(incident_id, name)] = status

    def get_status_report(self, incident_id, name):
        with self._lock:
            return self._reports.get((incident_id, name))

    # ---------- counters ----------
    def next_rq(self):
        with self._lock:
            self._rq += 1
            return self._rq