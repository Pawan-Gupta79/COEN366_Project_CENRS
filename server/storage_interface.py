"""Storage interface agreed between Person A (server logic) and Person B (SQLite).

Person B implements this class on top of SQLite (sqlite_storage.py).
memory_storage.py provides a dict-backed version so Person A can develop now.

Conventions
-----------
* User dict:     {"name", "role", "ip", "udp_port", "tcp_port"}
* Incident dict: {"incident_id", "publisher", "category", "location", "severity",
                  "title", "description", "attachment", "version", "status",
                  "close_reason"}
  (title/description stored DECODED, i.e. plain text)
* Status/severity/location/category are validated by the caller (server), not here.
* All methods must be thread-safe.
"""


class Storage:
    # ---------- users ----------
    def add_user(self, name, role, ip, udp_port, tcp_port) -> bool:
        """Return False (and change nothing) if the name already exists."""
        raise NotImplementedError

    def get_user(self, name):
        """Return user dict or None."""
        raise NotImplementedError

    def list_users(self):
        raise NotImplementedError

    def remove_user(self, name) -> None:
        """Remove the user and all their subscriptions. No-op if unknown."""
        raise NotImplementedError

    # ---------- subscriptions ----------
    def add_subscription(self, name, location, category) -> bool:
        """Return False if this exact subscription already exists."""
        raise NotImplementedError

    def remove_subscription(self, name, location, category) -> bool:
        """Return True if something was removed."""
        raise NotImplementedError

    def list_subscriptions(self, name):
        """Return list of (location, category) tuples."""
        raise NotImplementedError

    def get_matching_subscribers(self, location, category):
        """Names whose subscription matches (exact value or ALL on either field)."""
        raise NotImplementedError

    # ---------- incidents ----------
    def create_incident(self, publisher, category, location, severity,
                        title, description, attachment) -> str:
        """Create with version=1, status=ACTIVE. Return new incident_id (INC<n>)."""
        raise NotImplementedError

    def get_incident(self, incident_id):
        raise NotImplementedError

    def update_incident(self, incident_id, severity, title, description) -> int:
        """Increment version, store new fields, return the new version."""
        raise NotImplementedError

    def close_incident(self, incident_id, reason) -> int:
        """Set status=CLOSED, increment version, return the new version."""
        raise NotImplementedError

    def list_active_incidents(self):
        raise NotImplementedError

    # ---------- delivery / acknowledgement ----------
    def set_delivery_status(self, incident_id, version, name, status) -> None:
        """status: PENDING / ACKED / UNCONFIRMED (see common.config)."""
        raise NotImplementedError

    def get_delivery_status(self, incident_id, version, name):
        """Return status string or None."""
        raise NotImplementedError

    # ---------- user status reports ----------
    def record_status_report(self, incident_id, name, status) -> None:
        """Keep only the most recent status per (incident, name)."""
        raise NotImplementedError

    def get_status_report(self, incident_id, name):
        raise NotImplementedError

    # ---------- counters ----------
    def next_rq(self) -> int:
        """Persisted server-side RQ# counter (unique across restarts)."""
        raise NotImplementedError