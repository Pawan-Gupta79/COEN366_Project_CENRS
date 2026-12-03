"""Storage interface agreed between Person A (server logic) and Person B (SQLite).

Person B implements this class on top of SQLite (server/db.py, class SQLiteStorage).
A dict-backed memory version, if the team keeps one, must implement every method
below too, so Person A can develop and test without touching the database.

Conventions
* User dict:     {"name", "role", "ip", "udp_port", "tcp_port"}
* Incident dict: {"incident_id", "publisher", "category", "location", "severity",
                  "title", "description", "attachment", "version", "status",
                  "close_reason"}
  (title/description stored DECODED, i.e. plain text; attachment is None for "NONE")
* Status/severity/location/category are validated by the caller (server), not here.
* The storage layer does NOT check ownership or incident status. The handlers must
  reject Not_Incident_Owner and Incident_Closed BEFORE calling update/close.
* All methods must be thread-safe.
"""


class Storage:
    
    # users
    def add_user(self, name, role, ip, udp_port, tcp_port) -> bool:
        """Return False (and change nothing) if the name already exists."""
        raise NotImplementedError

    def get_user(self, name):
        """Return user dict or None."""
        raise NotImplementedError

    def get_user_by_addr(self, ip, udp_port):
        """Return the user registered with this (IP, UDP port), or None.
        Used to identify the sender of SUBSCRIBE / PUBLISH_ALERT / ... datagrams."""
        raise NotImplementedError

    def list_users(self):
        raise NotImplementedError

    def remove_user(self, name) -> None:
        """Remove the user and all their subscriptions. No-op if unknown."""
        raise NotImplementedError
        
        

    # subscriptions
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

    # incidents
    def create_incident(self, publisher, category, location, severity,
                        title, description, attachment) -> str:
        """Create with version=1, status=ACTIVE. Return new incident_id (INC<n>)."""
        raise NotImplementedError

    def get_incident(self, incident_id):
        raise NotImplementedError

    def update_incident(self, incident_id, severity, title, description) -> int:
        """Increment version, store new fields, return the new version"""
        raise NotImplementedError

    def close_incident(self, incident_id, reason) -> int:
        """Set status=CLOSED, increment version, return the new version"""
        raise NotImplementedError

    def list_active_incidents(self):
        """Active incidents in creation order."""
        raise NotImplementedError



    # delivery / acknowledgement
    def set_delivery_status(self, incident_id, version, name, status) -> None:
        """status: PENDING / ACKED / UNCONFIRMED / SENT (see common.config)"""
        raise NotImplementedError

    def get_delivery_status(self, incident_id, version, name):
        """Return status string or None."""
        raise NotImplementedError

    def list_recipients(self, incident_id):
        """Distinct names that have ANY delivery row for this incident"""
        raise NotImplementedError

    def recover_stale_deliveries(self) -> int:
        """Call ONCE at server startup. Retransmission timers do not survive a crash,
        so every leftover PENDING row becomes UNCONFIRMED. Returns rows changed."""
        raise NotImplementedError

    # user status reports
    def record_status_report(self, incident_id, name, status) -> None:
        """Keep only the most recent status per (incident, name)."""
        raise NotImplementedError

    def get_status_report(self, incident_id, name):
        raise NotImplementedError

    # counters
    def next_rq(self) -> int:
        """Persisted server-side RQ# counter (unique across restarts)."""
        raise NotImplementedError
