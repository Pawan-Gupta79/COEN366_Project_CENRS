import os
import sqlite3
import threading
import time

from common import config
from server.storage_interface import Storage

DB_PATH = os.path.join("data", "cenrs.db")

# incident dict keys, in the order the Storage interface lists them
INCIDENT_COLS = ("incident_id, publisher, category, location, severity, title, "
                 "description, attachment, version, status, close_reason")

SCHEMA = """
CREATE TABLE IF NOT EXISTS users (
    name     TEXT PRIMARY KEY,
    role     TEXT NOT NULL,
    ip       TEXT NOT NULL,
    udp_port INTEGER NOT NULL,
    tcp_port INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS subscriptions (
    name     TEXT NOT NULL REFERENCES users(name) ON DELETE CASCADE,
    location TEXT NOT NULL,
    category TEXT NOT NULL,
    PRIMARY KEY (name, location, category)
);

CREATE TABLE IF NOT EXISTS incidents (
    incident_id  TEXT PRIMARY KEY,
    publisher    TEXT NOT NULL,
    category     TEXT NOT NULL,
    location     TEXT NOT NULL,
    severity     TEXT NOT NULL,
    title        TEXT NOT NULL,
    description  TEXT NOT NULL,
    attachment   TEXT,
    version      INTEGER NOT NULL,
    status       TEXT NOT NULL,
    close_reason TEXT,
    created_at   REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS delivery (
    incident_id TEXT NOT NULL,
    version     INTEGER NOT NULL,
    name        TEXT NOT NULL,
    status      TEXT NOT NULL,
    PRIMARY KEY (incident_id, version, name)
);

CREATE TABLE IF NOT EXISTS status_reports (
    incident_id TEXT NOT NULL,
    name        TEXT NOT NULL,
    status      TEXT NOT NULL,
    reported_at REAL NOT NULL,
    PRIMARY KEY (incident_id, name)
);

CREATE TABLE IF NOT EXISTS counters (
    name  TEXT PRIMARY KEY,
    value INTEGER NOT NULL
);
"""


class SQLiteStorage(Storage):
    def __init__(self, path=DB_PATH, first_incident=101):
        self._path = path
        self._lock = threading.RLock()
        d = os.path.dirname(path)
        if d:
            os.makedirs(d, exist_ok=True)
        with self._lock:
            conn = self._connect()
            try:
                conn.executescript(SCHEMA)
                # counters only start from these values the very first time,
                # after that the stored value wins (this is what survives restarts)
                conn.execute("INSERT OR IGNORE INTO counters VALUES ('incident', ?)",
                             (first_incident - 1,))
                conn.execute("INSERT OR IGNORE INTO counters VALUES ('rq', 0)")
                conn.commit()
            finally:
                conn.close()

    def _connect(self):
        conn = sqlite3.connect(self._path, timeout=10, check_same_thread=False)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys = ON")
        return conn

    def _run(self, sql, params=(), fetch=None):
        # runs one statement in its own transaction under the global lock
        # fetch: None (return rowcount), "one", or "all"
        with self._lock:
            conn = self._connect()
            try:
                cur = conn.execute(sql, params)
                result = cur.rowcount
                if fetch == "one":
                    result = cur.fetchone()
                elif fetch == "all":
                    result = cur.fetchall()
                conn.commit()
                return result
            finally:
                conn.close()

    def recovery_summary(self):
        # handy for the startup log and the crash-recovery demo
        users = len(self.list_users())
        active = len(self.list_active_incidents())
        last = self._run("SELECT value FROM counters WHERE name='incident'", fetch="one")[0]
        return f"recovered {users} users, {active} active incidents, last Incident number {last}"

    # users
    def add_user(self, name, role, ip, udp_port, tcp_port):
        try:
            self._run("INSERT INTO users VALUES (?,?,?,?,?)",
                      (name, role, ip, int(udp_port), int(tcp_port)))
            return True
        except sqlite3.IntegrityError:
            return False

    def get_user(self, name):
        row = self._run("SELECT * FROM users WHERE name=?", (name,), "one")
        return dict(row) if row else None

    def list_users(self):
        return [dict(r) for r in self._run("SELECT * FROM users", fetch="all")]

    def remove_user(self, name):
        # subscriptions go too (ON DELETE CASCADE)
        self._run("DELETE FROM users WHERE name=?", (name,))

    # subscriptions
    def add_subscription(self, name, location, category):
        try:
            self._run("INSERT INTO subscriptions VALUES (?,?,?)", (name, location, category))
            return True
        except sqlite3.IntegrityError:
            # duplicate, or the user is unknown (foreign key)
            return False

    def remove_subscription(self, name, location, category):
        return self._run("DELETE FROM subscriptions WHERE name=? AND location=? AND category=?",
                         (name, location, category)) > 0

    def list_subscriptions(self, name):
        rows = self._run("SELECT location, category FROM subscriptions WHERE name=? "
                         "ORDER BY location, category", (name,), "all")
        return [(r["location"], r["category"]) for r in rows]

    def get_matching_subscribers(self, location, category):
        rows = self._run("SELECT DISTINCT name FROM subscriptions "
                         "WHERE location IN (?, 'ALL') AND category IN (?, 'ALL')",
                         (location, category), "all")
        return [r["name"] for r in rows]

    # incidents
    def _next_counter(self, conn, name):
        conn.execute("UPDATE counters SET value = value + 1 WHERE name=?", (name,))
        return conn.execute("SELECT value FROM counters WHERE name=?", (name,)).fetchone()[0]

    def create_incident(self, publisher, category, location, severity,
                        title, description, attachment):
        # counter bump and insert share one transaction, so an ID is never
        # handed out twice, even across a crash
        with self._lock:
            conn = self._connect()
            try:
                incident_id = f"INC{self._next_counter(conn, 'incident')}"
                conn.execute(
                    "INSERT INTO incidents VALUES (?,?,?,?,?,?,?,?,1,?,NULL,?)",
                    (incident_id, publisher, category, location, severity, title,
                     description, attachment, config.INCIDENT_ACTIVE, time.time()))
                conn.commit()
                return incident_id
            finally:
                conn.close()

    def get_incident(self, incident_id):
        row = self._run(f"SELECT {INCIDENT_COLS} FROM incidents WHERE incident_id=?",
                        (incident_id,), "one")
        return dict(row) if row else None

    def update_incident(self, incident_id, severity, title, description):
        # same contract as MemoryStorage: KeyError if the incident is unknown
        with self._lock:
            conn = self._connect()
            try:
                cur = conn.execute(
                    "UPDATE incidents SET severity=?, title=?, description=?, version=version+1 "
                    "WHERE incident_id=?", (severity, title, description, incident_id))
                if cur.rowcount == 0:
                    raise KeyError(incident_id)
                version = conn.execute("SELECT version FROM incidents WHERE incident_id=?",
                                       (incident_id,)).fetchone()[0]
                conn.commit()
                return version
            finally:
                conn.close()

    def close_incident(self, incident_id, reason):
        with self._lock:
            conn = self._connect()
            try:
                cur = conn.execute(
                    "UPDATE incidents SET status=?, close_reason=?, version=version+1 "
                    "WHERE incident_id=?", (config.INCIDENT_CLOSED, reason, incident_id))
                if cur.rowcount == 0:
                    raise KeyError(incident_id)
                version = conn.execute("SELECT version FROM incidents WHERE incident_id=?",
                                       (incident_id,)).fetchone()[0]
                conn.commit()
                return version
            finally:
                conn.close()

    def list_active_incidents(self):
        rows = self._run(f"SELECT {INCIDENT_COLS} FROM incidents WHERE status=? "
                         "ORDER BY created_at, incident_id", (config.INCIDENT_ACTIVE,), "all")
        return [dict(r) for r in rows]

    # delivery / acknowledgement
    def set_delivery_status(self, incident_id, version, name, status):
        self._run("INSERT OR REPLACE INTO delivery VALUES (?,?,?,?)",
                  (incident_id, int(version), name, status))

    def get_delivery_status(self, incident_id, version, name):
        row = self._run("SELECT status FROM delivery WHERE incident_id=? AND version=? AND name=?",
                        (incident_id, int(version), name), "one")
        return row["status"] if row else None

    # user status reports (only the latest per incident and user is kept)
    def record_status_report(self, incident_id, name, status):
        self._run("INSERT OR REPLACE INTO status_reports VALUES (?,?,?,?)",
                  (incident_id, name, status, time.time()))

    def get_status_report(self, incident_id, name):
        row = self._run("SELECT status FROM status_reports WHERE incident_id=? AND name=?",
                        (incident_id, name), "one")
        return row["status"] if row else None

    # counters
    def next_rq(self):
        with self._lock:
            conn = self._connect()
            try:
                value = self._next_counter(conn, "rq")
                conn.commit()
                return value
            finally:
                conn.close()
