"""status_report.py - STATUS_REPORT logic (spec 2.8), Member B.

Kept separate from udp_handler.py so it can be unit tested without importing the UDP
server (which creates a socket, database and log file at import time). In udp_handler.py the handler becomes:

    from server import status_report

    def handle_status_report(msg_type, fields, addr):
        send_udp(status_report.process(storage, fields), addr)

Request :  STATUS_REPORT|RQ#|Incident_ID|Name|Status
Replies :  STATUS_RECORDED|RQ#
           STATUS_REJECTED|RQ#|Reason
"""
from common import config
from common.protocol import build


def process(storage, fields):
    """fields = everything after the message type, RQ# first. Returns the reply bytes."""
    rq = fields[0] if fields else "0"

    def deny(reason):
        return build("STATUS_REJECTED", rq, reason)

    # RQ# Incident_ID Name Status -> exactly 4 fields (the spec includes Name).
    if len(fields) != 4:
        return deny(config.Malformed_Message)
    _, incident_id, name, status = fields

    # We trust the Name in the message instead of the datagram's source address, which
    # can differ from the registered one
    user = storage.get_user(name)
    if user is None:
        return deny(config.Not_Registered)

    if user["role"] not in ("SUBSCRIBER", "BOTH"):
        return deny(config.Unauthorized_Role)
    if status not in config.STATUSES:
        return deny(config.Invalid_Status)

    inc = storage.get_incident(incident_id)
    if inc is None:
        return deny(config.Unknown_Incident)
    if inc["status"] != config.INCIDENT_ACTIVE:
        return deny(config.Incident_Closed)   # statuses are only accepted while ACTIVE

    # Keeps only the latest status per (incident, name): see the status_reports table.
    storage.record_status_report(incident_id, name, status)
    return build("STATUS_RECORDED", rq)
