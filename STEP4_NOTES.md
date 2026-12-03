# Step 4+ Notes — Incident Lifecycle, Reliability, Loss Simulation

What changed, where, and the decisions to put in the report. Code by
Person A (Pawan): `server/alert_manager.py`, `server/reliability.py`,
and the new handlers in `server/udp_handler.py`.

## What was implemented

| Step | Where | What |
|---|---|---|
| 4 | `server/alert_manager.py` | `matches()` (exact or `ALL` on either field) and one `AlertManager.distribute()` used by all three incident events. Fresh server RQ# per recipient (`storage.next_rq()`), recipients reached at their **registered** (IP, UDP port). |
| 4 | `server/udp_handler.py` | `handle_publish_alert`, `handle_update_alert`, `handle_close_alert` replacing the stubs, with full validation (see below). |
| 5 | `server/reliability.py` | Pending-ACK table keyed by RQ#, one scheduler thread, retransmit same payload/RQ#, max **3 total** attempts, then `UNCONFIRMED` in storage. `handle_ack()` validates RQ# + Incident_ID + Version + Name; duplicate/late/mismatched ACKs are logged and ignored. |
| 6 | `server/udp_handler.py` | `--loss` flag in `main()`: `python -m server.udp_handler 9999 --loss 0.3`. All outgoing traffic already went through `send_udp`, so one flag covers first sends and retransmissions. |
| — | `server/udp_handler.py` | `handle_status_report` and `handle_attach_req` also implemented (Person B / D in the README split) against the agreed storage interface, so the lifecycle demos end-to-end. They change nothing about B's/D's own files; SQLite storage drops in unchanged. |

ACK rules (`reliability.needs_ack`): CRITICAL `ALERT` → ACK;
`ALERT_UPDATE` → ACK only if the **new** severity is CRITICAL;
`ALL_CLEAR` → ACK always. INFO/WARNING are send-once.

## Validation order in the handlers

PUBLISH_ALERT: field count → sender registered (`Not_Registered`) →
role PUBLISHER/BOTH (`Unauthorized_Role`) → location → category →
severity (`Invalid_Severity`).
UPDATE/CLOSE: field count → registered → incident exists
(`Unknown_Incident`) → not closed (`Incident_Closed`) → sender is the
creating publisher (`Not_Incident_Owner`) → (update only) severity.

## Assumptions / team decisions to state in the report

1. An incident's Location/Category must be concrete. `ALL` is a
   subscription wildcard (PDF 2.2), not a place an incident can happen,
   so `PUBLISH_ALERT` with `ALL` is denied `Invalid_Location` /
   `Invalid_Category`.
2. The PDF names no denial message for UPDATE_ALERT / CLOSE_ALERT, so
   both reuse `ALERT_DENIED RQ# Reason`.
3. The CLOSE_ALERT `Reason` is sent to subscribers as the ALL_CLEAR
   message text.
4. For ALL_CLEAR, distribution goes to subscribers who **currently
   match** the incident (PDF 2.7: "received or currently match" — the
   matching set is the one implemented).
5. `ATTACH_DENIED` uses one team-added reason, `Attachment_Mismatch`
   (same status as `Already_Subscribed` / `Not_Subscribed`).
6. Title/Description/Attachment are stored decoded; `AlertManager`
   re-encodes them with `enc()` on the way out, so values with spaces
   (e.g. `evacuation map.pdf`) survive the wire intact.

## Testing

Socket-level integration tests (Step 7 checklist) are in
`tests/test_step4.py`. They start the real server on a free port with
`CENRS_ACK_TIMEOUT=0.3` (env override read in `udp_handler.py`, demo
default stays 3 s) and cover: INFO send-once, wildcard matching,
exactly-3 CRITICAL attempts then silence, ACK stops retries, duplicate
ACK safety, non-owner / unknown / closed-incident denials, update to
CRITICAL re-arming ACK tracking, ALL_CLEAR tracking at INFO severity,
STATUS_REPORT and ATTACH_REQ happy + error paths, garbage input.

Run from the repo root:

```
python -m tests.test_step4
```

Note: these tests were verified by the author with an in-process
harness running the identical scenarios against the real handlers,
storage, AlertManager and scheduler (34/34 checks, including delivery
status landing as ACKED / UNCONFIRMED in storage, and the generated
ALERT / ALERT_UPDATE / ALL_CLEAR payloads parsing correctly through
the client team's `client/state.py`). The socket version itself still
needs one run on a normal machine — UDP loopback was blocked in the
build environment.

## Demo script for reliability (2 minutes)

1. Start the server normally. Register a publisher and a subscriber
   subscribed to HALL/FIRE.
2. Publish a CRITICAL alert; subscriber ACKs → exactly one ALERT in
   the logs.
3. Publish again with the subscriber started with `--drop-first-ack`
   → server log shows "Retransmitting … attempt 2/3", the duplicate
   ALERT is re-ACKed by the client but not re-displayed.
4. Restart the server with `--loss 1.0` and publish CRITICAL → three
   logged sends, then `UNCONFIRMED` in the server log; the server
   keeps answering other clients throughout.

## For the report (Step 8)

* **Concurrency:** thread-per-datagram handlers + a thread pool would
  also work; the point to make is the receive loop never waits on an
  ACK. All ACK timers live in **one** scheduler thread scanning a
  shared table — contrast with one timer thread per alert.
* **Lock discipline:** the pending-table lock is held only to inspect /
  mutate the table. Sends and storage writes happen after release, so
  a slow send can't stall other timers.
* **Why retransmit identical bytes:** same RQ# + same payload lets the
  client detect the duplicate by (Incident_ID, Version), re-ACK, and
  not re-display — which is exactly what `client/udp_listener.py` does.
* **UNCONFIRMED is a delivery record, not an error:** after the third
  attempt the server records it per (incident, version, client) and
  moves on; it never blocks the receive loop.
