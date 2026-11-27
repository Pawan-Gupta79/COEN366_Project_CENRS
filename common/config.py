"""Shared configuration constants for CENRS (server and ALL clients).

Everything the team agreed on lives here, so nobody hard-codes strings.
Lines marked "FIX:" are corrections made to the original file (typos, missing
commas, or values that did not match the Project PDF) - mention them in the report.
Lines marked "ADDED:" are new.
"""

# ------------------------------------------------------------------ network
# ADDED: server address, ports and reliability settings (used by server.py)
SERVER_IP = "127.0.0.1"
SERVER_UDP_PORT = 9000
SERVER_TCP_PORT = 9001

# Wait ACK_TIMEOUT seconds before each retransmission.
# MAX_ATTEMPTS is the TOTAL number of transmissions (first send + retries).
ACK_TIMEOUT = 3.0
MAX_ATTEMPTS = 3

# ------------------------------------------------------------------ campus values
# IMPORTANT
# FIX: LOCATION / CATEGORY are lists (not sets) so the order sent in REGISTERED is
#      always the same. Membership tests (x in config.LOCATION) work the same way.
LOCATION = ["SGW", "HALL", "LB", "JMSB", "FB", "LOYOLA", "EV", "ER", "ALL"]

ALERT_TITLE = { "FIRE_ALARM", "SECURITY_ALARM", "WEATHER_ALARM", "POWER_ALARM", "BUILDING_EVAQ", "EARTHQUAKE_ALARM",
         "FIRE_CONTROLLED", "SECURITY_CONTROLLED", "WEATHER_CONTROLLED", "POWER_CONTROLLED",
         "BUILDING_CONTROLLED", "EARTHQUAKE_CONTROLLED" }
# NOTE: ALERT_TITLE / ALERT_DESCRIPTION are sample values only. The PDF (section 2.3) lets
#       publishers send any Title/Description (encoded), so the server must NOT reject
#       values just because they are not in these sets.

ALERT_DESCRIPTION = { "EVACUATE_BUILDING", "STAY_AT_HOME", "LOCKDOWN", "SHELTER_IN_PLACE", "SEEK_SHELTER",
           "REMAIN_OUTSIDE_BUILDING", "REMAIN_INSIDE_BUILDING", "FOLLOW_INSTRUCTIONS",
           "MONITOR_UPDATES", "REPORT_SUSPICIOUS_ACTIVITY", "REPORT_EMERGENCY"}

# FIX: "ALL" added. PDF section 2.2 says subscriptions may use the wildcard ALL for
#      the category too (e.g. HALL/ALL), so it must be a valid category.
CATEGORY = ["FIRE", "SECURITY", "WEATHER", "POWER", "BUILDING", "EARTHQUAKE", "GENERAL", "ALL"]
        # power outages, building closures,
        #and other urgent campus situations.

# FIX: PDF section 2.3: "Three severity levels are defined: INFO, WARNING, and CRITICAL".
#      The original set had "ALERT" and "ADVISORY" (not in the PDF) and was missing "INFO".
ALERT_SEVERITY = ["INFO", "WARNING", "CRITICAL"]

# FIX: PDF section 2: the roles are SUBSCRIBER, PUBLISHER or BOTH (original said "BOTH_S&P").
ROLES = {"SUBSCRIBER", "PUBLISHER", "BOTH"}

# ADDED: PDF section 2.8, statuses a subscriber may report
STATUSES = ["SAFE", "NEED_HELP", "LEFT_AREA"]

# ------------------------------------------------------------------ error reasons
# FIX: each reason is now a real attribute, e.g. config.Invalid_Role == "Invalid_Role",
#      so handlers can write  config.Invalid_Role  (a typo fails immediately and
#      the editor can autocomplete). The strings themselves are unchanged.
Name_Already_Exists   = "Name_Already_Exists"
Invalid_Role          = "Invalid_Role"
Invalid_Location      = "Invalid_Location"
Invalid_Category      = "Invalid_Category"
Unauthorized_Role     = "Unauthorized_Role"
Unknown_Incident      = "Unknown_Incident"
Incident_Closed       = "Incident_Closed"
Not_Incident_Owner    = "Not_Incident_Owner"
Not_Registered        = "Not_Registered"
Malformed_Message     = "Malformed_Message"
Publisher_Unavailable = "Publisher_Unavailable"
# ADDED: reasons our own handlers need (document them in the report)
Already_Subscribed    = "Already_Subscribed"   # SUBSCRIBE for a subscription that already exists
Not_Subscribed        = "Not_Subscribed"       # UNSUBSCRIBE for a subscription that does not exist
Invalid_Severity      = "Invalid_Severity"     # PUBLISH_ALERT / UPDATE_ALERT with a bad severity
Invalid_Status        = "Invalid_Status"       # STATUS_REPORT with a bad status

ERROR_REASONS = {Name_Already_Exists, Invalid_Role, Invalid_Location,
        Invalid_Category, Unauthorized_Role, Unknown_Incident,
        Incident_Closed, Not_Incident_Owner, Not_Registered,
        Malformed_Message, Publisher_Unavailable,
        Already_Subscribed, Not_Subscribed, Invalid_Severity, Invalid_Status}

# ------------------------------------------------------------------ message names
# FIX: several commas were missing in the original. Python joins neighbouring
#      string literals, so e.g. "UNREGISTERED" "ALERT_RECEIVED" silently became ONE
#      string "UNREGISTEREDALERT_RECEIVED". All commas are in place now.
UDP_MESSAGES = {"REGISTERED",             # FIX: was spelled "REGISTRED"
                "REGISTER",
                "REGISTER-DENIED",        # FIX: was "REGISTRATION_DENIED"; PDF 2.1 says REGISTER-DENIED
                "DE-REGISTER", # 2.1. Registration and De-registration (Communications through UDP):
                "UNREGISTERED", #IMPORTANT mention in report we added a new message tobe shown when a client de-registration goes through

                # NOTE: the next six are not in PDF section 2 and nothing uses them yet.
                # Kept as-is; delete them if the team does not need them.
                "ALERT_RECEIVED",  "ALERT_EXPIRED", "ALERT_RESOLVED", "ALERT_DRILL", "INFO", "WARNING",
                # INFO and WARNING alerts do not require acknowledgements in the basic implementation.

                "SUBSCRIBE", "UNSUBSCRIBE", "UNSUBSCRIBED",
                "SUBSCRIPTION-DENIED",    # FIX: was "SUBSCRIPTION_DENIED"; PDF 2.2 says SUBSCRIPTION-DENIED
                "SUBSCRIBED",# 2.2. Alert Subscription (UDP)

                "PUBLISH_ALERT",          # FIX: removed a trailing space inside the string
                "ALERT_ACCEPTED", "ALERT_DENIED",  # 2.3. Publishing an Emergency Incident (UDP)

                "ALERT", # 2.4. Emergency Alert Distribution (UDP)

                "ALERT_ACK", # 2.5. Reliable Delivery of Critical Alerts (UDP)

                "UPDATE_ALERT", "ALERT_UPDATED", "ALERT_UPDATE",  # 2.6 Updating an Existing Incident (UDP)

                "CLOSE_ALERT", "ALERT_CLOSED", "ALL_CLEAR", # 2.7 CLOSING AN INCIDENT

                "STATUS_REPORT", "STATUS_RECORDED", "STATUS_REJECTED",  # 2.8 User Safety/Response Status (UDP)

                "ATTACH_REQ", "ATTACH_DENIED",
                "ATTACH_INFO",            # FIX: moved here from TCP_MESSAGES; PDF 2.9A: the server sends ATTACH_INFO over UDP
                # 2.9 A Peer-to-Peer Incident Attachments (UDP Coordination + TCP Data Transfer)
               }

TCP_MESSAGES = {"GET_ATTACHMENT", "ATTACH_DATA", "ATTACH_OK", "ATTACH_ERROR", # 2.9 B Direct Publisher-to-Subscriber Transfer (TCP)
                 # After receiving ATTACH_INFO, the subscriber opens a TCP connection directly to the event
                 # publisher at the returned IP address and TCP port. The subscriber then requests the file directly
                 # from that peer:

                 "GET_ACTIVE_ALERTS",     # FIX: removed a leading space inside the string
                 "ACTIVE_ALERTS" # 2.10 Recovering Current Emergency Information (TCP)
                  }

# FIX: "UNCONFRIMED" -> "UNCONFIRMED" (PDF 2.5 spelling)
MESSAGE_STATUS = { "ACK", "UNCONFIRMED"} # MORE TO COME PROBABLY     , "ALERT_ACK" - in 2.5
#  UDP is used for short control and real-time notification messages, including registration,
# subscriptions, emergency alerts, alert acknowledgments, incident updates, and user statuS reports.

#For simplicity, the basic project assumes that a client-provided role is valid.
# Authentication and authorization mechanisms are not required, but may be
# implemented as bonus features.

# ------------------------------------------------------------------ values the storage layer records
# ADDED: delivery status stored per (incident, version, client)
DELIVERY_PENDING = "PENDING"
DELIVERY_ACKED = "ACKED"
DELIVERY_UNCONFIRMED = "UNCONFIRMED"   # same word as in MESSAGE_STATUS

# ADDED: incident status values (PDF 2.3: new incidents are ACTIVE; closing makes them CLOSED)
INCIDENT_ACTIVE = "ACTIVE"
INCIDENT_CLOSED = "CLOSED"

# ------------------------------------------------------------------ aliases
# ADDED: alternative names used in earlier shared code (unit tests, storage). Do not remove.
LOCATIONS = LOCATION
CATEGORIES = CATEGORY
SEVERITIES = ALERT_SEVERITY