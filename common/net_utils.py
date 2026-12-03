"""Shared configuration constants for CENRS (server and clients)."""

SERVER_IP = "127.0.0.1"
SERVER_UDP_PORT = 9000
SERVER_TCP_PORT = 9001

# Reliability: wait ACK_TIMEOUT seconds before each retransmission.
# MAX_ATTEMPTS is the TOTAL number of transmissions (first send + retries).
ACK_TIMEOUT = 3.0
MAX_ATTEMPTS = 3

ROLES = {"SUBSCRIBER", "PUBLISHER", "BOTH"}
LOCATIONS = ["HALL", "EV", "JMSB", "LOYOLA", "SGW", "ER", "FB", "ALL"]
CATEGORIES = ["FIRE", "SECURITY", "WEATHER", "POWER", "BUILDING", "GENERAL", "ALL"]
SEVERITIES = {"INFO", "WARNING", "CRITICAL"}
STATUSES = {"SAFE", "NEED_HELP", "LEFT_AREA"}

ALERT_TITLE = { "FIRE_ALARM", "SECURITY_ALARM", "WEATHER_ALARM", "POWER_ALARM", "BUILDING_EVAQ", "EARTHQUAKE_ALARM", 
               "FIRE_CONTROLLED", "SECURITY_CONTROLLED", "WEATHER_CONTROLLED", "POWER_CONTROLLED", 
               "BUILDING_CONTROLLED", "EARTHQUAKE_CONTROLLED" }

ALERT_DESCRIPTION = { "EVACUATE_BUILDING", "STAY_AT_HOME", "LOCKDOWN", "SHELTER_IN_PLACE", "SEEK_SHELTER", 
                     "REMAIN_OUTSIDE_BUILDING", "REMAIN_INSIDE_BUILDING", "FOLLOW_INSTRUCTIONS", 
                     "MONITOR_UPDATES", "REPORT_SUSPICIOUS_ACTIVITY", "REPORT_EMERGENCY"} 

# Delivery status values recorded per (incident, version, client)
DELIVERY_PENDING = "PENDING"
DELIVERY_ACKED = "ACKED"
DELIVERY_UNCONFIRMED = "UNCONFIRMED"

# Incident status values
INCIDENT_ACTIVE = "ACTIVE"
INCIDENT_CLOSED = "CLOSED"

# Error reason strings (use these exact strings everywhere)
ERR_NAME_EXISTS = "Name_Already_Exists"
ERR_INVALID_ROLE = "Invalid_Role"
ERR_INVALID_LOCATION = "Invalid_Location"
ERR_INVALID_CATEGORY = "Invalid_Category"
ERR_INVALID_SEVERITY = "Invalid_Severity"
ERR_INVALID_STATUS = "Invalid_Status"
ERR_INVALID_PORT = "Invalid_Port"
ERR_UNAUTHORIZED_ROLE = "Unauthorized_Role"
ERR_NOT_REGISTERED = "Not_Registered"
ERR_UNKNOWN_INCIDENT = "Unknown_Incident"
ERR_INCIDENT_CLOSED = "Incident_Closed"
ERR_NOT_OWNER = "Not_Incident_Owner"
ERR_MALFORMED = "Malformed_Message"
ERR_DUPLICATE_SUB = "Already_Subscribed"
ERR_PUBLISHER_UNAVAILABLE = "Publisher_Unavailable"
ERR_ATTACHMENT_MISMATCH = "Attachment_Mismatch"