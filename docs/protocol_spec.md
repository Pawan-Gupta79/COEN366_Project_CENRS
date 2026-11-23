This file defines the protocol spec and the logging module with one row per message: name, direction, fields in order, an example, and the error reasons.

To do :
1. Encoding: |-separated fields, with Title, Description and file names percent-encoded using urllib.parse.quote.
2. the ID rules: RQ# comes from a persisted counter, and incident IDs look like INC<n>.
3. List of the allowed locations, categories, severities and statuses.
4. Also pick the timeout (for example 3 seconds), and note that "max 3 attempts" means 3 total transmissions.


UDP is used for short control and real-time notification messages, including registration,
subscriptions, emergency alerts, alert acknowledgments, incident updates, and user status
reports.
• TCP is used for reliable transfer of larger or complete data. In particular, incident attachments
such as evacuation maps, images, floor plans, and PDF instructions are transferred directly from
the event publisher to requesting subscribers. TCP is also used between a client and the
Emergency Server to synchronize the current list of active incidents.

Before participating in the service, a peer must register with the server. The registration request
contains a unique name, the client role (SUBSCRIBER, PUBLISHER, or BOTH), its IP address, a
UDP port, and a TCP port. The UDP port is mainly used for control messages, notifications,
acknowledgments, and other lightweight communications with the server or other peers. The TCP
port is mainly used for reliable communications, including peer-to-peer attachment transfer and
synchronization with the server when a peer reconnects after being disconnected.

UDP : Client - > Server

Client:

REGISTER RQ# Name Role IP_address UDP_socket TDP_socket
DE-REGISTER RQ# Name
SUBSCRIBE RQ# LOACTIONVCATEGORY
SUBSSCRIBE 21 HALL FIRE

UNSUBSCRIBE RQ# LOACTION CATEGORY
UNSUBSCRIBE 35 HALL FIRE

PUBLISH_ALERT RQ# Category Location Severity Title Description Attachment
PUBLISH_ALERT 45 FIRE HALL CRITICAL Fire_Alarm EVACUATE_BUILDING evacuation_map.pdf

UPDATE_ALERT RQ# Incident_ID Severity Title Description
UPDATE_ALERT 71 INC102 WARNING Fire_Controlled Remain_Outside_Building

//When an incident is resolved, the PUBLISHER closes it by sending:
CLOSE_ALERT RQ# Incident_ID|Reason
CLOSE_ALERT 81 INC102 Incident_Resolved

// SUBSCRIBER may report its status
STATUS_REPORT RQ# Incident_ID Name Status
STATUS_REPORT 91 INC102 Alice SAFE

ALERT_ACK RQ#|Incident_ID Version Name
ALERT_ACK 83 INC102 1 Alice

//After receiving an alert that references an attachment, a subscriber first asks the Emergency Server where the file can be obtained:
ATTACH_REQ RQ# Incident_ID File_Name
ATTACH_REQ 91 INC102 evacuation_map.pdf


UDP : Server -> Client

REQUEST_STATUS(REGISTERED, REGESTRATION_DENIED, etc) RQ# LOCATION_LIST CATEGORY_LIST
REGISTERED RQ# LOCATION_LIST CATEGORY_LIST 
REGISTER_DENIED RQ# REASON
SUBSCRIBED RQ# LOCATION_LIST CATEGORY_LIST 
SUBSRIPTION_DENIED RQ# REASON
SUBSRIPTION_DENIED 21 Invalid_Category

ALERT_ACCEPTED RQ# Incident_ID
ALERT_ACCEPTED 45 INC102

ALERT_DENNIED RQ# Reason
ALERT_DENNIED 45 Unauthorized_role

ALERT RQ# Incident_ID Version Category Location Severity Title Description Attachment
ALERT 83 INC102 1 FIRE HALL CRITICAL Fire_Alarm Evacuate_Building evacuation_map.pdf

ALERT_UPDATED RQ# Incident_ID Version
ALERT_UPDATED 71 INC102 2

ALERT_UPDATE RQ# Incident_ID Version Severity Title Description
ALERT_UPDATE 118 INC102 2 WARNING Fire_Controlled Remain_Outside_Building

ALERT_CLOSED RQ# Incident_ID
ALERT_CLOSED 81 INC102

// The server then informs the subscribers that received or currently match the incident:
ALL_CLEAR RQ# Incident_ID Version Message
ALL_CLEAR 125 INC102 3 Building_Reopened

// If SUBSCRIBER reports status and incident and client are valid, server replies:
STATUS_RECORDED RQ#
STATUS_RECORDED 91
// if invalid, server replies: 
STATUS_REJECTED RQ# Reason
STATUS_REJECTED 91 Unknown_Incident

// If the incident is active, the requested file is associated with the incident, and the publisher is currently registered, the server returns the current peer endpoint:
ATTACH_INFO RQ# Incident_ID Publisher_Name IP_Address TCP_Port UDP_Port File_Name
ATTACH_INFO 91 INC102 CampusSecurity 192.168.1.15 6100
evacuation_map.pdf

// If the information cannot be provided, for example because the incident is unknown, the attachment name does not match, or the publisher is no longer registered, the server responds:
ATTACH_DENIED RQ# Incident_ID Reason
ATTACH_DENIED 91 INC102 Publisher_Unavailable


TCP : 

2.9 B
// After receiving ATTACH_INFO, the subscriber opens a TCP connection directly to the event publisher at the returned IP address and TCP port. The subscriber then requests the file directly from that peer:

GET_ATTACHMENT RQ# Subscriber_Name Incident_ID FILE_name
Example: GET_ATTACHMENT 94 Alice INC102 evacuation_map.pdf

// If the request is valid and the file is available, the publisher replies with a header followed immediately by exactly File_Size bytes:

ATTACH_DATA RQ# Incident_ID File_Name File_Size Checksum Data
ATTACH_DATA 94 INC102 evacuation_map.pdf 584271 3A42BC91\n
<binary data bytes>

// The subscriber reads exactly File_Size bytes from the same TCP connection and calculates the selected checksum (for example, CRC32, MD5, or SHA-based checksum) to verify the complete received file.
// If the file is received and verified successfully, the subscriber replies on the same TCP connection:

ATTACH_OK RQ# Incident_ID File_Name
ATTACH_OK 94 INC102 evacuation_map.pdf

// If the transfer is incomplete or the checksum does not match, the subscriber replies:
ATTACH_ERROR RQ# Incident_ID File_Name Reason
ATTACH_ERROR 94 INC102 evacuation_map.pdf Checksum_Mismatch


// 2.10 Recovering Current Emergency Information (TCP)

GET_ACTIVE_ALERTS RQ# Name
Example: GET_ACTIVE_ALERTS 22 Alice

//The server responds with:
ACTIVE_ALERTS RQ# Number_Alerts
ACTIVE_ALERTS 22 2


//Error reasons: a fixed list of reason strings, so everyone uses identical text 

ERROR_REASONS = (Name_Already_Exists, Invalid_Role, Invalid_Location, Invalid_Category, Unauthorized_Role, Unknown_Incident, Incident_Closed, Not_Incident_Owner, Not_Registered, Malformed_Message, Publisher_Unavailable)

Which messages need an ACK: CRITICAL ALERT, ALERT_UPDATE when severity is CRITICAL, and every ALL_CLEAR.
TCP formats (draft with Persons B and D): GET_ATTACHMENT, ATTACH_DATA (header line ending in \n, then exactly File_Size bytes), ATTACH_OK, ATTACH_ERROR, GET_ACTIVE_ALERTS, and ACTIVE_ALERTS (count line, then one \n-terminated record per incident).
Assumptions: for example, "Names are case-sensitive and unique", "a PUBLISHER can't subscribe".


