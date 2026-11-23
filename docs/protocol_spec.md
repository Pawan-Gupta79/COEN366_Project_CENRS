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
// GET_INFO ?
REGISTER|RQ#|Name|Role|IP_address|UDP_socket|TDP_socket|
DE-REGISTER|RQ#|Name|
SUBSCRIBE
UNSUBSCRIBE
MAKEPUBLISHER
REMOVEPUBLISHER
PUBLISH_ALERT
UPDATE_ALERT
CLOSE_ALERT


SUBSCRIBE|RQ#|Name|Location|Category      <- see note below
UNSUBSCRIBE|RQ#|Name|Location|Category
PUBLISH_ALERT|RQ#|Name|Category|Location|Severity|Title|Description|Attachment
UPDATE_ALERT|RQ#|Name|Incident_ID|Severity|Title|Description
CLOSE_ALERT|RQ#|Name|Incident_ID|Reason
STATUS_REPORT|RQ#|Incident_ID|Name|Status
ALERT_ACK|RQ#|Incident_ID|Version|Name


UDP : Server -> Client

REQUEST_STATUS(REGISTERED, REGESTRATION_DENIED, etc)|RQ#|LOCATION_LIST|CATEGORY_LIST|


TCP : CLIENT -> SERVER

ATTACH_REQ|RQ#|Incident_ID|File_Name
ATTACH_REQ
ATTACH_INFO
GET_ATTACHMENT
ATTACH_DATA





