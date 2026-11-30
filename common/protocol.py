"""Message encoding/decoding shared by server and clients.

Wire format (UDP and TCP control lines):

    TYPE|RQ#|field|field|...

Free-text fields (Title, Description, File_Name, Reason, Message) must be
percent-encoded with enc() before build() and decoded with dec() after parse().
"""
import zlib
from urllib.parse import quote, unquote

SEP = "|"


def enc(text) -> str:
    """Percent-encode a free-text field so it never contains '|' or spaces."""
    return quote(str(text), safe="")


def dec(text: str) -> str:
    return unquote(text)


def build(msg_type: str, *fields) -> bytes:
    """Build a message: TYPE|f1|f2|... (fields converted with str())."""
    return SEP.join([msg_type, *map(str, fields)]).encode("utf-8")


def parse(data: bytes):
    """Return (msg_type, [fields]). Raises ValueError('Malformed_Message')."""
    try:
        text = data.decode("utf-8").strip()
    except UnicodeDecodeError:
        raise ValueError("Malformed_Message")
    if not text:
        raise ValueError("Malformed_Message")
    parts = text.split(SEP)
    if not parts[0]:
        raise ValueError("Malformed_Message")
    return parts[0], parts[1:]


def checksum(data: bytes) -> str:
    """CRC32 as 8 uppercase hex digits (used for attachment verification)."""
    return format(zlib.crc32(data) & 0xFFFFFFFF, "08X")


def encode_list(items) -> str:
    """Comma-separated list for REGISTERED (e.g. HALL,EV,JMSB)."""
    return ",".join(items)


def decode_list(text: str):
    return [x for x in text.split(",") if x]
    
