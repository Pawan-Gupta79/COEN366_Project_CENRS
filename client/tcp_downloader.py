"""Download an incident attachment from the publisher over TCP.

The publisher sends a header followed by the file bytes. The subscriber
checks the size and CRC32 before saving the file and reporting the result.
"""

import re
import socket
from pathlib import Path
from tempfile import NamedTemporaryFile
from zlib import crc32

from common import logger
from common.protocol import build, dec, enc, parse


def send_line(sock, address, log, message, *fields):
    data = build(message, *fields)
    sock.sendall(data + b"\n")
    logger.tx(log, address, data)


def read_line(stream, address, log):
    # Control messages end with a newline. A partial line means the
    # connection ended before the full message arrived.
    line = stream.readline(65537)
    if len(line) > 65536 or not line.endswith(b"\n"):
        raise ValueError("Incomplete or invalid TCP line")

    logger.rx(log, address, line.rstrip(b"\r\n"))
    return parse(line)


def download(address, rq, name, incident, filename, folder, log):
    # Keep the received file inside its incident folder.
    if filename in ("", ".", "..") or any(char in filename for char in "/\\\x00"):
        raise ValueError("Invalid attachment filename")
    if not re.fullmatch(r"[A-Za-z0-9_]+", incident):
        raise ValueError("Invalid incident ID")

    folder = Path(folder) / incident
    folder.mkdir(parents=True, exist_ok=True)
    destination = folder / filename
    identity = rq, incident, enc(filename)
    temp_path = None

    with socket.create_connection(address, timeout=5) as sock, sock.makefile("rb") as stream:
        send_line(sock, address, log, "GET_ATTACHMENT", rq, name, incident, enc(filename))
        message, fields = read_line(stream, address, log)

        if message == "ATTACH_ERROR" and len(fields) == 4 and tuple(fields[:3]) == identity:
            raise ValueError(dec(fields[3]))

        reason = "Malformed_Message"
        try:
            if message != "ATTACH_DATA" or len(fields) != 5:
                raise ValueError(reason)

            reply_rq, reply_incident, reply_file, size, expected = fields
            if (reply_rq, reply_incident, dec(reply_file)) != (rq, incident, filename):
                raise ValueError(reason)

            remaining = int(size)
            if remaining < 0 or not re.fullmatch(r"[0-9a-fA-F]{8}", expected):
                raise ValueError(reason)

            # The header and part of the file can arrive together.
            # Read from the same stream so its buffered bytes are kept.
            checksum = 0
            reason = "Transfer_Incomplete"
            with NamedTemporaryFile(dir=folder, delete=False) as output:
                temp_path = Path(output.name)
                while remaining:
                    chunk = stream.read(min(remaining, 65536))
                    if not chunk:
                        raise ValueError(reason)
                    output.write(chunk)
                    checksum = crc32(chunk, checksum)
                    remaining -= len(chunk)

            reason = "Checksum_Mismatch"
            if f"{checksum:08X}" != expected.upper():
                raise ValueError(reason)

            # Give the file its final name only after the CRC passes.
            # A failed transfer leaves any previously saved copy intact.
            reason = "Save_Failed"
            temp_path.replace(destination)
        except (OSError, ValueError):
            try:
                send_line(sock, address, log, "ATTACH_ERROR", *identity, reason)
            except OSError as error:
                self.log.info("Could not send attachment error: %s", error)
            raise
        finally:
            if temp_path is not None:
                temp_path.unlink(missing_ok=True)

        send_line(sock, address, log, "ATTACH_OK", *identity)

    return destination