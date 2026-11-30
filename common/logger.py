"""Shared logging helpers so every component prints the same format."""
import logging
import sys


def setup(name: str, logfile: str) -> logging.Logger:
    logger = logging.getLogger(name)
    if logger.handlers:  # already configured
        return logger
    logger.setLevel(logging.INFO)
    fmt = logging.Formatter("%(asctime)s %(message)s", "%H:%M:%S")
    for handler in (logging.StreamHandler(sys.stdout), logging.FileHandler(logfile)):
        handler.setFormatter(fmt)
        logger.addHandler(handler)
    return logger


def _text(data) -> str:
    return data.decode(errors="replace") if isinstance(data, (bytes, bytearray)) else str(data)


def rx(log, addr, data) -> None:
    log.info(f"RX <- {addr[0]}:{addr[1]} {_text(data)}")


def tx(log, addr, data, dropped: bool = False) -> None:
    tag = "DROPPED" if dropped else "TX"
    log.info(f"{tag} -> {addr[0]}:{addr[1]} {_text(data)}")
    